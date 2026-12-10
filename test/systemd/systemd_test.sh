#!/usr/bin/env bash
#
# Integration test for the systemd deployment. Boots a container with systemd
# as PID 1, installs the distribution tarballs with the real install.sh, and
# drives the haproxy-log-replay service with systemctl:
#
#   production: watches a directory, replays a completed log, survives a crash
#               (Restart=on-failure), and stops cleanly (exit 143 = success)
#   development: replays a single log file and exits 0 without being restarted
#
# Run with:  bazel run //test/systemd:systemd_test
#
# Needs Docker and permission to run a --privileged container (systemd manages
# cgroups). Behind a TLS-intercepting proxy, set EXTRA_CA_CERT=/path/to/ca.pem
# so apt inside the image build trusts it. KEEP_CONTAINER=1 leaves the
# container running afterwards for inspection.

set -euo pipefail

[ $# -eq 7 ] || { echo "usage: $0 <dist-dev> <dist-prod> <install.sh> <mkuser.sh> <Dockerfile> <fake_backend.py> <sample.log>" >&2; exit 2; }
dist_dev=$(realpath "$1")
dist_prod=$(realpath "$2")
install_sh=$(realpath "$3")
mkuser_sh=$(realpath "$4")
dockerfile=$(realpath "$5")
backend=$(realpath "$6")
sample=$(realpath "$7")

image=logreplay-systemd-test
ctr=logreplay-systemd-test-$$
unit=haproxy-log-replay
logs_dir=/var/log/haproxy-log-replay-tool
watch_dir=/vol/scribe/store/primary
failures=0
ctx=

in_ctr() { docker exec "$ctr" bash -c "$1"; }

check() {
    local desc=$1
    if in_ctr "$2" >/dev/null 2>&1; then
        echo "PASS  $desc"
    else
        echo "FAIL  $desc"
        failures=$((failures + 1))
    fi
}

# wait_for <description> <seconds> <command run in the container>
wait_for() {
    local desc=$1 timeout=$2 i
    for ((i = 0; i < timeout; i++)); do
        if in_ctr "$3" >/dev/null 2>&1; then return 0; fi
        sleep 1
    done
    echo "FAIL  timed out after ${timeout}s: $desc"
    failures=$((failures + 1))
    return 1
}

prop() { in_ctr "systemctl show -p $1 --value $unit"; }

cleanup() {
    local rc=$?
    [ -n "$ctx" ] && rm -rf "$ctx"
    if [ "$failures" -gt 0 ] || [ "$rc" -ne 0 ]; then
        echo "--- journal for $unit:"
        docker exec "$ctr" journalctl -u "$unit" --no-pager 2>/dev/null | tail -40 || true
        echo "--- $logs_dir/haproxy-log-replayError.log:"
        docker exec "$ctr" tail -20 "$logs_dir/haproxy-log-replayError.log" 2>/dev/null || true
    fi
    if [ "${KEEP_CONTAINER:-0}" = 1 ]; then
        echo "container left running: docker exec -it $ctr bash"
    else
        docker rm -f "$ctr" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

# --- Build the image and boot systemd ----------------------------------------

ctx=$(mktemp -d)
cp "$dockerfile" "$ctx/Dockerfile"
mkdir "$ctx/ca"
apt_https=0
if [ -n "${EXTRA_CA_CERT:-}" ]; then
    cp "$EXTRA_CA_CERT" "$ctx/ca/extra-ca.crt"
    apt_https=1
fi
echo "building $image ..."
docker build --quiet --network host \
    --build-arg APT_HTTPS="$apt_https" \
    --build-arg http_proxy --build-arg https_proxy --build-arg no_proxy \
    --build-arg HTTP_PROXY --build-arg HTTPS_PROXY --build-arg NO_PROXY \
    -t "$image" "$ctx" >/dev/null

docker run -d --name "$ctr" --privileged --cgroupns=host \
    -v /sys/fs/cgroup:/sys/fs/cgroup:rw --tmpfs /run --tmpfs /run/lock \
    "$image" >/dev/null
wait_for "systemd to boot" 60 \
    'case "$(systemctl is-system-running)" in running|degraded) true;; *) false;; esac'
echo "booted: $(in_ctr 'systemctl --version | head -1'), $(in_ctr 'java -version 2>&1 | head -1')"

docker cp "$dist_prod" "$ctr:/tmp/dist-production.tar.gz"
docker cp "$dist_dev" "$ctr:/tmp/dist-development.tar.gz"
docker cp "$install_sh" "$ctr:/tmp/install.sh"
docker cp "$mkuser_sh" "$ctr:/tmp/mkuser.sh"
docker cp "$backend" "$ctr:/tmp/fake_backend.py"
docker cp "$sample" "$ctr:/tmp/sample.log"

# Backend for the replayed requests, and the replayer's destination.
in_ctr 'systemd-run --quiet --unit=fake-backend python3 /tmp/fake_backend.py 18090 /tmp/requests.jsonl'
in_ctr 'echo "JAVA_OPTS=\"-Xms64m -Xmx256m -Ddestination=http://127.0.0.1:18090\"" > /etc/default/haproxy-log-replay'

# --- Production: directory watching ------------------------------------------

echo "== production"
check "install.sh installs the production distribution" \
    'bash /tmp/install.sh /tmp/dist-production.tar.gz /tmp/mkuser.sh'
check "unit file installed" "test -f /etc/systemd/system/$unit.service"
check "no unreplaced @placeholders@ in the unit" \
    "! grep -v '^#' /etc/systemd/system/$unit.service | grep -q '@[A-Z_]*@'"
check "unit passes systemd-analyze verify" "systemd-analyze verify /etc/systemd/system/$unit.service"
check "unit is installed but not enabled" "[ \"\$(systemctl is-enabled $unit)\" = disabled ]"

in_ctr "mkdir -p $watch_dir && chown logreplay $watch_dir"
check "systemctl enable --now succeeds" "systemctl enable --now $unit"
wait_for "service to register its directory watcher" 30 \
    "grep -q 'directory watcher registered' $logs_dir/haproxy-log-replay.log"
check "service is active" "systemctl is-active --quiet $unit"
main_pid=$(prop MainPID)
check "JVM is the main process (run.sh execs java)" "[ \"\$(ps -o comm= -p $main_pid)\" = java ]"
check "runs as the logreplay user" "[ \"\$(ps -o user= -p $main_pid)\" = logreplay ]"

in_ctr "cp /tmp/sample.log $watch_dir/clickstream_log_00000 && sleep 1 && touch $watch_dir/clickstream_log_00001"
wait_for "8 replayed requests" 30 '[ "$(wc -l < /tmp/requests.jsonl)" -ge 8 ]'
check "logged paths replayed verbatim (//index.html)" "grep -q '\"path\": \"//index.html\"' /tmp/requests.jsonl"
check "no Accept-Encoding added" "! grep -q 'Accept-Encoding' /tmp/requests.jsonl"
check "completed log renamed .replayed.<ts>" "ls $watch_dir | grep -q '^clickstream_log_00000\\.replayed\\.'"
check "log files written as logreplay" "[ \"\$(stat -c %U $logs_dir/haproxy-log-replay.log)\" = logreplay ]"

echo "   killing the JVM (pid $main_pid) to test Restart=on-failure ..."
in_ctr "kill -9 $main_pid"
wait_for "service to be restarted after a crash" 40 \
    "pid=\$(systemctl show -p MainPID --value $unit); [ \"\$pid\" != 0 ] && [ \"\$pid\" != $main_pid ] && systemctl is-active --quiet $unit"
check "restart counted" "[ \"\$(systemctl show -p NRestarts --value $unit)\" -ge 1 ]"

check "systemctl stop succeeds" "systemctl stop $unit"
check "stopped cleanly (SIGTERM exit 143 counts as success)" \
    "[ \"\$(systemctl show -p Result --value $unit)\" = success ] && ! systemctl is-failed --quiet $unit"
echo "   $(in_ctr "systemd-analyze security $unit 2>/dev/null | tail -1")"

# --- Development: replay one file, then exit ----------------------------------

echo "== development (reinstall over the production install)"
check "install.sh reinstalls with the development distribution" \
    'bash /tmp/install.sh /tmp/dist-development.tar.gz /tmp/mkuser.sh'
in_ctr ": > /tmp/requests.jsonl && cp /tmp/sample.log $logs_dir/haproxy.log && chown logreplay $logs_dir/haproxy.log"
check "systemctl start succeeds" "systemctl start $unit"
wait_for "8 replayed requests" 30 '[ "$(wc -l < /tmp/requests.jsonl)" -ge 8 ]'
wait_for "service to finish and exit" 30 "[ \"\$(systemctl show -p ActiveState --value $unit)\" = inactive ]"
check "finished with success, not restarted" \
    "[ \"\$(systemctl show -p Result --value $unit)\" = success ] && [ \"\$(systemctl show -p NRestarts --value $unit)\" = 0 ]"
check "replayed log renamed .replayed.<ts>" "ls $logs_dir | grep -q '^haproxy\\.log\\.replayed\\.'"

echo
if [ "$failures" -eq 0 ]; then
    echo "systemd test PASSED"
else
    echo "systemd test FAILED ($failures failures)"
    exit 1
fi
