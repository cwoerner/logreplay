#!/usr/bin/env bash
#
# install.sh - installs a haproxy-log-replay-tool distribution tarball.
#
# Usage (as root):  install.sh <dist.tar.gz> <path/to/mkuser.sh>
# Normally invoked via:  bazel run --run_under=sudo //:deploy_development
#                    or: bazel run --run_under=sudo //:deploy_production
#
# Environment overrides (defaults match the former `ant deploy.*` targets):
#   INSTALL_BASEDIR   /opt/logreplay
#   EXECUTOR_USER     logreplay
#   EXECUTOR_GROUP    scribed
#   EXECUTOR_HOME     /var/lib/$EXECUTOR_USER
#   LOGS_DIR          /var/log/haproxy-log-replay-tool
#   SYSTEMD_UNIT_DIR  /etc/systemd/system

set -euo pipefail

dist_tarball=${1:?usage: $0 <dist.tar.gz> <mkuser.sh>}
mkuser=${2:?usage: $0 <dist.tar.gz> <mkuser.sh>}

dist_name=haproxy-log-replay-tool
install_basedir=${INSTALL_BASEDIR:-/opt/logreplay}
executor_user=${EXECUTOR_USER:-logreplay}
executor_group=${EXECUTOR_GROUP:-scribed}
executor_home=${EXECUTOR_HOME:-/var/lib/$executor_user}
logs_dir=${LOGS_DIR:-/var/log/$dist_name}
systemd_unit_dir=${SYSTEMD_UNIT_DIR:-/etc/systemd/system}
service_name=haproxy-log-replay

if [ "$(id -u)" -ne 0 ]; then
    echo "$0: must be run as root (try: bazel run --run_under=sudo //:deploy_development)" >&2
    exit 1
fi

# The tarball holds a single top-level directory: <dist_name>-<version>.
# (Read the whole listing: `| head` would kill tar with SIGPIPE under pipefail.)
dist_vname=$(tar -tzf "$dist_tarball" | cut -d/ -f1 | sort -u)
if [ -z "$dist_vname" ] || [ "$(printf '%s\n' "$dist_vname" | wc -l)" -ne 1 ]; then
    echo "$0: $dist_tarball must contain exactly one top-level directory" >&2
    exit 1
fi
install_dir=$install_basedir/$dist_vname
echo "installing $dist_vname into $install_dir"

# Service user: a regular (non-system) user with a login shell, so `su` works.
bash "$mkuser" "$executor_user" "$executor_user" '!!' "$executor_group" "$executor_home"

# Log directory, writable by the service user.
mkdir -p "$logs_dir"
chown -R "$executor_user:$executor_group" "$logs_dir"
chmod 2775 "$logs_dir"

# Unpack, replacing any previous install of the same version.
mkdir -p "$install_basedir"
rm -rf "$install_dir"
tar -xzf "$dist_tarball" -C "$install_basedir" --no-same-owner
chown -R root "$install_dir/src/bin"
chmod -R ugo+rx "$install_dir/src/bin"

ln -sfn "$logs_dir" "$install_dir/logs"
ln -sfn "$install_dir" "$install_basedir/$dist_name"
echo "installed: $install_basedir/$dist_name -> $install_dir"

# systemd service. The unit points at the version-independent symlink, so it
# keeps working across upgrades.
if command -v systemctl >/dev/null 2>&1; then
    unit=$systemd_unit_dir/$service_name.service
    mkdir -p "$systemd_unit_dir"
    sed -e "s|@INSTALL_DIR@|$install_basedir/$dist_name|g" \
        -e "s|@USER@|$executor_user|g" \
        -e "s|@GROUP@|$executor_group|g" \
        "$install_dir/src/systemd/$service_name.service.in" > "$unit"
    chmod 0644 "$unit"
    echo "installed systemd unit: $unit"
    if [ -d /run/systemd/system ]; then
        systemctl daemon-reload
    fi
    echo "start with: systemctl enable --now $service_name"
else
    echo "systemd not found; skipping service installation"
fi
echo "or run by hand: sudo -u $executor_user $install_basedir/$dist_name/src/bin/run.sh"
