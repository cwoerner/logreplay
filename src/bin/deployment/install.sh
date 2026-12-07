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

set -euo pipefail

dist_tarball=${1:?usage: $0 <dist.tar.gz> <mkuser.sh>}
mkuser=${2:?usage: $0 <dist.tar.gz> <mkuser.sh>}

dist_name=haproxy-log-replay-tool
install_basedir=${INSTALL_BASEDIR:-/opt/logreplay}
executor_user=${EXECUTOR_USER:-logreplay}
executor_group=${EXECUTOR_GROUP:-scribed}
executor_home=${EXECUTOR_HOME:-/var/lib/$executor_user}
logs_dir=${LOGS_DIR:-/var/log/$dist_name}

if [ "$(id -u)" -ne 0 ]; then
    echo "$0: must be run as root (try: bazel run --run_under=sudo //:deploy_development)" >&2
    exit 1
fi

# The tarball holds a single top-level directory: <dist_name>-<version>.
dist_vname=$(tar -tzf "$dist_tarball" | head -n 1 | cut -d/ -f1)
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

# lib/java/arch -> the directory of JNI libraries for this processor.
# Many Linux distributions report "unknown" for `uname -p`; fall back to `uname -m`.
arch=$(uname -p)
if [ "$arch" = unknown ]; then arch=$(uname -m); fi
ln -sfn "$arch" "$install_dir/lib/java/arch"

ln -sfn "$logs_dir" "$install_dir/logs"
ln -sfn "$install_dir" "$install_basedir/$dist_name"

echo "installed: $install_basedir/$dist_name -> $install_dir"
echo "run with:  (cd $install_basedir/$dist_name && sh ./src/bin/run.sh)"
