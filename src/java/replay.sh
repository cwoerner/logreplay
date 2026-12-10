#!/usr/bin/env bash
# Runs //src/java:replay_jvm from the directory `bazel run` was invoked in, so
# that relative paths (-Dsource=..., log4j's logs/) resolve there rather than
# inside Bazel's runfiles tree. Arguments are passed through to the launcher.
set -euo pipefail

runfiles=${RUNFILES_DIR:-$0.runfiles}
[[ $runfiles == /* ]] || runfiles=$PWD/$runfiles

cd "${BUILD_WORKING_DIRECTORY:-.}"
exec "$runfiles/_main/src/java/replay_jvm" "$@"
