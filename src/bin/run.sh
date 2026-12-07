#!/bin/sh
#
# Starts the replayer from an installed distribution; used by the systemd unit
# and for running by hand. Works from any directory: it changes into the
# install directory (two levels above this script), where the configuration
# expects lib/, src/resources/ and logs/.
#
#   JAVA_HOME   JVM to use (default: `java` on the PATH)
#   JAVA_OPTS   JVM and replayer options (default: -Xms100m -Xmx1024m), e.g.
#               JAVA_OPTS="-Xmx2g -Ddestination=http://host:8080" ./src/bin/run.sh
set -e

cd "$(dirname "$0")/../.."

java=${JAVA_HOME:+$JAVA_HOME/bin/}java

# exec, so that the JVM receives signals directly (systemd stop, Ctrl-C).
# shellcheck disable=SC2086  # JAVA_OPTS is intentionally word-split
exec "$java" ${JAVA_OPTS:--Xms100m -Xmx1024m} \
    -classpath 'lib/java/*:src/resources' \
    logreplay.HAProxyLogReplayer "$@"
