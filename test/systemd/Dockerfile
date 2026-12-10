# Test image for //test/systemd:systemd_test: Ubuntu 24.04 with systemd as
# PID 1 and a Java 21 runtime, i.e. a minimal supported host for the
# haproxy-log-replay service.
FROM ubuntu:24.04

# Networks with a TLS-intercepting proxy: the test script passes the proxy's CA
# in ca/ and sets APT_HTTPS=1 so apt fetches over HTTPS through it.
ARG APT_HTTPS=0
COPY ca/ /usr/local/share/ca-certificates/extra/
RUN set -eux; \
    if [ "$APT_HTTPS" = 1 ]; then \
      sed -i 's|http://|https://|g' /etc/apt/sources.list.d/ubuntu.sources; \
      cat /usr/local/share/ca-certificates/extra/*.crt > /etc/apt/extra-ca.pem; \
      echo 'Acquire::https::CAInfo "/etc/apt/extra-ca.pem";' > /etc/apt/apt.conf.d/99extra-ca; \
    fi; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      systemd systemd-sysv dbus openjdk-21-jre-headless python3; \
    rm -rf /var/lib/apt/lists/*

STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
