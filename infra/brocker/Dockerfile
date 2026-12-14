ARG REDPANDA_VERSION=v26.3.1
FROM redpandadata/redpanda:${REDPANDA_VERSION}

COPY --chmod=0755 init-topics.sh /usr/local/bin/init-topics.sh
COPY --chmod=0755 init-auth.sh /usr/local/bin/init-auth.sh
