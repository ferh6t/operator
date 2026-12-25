# PostgreSQL with Patroni, for the pods of a PostgresCluster, and PgBouncer for
# its optional pooler.
# Build: make db-image PG_VERSION=16
ARG PG_VERSION=16
FROM postgres:${PG_VERSION}-bookworm

ARG PATRONI_VERSION=4.0.6

# Patroni in its own virtualenv. The kubernetes extra lets it keep the leader
# lock in ConfigMaps; psycopg3 is how it talks to PostgreSQL.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv pgbouncer \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/patroni \
 && /opt/patroni/bin/pip install --no-cache-dir "patroni[kubernetes,psycopg3]==${PATRONI_VERSION}"

ENV PATH=/opt/patroni/bin:$PATH

# The base image stops containers with SIGINT, which Patroni ignores: it
# would be killed after the grace period without handing over the primary.
# Patroni shuts down cleanly on SIGTERM.
STOPSIGNAL SIGTERM

# The postgres user of the official image (uid 999).
USER postgres
ENTRYPOINT ["patroni"]
CMD ["/etc/patroni/patroni.yml"]
