#!/usr/bin/env bash
# Moves the primary of a PostgresCluster to another member with patronictl.
# Patroni only promotes a replica that is caught up, and turns the old
# primary into a replica of the new one.
#
# Usage: hack/switchover.sh [cluster] [candidate]
#   cluster    PostgresCluster name (default: pg)
#   candidate  member to promote, e.g. pg-q3w8p (default: Patroni picks the
#              healthiest replica)
# Env: NAMESPACE (default: default), KUBECTL (default: kubectl),
#      CHECK_ONLY=1 to only show the cluster.
set -euo pipefail

CLUSTER=${1:-pg}
CANDIDATE=${2:-}
NAMESPACE=${NAMESPACE:-default}
KUBECTL=${KUBECTL:-kubectl}

fail() { echo "switchover: $*" >&2; exit 1; }

primary=$("$KUBECTL" -n "$NAMESPACE" get postgrescluster "$CLUSTER" -o jsonpath='{.status.primary}') ||
	fail "PostgresCluster $NAMESPACE/$CLUSTER not found"
[ -n "$primary" ] || fail "$CLUSTER has no primary right now; a switchover needs one"
if [ -n "$CANDIDATE" ]; then
	[ "$CANDIDATE" != "$primary" ] || fail "$CANDIDATE is already the primary"
fi

patronictl() {
	"$KUBECTL" -n "$NAMESPACE" exec "$primary" -c postgres -- patronictl -c /etc/patroni/patroni.yml "$@"
}

patronictl list
if [ "${CHECK_ONLY:-}" = 1 ]; then
	echo "CHECK_ONLY=1: not switching"
	exit 0
fi

args=(switchover --leader "$primary" --force)
[ -z "$CANDIDATE" ] || args+=(--candidate "$CANDIDATE")
echo "Switching over from $primary to ${CANDIDATE:-the healthiest replica}"
patronictl "${args[@]}"
patronictl list
