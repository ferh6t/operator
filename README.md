# operator

A Kubernetes operator that runs **highly available PostgreSQL in pods**.
Apply one `PostgresCluster` object and the operator creates a `PostgresInstance` per member. Each instance owns a PVC and a Pod running **Patroni** and **PostgreSQL**. Patroni uses the Kubernetes API to elect the
primary, so there is no etcd to run. Scale it like any other workload with `kubectl scale`.

```yaml
apiVersion: webapp.ferh6t.github.io/v1
kind: PostgresCluster
metadata:
  name: pg
spec:
  replicas: 3
  postgresVersion: "16"
  storage:
    size: 1Gi
```

```console
$ kubectl get pgc
NAME   MEMBERS   READY   PRIMARY   VERSION   PHASE     AGE
pg     3         3       pg-q3w8p      16        Running   28s

$ kubectl scale pgc pg --replicas=5
```

## Features

- **One object, whole cluster.** Instances, volumes, Services, passwords, Patroni config and RBAC are all created from a `PostgresCluster`.
- **Automatic failover.** When the primary pod dies, Patroni promotes a replica in seconds and the `pg-primary` Service follows it.
- **Scaling with `kubectl scale`.** The scale subresource is supported. Scale-down selects replicas and keeps the elected primary.
- **Stable endpoints.** `pg-primary` for writes, `pg-replicas` for reads.
- **Connection pooling.** Optional PgBouncer in front of the primary, at `pg-pooler:6432`.
- **Planned switchover.** `make switchover CANDIDATE=pg-q3w8p` moves the primary safely.
- **Truthful health.** Every pod's role, state, replication lag and timeline in `status`, updated as Patroni reports changes.
- **Live dashboard** on port 8082.

## Architecture

```mermaid
flowchart TB
  PGC["PostgresCluster pg<br/><i>postgrescluster controller</i>"]
  subgraph ns["Namespace"]
    I0["PostgresInstance pg-x7k2m"]
    I1["PostgresInstance pg-b9f4n"]
    P0["pg-x7k2m<br/>Patroni · PostgreSQL"]
    P1["pg-b9f4n<br/>Patroni · PostgreSQL"]
    SP["Service pg-primary :5432"]
    SR["Service pg-replicas :5432"]
    CM["ConfigMaps pg-leader, pg-config<br/><i>Patroni's leader lock</i>"]
    S["Secret pg-credentials<br/>ConfigMap pg-patroni<br/>ServiceAccount + Role pg"]
  end
  PGC -- owns --> I0 & I1
  PGC -- owns --> S
  PGC -- owns --> SP
  PGC -- owns --> SR
  I0 --> P0 & PVC0
  I1 --> P1 & PVC1
  P0 -- "replication" --> P1
  P0 -. "leader lock, role label" .-> CM
  SP -- "role=primary" --> P0
  SR -- "role=replica" --> P1
```

Patroni keeps the leader lock in a ConfigMap. Whoever holds it is the primary, and Patroni labels
every pod with its role (`webapp.ferh6t.github.io/role: primary` or `replica`). The Services select
pods by that label, so clients follow a failover without the operator doing anything. Patroni also
writes each member's state into the pod's `status` annotation; the operator reads it into
`PostgresCluster` status.

The operator itself:

- creates the `<name>-credentials` Secret (passwords generated once, never changed), Patroni's config
  in `<name>-patroni`, a ServiceAccount, Role and RoleBinding for Patroni, the Services, and the PostgresInstances;
- selects a confirmed replica for scale-down;
- restarts the pods (rolling) when the Patroni config changes, e.g. `allowedSourceRanges`;
- on deletion, stops the pods and deletes the ConfigMaps Patroni created, so a new cluster with the
  same name starts clean. Everything else is owned by the cluster and deleted by Kubernetes.

| Phase | Meaning |
|---|---|
| `Creating` | Pods are starting, Patroni is bootstrapping, or replicas are cloning. |
| `Running` | Every member is ready and every replica streams from the primary. |
| `Scaling` | `spec.replicas` changed; members are joining or leaving. The database keeps serving. |
| `Degraded` | Something is wrong after the cluster has run. `Available` says whether the primary still serves. |

## Quick start

### Prerequisites

- Docker, [k3d](https://k3d.io), `kubectl`, Go 1.26+

### 1. Create a local cluster

```sh
k3d cluster create --config cluster/cluster.yml
```

This maps the dashboard to `localhost:8082`. For an existing cluster, use
`k3d cluster start operator` to resume it. If the dashboard port is missing,
follow the [one-time setup](#dashboard).

### 2. Build the PostgreSQL image

```sh
make db-image                 # operator-postgres:16, loaded into the k3d cluster
make db-image PG_VERSION=17   # for postgresVersion "17"
```

The image (`images/postgres/Dockerfile`) is the official `postgres` image plus Patroni. On another
cluster, push it to a registry and set `--postgres-image` on the operator, or `spec.image` per cluster.

### 3. Build and deploy the operator

```sh
export IMG=operator:dev1
make docker-build IMG=$IMG
k3d image import $IMG -c operator
make deploy IMG=$IMG
kubectl -n operator-system rollout status deploy/operator-controller-manager
```

Use a new tag for every build (`dev2`, `dev3`, …). With `:latest` Kubernetes tries to pull from a registry,
and with a reused tag the pod keeps the old image.

### 4. Create a PostgreSQL cluster

```sh
make apply-postgrescluster-sample
kubectl get pgc pg -w
```

The cluster reaches `Running` in about 30 seconds.

### 5. Connect

From inside the cluster, use the Service `pg-primary` (writes) or `pg-replicas` (reads), port 5432,
user `postgres`. The `pg-credentials` Secret holds `host`, `port`, `username` and `password`, so an app
can load it with `envFrom`.

From your laptop:

```sh
make db-forward          # keep it running
kubectl get secret pg-credentials -o jsonpath='{.data.password}' | base64 -d | pbcopy
psql "host=localhost port=15432 user=postgres dbname=postgres"
```

## Operations

| Task | Command |
|---|---|
| Watch a cluster | `kubectl get pgc pg -w`, or the dashboard |
| Scale to 5 members | `kubectl scale pgc pg --replicas=5` (or `make scale REPLICAS=5`) |
| Move the primary | `make switchover CANDIDATE=pg-q3w8p` (omit `CANDIDATE` to let Patroni pick) |
| Show members | `make switchover CHECK_ONLY=1`, or `kubectl exec pg-x7k2m -- patronictl -c /etc/patroni/patroni.yml list` |
| Connect from your laptop | `make db-forward` (`PORT=` to change the local port) |
| Open psql in a member | `kubectl exec -it pg-x7k2m -- psql -U postgres` |
| Delete a cluster | `kubectl delete pgc pg` (**deletes its data**) |
| Delete everything and start over | `make undeploypg` |

All `make` targets take `CLUSTER=` (default `pg`) and `NAMESPACE=` (default `default`).

### Scaling

Kubernetes generates a unique name for each instance. Run `kubectl get pgi` to find the actual names for the examples below.

- Scaling up creates additional instances. Patroni clones the primary into each fresh volume.
- Scaling down removes one confirmed replica at a time, preferring the one with the greatest reported lag. Deleting an instance deletes its Pod and PVC. Delete only the Pod to restart a member with the same data.
- Configuration and image updates roll through replicas before a planned switchover. A single-member cluster has downtime during replacement.

### Migrating an existing StatefulSet

The instance controller release reports `MigrationRequired` while the old StatefulSet exists. **Do not delete the StatefulSet normally.** Its retention policy can delete the data volumes. Verify a database backup, pause external changes and confirm the desired replica count before proceeding. Run only one operator version at a time.

With the instance release installed and the migration condition present, check the existing identities first. Substitute your context, namespace and cluster name.

```sh
python3 hack/migrate-statefulset.py --context k3d-operator --namespace default pg
```

Append `--apply` to perform the transfer. The script stages one instance per existing member, orphans the StatefulSet dependents, then attaches each bound PVC and Pod to its instance. Legacy names stay unchanged. Subsequent members use generated names. Reconciliation may scale or roll Pods immediately after the transfer. Monitor `kubectl get pgc,pgi,pods,pvc` in the same context and namespace.

If interrupted, repeat the read-only check before resuming with `--apply`. The script refuses changed Pod or PVC identities. Investigate any mismatch before continuing. Never delete a staged instance to retry, since its PVC may already be attached.

### Failover

Deleting or losing the primary pod: Patroni on it shuts PostgreSQL down, releases the leader lock, and a
streaming replica takes over within seconds. If the pod or its node dies without a clean shutdown, a
replica takes over once the lock expires (30 seconds). The instance controller recreates the pod, which rejoins as
a replica (using `pg_rewind` if needed).

Replication is asynchronous: if the primary crashes, writes it had not yet sent to a replica can be lost.

## API reference

### PostgresCluster (`pgc`)

| Spec field | Default | Notes |
|---|---|---|
| `replicas` | `3` | 1–16 pods. Changed by `kubectl scale`. |
| `maxConnections` | unmanaged | 25–10,000 PostgreSQL connections per member, including reserved slots. |
| `postgresVersion` | `"16"` | `14`, `15`, `16` or `17`. Immutable. Picks the image tag. |
| `image` | `<--postgres-image>:<postgresVersion>` | Image with PostgreSQL and Patroni. |
| `storage.size` | `1Gi` | Volume of each member. |
| `storage.storageClassName` | cluster default | Immutable. |
| `resources` | none | Requests and limits of the PostgreSQL container. |
| `allowedSourceRanges` | everywhere | CIDRs allowed to log in with a password. Changing it restarts the pods. |
| `pooler` | none | Runs PgBouncer in front of the primary. See [Connection pooling](#connection-pooling). |

| Status field | Meaning |
|---|---|
| `phase` | `Creating`, `Running`, `Scaling` or `Degraded` |
| `primary` | Pod that accepts writes |
| `readyMembers` | The primary plus the replicas streaming from it |
| `members[]` | Per pod: role, state, ready, pod IP, node, lag in bytes, timeline |
| `credentialsSecret`, `primaryService`, `replicasService`, `poolerService` | Names of the generated objects |
| `conditions` | `Available`, `Progressing`, `Degraded`, `Initialized`, and `PoolerReady` with a pooler |

Objects the operator creates for a cluster `pg`:

| Object | Purpose |
|---|---|
| `PostgresInstance` objects, same-name Pods and `data-<instance>` PVCs | The members |
| `Service` `pg-primary` | Port 5432 of the primary |
| `Service` `pg-replicas` | Port 5432 of the replicas |
| `Service` `pg-pods` | Headless; stable DNS names for the pods |
| `Secret` `pg-credentials` | `username`, `password`, `replication-password`, `patroni-password`, `host`, `port` |
| `Deployment`, `Service`, `Secret` `pg-pooler` | PgBouncer and its config; only with `spec.pooler` |
| `ConfigMap` `pg-patroni` | Patroni's config file |
| `ServiceAccount`, `Role`, `RoleBinding` `pg` | Lets Patroni manage its ConfigMaps and label pods |
| `ConfigMap`s `pg-leader`, `pg-config`, … | Created by Patroni; deleted by the operator's finalizer |

### Connection limits

For the local k3d cluster, run `make k3d-deploy` if the deployed operator predates
this feature. Pass `MAX_CONNECTIONS` (25–10,000) to update only the connection
limit on an existing cluster. Omit it to use the value in
`config/samples/pg-max-connections.yml` (200). The target defaults to
`CLUSTER=pg NAMESPACE=default`.

```sh
make apply-max-connections MAX_CONNECTIONS=300 DRY_RUN=1
make apply-max-connections MAX_CONNECTIONS=300
make check-max-connections
```

Set `spec.maxConnections` before creating a cluster to apply the limit at bootstrap.
On an existing cluster, first check the current limit and size the change for the
memory available per pod. For example, to request 200 connections per member, run

```sh
kubectl exec pg-x7k2m -- psql -U postgres -Atc 'SHOW max_connections'
kubectl patch pgc pg --type=merge -p '{"spec":{"maxConnections":200}}'
kubectl exec pg-x7k2m -- patronictl -c /etc/patroni/patroni.yml show-config pg
kubectl exec pg-x7k2m -- patronictl -c /etc/patroni/patroni.yml list
```

The operator updates Patroni and automatically restarts PostgreSQL one member
at a time. Schedule changes during maintenance. Each restart disconnects clients
on that member, and restarting the primary briefly interrupts writes.
For increases, replicas restart first. For decreases, the primary restarts first.
The controller waits for a stable candidate and checks readiness and streaming
between restarts. A restart also applies other pending settings on that member.
The dashboard shows the target. Run `make check-max-connections` to verify
the effective value on every member.

Removing the field stops reconciliation and leaves the last Patroni value in place.

### Connection pooling

PgBouncer lets many clients share a few PostgreSQL connections. It runs in its own pods,
so turning it on or off does not restart PostgreSQL. It needs an image that contains
PgBouncer: run `make db-image` again if yours was built before this feature.

```sh
kubectl patch pgc pg --type=merge -p '{"spec":{"pooler":{}}}'
kubectl wait pgc/pg --for=condition=PoolerReady
```

Then connect to `pg-pooler`, port `6432`, with the same user and password as before. Any
PostgreSQL role with a password works. Give applications their own role, not `postgres`.

| Field of `spec.pooler` | Default | Notes |
|---|---|---|
| `replicas` | `2` | PgBouncer pods, 1–16. |
| `poolMode` | `transaction` | `session` keeps a PostgreSQL connection until the client disconnects. |
| `defaultPoolSize` | `20` | PostgreSQL connections per pod, for each user and database. |
| `maxClientConnections` | `1000` | Clients per pod. |
| `resources` | none | Requests and limits of the PgBouncer container. |

- **Size it.** `replicas` × `defaultPoolSize`, added up over all users and databases, must
  stay below PostgreSQL's `max_connections` (100 unless you set `maxConnections`).
- **Transaction mode** does not support session features: `SET`, `LISTEN`, temporary tables,
  session advisory locks. Prepared statements of the wire protocol do work. For migrations and
  `pg_dump`, connect to `pg-primary` directly.
- **Failover.** Idle clients normally stay connected and their next query goes to the new primary.
  A query that is running, or that arrives while the primary refuses connections, still
  fails and disconnects that client, so applications must retry.
- **`allowedSourceRanges`** applies to PgBouncer's clients too. The ranges must also include
  the PgBouncer pods, so add the cluster's pod CIDR. `PoolerReady` says so when they do not.
- **Reads** on replicas are not pooled; use `pg-replicas`.

Changing a setting replaces the PgBouncer pods one at a time. Connected clients get 60 seconds
to leave before they are disconnected. To see the pools:

```sh
kubectl exec deploy/pg-pooler -- psql -h /tmp -p 6432 -U postgres pgbouncer -c 'SHOW POOLS'
```

Remove `spec.pooler` to delete PgBouncer.

## Dashboard

The controller serves the dashboard at http://localhost:8082 with the k3d config
above (`--ui-bind-address`, `0` to disable). Changes to the config only apply to new clusters.
For an existing running cluster, check `docker port k3d-operator-serverlb`.
If it has no mapping for `8082/tcp`, stop any manual port forward and run this once.
It briefly restarts the load balancer and keeps the mapping across cluster restarts.

```sh
k3d cluster edit operator --port-add '127.0.0.1:8082:8082@loadbalancer'
```
It shows every cluster's phase, primary and members (role, PostgreSQL state, readiness, lag, timeline),
all conditions, and recent reconciles. It never shows passwords.

## Security

- **Passwords** are generated once per cluster and never rotated by the operator.
- **Patroni's REST API** (port 8008) needs the `patroni-password` for anything that changes the cluster.
- **Network:** PostgreSQL is only reachable inside the Kubernetes cluster unless you expose it.
  `pg_hba` accepts password logins (`scram-sha-256`) from `allowedSourceRanges`.
- **Pods** run as the non-root `postgres` user (uid 999).
- **Not encrypted yet:** replication traffic and client connections.

## Limitations

- No TLS between members or for clients.
- `postgresVersion` cannot be upgraded in place.
- Asynchronous replication only.
- No backups or point-in-time recovery yet.
- The operator calls Patroni's REST API on pod IPs to move the primary during rolling updates, so it must
  run inside the cluster for that (`make run` on your laptop cannot reach pod IPs).

## Development

```sh
make test          # unit tests and envtest controller tests
make manifests     # regenerate CRDs and RBAC after changing markers
make generate      # regenerate DeepCopy code after changing types
make run           # run the controller against your current kubeconfig (stop the in-cluster one first)
```

Controller tests run against a real API server (envtest) and exercise both controllers. Tests simulate Patroni labels, status annotations and kubelet readiness.

```
api/v1/                     PostgresCluster and PostgresInstance types
cmd/main.go                 manager entry point
internal/controller/        cluster and instance controllers
internal/patroni/           Patroni config, pod status parsing, REST client
internal/ui/                dashboard
images/postgres/            PostgreSQL + Patroni + PgBouncer image
hack/switchover.sh          make switchover
cluster/cluster.yml         k3d cluster with the dashboard port
config/                     Kustomize manifests (CRDs and RBAC are generated)
```

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| Pods in `ErrImageNeverPull` or `ImagePullBackOff` | The PostgreSQL image is not in the cluster. Run `make db-image PG_VERSION=<version>`. |
| `kubectl`: connection refused to `0.0.0.0:<port>` | The k3d load balancer stopped. `docker start k3d-operator-serverlb`. |
| Dashboard not on `localhost:8082` | Check the load balancer port mapping under [Dashboard](#dashboard). |
| `k3d image import`: image is not a file | The image was never built. Run `make docker-build IMG=$IMG` first. |
| Cluster stays `Scaling` after a scale-down | Check primary readiness, replica roles and terminating Pods. |
| pgAdmin: password authentication failed on port 5432 | Port 5432 on your Mac may be another PostgreSQL. Use `make db-forward` and port `15432`. |

## License

Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
