# This operator vs. PlanetScale's Postgres operator

Compared on 2026-12-25, against commit `205c659` of this repository plus the PgBouncer pooler (`spec.pooler`).

**PlanetScale's Postgres operator is closed source.** There is no public repository, CRD reference or
install guide for it. The PlanetScale column below comes from the docs of the managed product the
operator runs, so it describes behaviour, not implementation. "Not documented" means exactly that.
([`planetscale/vitess-operator`](https://github.com/planetscale/vitess-operator) is public, but it is for Vitess/MySQL.)

## Summary

Both run one primary with streaming replicas in Kubernetes pods, fail over automatically, and move the
primary to a replica for some planned work. The differences that matter most:

1. **Durability.** PlanetScale waits for a replica to confirm each commit. This operator replicates
   asynchronously, so a primary crash can lose committed writes.
2. **Recovery.** PlanetScale has backups and point-in-time recovery. This operator has neither, and
   deleting a `PostgresCluster` deletes its data.
3. **Planned changes.** PlanetScale updates replicas, switches over, then updates the old primary. This
   operator only controls the order for `maxConnections` and scale-down. Other changes use a plain
   StatefulSet rollout that ignores which pod is the primary.
4. **Connections.** PlanetScale requires TLS. This operator has none. Both offer PgBouncer.

## Architecture

| | This operator | PlanetScale |
|---|---|---|
| Interface | `PostgresCluster` custom resource, `kubectl` | Dashboard, `pscale` CLI, API, Terraform |
| Where it runs | Any Kubernetes cluster you operate | PlanetScale's infrastructure ([architecture][arch]) |
| Who handles failover | Patroni in each pod. It works even while the operator is down. | The operator detects the failure and promotes a replica ([operations][ops]). Use of Patroni is not documented. |
| Leader lock | Patroni, in Kubernetes ConfigMaps | Not documented |
| Pod management | One StatefulSet | Not documented |
| Default size | 3 members (1–16) | 1 primary + 2 replicas; [single node][single] also available |
| Placement | *Prefers* different nodes; no zone rule | Each instance in a different availability zone |
| Postgres versions | 14, 15, 16, 17 (default 16) | 17, 18 (default 18), 19 in preview ([versions][versions]) |

## Replication and failover

| | This operator | PlanetScale |
|---|---|---|
| Replication | Asynchronous | Semi-synchronous: at least one replica confirms before the commit returns ([replicas][replicas]) |
| Data loss if the primary crashes | Possible: writes not yet sent to a replica | The confirming replica has every acknowledged commit |
| Time to fail over after a crash | Starts when the 30 s leader lock expires | Typically 10 s or less in total ([operations][ops]) |
| Which replica is promoted | Chosen by Patroni; must be within 1 MiB of lag | The most caught-up one |
| Clean shutdown of the primary | Patroni releases the lock; takeover in seconds | Same idea; forced failover after 30 s if queries block the shutdown |
| Failed member | StatefulSet recreates the pod on the same volume; `pg_rewind` if needed | Replaced by a new node, restored from backup plus replication |
| Manual switchover | `make switchover CANDIDATE=…` | Dashboard, CLI or API, optional candidate ([switchovers][switch]) |
| Logical replication slots | Not supported (`wal_level` is `replica`) | Supported. Planned switchovers wait for slots to sync, or are blocked for a grace period ([blog][slots]) |

## Configuration and planned changes

| Change | This operator | PlanetScale |
|---|---|---|
| Postgres parameters | Only `maxConnections` | Many Postgres and PgBouncer parameters, with defaults tuned to the size ([parameters][params]) |
| Restart order | `maxConnections` up: replicas, then primary. Down: primary first. The primary **restarts in place**. | Replicas, **switchover**, then old primary. Primary first where Postgres requires it. |
| Image, CPU, memory | StatefulSet rollout, highest pod number first. Not primary-aware, so one change can cause more than one failover. | Image: replicas first, then switchover. Resize: new nodes are added and caught up, then promoted. |
| Allowed CIDRs | `allowedSourceRanges`, cluster-wide. A change restarts every pod. | IP rules per role and per database ([IP restrictions][ip]) |
| Disk size | Used only at creation. Later edits to `storage.size` are accepted but **have no effect**. | Automatic growth from 75% full (90% from 4 TB); manual shrink ([disk][disk]) |
| Add or remove replicas | `kubectl scale`. Moves the primary first if its pod would be removed. | From the Clusters page |
| Major version upgrade | Not possible; the field is immutable | 17 → 18, through a dedicated read replica ([upgrades][major]) |
| Scheduling | Applied immediately | Weekly 2-hour window, 7 days' notice, or a manual switchover step ([maintenance][maint]) |

## Backups

| | This operator | PlanetScale |
|---|---|---|
| Backups | None | Every 12 hours, kept 2 days; custom schedules and on-demand ([backups][backups]) |
| Point-in-time recovery | None | Any time in the retention window, up to 5 minutes ago ([PITR][pitr]) |
| Restore | None | To a new branch |
| New replicas | Copied from the running primary | Restored from backup, then caught up, which takes load off the primary |
| Scale-down or deletion | Volumes are deleted | Deleting a branch or database removes access to its backups; deletion protection is available |

## Connections and security

| | This operator | PlanetScale |
|---|---|---|
| Pooling | Optional PgBouncer in its own pods (`spec.pooler`, port 6432), primary only | PgBouncer on the primary's node (port 6432), plus optional dedicated ones ([PgBouncer][pgb]) |
| Clients during a planned switchover | Direct: disconnected. Through PgBouncer: most stay connected, but there is no `PAUSE`, so some can be dropped. | Stay connected through a dedicated PgBouncer, which pauses them ([resilience][resil]) |
| Read routing | `<name>-replicas` Service | <code>&#124;replica</code> username suffix, or a replica PgBouncer |
| Other regions | None | Dedicated read replicas ([docs][drr]) |
| Client TLS | None | Required |
| User given to applications | The `postgres` **superuser** | Custom roles; no superuser access ([roles][roles]) |
| Password rotation | None | Supported per role |
| Encryption at rest | Whatever your StorageClass provides | Yes; customer-managed keys in beta on AWS ([keys][cmek]) |

## Monitoring

| | This operator | PlanetScale |
|---|---|---|
| Cluster state | `status`, conditions and a dashboard: role, state, lag, timeline | Dashboard |
| Prometheus | Controller metrics only, nothing from Postgres | Postgres metrics for each branch ([metrics][metrics]) |
| Query analysis and central logs | None | Query Insights; logs kept 7 days ([architecture][arch]) |

## Where this operator has the advantage

- It is open, and runs on any Kubernetes cluster, including k3d on a laptop.
- It is declarative: it works with `kubectl`, GitOps and `kubectl scale`.
- Failover does not depend on the operator being up.
- You keep full superuser access and can use your own image.

## Suggested order for closing the gaps

This part is a recommendation, not something from PlanetScale's docs.

1. **Reject or apply `storage.size` changes.** Today an edit is silently ignored. Making the field
   immutable is a small fix; expanding the PVCs is the full one.
2. **Synchronous replication.** Expose Patroni's `synchronous_mode`. The config in `bootstrap.dcs` is
   only read when a cluster is first created, so existing clusters need a `PATCH /config`, as
   `maxConnections` already does.
3. **Backups and point-in-time recovery**, with WAL-G or pgBackRest to object storage.
4. **Primary-aware rollouts.** Use the `OnDelete` update strategy: update replicas, switch over, then
   update the old primary. Reuse the switchover code from scale-down.
5. **Reload instead of restart for `allowedSourceRanges`.** Postgres can reload `pg_hba` rules.
6. **TLS**, then a non-superuser application role.
7. **PgBouncer `PAUSE`** around planned switchovers, zone spreading, a PodDisruptionBudget and a Postgres metrics exporter.

## Sources

PlanetScale: the pages linked above. This operator: `README.md`, `api/v1/postgrescluster_types.go`,
`internal/controller/` and `internal/patroni/patroni.go`. Only the pooler was tested on a
running cluster; everything else comes from reading docs and code.

[arch]: https://planetscale.com/docs/postgres/postgres-architecture
[ops]: https://planetscale.com/docs/postgres/operations-philosophy
[single]: https://planetscale.com/docs/postgres/cluster-configuration/single-node
[versions]: https://planetscale.com/docs/postgres/cluster-configuration/versions
[replicas]: https://planetscale.com/docs/postgres/scaling/replicas
[drr]: https://planetscale.com/docs/postgres/scaling/dedicated-read-replicas
[switch]: https://planetscale.com/docs/postgres/troubleshooting/switchovers
[slots]: https://planetscale.com/blog/how-to-make-a-replication-slot-survive-a-cutover
[params]: https://planetscale.com/docs/postgres/cluster-configuration/parameters
[ip]: https://planetscale.com/docs/postgres/connecting/ip-restrictions
[disk]: https://planetscale.com/docs/postgres/cluster-configuration/disk-autoscaling
[major]: https://planetscale.com/docs/postgres/cluster-configuration/major-version-upgrades
[maint]: https://planetscale.com/docs/postgres/cluster-configuration/maintenance-windows
[backups]: https://planetscale.com/docs/postgres/backups
[pitr]: https://planetscale.com/docs/postgres/backups/point-in-time-recovery
[pgb]: https://planetscale.com/docs/postgres/connecting/pgbouncer
[resil]: https://planetscale.com/docs/postgres/connection-resilience
[roles]: https://planetscale.com/docs/postgres/connecting/roles
[cmek]: https://planetscale.com/docs/postgres/cluster-configuration/customer-managed-encryption-keys
[metrics]: https://planetscale.com/docs/postgres/monitoring/prometheus-metrics-postgres
