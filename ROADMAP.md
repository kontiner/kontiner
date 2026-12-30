# Roadmap

What comes next, in order of priority. It is a direction, not a promise, and has no dates. The details are in [PLAN.md](PLAN.md).

## Now: reliability

- [Updates without failed requests](PLAN.md#updates-without-failed-requests) behind an Ingress, also with one replica
- Restore drills: a volume and a master, from [backups](docs/backup.md)
- Failure tests on a real cluster: load balancing, a lost worker, disk pressure, a lost control plane ([test plan](docs/testing.md))
- A long run of real workloads without data loss

## Next

- [Limits per Box](PLAN.md#resource-limits-per-box) on CPU, memory, and storage, with a size for each volume
- [When a node is lost](PLAN.md#when-a-node-is-lost): replace workloads without volumes, then a standby copy for volumes with automatic failover. A volume never gets a second writer
- [Gaps with Docker Swarm](PLAN.md#gaps-with-docker-swarm): more than one Traefik, replacing applications that hang, then more than one master
- Finish CPU autoscaling for stateless workloads

## Later

- [Multi-tenancy](PLAN.md#multi-tenancy): tenants that own several Boxes, with their own access scope, quotas, and network rules
- Resize recommendations for workloads
- Volumes that are copied synchronously, as a separate component based on DRBD

## Not planned

- Compatibility with the Kubernetes API

To suggest a change, open an issue.
