# Roadmap

See [TASK.md](TASK.md) for the active checklist and [PLAN.md](PLAN.md) for design decisions and dependencies.

## Now: reliability

**Done.** [Updates without failed requests](docs/deploy-box.md#how-a-rollout-works)
came first. We reproduced HTTP 502 errors during single-replica updates.
The old instance now stays available until Traefik confirms the route change
([checklist](TASK.md#implement-the-handoff)). No request failed in 24 rollouts
of the [Ingress regression test](TASK.md#verify-the-fix), nor in 10 across two
nodes. Requests that take longer than 10 seconds need a longer `stopTimeout`.

Other reliability milestones
- Restore drills: a volume and a master, from [backups](docs/backup.md). Both work on VMs ([results](PLAN.md#reliability)); not tried on a cluster in use
- Failure tests on a real cluster: load balancing, a lost worker, disk pressure, a lost control plane ([test plan](docs/testing.md)). Passed on two VMs, after fixing three bugs they found ([results](PLAN.md#reliability))
- A long run of real workloads without data loss

## Next

- [Limits per Box](PLAN.md#resource-limits-per-box) on CPU, memory, and storage, with a size for each volume. Measure the impact of Btrfs quotas on snapshots before choosing defaults.
- [When a node is lost](PLAN.md#when-a-node-is-lost): workloads without volumes are replaced; next, a standby copy for volumes with automatic failover. A volume never gets a second writer
- [Gaps with Docker Swarm](PLAN.md#gaps-with-docker-swarm): applications that hang are replaced, and Traefik runs on several nodes; next, more than one master. Node selection, one instance per node and UDP follow.
- Finish CPU autoscaling for stateless workloads

## Later

- [Multi-tenancy](PLAN.md#multi-tenancy): tenants that own several Boxes, with their own access scope, quotas, and network rules
- Resize recommendations for workloads
- Volumes that are copied synchronously, as a separate component based on DRBD

## Under consideration

[Deploying from Git](PLAN.md#deploying-from-git) could live in a separate
project using the Go SDK. A self-hosted version for one team could precede
multi-tenancy. Public deployments would need automatic TLS certificates.

## Not planned

- Compatibility with the Kubernetes API

To suggest a change, open an issue.
