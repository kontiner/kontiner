# Roadmap

What is built, what comes next, and what we do not plan. Last updated on 31 December 2026, at v0.1.79. The [plan](PLAN.md) has the design and the test results.

## Now: reliability

The next step is **a long run of real workloads without data loss,** with daily [backups](docs/backup.md) to a bucket outside the cluster. A restore on that cluster has to work first.

Done so far, on test machines:

- **Updates without failed requests.** An old instance stays until Traefik confirms the new route ([how](docs/deploy-box.md#how-a-rollout-works)).
- **Restore drills** of a volume and of a whole master ([guide](docs/backup.md)).
- **Failure tests:** load balancing, a lost worker, disk pressure, and a lost master ([test plan](docs/testing.md)).

## Built in December 2026

- **When a node is lost:** replicas without volumes [are replaced](docs/deploy-box.md#when-a-node-is-gone). A volume can have [a copy on another node](docs/deploy-box.md#keep-a-copy-on-another-node), and [fail over without an operator](docs/deploy-box.md#fail-over-without-an-operator).
- **No single entrance or master:** [Traefik on several nodes](docs/networking.md#an-entrance-that-survives-a-lost-node), and [three or five masters](docs/setup-master.md#several-masters).
- **Limits** on CPU, memory, and storage for [a Box](docs/deploy-box.md#limit-a-whole-box), and on the size of [a volume](docs/deploy-box.md#limit-the-size-of-a-volume).
- **Placement:** [node labels](docs/deploy-box.md#choose-the-nodes), and [one instance on every node](docs/deploy-box.md#one-instance-on-every-node).
- **Scaling:** an [Autoscaler](docs/observability.md#autoscaling-on-cpu) for replicas, and [recommendations](docs/observability.md#recommendations-for-cpu-and-memory) for CPU and memory.
- **Networking:** [Services over UDP](docs/networking.md#udp), and a hostname with its path [belongs to one Box](docs/networking.md#ingress-public-and-tls).
- **Applications that hang** [are replaced](docs/deploy-box.md#when-an-application-hangs).

## Next

- **The `scaling` key of a Workload is refused** from the first release in February 2027. [Use an Autoscaler instead](docs/observability.md#the-scaling-key-goes-away).
- **Traefik, Prometheus, the portal, and the SDK** follow the master to another address. Today only workers and `kt` do.

## Later

- [Multi-tenancy](PLAN.md#multi-tenancy): tenants that own several Boxes, with their own access, quotas, and network rules. Until then, one cluster is for one team, or for teams that trust each other.

## Under consideration

- Automatic public TLS certificates, such as from Let's Encrypt
- [Deploying from Git](PLAN.md#deploying-from-git), as a separate project on the [Go SDK](docs/sdk.md)
- Scaling on requests, scaling to zero, and scaling times in the manifest
- Volumes that are copied synchronously, as a separate component based on DRBD
- Power off through a cloud API or IPMI, as stronger proof that a lost node stopped

## Not planned

- Compatibility with the Kubernetes API

To suggest a change, open an issue.
