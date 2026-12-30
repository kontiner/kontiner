# Plan

What is missing and in which order we want to build it. Checked against the code on 30 December 2026. The [roadmap](ROADMAP.md) gives the short version, and [DESIGN.md](DESIGN.md) (in Indonesian) the architecture.

An item leaves this file when it is merged with tests and documentation. This file replaces `tasks.md`, which no longer matched the code. Its tickets, such as KON-2.9, are still named in code comments and older documents: read them in [the last version of that file](https://github.com/savana-id/kontiner/blob/v0.1.64/tasks.md).

## Resource limits per Box

**Status: designed, not built.** Useful without tenants too, so it comes before them.

Today CPU and memory limits belong to a workload, and nothing limits a whole Box. A volume has no size: it grows until the disk of its node is full, and then every Box on that node can fail to write. An administrator can limit a volume by hand with Btrfs quotas, but the limit is lost when the volume moves.

### Design

- **A Box can have a limit** on CPU, memory, and storage. With it, a Box is a border for resources as well as for the network.
- **Kept outside the manifest.** The master stores the limit of a Box apart from its revisions, so an apply or a rollback never changes it. Only an operator can change it, and with tenants also a tenant admin, within the quota of the tenant, and the Platform role. A deployer cannot. The sizes of volumes stay in the manifest, and the limit of the Box caps their sum.
- **Checked at apply.** The instances of a Box can run on several nodes, and the kernel can limit only what is on one. So the master adds up the CPU and memory limits at the largest number of replicas, and the sizes of the volumes, and refuses an apply that goes over. The message says what is needed and what is left.
- **A volume has a size** in the manifest. The master counts it toward the Box, and the worker enforces it with a Btrfs quota, also after the volume moves to another node.
- **A full volume refuses writes.** The application gets "Disk quota exceeded", and reads go on. Some applications, such as databases, can stop on this.
- **What counts** is all data that the volume refers to, also what it shares with a snapshot. Btrfs calls this referenced data.
- **A warning at 85%** of a volume's size, before writes fail. The portal warns only about the disk of a node today.
- **The limit of a tenant** covers all its Boxes together.

### Existing Boxes keep working

- Every limit is optional. A Box without one runs as it does today, and a volume without a size has no limit.
- Boxes that move to the tenant `default` get no quota.
- Only in a Box or tenant with a limit, a workload that sets none gets a default. It is not refused, so old manifests need no change.
- A volume without a size, in a Box that gets a limit, is measured first. Its size becomes what it holds plus some room, for example 20%, or the default if that is larger. The master stores this size until the manifest names one.
- If the volumes then exceed the limit, setting the limit is refused, and the message names the volumes. Nothing that runs is changed, so setting a limit never makes a running application fail to write.

### To decide

- How much Btrfs quotas slow snapshots down. Measure this first: Kontiner leaves them off for that reason. Also decide whether to turn them on by default.
- A limit on the files that an instance writes outside its volumes, for example 1 GiB.
- Whether a volume can be made smaller. Allowing only growth is simpler and safer.

## Multi-tenancy

**Status: not ready.** Kontiner has no tenants yet. One cluster is for one team, or for teams that trust each other.

The goal is a cluster on which someone can sell hosting to customers who do not know each other.

### What there is to build on

| Part | Today |
|---|---|
| Network | Instances reach only their own Box, and Services that another Box shares |
| Access | A deployer certificate can be limited to a list of Boxes, and the API checks it |
| Containers | A user namespace by default, no capabilities, `no_new_privs`, and a seccomp denylist |
| Secrets | Encrypted by the master, and stored per Box |

### What is missing

1. **Tenant.** An owner of Boxes, with its own identities and roles. Box names are unique in the whole cluster today, so two customers cannot both have a Box `web`. The tenant must be part of the names of Boxes, volumes, operations, logs, and Secrets, with a migration for existing clusters.
2. **Quotas.** Limits per tenant on CPU, memory, disk, Boxes, instances, and operations, on top of the [limits per Box](#resource-limits-per-box), also while several rollouts run at once. The short overlap of old and new instances during a rollout does not count, but is limited. Lowering a quota stops nothing that runs.
3. **Dedicated nodes.** Keep a customer's instances on that customer's nodes. The scheduler can match node labels, but a manifest cannot ask for it and nothing enforces it per Box.
4. **Outbound network policy.** Choose per tenant what instances may reach outside their Box: the internet, the hosts, and the private network.
5. **Hostnames and public ports.** Decide which tenant may use a hostname or a NodePort. Hostname conflicts are checked only within one Box today, so two Boxes can claim the same hostname.
6. **Stronger isolation on shared nodes.** Containers use runc and share the kernel of the node, and all map to the same range of host user IDs. Give each tenant its own range, and evaluate gVisor or Kata Containers.

### Order

1. Tenant and quotas.
2. Dedicated nodes and the outbound policy. From here, customers who do not trust each other can use one cluster, each on their own nodes. The control plane and Traefik stay shared, so this needs a security review first.
3. Stronger isolation, only if customers must share nodes.

Until then the rule in [SECURITY.md](SECURITY.md#security-considerations) holds: do not run code of tenants who do not trust each other on the same node.

## Deploying from Git

An idea, not decided: a separate project on top of Kontiner that builds and deploys an application from a GitHub repository, as Dokploy does on Docker Swarm. It would use the [Go SDK](docs/sdk.md) and live in its own repository.

- The first version is self-hosted, with one team per installation, so it does not have to wait for tenants.
- A build runs code from the repository. Builds for customers who do not trust each other need the isolation above.
- Kontiner has no automatic public certificates (ACME, such as Let's Encrypt) yet, which such a project needs.

## Reliability

- Restore drills, failure tests on a real cluster, and a long run of real workloads: see the [roadmap](ROADMAP.md#now-reliability) and the [test plan](docs/testing.md).
- Replace the replicas of a lost node without `kt node fence`, for workloads without volumes.
