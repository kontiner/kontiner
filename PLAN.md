# Plan

What is missing and in which order we want to build it. Checked against the code on 30 December 2026. The [roadmap](ROADMAP.md) gives the short version, and [DESIGN.md](DESIGN.md) (in Indonesian) the architecture.

An item leaves this file when it is merged with tests and documentation. This file replaces `tasks.md`, which no longer matched the code. Its tickets, such as KON-2.9, are still named in code comments and older documents: read them in [the last version of that file](https://github.com/savana-id/kontiner/blob/v0.1.64/tasks.md).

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
2. **Quotas.** Limits per tenant on CPU, memory, disk, instances, and operations, checked when a Box is applied, also while several rollouts run at once. A CPU limit is optional today, and Kontiner sets no limit on the disk that a volume or an instance uses.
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
