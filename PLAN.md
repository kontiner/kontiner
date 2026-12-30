# Plan

What is missing and in which order we want to build it. Checked against the code on 30 December 2026. The [roadmap](ROADMAP.md) gives the short version, and [DESIGN.md](DESIGN.md) (in Indonesian) the architecture.

`[x]` is built and tested, `[ ]` is not. Points without a box are design decisions. An item leaves this file when it is merged with tests and documentation. This file replaces `tasks.md`, which no longer matched the code. Its tickets, such as KON-2.9, are still named in code comments and older documents: read them in [the last version of that file](https://github.com/savana-id/kontiner/blob/v0.1.64/tasks.md).

## Updates without failed requests

**Status: built and tested, not merged.**

- [x] **Reproduce it** with one replica behind an Ingress, under load, and keep that as a test.
- [x] **Wait for Traefik** before an instance stops, for at most 15 seconds, at every planned stop ([how](docs/deploy-box.md)).
- [x] **Keep a stopping instance reachable** until its process has ended. The firewall cut its connections off before.
- [x] **Try it across two nodes** with real containers and requests that take long ([results](TASK.md#verify-the-fix)).
- [x] **Time to stop per workload** with `stopTimeout`, 10 seconds by default ([how](docs/deploy-box.md#how-a-rollout-works)).
- [x] **Warn at apply** about a workload behind an Ingress without a readiness check: it counts as ready once its process runs.

A workload with volumes still stops the old instance first, because a volume has one writer.

## Resource limits per Box

**Status: designed, not built.** Useful without tenants too, so it comes before them.

Today CPU and memory limits belong to a workload, and nothing limits a whole Box. A volume has no size: it grows until the disk of its node is full, and then every Box on that node can fail to write. An administrator can limit a volume by hand with Btrfs quotas, but the limit is lost when the volume moves.

### Design

- [ ] **A Box can have a limit** on CPU, memory, and storage. With it, a Box is a border for resources as well as for the network.
- [ ] **Kept outside the manifest.** The master stores the limit of a Box apart from its revisions, so an apply or a rollback never changes it. Only an operator can change it, and with tenants also a tenant admin, within the quota of the tenant, and the Platform role. A deployer cannot. The sizes of volumes stay in the manifest, and the limit of the Box caps their sum.
- [ ] **Checked at apply.** The instances of a Box can run on several nodes, and the kernel can limit only what is on one. So the master adds up the CPU and memory limits at the largest number of replicas, and the sizes of the volumes, and refuses an apply that goes over. The message says what is needed and what is left.
- [ ] **A volume has a size** in the manifest. The master counts it toward the Box, and the worker enforces it with a Btrfs quota, also after the volume moves to another node.
- [ ] **A full volume refuses writes.** The application gets "Disk quota exceeded", and reads go on. Some applications, such as databases, can stop on this.
- [ ] **A volume can only grow.** An apply with a smaller size is refused.
- [ ] **Files outside volumes** are limited per instance, 1 GiB unless the workload sets another value. They count toward the storage of the Box, for each replica.
- **What counts** is all data that the volume refers to, also what it shares with a snapshot. Btrfs calls this referenced data.
- [ ] **A warning at 85%** of a volume's size, before writes fail. The portal warns only about the disk of a node today.
- [ ] **The limit of a tenant** covers all its Boxes together.

### Existing Boxes keep working

- Every limit is optional. A Box without one runs as it does today, and a volume without a size has no limit.
- Boxes that move to the tenant `default` get no quota.
- Only in a Box or tenant with a limit, a workload that sets none gets a default, also for the files outside its volumes. It is not refused, so old manifests need no change.
- A volume without a size, in a Box that gets a limit, is measured first. Its size becomes what it holds plus some room, for example 20%, or the default if that is larger. The master stores this size until the manifest names one.
- If the volumes then exceed the limit, setting the limit is refused, and the message names the volumes. Nothing that runs is changed, so setting a limit never makes a running application fail to write.

### To decide

- [ ] How much Btrfs quotas slow snapshots down. Measure this first: Kontiner leaves them off for that reason. Also decide whether to turn them on by default.

## Multi-tenancy

**Status: not ready.** Kontiner has no tenants yet. One cluster is for one team, or for teams that trust each other.

The goal is a cluster on which someone can sell hosting to customers who do not know each other.

### What there is to build on

| Part | Today, all built |
|---|---|
| ✅ Network | Instances reach only their own Box, and Services that another Box shares |
| ✅ Access | A deployer certificate can be limited to a list of Boxes, and the API checks it |
| ✅ Containers | A user namespace by default, no capabilities, `no_new_privs`, and a seccomp denylist |
| ✅ Secrets | Encrypted by the master, and stored per Box |

### Design

1. [ ] **Names.** A Box is identified by its tenant and its name, such as `acme/web`. Users write only `web`: the tenant comes from their certificate, so manifests do not change. Volumes, operations, logs, Secrets, and DNS follow the same rule. Existing Boxes move to the tenant `default`. Today a Box name is unique in the whole cluster.
2. [ ] **Roles,** beside the operator, who controls the whole cluster. A tenant admin does everything in the tenant's Boxes, with delete, `exec`, and Secrets. A tenant deployer deploys, rolls back, and reads logs. The Platform role, for a hosting platform on top of Kontiner, creates tenants, sets quotas, and acts for any tenant, but cannot touch nodes or system Boxes. Its actions are logged with the tenant.
3. [ ] **Quotas.** Limits per tenant on CPU, memory, disk, Boxes, instances, and operations, on top of the [limits per Box](#resource-limits-per-box), also while several rollouts run at once. The short overlap of old and new instances during a rollout does not count, but is limited. Lowering a quota stops nothing that runs.
4. [ ] **Network.** A Service cannot be shared with a Box of another tenant. Instances of a tenant may reach the internet, but not the nodes, private networks, cloud metadata addresses, or port 25. Only an operator can make an exception, per tenant.
5. [ ] **Hostnames and public ports.** A hostname or NodePort has one owner. Hostname conflicts are checked only within one Box today, so two Boxes can claim the same hostname.
6. **Shared nodes.** Tenants share the nodes. There are no nodes for a single tenant in this plan.

### Risk of shared nodes

Containers use runc and share the kernel of their node, and all map to the same range of host user IDs. A flaw in the kernel can let one tenant reach another. The plan accepts this for tenants who trust each other.

The rule in [SECURITY.md](SECURITY.md#security-considerations) stays: do not run code of tenants who do not trust each other on the same node. Before Kontiner is offered for that, this needs a security review and a decision on more isolation, such as a range of user IDs for each tenant, gVisor, or Kata Containers.

### Order

1. [ ] Names, with the migration of existing clusters.
2. [ ] Roles.
3. [ ] Network, hostnames, and ports.
4. [ ] Quotas per tenant.

## Deploying from Git

An idea, not decided: a separate project on top of Kontiner that builds and deploys an application from a GitHub repository, as Dokploy does on Docker Swarm. It would use the [Go SDK](docs/sdk.md) and live in its own repository.

- The first version is self-hosted, with one team per installation, so it does not have to wait for tenants.
- A build runs code from the repository. Builds for customers who do not trust each other need the isolation above.
- Kontiner has no automatic public certificates (ACME, such as Let's Encrypt) yet, which such a project needs.

## When a node is lost

**Status: designed, not built.**

Today the master stops sending traffic to a node after 30 seconds without a report. It replaces nothing until an operator runs `kt node fence`, and a workload with volumes also waits for proof that the old instance stopped. A volume is on one node only, so its data is gone with that node, apart from the last [backup](docs/backup.md).

### Traffic recovers before the master decides

In the benchmark, requests stopped failing 31 seconds after a node lost power, against 10 for Docker Swarm. Nearly all of it is the 30 seconds that the master waits, which should stay careful: a short network problem must not make a node count as lost. Traefik can react sooner by itself.

- [ ] **Passive health check.** Traefik takes an instance out for a while when requests to it fail. The Traefik that Kontiner installs (v3.6) has this.
- [ ] **A short connection timeout,** for example 2 seconds. It is needed too: Traefik waits up to 30 seconds by default to connect to a node that is gone, so without it nothing is won.
- [ ] **Retry** a request that got no reply. Check first that this cannot send a request that changes data twice.
- Only for workloads with at least two ready instances. With one, there is nowhere else to send traffic, and a few failed requests would take the whole application offline.

This covers traffic through Traefik. The benchmark measures a NodePort, so add a test through an Ingress.

### Workloads without volumes

- [x] A silent node gets no new traffic after 30 seconds.
- [ ] Its instances are replaced without an operator.

The master will replace them by itself. Two copies for a while do no harm to most of them. A workload that must never run twice can turn this off.

### Workloads with volumes: a standby copy

A volume can name one standby node. It is optional: a volume without one behaves as it does today.

- **Active and standby.** The active node writes. The standby only receives a Btrfs snapshot at an interval, for example every 30 seconds, and only what changed since the last one. Today `btrfs send` always sends the whole volume, so sending only the changes is new work.
- **Any application.** The copy is what a power cut would leave. Databases with a journal recover from that by themselves.
- **Writes since the last snapshot are lost** in a failover. `kt describe` and an alert show how old the copy is.
- **Failover.** When the active node is lost, the master makes the standby active and starts the workload there. The old node discards its copy when it returns, and becomes the standby.
- A standby does not replace backups: a deleted file is soon deleted there too.

### Fencing without an operator

The master cannot tell a dead node from one that is only cut off. If the old node still writes after a failover, the two copies differ and writes are lost. So the old node must stop by itself first.

- [ ] **The node stops itself.** A worker without contact for, say, 20 seconds stops its instances whose volumes have a standby. The master waits longer, say 40 seconds, before it makes the standby active. The wait must cover the time to stop, which is 10 seconds by default and up to 10 minutes with `stopTimeout`.
- [ ] **A hardware or kernel watchdog** restarts the host if the agent itself hangs. Without it, a stuck agent would stop nothing.
- [ ] **A master that is down must not stop everything.** There is one master, and today instances keep running without it. If losing the master alone were enough, a restart of the master could stop every such workload in the cluster. So a worker stops only when it reaches neither the master nor the standby node. The master makes a standby active only if that node also has no contact with the active one.
- [ ] **Power off through a cloud API or IPMI** can be added as stronger proof.
- Workloads with volumes but no standby are not affected: they keep running, as today.

### Synchronous copies, separate

For volumes that may not lose any write, a separate component based on DRBD, installed like a plugin, as Longhorn is for Kubernetes. A write counts as done only when the other node has it too.

- Every write waits for the network, so it needs a fast and stable one.
- DRBD copies block devices, and Kontiner's volumes are Btrfs subvolumes, so this is another kind of volume.
- It needs three nodes, or two and a witness, to avoid two active sides.

### To decide

- [ ] Whether a snapshot every 30 seconds is cheap enough, also with Btrfs quotas on. Measure the two together.
- [ ] Whether the standby copy counts toward the storage limit of the Box.
- [ ] How the standby is chosen, and what happens when it is lost too.

### Order

1. [ ] The passive health check and short timeout in Traefik.
2. [ ] Replace workloads without volumes.
3. [ ] Send only what changed, and keep a standby up to date, with failover by an operator.
4. [ ] Automatic failover, after tests that cut the network, hang the agent, and stop the master.
5. [ ] DRBD.

## Gaps with Docker Swarm

**Status: designed, not built.** Checked against the code, in the order to work on them. A lost node is [above](#when-a-node-is-lost).

1. [ ] [More than one Traefik](#an-entrance-that-survives-a-lost-node)
2. [ ] [Applications that hang](#applications-that-hang)
3. [ ] [Several masters](#several-masters)
4. [ ] [Choosing nodes in a manifest](#choosing-nodes)
5. [ ] [One instance on every node](#one-instance-on-every-node)
6. [ ] [UDP](#udp)

### An entrance that survives a lost node

Traefik runs on two or three nodes. All read the same routes from the master, and one address moves between them.

```
Internet ── public IP on the router ── NAT, ports 80 and 443 ── virtual IP 10.0.0.100
                                                                 │ held by one node at a time
                                                 ┌───────────────┼───────────────┐
                                              Traefik A       Traefik B       Traefik C
```

- [ ] **On one's own network:** a virtual IP in the LAN with VRRP, for example with keepalived. The holder announces itself every second. When that stops for about three seconds, another node takes the address and tells the LAN with a gratuitous ARP. The router, for example a MikroTik, forwards to the virtual IP and needs no change.
- **What it needs:** the nodes are in one LAN segment, and the host firewall lets VRRP through between them.
- **Give the address up when Traefik is down too,** not only when the host is. The check looks at the Traefik on the same node.
- **At a hosting provider** an address often cannot move like this. Use the provider's floating IP or load balancer.
- **The router is still a single point.** That is outside Kontiner, and the guide should say so.

Kontiner needs these changes first:

- [ ] **More nodes for Traefik.** System Boxes run only on `master-worker-node`, and a cluster can have only one such node. Let an operator name other workers that may run Traefik.
- [ ] **Confirmed routes per Traefik.** The master keeps one number for the routes that Traefik has loaded, so the first Traefik to confirm would count for all. It must wait for every one that is alive, also for [updates without failed requests](#updates-without-failed-requests).
- [ ] **A Traefik that starts while the master is down** has no routes. Keep the last ones on its node.

### Applications that hang

An instance whose process ends is replaced. One that runs and no longer answers is not noticed: readiness is checked only until it passes once, so the instance keeps getting traffic, although the [test plan](docs/testing.md) expects it to leave the backends.

- [ ] **Readiness is checked all the time.** An instance that fails several checks in a row gets no new traffic, and gets it again when it passes. It is not stopped.
- [ ] **Liveness is a separate check,** and optional. An instance that fails it several times in a row is replaced, with a growing pause between attempts.
- Do not use the same check for both without thought: if a database is down, liveness would restart every application that needs it, which does not help.
- An existing workload gets the first change without a new manifest, and this can take an application with one replica out of traffic. Say so in the release notes.

### Several masters

Today there is one. While it is down, applications keep running, but nothing can be deployed, scaled, or repaired. [The master guide](docs/setup-master.md#ha-optional) reads as if several masters already worked.

- [ ] **Correct that guide first.**

- [ ] **Three or five masters,** each with embedded etcd, form one etcd cluster. Three survive the loss of one. One master stays the default.
- [ ] **Every master answers the API.** Workers and `kt` know all addresses and try the next one, so no shared address is needed.
- [ ] **One leader runs the controllers and the scheduler.** It holds a lease in etcd. When it is lost, the lease ends after a few seconds and another master takes over. Each write of the leader must fail once its lease has ended, so that an old leader that was only slow cannot act beside the new one.

What stands in the way today:

- Embedded etcd is built for one member: it listens only on a local socket, and its timing suits a single member. Traffic between members needs mutual TLS.
- The CA's private key, the key that encrypts Secrets, and the join tokens are files on the master's disk. The tokens can move to etcd. The two keys must be copied to each master in a safe way, never in plain text through etcd.
- Workers hear of changes through a feed in the memory of one master. Each master must follow etcd instead.
- Moving a volume passes through the memory of one master, so both workers must reach the same one.
- `kt` contexts and workers store one server address.

### Choosing nodes

- [ ] **`nodeSelector`** is a requirement: the workload runs only on nodes with these labels, such as `disk: ssd`. The scheduler can already do it, but a manifest cannot ask for it.
- [ ] **A preference** is not: use a node with this label if there is one, else another.
- [ ] **Spreading.** The scheduler already prefers nodes with fewer replicas of the workload, among those that it places at the same time. Make it count the replicas that already run.
- [ ] **Labels** can be set only when a node joins. Add a command to change them.
- With tenants, an operator can reserve labels, so that a tenant cannot choose those nodes.

### One instance on every node

- [ ] A workload with `mode: global` has one instance on each node that fits, instead of a number of replicas. A separate field, because `replicas` is a number in manifests and the SDK.
- A node that joins gets one by itself. On a cordoned node it stays, and it is never moved to another node.
- With tenants, only an operator can use it. Otherwise one customer could take room on every node.

### UDP

- [ ] A Service can have `protocol: udp`, inside the Box, with `shareWith`, and as a NodePort.
- The kernel forwarding, the firewall rules, and the connection tracking are written for TCP, and need UDP beside it. The NodePort proxy, which hosts with a firewall such as ufw use, needs its own UDP path.
- Not through Traefik at first. A UDP packet carries no hostname, so every application would need its own port.

## Autoscaling

**Status: built, but the declaration moves to its own kind, and one gap needs a fix.** The master adjusts the replicas of workloads without volumes every 15 seconds, from the CPU use that the workers report ([how](docs/observability.md)).

### A kind of its own

Scaling is a `scaling` key inside a Workload today, and it is on without being asked for: a workload without volumes, with a CPU request, scales between 1 and 2 replicas. It becomes a member of the Box, beside the Workload that it scales:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Autoscaler
metadata: {name: web}
spec:
  workload: web
  minReplicas: 2
  maxReplicas: 10
  targetCPUUtilization: 0.7   # the default
```

- [ ] **The kind `Autoscaler`,** listed in `members` like a Service. `workload` names a Workload of the same Box, without volumes and with a CPU request. A Workload has at most one Autoscaler. An apply that breaks these rules is refused.
- [ ] **`minReplicas` and `maxReplicas` are required.** So a workload cannot drop to one replica unless its manifest says so.
- [ ] **No Autoscaler, no scaling.** The count is then exactly `replicas`, and `scaling: {mode: manual}` is no longer needed.
- [ ] **`replicas` is where it starts.** As today, applying the same manifest again keeps the scaled count, and a changed `replicas` applies as given, within the minimum and maximum.
- [ ] **Removing the Autoscaler** keeps the current count until `replicas` changes, so it does not stop instances by surprise.
- [ ] **The `scaling` key goes away.** Applies accept it for a few releases, with a warning that shows the Autoscaler to write instead, and refuse it after that. Moving to the new kind must not replace running instances.
- [ ] **Follow in the rest:** `kt get`, `kt describe`, the portal, the Go SDK, the plugins, the examples, and the documentation.

This changes existing workloads: one that relies on the default stops scaling. Say so in the release notes.

To decide:

- [ ] Where `mode: verticalRecommend` goes, which only shows recommendations. It could be a field of the Workload or a kind of its own, or be on for every workload, because it changes nothing.
- [ ] What happens to Boxes that already run with the default, when the master is upgraded: keep scaling until their next apply, or stop at once.

### To fix

- [ ] **Do not scale down without history.** A scale-down should use the highest recommendation of the last 5 minutes, and wait 3 minutes after the last change. Both are only in the memory of the master, and empty for a new workload and after a restart of the master. The first complete CPU samples can then remove replicas at once: with four idle replicas and a minimum of 1, the first evaluation asks for 1. Count the 5 minutes from the first evaluation, and scale down only after that. Scaling up stays immediate.

### Not there yet

Not decided whether to build these.

- [ ] A load test on a real cluster, up and down. The tests use made-up CPU numbers.
- [ ] Scaling on memory or on the number of requests. Only CPU counts today.
- [ ] Scaling to zero.
- [ ] The waiting times in the manifest. They are fixed today.

## Reliability

- [ ] Restore drills, failure tests on a real cluster, and a long run of real workloads: see the [roadmap](ROADMAP.md#now-reliability) and the [test plan](docs/testing.md).
- [ ] Handle a [lost node](#when-a-node-is-lost) without an operator.
