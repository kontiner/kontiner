# Plan

What is missing and in which order we want to build it. Checked against the code on 30 December 2026. The [roadmap](ROADMAP.md) gives the short version, and [DESIGN.md](DESIGN.md) (in Indonesian) the architecture.

`[x]` is built and tested, `[ ]` is not. Points without a box are design decisions. An item leaves this file when it is merged with tests and documentation. This file replaces `tasks.md`, which no longer matched the code. Its tickets, such as KON-2.9, are still named in code comments and older documents: read them in [the last version of that file](https://github.com/savana-id/kontiner/blob/v0.1.64/tasks.md).


## Resource limits per Box

**Status: merged,** except the limit of a tenant, which needs tenants first. CPU and memory came with [#97](https://github.com/savana-id/kontiner/pull/97), storage with [#99](https://github.com/savana-id/kontiner/pull/99) ([a Box](docs/deploy-box.md#limit-a-whole-box), [a volume](docs/deploy-box.md#limit-the-size-of-a-volume)). Useful without tenants too, so it comes before them.

Before this, CPU and memory limits belonged to a workload, and nothing limited a whole Box. A volume had no size: it grew until the disk of its node was full, and then every Box on that node could fail to write. An administrator could limit a volume by hand with Btrfs quotas, but the limit was lost when the volume moved.

### Design

- [x] **A Box can have a limit** on CPU and memory. With it, a Box is a border for resources as well as for the network.
- [x] **The same for storage,** once a volume has a size.
- [x] **Kept outside the manifest.** The master stores the limit of a Box apart from its revisions, so an apply or a rollback never changes it. Only an operator can change it, and with tenants also a tenant admin, within the quota of the tenant, and the Platform role. A deployer cannot. The sizes of volumes stay in the manifest, and the limit of the Box caps their sum.
- [x] **Checked at apply.** The instances of a Box can run on several nodes, and the kernel can limit only what is on one. So the master adds up the CPU and memory limits at the largest number of replicas, and refuses an apply that goes over. The message says what is needed and what is left.
- [x] **Checked at apply for storage:** the sizes of the volumes, and the files outside them.
- [x] **A volume has a size** in the manifest. The master counts it toward the Box, and the worker enforces it with a Btrfs quota, also after the volume moves to another node.
- [x] **A full volume refuses writes.** The application gets "Disk quota exceeded", and reads go on. Some applications, such as databases, can stop on this.
- [x] **A volume can only grow.** An apply with a smaller size is refused.
- [x] **Files outside volumes** are limited per instance, 1 GiB unless the workload sets another value. They count toward the storage of the Box, for each replica.
- **What counts** is all data that the volume refers to, also what it shares with a snapshot. Btrfs calls this referenced data.
- [x] **A warning at 85%** of a volume's size, before writes fail, in `kt describe box` and the API (`warnings`). The portal does not show it yet; it warns only about the disk of a node.
- [ ] **The limit of a tenant** covers all its Boxes together.

### Existing Boxes keep working

- Every limit is optional. A Box without one runs as it does today, and a volume without a size has no limit.
- Boxes that move to the tenant `default` get no quota.
- Only in a Box or tenant with a limit, a workload that sets none gets a default, also for the files outside its volumes. It is not refused, so old manifests need no change.
- A volume without a size, in a Box that gets a limit, is measured first. Its size becomes what it holds plus some room, for example 20%, or the default if that is larger. The master stores this size until the manifest names one.
- If the volumes then exceed the limit, setting the limit is refused, and the message names the volumes. Nothing that runs is changed, so setting a limit never makes a running application fail to write.

### Trial

On 31 December 2026, one run on two VMs (Linux 6.8). A volume with 1,000 MiB from before quotas got a size of 1,202 MiB. Writes stopped at that size with "Disk quota exceeded", and deleting a file from the full volume worked. The size was applied again after a move to the other node. An instance with `storage: 64Mi` could write 69 MiB beside its image. Not tested: an older worker, and a real database on a full volume.

### To decide

- [x] How much Btrfs quotas slow snapshots down. Measured, see below.
- [x] Whether to turn quotas on by default. No: a worker turns full quotas on by itself, only when a volume or an instance on it gets a limit. Built this way on 31 December 2026, after the owner asked to finish storage before several masters. It is easy to change.
  - Next nya : [CLAUDE] Kontiner — [2026-12-30 23:19 WIB] Usulkan rancangan uji pada filesystem Btrfs sementara dengan data dan beban tulis yang sama. Bandingkan latensi snapshot median dan p95 serta laju tulis saat kuota mati dan aktif setelah rescan selesai. Sertakan interval snapshot 30 detik. Tunggu persetujuan sebelum menjalankan uji. Keputusan mengaktifkan kuota secara bawaan tetap pada pemilik.
  - **Result, 31 December 2026.** A temporary 3 GiB Btrfs image in each of two VMs, with modes in opposite order. The volume had 30,000 small files and a 384 MiB file with 100 random 4 KiB writes a second, and there were 20 snapshots, 30 seconds apart. Numbers are VM 1 / VM 2, in milliseconds. With 20 snapshots, p95 is also the slowest one. An earlier trial had already run before the request to wait for approval was read.

    | Quotas | Snapshot, median | Snapshot, p95 | 10 writes and `fsync`, median | The same, p95 | The same, slowest | Writes per second reached, of 100 | CPU of the kernel |
    |---|---|---|---|---|---|---|---|
    | Off | 80 / 74 | 1,545 / 491 | 6.4 / 6.9 | 96 / 44 | 1,130 / 659 | 94.5 / 98.8 | 6% / 6% |
    | Full | 692 / 671 | 3,660 / 2,466 | 6.8 / 6.8 | 71 / 84 | 3,548 / 3,010 | 92.6 / 91.6 | 16% / 16% |
    | Simple | 70 / 78 | 601 / 689 | 6.5 / 6.8 | 43 / 89 | 593 / 1,337 | 98.9 / 95.3 | 7% / 6% |

    - Full quotas make a snapshot about 9 times slower, and writes can stall for about 3 seconds. The speed at full load varied too much between runs, from about 1,000 to 9,400 writes a second also within one mode, to compare.
    - Simple quotas cost nothing that we could measure. But they counted only what was written after they were turned on: about 390 of the 618 MiB that the files take. So a volume that exists already is counted too low, which does not fit "what counts" above. They also need Linux 6.7.
    - Full quotas counted about 910 MiB for the same files. Btrfs keeps a whole extent while a part of it is in use, so files with random writes, such as a database, can count for more than their size.
  - **Recommendation:** leave quotas off by default. Turn full quotas on by itself, only on a node that gets a volume with a size. Then only nodes that use sizes have slower snapshots, and Kontiner makes few snapshots today. Measure again before the standby copy, which would make one every 30 seconds.
  - Reply (yes, or another choice):
- [ ] May a pull request of this plan be merged without asking once CI passes? Each merge releases a new `kt`. Until there is an answer here, every one waits for the owner.
  - Reply:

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
5. [ ] **Hostnames and public ports.** A hostname or NodePort has one owner. Built for Boxes: a hostname with its path, and a NodePort, belong to one Box. Left: a whole hostname belongs to one tenant, whatever the path.
6. **Shared nodes.** Tenants share the nodes. There are no nodes for a single tenant in this plan.

### Risk of shared nodes

Containers use runc and share the kernel of their node, and all map to the same range of host user IDs. A flaw in the kernel can let one tenant reach another. The plan accepts this for tenants who trust each other.

The rule in [SECURITY.md](SECURITY.md#security-considerations) stays: do not run code of tenants who do not trust each other on the same node. Before Kontiner is offered for that, this needs a security review and a decision on more isolation, such as a range of user IDs for each tenant, gVisor, or Kata Containers.

### To decide

- [ ] **How the names are stored** (KON-13.1). Everything that is kept by Box name gets the tenant: Boxes, revisions, volumes, Secrets, Configs, instance IDs, and the DNS names inside a Box.
  1. *`default` stays as it is* (recommended). Boxes of the tenant `default` keep their keys, volume names, instance IDs, and DNS names. Only other tenants get a prefix. Nothing is moved, no instance restarts, and going back to an older version works until there is a second tenant.
  2. *Everything moves* to `default/NAME`. One rule for all, but every volume and key is renamed on the first start, and an older version cannot read it after that.
- [ ] **When to start.** Recommended: after the long run (KON-7.8), because it touches every part that the run is to prove.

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

**Status: in progress.** Merged: the standby copy ([#100](https://github.com/savana-id/kontiner/pull/100)), traffic through an Ingress ([#97](https://github.com/savana-id/kontiner/pull/97)), and replacing workloads without volumes ([#98](https://github.com/savana-id/kontiner/pull/98)). Also merged: failover by an operator ([#101](https://github.com/savana-id/kontiner/pull/101)), and automatic failover ([#102](https://github.com/savana-id/kontiner/pull/102)). Not built: DRBD.

Today the master stops sending traffic to a node after 30 seconds without a report. It then replaces workloads without volumes. One with volumes waits until an operator runs `kt node fence`, and also for proof that the old instance stopped. A volume is on one node only, so its data is gone with that node, apart from the last [backup](docs/backup.md).

### Traffic recovers before the master decides

In the benchmark, requests stopped failing 31 seconds after a node lost power, against 10 for Docker Swarm. Nearly all of it is the 30 seconds that the master waits, which should stay careful: a short network problem must not make a node count as lost. Traefik can react sooner by itself.

Built, tested, and merged:

- [x] **A short connection timeout** of 2 seconds. Traefik waited 30 seconds by default to connect to a node that is gone.
- [x] **Retry** a request that could not connect, up to 4 tries. A request that an instance has received is not sent again, so nothing changes data twice.
- [x] **The shortest queue instead of turns.** With turns, a fifth of the requests failed even with a second try. Requests pile up at an instance that is gone, so Traefik now avoids it.
- [x] **A test through an Ingress,** on two VMs with one replica each and 20 requests a second. One VM was frozen for 45 seconds. Before, 150 of 900 requests failed, and 167 more took over 3 seconds. Now none of 900 failed, in two runs.
- **No passive health check,** as this plan had it. Traefik counts every 5xx answer of the application as a failure, and one is enough to take the instance out. So an application with an error could lose all its instances at once.
- What remains: a request that is under way when the node goes gets no answer, one in each run. With one request at a time, or very few, all 4 tries can still meet the instance that is gone. With one ready instance there is nowhere else to send traffic.

### Workloads without volumes

- [x] A silent node gets no new traffic after 30 seconds.
- [x] Its instances are replaced without an operator ([how](docs/deploy-box.md#when-a-node-is-gone)). Two copies for a while do no harm to most of them. A workload that must never run twice turns this off with `whenNodeLost: wait`.
- [x] Tried on two VMs with 12 replicas, 6 on each. With one VM cut off from the master, all 12 were ready again after 30 seconds, none of 1,451 requests failed, and the VM stopped its old copies when it returned. With one VM powered off it took 32.5 seconds, and requests to the NodePort failed until second 31.

### Workloads with volumes: a standby copy

A volume can name one standby node. It is optional: a volume without one behaves as it does today.

- **Active and standby.** The active node writes. The standby only receives a Btrfs snapshot at an interval, for example every 30 seconds, and only what changed since the last one. Built: the manifest names the node (`standby:` of a Volume member), and the workers copy through the master every 30 seconds. Of a volume of 32 MB with 160 KB changed, it sent 165 KB. Both nodes keep the last snapshot that both have. Without one, the whole volume is sent. Tried on two VMs: new data was on the standby node within 30 seconds, and after a move of the volume to its standby node both nodes removed their old copies.
- **Any application.** The copy is what a power cut would leave. Databases with a journal recover from that by themselves.
- **Writes since the last snapshot are lost** in a failover. `kt describe` and an alert show how old the copy is.
- **Failover.** Built, by an operator: `kt node failover NODE --method stop|power|storage` fences the lost node, makes the standby active, and starts the workload there. The old node discards its volume when it is unfenced, and becomes the standby. Tried on two VMs with a node that was only cut off and went on writing: the workload ran on the other node about 3 seconds after the command, with the data of the last copy, and the old node then received only what changed.
- A standby does not replace backups: a deleted file is soon deleted there too.

### Fencing without an operator

The master cannot tell a dead node from one that is only cut off. If the old node still writes after a failover, the two copies differ and writes are lost. So the old node must stop by itself first.

Built, and turned on per volume with `failover: automatic` ([how](docs/deploy-box.md#fail-over-without-an-operator)):

- [x] **The node stops itself.** A worker stops the instances of such a volume after 20 seconds without an answer, neither from the master nor from the standby node.
- [x] **A master that is down does not stop everything,** because the standby node can answer too. It answers over the instance network, with the workers' certificates.
- [x] **The master waits until the node must have stopped.** After 30 seconds of silence it asks the standby node to refuse such answers, which that node does once it had no contact for 20 seconds either. Then the master waits 20 seconds, plus the stop time of the instance, plus 25 seconds for the watchdog and some margin. If the node is heard from before that, nothing happens.
- [x] **A watchdog** restarts the host within 15 seconds if the agent hangs, or if an instance does not stop. It uses a hardware watchdog if one is free, else `softdog`.
- [x] **Tried on two VMs.** With the node cut off, it stopped its instance after 20 seconds, 67 seconds before the master switched, and the workload was ready on the other node after 89 seconds. With the agent hung, the watchdog restarted the VM after 14 seconds, and the workload was ready after 90. With only the master stopped for 45 seconds, the workload went on.
- Not tested: a hardware watchdog, a kernel that hangs, large volumes, and several volumes per workload on real nodes.
- [ ] **Power off through a cloud API or IPMI** can be added as stronger proof.
- Workloads with volumes but no standby are not affected: they keep running, as today.

### Synchronous copies, separate

For volumes that may not lose any write, a separate component based on DRBD, installed like a plugin, as Longhorn is for Kubernetes. A write counts as done only when the other node has it too.

- Every write waits for the network, so it needs a fast and stable one.
- DRBD copies block devices, and Kontiner's volumes are Btrfs subvolumes, so this is another kind of volume.
- It needs three nodes, or two and a witness, to avoid two active sides.

### To decide

- [x] Whether a snapshot every 30 seconds is cheap enough, also with Btrfs quotas on. Yes, measured on 31 December 2026 on a VM, with a file of 100 MB in memory, 1,000 random writes of 8 KB a second, each synced, and a snapshot every 2 seconds:
  - A snapshot took 7 to 33 ms. Sending the changes to nowhere took 0.1 to 0.3 s for 17 MB written, and the data sent was about as large as what was written.
  - Half of the writes took 0.5 ms in every case. With quotas and snapshots together the slowest took about 90 ms, against 10 ms with neither.
  - On the disk of the VM a snapshot took up to 164 ms, and one send 3 s. The disk was too uneven to compare the speed of writes.
  - Not measured: a large volume with many files, and the network between the nodes.
- [x] Whether the standby copy counts toward the storage limit of the Box. No: the limit covers what the application stores. `kt` shows the space of the copy separately.
- [x] Whether every volume with a standby fails over by itself. No, only with `failover: automatic`. With the standby on the machine of the master, losing that machine stops the workload on the healthy node, because two nodes have no third one to ask. So the operator chooses per volume.
- [x] How the standby is chosen, and what happens when it is lost too. The manifest names the node, and the master never picks another. When it is lost, the application goes on, and an alert says that there is no current copy, until the operator names another node.

### Order

1. [x] The short timeout and the retry in Traefik.
2. [x] Replace workloads without volumes.
3. [x] Send only what changed, and keep a standby up to date, with failover by an operator.
4. [x] Automatic failover, after tests that cut the network, hang the agent, and stop the master.
5. [ ] DRBD.

## Gaps with Docker Swarm

**Status: built.** [Applications that hang](#applications-that-hang) and [more than one Traefik](#an-entrance-that-survives-a-lost-node) are merged ([#99](https://github.com/savana-id/kontiner/pull/99)). In the order they were worked on. A lost node is [above](#when-a-node-is-lost).

1. [x] [More than one Traefik](#an-entrance-that-survives-a-lost-node)
2. [x] [Applications that hang](#applications-that-hang)
3. [x] [Several masters](#several-masters)
4. [x] [Choosing nodes in a manifest](#choosing-nodes)
5. [x] [One instance on every node](#one-instance-on-every-node)
6. [x] [UDP](#udp)

### An entrance that survives a lost node

Traefik runs on two or three nodes. All read the same routes from the master, and one address moves between them.

```
Internet ── public IP on the router ── NAT, ports 80 and 443 ── virtual IP 10.0.0.100
                                                                 │ held by one node at a time
                                                 ┌───────────────┼───────────────┐
                                              Traefik A       Traefik B       Traefik C
```

- [x] **On one's own network:** a virtual IP in the LAN with VRRP, for example with keepalived. The holder announces itself every second. When that stops for about three seconds, another node takes the address and tells the LAN with a gratuitous ARP. The router, for example a MikroTik, forwards to the virtual IP and needs no change.
- **What it needs:** the nodes are in one LAN segment, and the host firewall lets VRRP through between them.
- **Give the address up when Traefik is down too,** not only when the host is. The check looks at the Traefik on the same node.
- **At a hosting provider** an address often cannot move like this. Use the provider's floating IP or load balancer.
- **The router is still a single point.** That is outside Kontiner, and the guide should say so.

- [x] Tried on two VMs with keepalived ([guide](docs/networking.md#an-entrance-that-survives-a-lost-node)), one run each with a new connection every 50 ms. The address moved within 2.3 seconds when its node lost power, and when only its Traefik was killed while the master was down.

Kontiner needed these changes first:

- [x] **More nodes for Traefik.** System Boxes run only on `master-worker-node`, and a cluster can have only one such node. An operator now names other workers that may run Traefik (`kt node ingress`).
- [x] **Confirmed routes per Traefik.** The master kept one number for the routes that Traefik has loaded, so the first Traefik to confirm would have counted for all. It now waits for every one that is alive, also for [updates without failed requests](docs/deploy-box.md#how-a-rollout-works).
- [x] **A Traefik without routes gets no traffic.** It is ready only once it has loaded them, so the address does not move to it.
- [x] **Updates of Traefik without a gap.** The new one starts beside the old one on each node: 1 of 497 requests failed, against 56 of 596 before.
- **No stored routes on the nodes,** as this plan had it. Workers start nothing while the master is down, so no Traefik would use them. That belongs to [several masters](#several-masters).

### Applications that hang

An instance whose process ends is replaced. One that ran and no longer answered was not noticed: readiness was checked only until it passed once, so the instance kept getting traffic.

- [x] **Readiness is checked all the time,** every 5 seconds. An instance that fails 3 checks in a row gets no new traffic, and gets it again when it passes. It is not stopped.
- [x] **Liveness is a separate check,** and optional (`liveness`). An instance that fails it 6 times in a row, about 30 seconds, is replaced, with a growing pause between attempts. Failures count only once the application has been healthy, so a slow start is not a failure.
- [x] Tried on two VMs with 12 replicas ([documentation](docs/deploy-box.md#when-an-application-hangs)). With a readiness check that hangs, the instance left the traffic after 11 seconds, and returned 2 seconds after the check answered again. With a liveness check that hangs, it was ended after 40 seconds and replaced within one more. None of 1,810 requests failed. Both checks on 6 instances took under 0.5% of a core on each node.
- Do not use the same check for both without thought: if a database is down, liveness would restart every application that needs it, which does not help.
- An existing workload gets the first change without a new manifest, and this can take an application with one replica out of traffic. Say so in the release notes.

### Several masters

Today there is one. While it is down, applications keep running, but nothing can be deployed, scaled, or repaired.

- [x] **Correct the master guide,** which read as if several masters already worked. It now says [what one master means](docs/setup-master.md#one-master-per-cluster).
- [x] **Three or five masters,** each with embedded etcd, form one etcd cluster ([how](docs/setup-master.md#several-masters)). Three survive the loss of one. One master stays the default, and a running one can grow into several. A new one has no vote until it has caught up, so one that never starts stops nothing. Tried on three hosts: with the leader killed, and with its network cut, another one led after about 12 seconds.
- [x] **Every master answers the API.** Those that wait pass connections through to the leader, unread, whose certificate names them all. Workers and `kt` learn all addresses and try the next one, so no shared address is needed. Tried on three hosts: `kt` and the workers worked again 11 to 14 seconds after the leader was killed, cut off, or frozen, and a database with automatic failover kept running.
- [ ] **Traefik, Prometheus, the portal, and the SDK** still know one address. While that master is down, Traefik keeps its routes and gets no new ones.
- [x] **One leader runs the controllers and the scheduler.** It holds a lease of 10 seconds in etcd. When it stops, another master takes over at once, and after a crash once the lease has ended. Every write of the leader is a transaction that also requires its lease, so an old leader that was only slow changes nothing, and it ends. It also protects two masters on one external etcd. A single master with its embedded etcd has no lease.

What stood in the way:

- [x] Embedded etcd was built for one member. It can now be one of several, which talk over mutual TLS. Their certificates come from a CA of their own, because a member can change the whole state: no certificate of a worker or an operator gets in.
- [x] The join tokens were a file on the master's disk. They are in etcd now, where a token works once even if two masters get it at the same time.
- [x] The private keys of the CAs and the key that encrypts Secrets are files too, and each master needs them. `kt master keys request`, `export`, and `import` copy them, encrypted for the one new master. They never go through etcd.
- [x] Workers hear of changes through a feed in the memory of one master, and moving a volume passes through it too. That can stay: every connection ends at the leader.
- [x] `kt` contexts and workers stored one server address.

### Choosing nodes

- [x] **`nodeSelector`** is a requirement: the workload runs only on nodes with these labels, such as `disk: ssd` ([how](docs/deploy-box.md#choose-the-nodes)). A selector that the node of an existing volume does not meet is refused at apply, because the rollout would stop the instance first.
- [x] **`nodePreference`** is not: use a node with this label if there is one with room, else another. It counts more than spreading.
- [x] **Spreading** counts the replicas that already run, not only those placed at the same time.
- [x] **`kt node label`** shows, sets, and removes the labels of a node. Running instances stay.
- With tenants, an operator can reserve labels, so that a tenant cannot choose those nodes.

### One instance on every node

- [x] A workload with `mode: global` has one instance on each node that fits, instead of a number of replicas ([how](docs/deploy-box.md#one-instance-on-every-node)). A separate field, because `replicas` is a number in manifests and the SDK.
- A node that joins gets one by itself. On a cordoned node it stays, without updates, and it is never moved to another node.
- With tenants, only an operator can use it. Otherwise one customer could take room on every node.

### UDP

- [x] A Service can have `protocol: udp`, inside the Box, with `shareWith`, and as a NodePort ([how](docs/networking.md#udp)).
- A UDP NodePort always goes through the proxy of the worker, not the kernel. The kernel remembers the instance for as long as a client keeps sending, so it would send to one that is gone.
- Not through Traefik at first. A UDP packet carries no hostname, so every application would need its own port.

## Autoscaling

**Status: built.** The master adjusts the replicas of workloads with an Autoscaler every 15 seconds, from the CPU use that the workers report ([how](docs/observability.md#autoscaling-on-cpu)).

### A kind of its own

Scaling was a `scaling` key inside a Workload, and it was on without being asked for: a workload without volumes, with a CPU request, scaled between 1 and 2 replicas. It is now a member of the Box, beside the Workload that it scales:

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

- [x] **The kind `Autoscaler`,** listed in `members` like a Service. `workload` names a Workload of the same Box, without volumes and with a CPU request. A Workload has at most one Autoscaler. An apply that breaks these rules is refused.
- [x] **`minReplicas` and `maxReplicas` are required.** So a workload cannot drop to one replica unless its manifest says so.
- [x] **No Autoscaler, no scaling.** The count is then exactly `replicas`, and `scaling: {mode: manual}` is no longer needed.
- [x] **`replicas` is where it starts.** As today, applying the same manifest again keeps the scaled count, and a changed `replicas` applies as given, within the minimum and maximum.
- [x] **Removing the Autoscaler** keeps the current count until `replicas` changes, so it does not stop instances by surprise.
- [ ] **The `scaling` key goes away.** (The warning is there; refusing it is for a later release.) Applies accept it for a few releases, with a warning that shows the Autoscaler to write instead, and refuse it after that. Moving to the new kind must not replace running instances.
- [ ] **Follow in the rest:** (Done here. The portal has its own repository and is left.) `kt get`, `kt describe`, the portal, the Go SDK, the plugins, the examples, and the documentation.

This changes existing workloads: one that relies on the default stops scaling. Say so in the release notes.

Decided on 31 December 2026:

- [x] Recommendations for CPU and memory get no setting and no kind. They are to be there for every workload, because they change nothing. The Autoscaler has no field for them, and `mode: verticalRecommend` goes away with the `scaling` key.
- [x] Boxes that already run with the default go on scaling until their next apply. An upgrade alone changes no running application. `kt describe box` names their workloads.

### Recommendations for CPU and memory

- [x] **Measure.** The workers report the memory in use without cached files, and throttling. The master keeps a sample for each half hour, for 7 days ([how](docs/observability.md#recommendations-for-cpu-and-memory)).
- [x] **Show it** in `kt describe workload`, the API, the SDK, and the metrics.
- [ ] **Show it in the portal,** which has its own repository. It needs a release with this.

### To fix

- [x] **Do not scale down without history.** Fixed on 31 December 2026. A scale-down should use the highest recommendation of the last 5 minutes, and wait 3 minutes after the last change. Both are only in the memory of the master, and empty for a new workload and after a restart of the master. The first complete CPU samples can then remove replicas at once: with four idle replicas and a minimum of 1, the first evaluation asks for 1. Now the 5 minutes count from the first complete samples, and again after 5 minutes without them. Scaling up stays immediate.

### Not there yet

Not decided whether to build these.

- [x] A load test on a real cluster, up and down. On two lab nodes, 400 requests per second for 90 seconds, then 10: from 2 to 6 replicas within 15 seconds, and back to 2 about 5 minutes after the load dropped. None of 41,088 requests failed, and the slowest took 97 ms.
- [ ] Scaling on memory or on the number of requests. Only CPU counts today.
- [ ] Scaling to zero.
- [ ] The waiting times in the manifest. They are fixed today.

## Reliability

- [x] **Restore drill for a volume,** on 31 December 2026 on two VMs, once per case. PostgreSQL was backed up while it ran 420 transactions a second. Restored on the same node, and on the other node as if the first were lost, it recovered by itself: 4,301 committed rows, between the 4,221 and 5,087 counted just before and after the backup, equal sums in all four tables, and no error from `pg_amcheck`. An existing volume and a wrong key were refused.
- [x] **Restore drill for a master,** the same day. The VM of the master was deleted, and a new one was rebuilt with the commands of the [guide](docs/backup.md#rebuild-the-master). PostgreSQL on the worker never restarted. The Box and its limit, the Secret, and the volumes came back, a Box from after the backup was stopped, and new applies worked.
  - The first try failed. The system worker of a new host could not join, so workloads with volumes stayed stopped. And it would have made empty volumes in place of the lost ones. `kt master restore --new-host` and new steps in the guide fix both. **A cluster on a version without this flag cannot be rebuilt this way.**
  - Not tried: a real bucket provider, large volumes, and the home lab.
- [x] **Failure tests on a real cluster,** the same day on the same two VMs, with 40 new HTTPS connections a second ([test plan](docs/testing.md)).
  - *Load balancing:* all replicas answered through both nodes. A replica whose readiness check failed got no requests after 5 to 7 seconds, and none failed. With no replica ready, Traefik answered 503 at once.
  - *Lost worker:* the network of a node with 3 of 4 replicas went down. 73 of 1,889 requests failed, all in the first 33 seconds. After fence and proof, the workload with a volume was back 4 seconds after `uncordon`.
  - *Disk pressure:* no new replica on the full node, the unused image removed, and the workload with a volume there could restart. The pressure ended 24 seconds after space was free.
  - *Lost control plane:* the master was killed for 36 seconds, and a node lost its network for 2 of them. 4 of 3,935 requests failed, at that moment. All instances were the same afterwards.
  - The tests found three bugs, now fixed. **The routes between workers were gone after a short network failure or a lost DHCP lease,** until the worker was restarted. **A workload with a volume stayed stopped after unfence.** **Disk pressure was never reported, and images were never removed.**
  - Not tried: a node behind a router (tunnel), more than two nodes, and a disk that is really full.
- [ ] A long run of real workloads: see the [roadmap](ROADMAP.md#now-reliability).
- [ ] Handle a [lost node](#when-a-node-is-lost) without an operator.
