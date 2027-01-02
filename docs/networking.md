# Networking and Services

**Status**: Internal instance IPs, internal DNS, NodePort Services, and Services shared between Boxes are available (✅, KON-3.4/3.5). Ingress is served by Traefik, on one node or [several](#an-entrance-that-survives-a-lost-node), installed with `kt setup traefik` (see [Ingress](#ingress-public-and-tls)); it has not been tested on a real cluster yet. Service-name DNS (`*.svc.kontiner.internal`) is still a design; see [DESIGN.md](../DESIGN.md).

How this is built from bridges, network namespaces, veth pairs, routes, and nftables, with the Linux commands to inspect each part: [Network internals](network-internals.md).

## Internal instance IPs

Every instance gets an internal IP automatically when it starts:

- The master splits the cluster range `10.88.0.0/16` into one `/24` subnet per worker (`10.88.0.0/24` for the first worker, `10.88.1.0/24` for the second, and so on), so IPs never clash across workers. One worker holds up to 253 instances.
- The worker creates a `kontiner0` bridge with the subnet's first address as the gateway (for example `10.88.0.1`). Each instance is connected to the bridge with a veth pair and gets the next free address. The address is released when the instance stops.
- The network is set up by the runc hook `kt worker net-attach` before the application process starts, so the application has its IP from the beginning.

To see the IPs:

```sh
kt get inst -b redis     # IP column; -b/--box: only the redis Box, -w/--workload: one Workload
kt describe box redis    # the Instances section, IP column
```

### Who can connect

By default **a Box is a network boundary**: an instance can only connect to other instances in the same Box.

| From | To an instance's internal IP |
| --- | --- |
| Another instance in the **same Box** (any worker) | ✅ allowed |
| An instance from another Box, even on the same worker | ❌ blocked, unless a Service is [shared](#sharing-a-service-with-other-boxes) with that Box (then only that Service's port) |
| The worker host (an ordinary process, `curl 10.88.0.2`) | ❌ blocked |
| Outside networks (LAN, internet) and other clusters | ❌ blocked |
| A NodePort Service (the proxy on the worker) | ✅ forwarded to ready instances |

To connect two applications, put them in one Box, [share a Service](#sharing-a-service-with-other-boxes) of one with the other's Box, or expose one of them through a NodePort.

Instances can still reach outside networks (for example for downloads) through masquerading on the worker.

These rules are installed as two nftables tables that are replaced whole (atomically) whenever Box membership changes: `bridge kontiner` filters traffic between instances on the same worker (across the bridge), and `inet kontiner` filters traffic between workers and from the host. Each Box has its own address set. A new instance joins its Box's set before its process starts and leaves it when it stops. On other workers, a new instance becomes reachable once that worker receives the next network plan from the master (a few seconds). IPv6 between instances is blocked. Traffic within other bridges of the host, such as those of Docker or Incus, is not filtered by the bridge table. On hosts running Docker, the agent adds an exception for `10.88.0.0/16` in the `DOCKER-USER` chain, because Docker's `FORWARD DROP` policy would otherwise block instance traffic. Isolation is still decided by the `kontiner` tables.

### Between workers

A worker routes other workers' subnets through those workers' addresses. A worker's address is the one it reports to the master (`--advertise`, by default the local address used to reach the master).

- Workers on the same local network (L2/subnet) are routed directly (`ip route … via <worker address> proto 201`).
- Workers on different subnets, behind a router, are connected with an IP-in-IP tunnel (`tunl0`, the `ipip` kernel module). Routers and firewalls in between must pass IP protocol 4 between the worker addresses, without NAT. On the hosts themselves, see [Host firewall](#host-firewall).

### Internal DNS

The agent runs DNS on the bridge gateway (`10.88.x.1:53`), and every instance's `/etc/resolv.conf` points to it. From inside a Box, each of that Box's workloads has a name:

```
WORKLOAD                          # for example redis
WORKLOAD.BOX                      # redis.redis
WORKLOAD.BOX.kontiner.internal    # the full form
```

The name resolves to the IPs of every **ready** instance of that workload, on any worker, so applications don't depend on IPs that change when instances are replaced.

Names only work **inside their own Box**. The DNS server identifies the client by its source address. Workload names of other Boxes are answered as if they did not exist (NXDOMAIN), so a Box cannot even learn which other Boxes are running. Other names are forwarded to the host's resolver. The Box's own names are checked first, so a workload named like a public host (for example `github` in a Box `com`) hides that name inside that Box.

### Host requirements

`ip` (iproute2), `nft` (nftables), `nsenter` (util-linux), and `net.ipv4.ip_forward=1`. `kt worker preflight` checks all of them. Without `nft` or `nsenter`, run the worker with `--network=false`: instances only get loopback, as before. Standalone mode (no master) does not use this network.

### Host firewall

ufw's default policy (`deny` for incoming and routed) blocks three things instances need: DNS queries to the bridge gateway (the symptom is `EAI_AGAIN` inside the instance), traffic forwarded to and from instances, and IP-in-IP (IP protocol 4) from workers on other subnets. When ufw is active, `install.sh master|worker` adds the rules below, plus the API port on the master:

```sh
ufw allow 9433/tcp comment 'Kontiner API'                         # master only
ufw allow in on kontiner0 to any port 53 comment 'Kontiner instance DNS'
ufw route allow in on kontiner0 comment 'Kontiner instance traffic'
ufw route allow out on kontiner0 comment 'Kontiner instance traffic'
# in /etc/ufw/before.rules, before COMMIT in the *filter table, then ufw reload:
-A ufw-before-input -p 4 -j ACCEPT
```

IP-in-IP is accepted from any source because the `inet kontiner` table already limits it to known workers. Add `--open-nodeports` to open `30000-32767` for TCP and UDP, or `--no-firewall` if you manage the firewall yourself. `kt worker preflight` warns when ufw is active without these rules. For firewalld, the installer only prints a warning; open the same things by hand.

## Service (private)

A Service gives a stable private name to a set of ready replicas.

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata:
  name: notes
spec:
  workload: notes
  protocol: http
  port: 8080
  targetPort: 3000
```

- Traefik load-balances round-robin across the backends, then to the application port in the container.
- Only ready instances become backends. With no ready backend, Traefik returns HTTP 503.
- Private DNS points `notes.svc.kontiner.internal` to the private ingress address (design).

## Sharing a Service with other Boxes

One Box can serve many: a `data` Box runs PostgreSQL and Redis once, and the `shop` and `blog` Boxes use them. Add `shareWith` to the Services that other Boxes may use:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata:
  name: postgres
spec:
  workload: postgres
  protocol: tcp
  port: 5432
  targetPort: 5432
  shareWith: [shop, blog]   # these Boxes; ["*"] for every Box
```

Instances of `shop` and `blog`, on any worker, can now connect to `postgres.data:5432` (or `postgres.data.kontiner.internal`). Nothing else opens up:

- **Only the shared Service.** Clients reach the instances of the Service's workload on its `targetPort`, over TCP, or over UDP with `protocol: udp`. Other workloads of the `data` Box, such as a backup job, and other ports stay blocked.
- **Only the named Boxes.** For any other Box the name does not exist (NXDOMAIN) and the firewall drops its connections. `shareWith: ["*"]` shares with every Box, including ones created later.
- **Name and port.** The name is `SERVICE.BOX`, resolving to the ready instances of the workload, like workload names do inside a Box. Clients connect straight to the instances, so they use the **`targetPort`**. Keep `port` and `targetPort` the same for shared Services to avoid confusion.
- **Changes apply without restarts.** A new client instance is let through as soon as it starts on its worker. Other workers let it through once they get the next network plan, within a few seconds. Removing a Box from `shareWith`, or deleting the Service, closes access the same way for new connections. A connection that is already open between two workers can stay open until it ends (the firewall lets established connections finish), so restart the client workload if it must be cut at once.
- `kt get svc` shows the Boxes in the SHARED column.

The client side needs nothing in its manifest: the connection string is just the name, for example `DATABASE_URL=postgres://app@postgres.data:5432/shop`. Passwords are still each Box's own business: put them in a Secret of the client Box (`kt secret set`). Sharing opens the network path, not the credentials. See [examples/shared-data](../examples/shared-data) for a complete example, a `global` Box shared by others.

Shared Services are a network exception, not a security boundary inside the database: give each client Box its own database user, and share with named Boxes rather than `"*"` when you can.

`shareWith` is a separate field, not a Service `type`, so it combines with any type. The default type with `shareWith` is reachable from other Boxes, on any worker, but never from outside the cluster. `type: NodePort` with `shareWith` is public on the workers' addresses and also reachable by the named Boxes over the instance network.

### Network groups

Boxes that belong together, such as the parts of one project, can reach each other without a list in each of them. Give them the same `networkGroup`:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Box
metadata:
  name: shop-api
spec:
  networkGroup: shop
  members:
    - { kind: Workload, name: api }
    - { kind: Service, name: api }
```

Every Box with `networkGroup: shop` can now connect to `api.shop-api.kontiner.internal` on the `targetPort`. It works like `shareWith` in every other way: only Services open up, and changes apply within seconds, without restarts.

- **A new Box joins by itself.** The Boxes that are already in the group stay as they are.
- **Within one tenant.** The same name in another tenant is another group.
- **Everyone in the group trusts each other.** Joining opens the Services of the Box to the group, and those of the group to the Box. A deployer that may use only some Boxes cannot put one into a group, but can apply one that is in it.
- `shareWith` still adds Boxes from outside the group.

### Adding a Service to a shared Box

A Box is applied as a whole: the manifest lists every member, and `kt apply` removes the members it does not list. To add a Service to a shared Box such as `global`, edit the Box's full manifest, add the new members to `spec.members` and their documents below, and apply the whole file again. Applying a file with only the new Service would remove the Box's other members.

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Box
metadata:
  name: global
spec:
  members:
    # ... existing members, unchanged ...
    - { kind: Workload, name: billing-api }   # new
    - { kind: Service, name: billing-api }    # new
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata:
  name: billing-api
spec:
  image: ghcr.io/acme/billing-api:1.0.0
  imagePullSecrets:          # a Secret of the global Box; see private-registry.md
    - ref: ghcr
  replicas: 2
  resources:
    requests: { cpu: 100m, memory: 128Mi }
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata:
  name: billing-api
spec:
  workload: billing-api
  protocol: tcp
  port: 8080
  targetPort: 8080
  shareWith: [shop, blog]    # or ["*"]
```

```sh
# Secrets the new Workload uses must exist first, in the shared Box:
printf %s "$GHCR_PULL_TOKEN" > /tmp/token
kt secret set global ghcr --from-literal registry=ghcr.io \
  --from-literal username=deploy-bot --from-file password=/tmp/token
rm /tmp/token

kt apply -f global.yaml --dry-run
kt apply -f global.yaml --wait
kt get svc -b global          # SHARED column
```

- **Running members keep running.** Instances whose Workload spec did not change are kept, so the existing databases do not restart. Only the new members roll out.
- **Secrets belong to the shared Box.** The new Workload's `imagePullSecrets`, `secrets`, and `secretEnvFrom` name Secrets of `global`, not of the client Boxes. Credentials the clients use to connect (a database password, an API token) go in each client Box's own Secrets. See [Images from a private registry](private-registry.md) for the pull Secret keys and for rotation.
- **Clients change nothing.** `shop` and `blog` reach `billing-api.global:8080` as soon as its instances are ready.
- **Keep one copy of the manifest**, in git for example. Applying an older copy removes Services that were added since.

## NodePort Service (access from outside the cluster)

To reach a Service from the local host or the LAN, use `type: NodePort`:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata:
  name: redis
spec:
  workload: redis
  protocol: tcp
  port: 6379
  targetPort: 6379     # the application port inside the instance
  type: NodePort
  nodePort: 30379      # optional; without it the master picks the lowest free port
```

- `nodePort` must be in the range 30000–32767 and unique across the cluster. If the requested port is already used by another Service, the apply fails and names the owner.
- **Every worker** opens the port on all its addresses and forwards TCP connections to ready instances (round-robin, trying the next instance if one does not answer), including instances on other workers.
- The port stays the same when instances are replaced or the Box is updated, and is released when the Service is deleted, stops being a NodePort, or the Box is deleted.
- `kt get svc` shows the TYPE and NODEPORT columns.

```sh
redis-cli -h 127.0.0.1 -p 30379 ping      # from the worker host
redis-cli -h <worker-address> -p 30379 ping   # from the LAN
```

The worker also makes the kernel forget finished NodePort connections after a few seconds instead of up to two minutes (nftables table `inet kontiner_ct`), so many short connections do not fill the host's connection tracking table. This covers both the worker that takes the connection and the one running the instance. Open connections and other traffic keep the host's timeouts. If the kernel does not support this, the worker logs it and NodePorts work with the host's timeouts.

During a rolling update a NodePort sends connections to every ready instance, old and new, each on the target port of its own revision, so it keeps answering throughout.

#### NodePort modes: kernel and proxy

Connections go to the ready instances in turn, and instances see the worker as the client. There are two ways they get there, chosen per worker with `kt worker run --nodeport-mode`:

- **`kernel`**: nftables forwards them straight to an instance (table `inet kontiner_nat`). Faster.
- **`proxy`**: the worker process accepts each connection and opens another to an instance.
- **`auto`** (default): the kernel, or the proxy where the host has a firewall.

`auto` matters because a host firewall's rules for *incoming* traffic do not see connections the kernel *forwards*: with ufw, every NodePort would be reachable, even ones it blocks. So `auto` uses the proxy when ufw is enabled, when another table filters incoming or forwarded connections (a default drop, or any rule that does more than accept; Docker's own forward chain is fine), when legacy iptables filter rules are loaded, when `net.ipv4.ip_forward` is off, or when it cannot tell. It checks every 10 seconds, so after a firewall is turned on, blocked NodePorts can stay reachable that long, and connections already open stay open. The worker logs the mode and the reason:

```
network: NodePorts are forwarded by the kernel
network: NodePorts go through the worker's proxy: ufw is enabled
```

`auto` does not look at filters in raw or mangle chains, or outside the host. With `--nodeport-mode kernel` nothing is checked: use it only where every NodePort may be reached.

When an instance crashes, the proxy tries the next one; the kernel does not, so connections to it fail until the worker takes it out, normally within a second. An update takes an instance out before stopping it. On several workers, the others may hear of it a moment later, and in either mode a few connections can fail.

Loopback (`127.0.0.1`), IPv6, and the ingress controller's host ports always use the proxy.

A NodePort is the only path from the host, or from another Box, to an internal IP: its connections carry a mark the firewall allows. Instances of other Boxes can also reach a NodePort through the worker's address, because that is the same as access from outside.

If the host runs ufw, the NodePort must be allowed too, for example `ufw allow 30080/tcp`, or install the worker with `--open-nodeports`.

## UDP

For DNS, syslog, statsd, VPNs, or game servers, set `protocol: udp`:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata:
  name: dns
spec:
  workload: dns
  protocol: udp
  port: 5353
  targetPort: 5353
  shareWith: [shop]    # optional: these Boxes reach dns.BOX:5353 over UDP
  type: NodePort       # optional: every worker opens the port
  nodePort: 30053
```

- **Inside a Box** UDP needs no Service: instances reach each other at `WORKLOAD.BOX` on any port.
- **For TCP and UDP** on the same port, as DNS needs, add two Services of the workload. They can have the same `nodePort`.
- **A NodePort keeps a client with one instance.** All packets from one client address and port go to the same instance, until none passed for 2 minutes, or for 30 seconds if the instance never answered. When the instance goes, as in an update, the client's next packet goes to another one. Clients are spread over the instances in turn.
- **UDP NodePorts always use the worker's proxy**, also in the `kernel` mode. The kernel would keep sending the packets of a busy client to an instance that is gone.
- **At most 4096 clients at once** for each port of a worker. The worker logs when it refuses more.
- **Instances see the worker as the client**, as over TCP.
- **Readiness** is an HTTP check, also for a workload that serves only UDP. Without one, an instance gets packets as soon as it runs.
- **Not over UDP:** an Ingress, because a packet carries no hostname, and `kt port-forward`.
- **ufw** needs its own rule: `ufw allow 30053/udp`. `--open-nodeports` opens the range for both when a worker is installed; on one that is installed already, add `ufw allow 30000:32767/udp`.

Update the workers before you use it. A worker of an older version ignores UDP Services.

## Ingress (public) and TLS

An Ingress maps a public hostname/path to a Service and handles TLS.

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Ingress
metadata:
  name: notes
spec:
  host: notes.lab.example
  path: /
  service: notes
  tlsRef: notes-tls
```

**A hostname with its path belongs to one Box.** An apply that takes one which another Box has is refused, also as a dry run or a rollback. It is free again when that Box gives it up or is deleted. Boxes can share a hostname with different paths, such as `/` and `/api`. Boxes that already share the same one from before this check keep it, and `kt describe box` warns about it, because requests can go to either.

### Installing Traefik

Traefik serves **every** Ingress of every Box. Install it once from an operator's machine:

```sh
kt setup traefik                     # host ports 80 and 443
kt setup traefik --http-port 8080 --https-port 8443
kt setup traefik --print             # print the manifest without applying it
```

- Traefik runs in the system Box `traefik` (operators only), on `master-worker-node` if the cluster has one, and on [other nodes that you name](#an-entrance-that-survives-a-lost-node).
- The worker running Traefik opens the HTTP and HTTPS ports on its address and forwards them to Traefik with a PROXY protocol header, so Traefik's logs record the real client address. Point the DNS of every Ingress host at that worker's address.
- Traefik reads its routes from the master (`GET /api/v1/ingress/traefik`, Traefik's HTTP provider, mTLS with an `ingress` role identity that may only read those routes). New Ingresses, changed backends, and new certificates take effect without a restart, within a few seconds.
- Safe to rerun: the identity and ports from the previous install are kept, and an unchanged Box restarts nothing. If the API in your context uses a loopback address, pass `--master-url https://ADDRESS:9433`.

### Choosing or changing the Traefik ports

`kt setup traefik` serves HTTP on host port `80` and HTTPS on `443` of the worker running Traefik. Use `--http-port` and `--https-port` to pick other ports, for example when something else on that worker already uses 80/443:

```sh
kt setup traefik --http-port 8080 --https-port 8443
```

To change the ports of a Traefik that is already installed, run the same command again with the new ports. Nothing else changes: the identity and routes are kept, the `traefik` Box gets a new revision, and the worker closes the old ports and opens the new ones. A port you leave out keeps its current value, so `kt setup traefik --https-port 8443` changes only HTTPS. To go back to the defaults, pass them explicitly: `--http-port 80 --https-port 443`.

Check the result:

```sh
kt get services -b traefik        # the web and websecure Services and their host ports
curl -I http://WORKER-ADDRESS:8080/ -H 'Host: notes.lab.example'
```

Then let the traffic through to the new ports:

- **Host firewall:** the installer opens only the API port (and NodePorts with `--open-nodeports`), not the Traefik ports. With ufw on the worker running Traefik (`master-worker-node`, usually the master host):

  ```sh
  sudo ufw allow 8080/tcp comment 'Kontiner Traefik HTTP'
  sudo ufw allow 8443/tcp comment 'Kontiner Traefik HTTPS'
  sudo ufw delete allow 80/tcp     # the old ports, if they were opened
  sudo ufw delete allow 443/tcp
  ```

- **Router or cloud:** forward or allow the new ports to that worker's address (a port forward on the router, a security group rule in the cloud). You can also keep public ports 80/443 and forward them to the new host ports, for example public `443` → worker `8443`, so URLs need no port number.

- **Redirect to HTTPS:** for a host with `tlsRef`, Traefik redirects HTTP to `https://HOST/` without a port, that is to 443. With another HTTPS port, either forward public 443 to it as above, or use URLs with the port (`https://notes.lab.example:8443/`).

Use `--print` to see the manifest with the chosen ports without applying it.

### TLS

`tlsRef` is the name of a Kontiner Secret in the same Box, with the keys `tls.crt` and `tls.key` (PEM). If the source is Vault, the plugin syncs that pair into the Secret store.

- A host with a certificate is served over HTTPS, and HTTP for that host is redirected (301) to HTTPS.
- A host without `tlsRef` is served over HTTP only.
- If the Secret does not exist, the master creates it with a **self-signed** certificate (ECDSA P-256, valid one year) for every host that uses that `tlsRef`, and logs it. Browsers warn about it, so it is a placeholder: replace it with a trusted certificate by writing the Secret (`tls.crt`/`tls.key`) yourself or letting the Vault plugin sync it. Any such write replaces the generated Secret, and the master never touches it again. While the Secret is still the generated one, the master renews it 30 days before it expires and when a new host joins the `tlsRef`. Its source shows as `self-signed` in the Secret list.
- If the Secret exists but lacks either key, the host is served with Traefik's default certificate and the master logs the reason.

Hostname/path conflicts are validated at apply time.

### Limit requests

`limits` of an Ingress are for **each client address**, so that one client cannot take all that an application can do. Both parts are optional. Without `limits`, nothing is limited.

```yaml
spec:
  host: notes.lab.example
  path: /
  service: notes
  tlsRef: notes-tls
  limits:
    requestsPerSecond: 20   # for long
    burst: 100              # at once after a pause; the same as requestsPerSecond if left out
    requestsAtOnce: 50      # that wait for their answer, with WebSockets and other streams
```

Above a limit, Traefik answers `429` itself, and the application does not see the request. A change takes effect within a few seconds, without a restart.

- **The address is the one that connects to the entrance.** A header such as `X-Forwarded-For` does not change it. The addresses of one IPv6 `/64` network count as one client.
- **Many people can share one address,** such as an office, or a website that calls your API from its server. Set limits well above what those need. Behind a CDN or another proxy, all requests come from its few addresses, so limit there instead.
- **Each Traefik counts for itself.** With [Traefik on more nodes](#traefik-on-more-nodes), a client that reaches all of them can do as much on each.
- **Not limited:** the redirect from HTTP to HTTPS, and connections that send no request. Against a flood that fills the network or the connections of the node, use the protection of your provider.
- Update every master first. An older one refuses a manifest with `limits`.

### Traffic path and isolation

Boxes are isolated from each other on the instance network. Besides [shared Services](#sharing-a-service-with-other-boxes), the only exception is Traefik: every worker's firewall lets the Traefik instance open connections to Ingress backends (the IP:port of instances behind the Service an Ingress refers to), and only to those ports. Other backends and Services without an Ingress stay unreachable from the `traefik` Box.

### Configuration acknowledgement

Every route change raises a generation number. The agent on the worker running Traefik reads from Traefik's API which generation is active, then acknowledges it to the master. A Box rollout with a new Ingress is `Succeeded` once the generation that routes that Ingress is active in every Traefik. An instance that is to stop also waits for this, for at most 15 seconds: see [rollouts](deploy-box.md). Until it stops, the firewall still lets Traefik reach it.

## During a move

A Service's address stays stable when a workload moves to another worker. The old endpoint is removed from the backends before the new instance is published; the new backend appears after readiness.

## An entrance that survives a lost node

With one Traefik, no Ingress works while its node is down. Run it on two or three nodes, and let one address move between them.

### Traefik on more nodes

```sh
kt node ingress worker-a          # worker-a may run Traefik too, beside its applications
kt node ingress worker-b
kt node ingress worker-b --off    # not any more
kt get instances --box traefik    # one on each
```

- Traefik runs once on `master-worker-node`, if the cluster has one, and once on each marked node. The master keeps that number: when a marked node is drained or fenced, its Traefik goes away, and it comes back with `kt node uncordon`.
- Without `master-worker-node` and without a marked node, one Traefik runs on any node. Once a node is marked, Traefik runs only on marked nodes.
- Every Traefik has the same routes and certificates. Each node opens the HTTP and HTTPS ports for its own Traefik only, so a check on the port of a node tells whether that Traefik works.
- New routes count as applied once every ready Traefik on a node that reports has them.
- After an upgrade from a version with a single Traefik, run `kt setup traefik` again. An update then starts the new Traefik on each node before the old one stops. It needs room for one more Traefik (100m CPU, 64Mi memory).

### One address that moves, on your own network

The nodes share a virtual IP with VRRP. [keepalived](https://www.keepalived.org/) does this. It is not part of Kontiner and runs on the hosts:

```
Internet ── public IP on the router ── ports 80 and 443 ── virtual IP 192.168.1.100
                                                            │ held by one node at a time
                                                  Traefik on worker-a, worker-b, ...
```

1. Choose a free address in the LAN of the nodes, outside the range that DHCP gives out. All nodes must be in the same LAN segment.
2. On each node with Traefik, install it (`sudo apt install keepalived curl`) and write `/etc/keepalived/keepalived.conf`, the same on all of them. Change the interface, the address, and the port if Traefik does not use 80:

   ```
   global_defs {
       enable_script_security
       script_user nobody
   }
   vrrp_script traefik {
       script "/usr/bin/curl -s -o /dev/null -m 1 http://127.0.0.1:80/"
       interval 1
       fall 2
       rise 1
   }
   vrrp_instance kontiner {
       state BACKUP
       nopreempt
       interface eth0
       virtual_router_id 51
       priority 100
       advert_int 1
       virtual_ipaddress {
           192.168.1.100/24
       }
       track_script {
           traefik
       }
   }
   ```

3. `sudo systemctl restart keepalived`. `ip -br address` shows the address on one node.
4. Point the DNS of the Ingress hosts, or the port forwarding of the router, at the virtual IP.

What to know about it:

- The check makes a node give the address up also when only its Traefik is down. Any HTTP answer counts, also 404. A Traefik without routes is not ready and gets no connections, so its node does not hold the address.
- The check adds a line per second to Traefik's access log on each node. They have no Ingress name.
- With `nopreempt` the address stays where it is when the other node returns, which saves a second interruption.
- `virtual_router_id` must be unique in the LAN segment.
- The nodes must accept VRRP (IP protocol 112) from each other. With ufw, add `-A ufw-before-input -p 112 -j ACCEPT` before the `COMMIT` line in `/etc/ufw/before.rules`, then run `sudo ufw reload`.
- Open connections break when the address moves. Clients connect again.
- The router is still a single point of failure, and so is its line to the Internet.

Measured on two VMs with a new HTTPS connection every 50 ms, one run each:

| Event | Failed requests | Time with failures |
|---|---|---|
| Traefik replaced on both nodes (an update) | 1 of 497 | one request |
| Traefik killed on the node with the address, while the master was down | 47 of 239 | 2.3 s |
| The node with the address lost power | 46 of 894 | 2.3 s |

In the last run the application had its instances on the other node. For what happens to those on the lost node, see [when a node is gone](deploy-box.md#when-a-node-is-gone).

### At a hosting provider

An address often cannot move with VRRP there. Use the floating IP or the load balancer of the provider, with an HTTP check on port 80 of each node with Traefik.

### While the master is down

Every running Traefik keeps its routes. Workers start nothing without the master, so a Traefik that ends meanwhile, or whose node restarts, returns only with the master. The address moves to a node where Traefik still runs.
