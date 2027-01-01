# Tenant API for test clusters

Use a separate test cluster. Upgrade the master and every worker together before trying this branch. Do not host mutually untrusted customers on it. The network, quotas and certificate lifecycle still need live acceptance tests.

## Identify callers

Issue identities on the master. Keep the Platform private key in the hosting service.

```sh
kt master user create cargo --role platform --out ./cargo
kt master user create alice --role tenant-admin --tenant red --out ./alice
kt master user create ci --role tenant-deployer --tenant red --out ./ci
```

Use the private HTTPS listener. Tenant certificates bind the caller to one tenant. Platform chooses the tenant on each request. Its routes exclude node management and system Boxes. Operators retain their cluster-wide privileges.

| Caller | Tenant routes |
| --- | --- |
| Operator | Set and read quotas |
| Platform | Set quotas, manage tenant Boxes, credentials and configuration, retire unused tenant volumes |
| Tenant admin | Manage Boxes, their limits, Secrets and Configs within the named tenant |
| Tenant deployer | Apply and roll back manifests, read Box status, limits, operations, logs, instances, volumes and quota usage |

A deployer can change the code that runs. Give that role only to people trusted with the data available to the application.

## Create a tenant and set its quota

With an SDK client using the Platform certificate, create a scoped client and make the tenant with its quota. Check each returned error before proceeding.

```go
red, err := client.ForTenant("red")
if err != nil { return err }
_, err = red.CreateTenant(ctx, sdk.TenantQuota{
    CPUMillis: 2000, MemBytes: 4 << 30, StorageBytes: 40 << 30,
    Boxes: 8, Instances: 12, Operations: 2,
})
if err != nil { return err }
status, err := red.TenantUsage(ctx)
if err != nil { return err }
fmt.Println(status.Quota, status.Used)
```

This uses POST and GET on `/api/v1/tenants/red/quota`.

- **`CreateTenant` (POST) never changes a tenant that exists.** It answers `409` then, `ErrConflict` in the SDK. That can be the tenant of the same call, if the answer to a first attempt was lost. Update every master first: an older one answers `405`, `ErrIncompatible` in the SDK.
- **`SetTenantQuota` (PUT) replaces the whole quota,** and makes the tenant if it is missing.

**Zero and omitted fields mean unlimited.** Quotas count desired limits at maximum replica count, one run per job and retained volume sizes. Active Box operations count toward the operations limit on apply. Lowering a quota leaves running instances alone. Give every capped resource an explicit limit. Use `SetBoxLimits` and `GetBoxLimits` for individual Boxes.

Use `red.Apply` with logical names such as `web`. The master qualifies Box names, volume names and service sharing targets. Answers use logical names too, also in messages and instance IDs. Names that already have the form `ktn-red--web` are refused. A service named `db` shared by Box `data` is available as `db.data` inside that tenant. Services of `type: NodePort` or `HostPort` are refused: use an Ingress. A hostname belongs to one tenant across all paths. Tenant images use Box pull Secrets or anonymous registry access, including on cache hits. While the registry is down, a cached image still starts for a Box that this registry has already let read it on that worker. A refusal ends that. Boxes without a tenant start cached images without asking the registry.

The existing default namespace keeps its storage keys. Reserve names of the form `ktn-red--web` for the control plane. Check for existing names in that format before upgrading. Tenant names are lowercase DNS labels up to 32 characters without consecutive hyphens. The complete prefixed Box or volume name must fit in 63 characters. The default tenant continues using the original API.

## What a tenant's instances reach

Instances of a tenant reach their own Box, Services shared within the tenant, and the internet, except port 25. They do not reach workers, except for the HTTPS entrance, private networks or metadata addresses. They have no IPv6.

Connections to the internet come from the address of the worker. If a firewall trusts the workers, name what it protects: with `--platform-addresses` on every master, tenants reach only port 443 there. The IPv4 addresses that the masters advertise are always included, but not those behind a DNS name.

```sh
KONTINER_MASTER_EXTRA_ARGS=--platform-addresses 203.0.113.20,198.51.100.0/28
```

An application can call its own hostname, and every other hostname that the ingress controller serves: port 443 of the workers that run it is open to tenants. Port 80 is not, so use `https://` in the application. If the ingress controller has another port for HTTPS, workers stay closed to tenants. An Ingress that only your own network should reach needs its own login, since tenants reach it too.

Images follow the same limits, because the worker fetches them. An image of a tenant comes only from a registry on the public internet, on any port, or from port 443 of a worker, a master, or an address in `--platform-addresses`. This also holds where a registry redirects to. Another address fails before anything is sent, with `images of tenants come from there only if an operator allows it`.

If tenants use a registry with a private address, name it in `<data-dir>/registry-tenant-hosts` on **every worker**, before you upgrade. Write one `HOST` for port 443, or `HOST:PORT`, on each line, as in the names of the images. A registry that sends clients to another private host, such as a token server or an S3 storage, needs that host too. Changes need no restart.

```text
registry.lab.example:5000
```

A worker that reaches registries through a proxy (`HTTPS_PROXY`) cannot see where the proxy connects to. Make the proxy refuse private addresses, and name it in this file if its own address is private.

## Manifest additions

Set `spec.labels` on the Box, for example `{project: shop, environment: staging}`. Labels follow revisions. They grant no permissions.

A `Job` member uses the CronJob controller without a schedule. Use a unique job name for each migration. A finished run stays finished across reconciliation and history pruning. Removing the job and adding it again may start another run. Make the migration idempotent.

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: {name: migrations}
spec:
  labels: {project: shop, environment: staging}
  members: [{kind: Job, name: schema-v2}]
---
apiVersion: kontiner.io/v1alpha1
kind: Job
metadata: {name: schema-v2}
spec:
  job:
    image: registry.example.org/shop/migrate:v2
    resources:
      requests: {cpu: 100m, memory: 64Mi}
      limits: {cpu: 500m, memory: 128Mi, storage: 1Gi}
```

## Wildcard HTTPS

Run `scripts/renew-wildcard.sh` daily on the operator host with Certbot, OpenSSL, and an installed DNS authenticator that accepts a credentials file. Set `KONTINER_ZONE` to the application zone, `KONTINER_EMAIL` to the ACME contact, `KONTINER_DNS_PLUGIN` to the installed plugin name such as `dns-cloudflare`, `KONTINER_DNS_CREDENTIALS` to a mode 0600 credentials file and `KONTINER_KT` to the absolute path of kt. Verify the operator context before running it. Running the script accepts the ACME terms and requests a real certificate. Confirm the zone and provider first.

Set `tlsRef: platform-wildcard` on matching Ingresses. The key stays in the Traefik system Box. The master verifies the key pair, validity period and hostname before handing it to the ingress controller.

## Volume deletion

Deleting a Box keeps its volumes. After the retention period and explicit authorization, an operator or scoped Platform client can call `DeleteVolume(ctx, name)`. HTTP 202 means deletion was queued. An active reference, standby, move, missing worker identity or ambiguous copy blocks deletion. The worker checks the immutable volume ID and the writer lock. The master releases the size reservation after acknowledgement and keeps the name retired permanently. Backups have their own retention policy.

## Acceptance before customer use

Test two tenants on different nodes and on the same node. Check service sharing, private and metadata destinations, port 25, DNS, ingress, image permissions, concurrent quota changes and rollback. Test restore fencing and volume deletion on disposable data. Verify certificate issuance, renewal and the certificate actually served over HTTPS. Keep customer access disabled until the isolation review and operational tests are complete.
