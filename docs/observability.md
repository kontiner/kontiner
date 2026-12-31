# Observability

**Status**: Design. See [DESIGN.md](../DESIGN.md) for details.

Kontiner brings logs and metrics together in Grafana. Prometheus, Grafana Loki, and Grafana run as Kontiner Boxes (OCI containers) with their own storage and retention on named Btrfs volumes, so they can be rebuilt from an empty state.

## Install with one command

`kt setup monitoring` is a built-in Kontiner command and works without installing the Vault plugin.

```sh
kt setup monitoring --master-url https://10.0.0.5:9433
```

This installs the `monitoring` Box: Grafana Loki, Prometheus, and Grafana from public images (no build), each with its own volume (`loki-data`, `prometheus-data`, `grafana-data`, created automatically on apply). Configuration is delivered as workload `files:` (read-only files inside the container). Grafana comes with the Prometheus and Loki datasources and the built-in dashboards in the Kontiner folder. When it finishes, the command prints the Grafana URL (`http://WORKER-IP:30300`), the `admin` user, and its password.

- **Automatic logs.** The `loki` Service is a NodePort (default 30310). As long as the `monitoring` Box has that NodePort, the master tells every worker, and the worker agent ships every instance's logs to Loki through `127.0.0.1:30310` without `kt worker ship-logs`. The shipping position is stored per instance (`loki-checkpoint.json`), so an agent restart or a brief Loki outage only delays shipping.
- **Master metrics.** With `--master-url` (an API address instances can reach and that is listed in the API certificate), Prometheus scrapes the master's `/metrics` with a `monitoring` identity issued by the master (`POST /api/v1/monitoring/credentials`, operators only). Without `--master-url`, the context's server is used, unless it is a loopback address.
- **Grafana on a host name.** `--grafana-host grafana.lab.example` adds an Ingress `grafana` to the Box, so Traefik (`kt setup traefik`, see [networking](networking.md)) serves Grafana at `https://grafana.lab.example/`. Point the host's DNS at the Traefik worker. The certificate comes from the Secret `grafana-tls` in the `monitoring` Box (`--grafana-tls-ref` picks another): while it is missing, the master generates a self-signed one, which you replace by writing `tls.crt`/`tls.key` yourself or syncing them from Vault. The NodePort keeps working alongside it. Reruns keep the host and Secret; `--grafana-host ""` removes the Ingress.
- **Extra metrics endpoints.** `--scrape NAME=HOST:PORT[/PATH]` makes Prometheus scrape your own endpoint too; see [Application metrics](#application-metrics-with-opentelemetry).
- **Prometheus for one other Box.** Only the `monitoring` Box reaches Prometheus: it has no NodePort and no Ingress. `--share-prometheus portal` also lets the instances of the Box `portal`, such as Kontiner Portal's, reach it at `http://prometheus.monitoring:9090`, on any worker and on that port only (a [shared Service](networking.md#sharing-a-service-with-other-boxes)). It names one Box; `"*"` is refused. Reruns keep it; `--share-prometheus ""` ends it. Prometheus has no login and holds the metrics of every Box, so whoever can deploy to the named Box can read them all: give that Box its own deployer identity. Create the Box before you share with it, because the name counts, whoever creates the Box.
- **Safe to rerun.** The Grafana password and the Prometheus identity are read back from the existing Box, so rerunning it without changes restarts nothing. A Kontiner upgrade that bumps image versions rolls the Box when the command is run again. `--print` shows the manifest without applying it.
- `monitoring` is a **system Box**: only operators can read, apply, roll back, delete, or read logs of it. Deployer identities, including ones not limited to specific Boxes, don't see it in `kt get` and are rejected on apply; `kt master user create --role deployer --box monitoring` is rejected.
- The Grafana password and the monitoring identity's key are stored in the Box revision (readable by operators only). Change the password in Grafana if needed; `kt setup monitoring` still prints the initial password.

On a single-machine demo: `MONITORING=1 scripts/setup-demo.sh up`, or `scripts/setup-demo.sh monitoring` on a demo that is already running.

## Logs

- The agent captures each instance's stdout/stderr with a local buffer, a size limit, and retention.
- Logs are shipped to **Grafana Loki** with the index labels `workload`, `worker`, and `box`. The `instance`, `revision`, and `operation` fields use structured metadata. Configure Loki with the TSDB index, schema v13 or newer, and `allow_structured_metadata: true`. [Structured metadata documentation](https://grafana.com/docs/loki/latest/get-started/labels/structured-metadata/)
- `kt logs` shows recent logs straight from the workers through the master, without Loki and without `sudo`. The master forwards the request to the workers running the instances (the worker picks it up with a long poll, because only workers open connections to the master), then merges the answers in time order. By default it shows the latest 100 lines **per instance** (`--limit`), merged in time order, so a busy instance does not push out a quiet one's logs; `--since 10m` limits the time range.

```sh
kt logs notes                        # every instance of the notes Box, each line prefixed with [INSTANCE]
kt logs wk notes                     # every instance of the notes Workload (also: workload, wl)
kt logs ins notes-notes-1a2b3c4d     # one instance (also: instance, inst); IDs from kt get inst -b notes
kt logs notes --since 10m --limit 50
kt logs notes -f                     # follow new lines (--follow) until Ctrl-C
```

  With `-f`/`--follow`, `kt logs` keeps showing new lines, including from instances that just started (rollouts, restarts). Each line appears only once. If the master cannot be reached, `kt logs` retries. `-f` cannot be combined with `--local-dir` or `--loki-url`.

  Operators read every Box; deployers only the Boxes they may use. Instances the master has already deleted cannot be read this way; use Loki. A worker that is not reporting to the master is reported per instance (exit code 1), and lines from the other workers are still shown.

- With `--loki-url` (or `KONTINER_LOKI_URL`), `kt logs` reads history from Loki, including instances that no longer exist. By default it covers the last hour and at most 100 records, shown from oldest to newest. [Loki query API](https://grafana.com/docs/loki/latest/reference/loki-http-api/#query-logs-within-a-range-of-time)

```sh
export KONTINER_LOKI_URL=https://loki.example.internal
kt logs notes --since 1h --limit 100
kt logs ins inst-018 --since 20m
```

### When the master or Loki is unavailable

A Loki query reports the failure and exits with a nonzero code. Without the
master, logs that are still stored can be read directly on the worker that
owns them (as root) from the instance directory:

```sh
sudo kt logs --local-dir /var/lib/kontiner/instances/inst-018/logs --since 1h
```

### Retention and secrets

The worker buffer rotates by size and segment count. The default buffer limit
is five segments of about 1 MiB per instance. Loki history follows the
deployment's retention policy. Enable retention in the Compactor, set
`limits_config.retention_period`, and keep the Compactor's working directory
on a persistent volume. Local storage can be shorter than Loki's history.
[Loki retention](https://grafana.com/docs/loki/latest/operations/storage/retention/)

Keep secret values out of stdout/stderr, events, manifests, and backups.
Applications read secrets from mounts and avoid dumping configuration,
authentication headers, and debug output that contains credentials. Because
the shipper sends log lines as received, redaction has to happen before the
application writes the log.

### Replaying worker logs

To verify the shipping path from an instance directory that already has
`console.log` and its rotated segments, run this on a Linux worker:

```sh
kt worker ship-logs --log-dir /var/lib/kontiner/logs/inst-018 \
  --loki-url https://loki.example.internal --workload notes \
  --worker worker-a --instance inst-018
```

Add `--follow` to wait for new records and retry with backoff. The
`loki-checkpoint.json` checkpoint is stored in the log directory after Loki
confirms a batch. If a response is lost, a replay may send the batch again. If
logs were already deleted by retention, the command reports the gap and
continues from the oldest segment still available. This command runs
separately from the agent until the instance lifecycle connects log shipping
automatically.

## Metrics

- **Built-in Kontiner exporters** on the master and agents expose domain metrics in Prometheus format: workloads, instances, volumes, moves, operations, the scheduler, the HPA, and ingress generations. They complement the standard node and container metrics.
- Metrics use domain labels (workload, instance, volume, box, revision, operation, worker) so they line up with the dashboards and log correlation.
- **Prometheus** scrapes the master, workers, agents, and NGINX through target discovery from the API.

### Worker exporter and master discovery

The worker endpoint is enabled when the operator gives it a listen address. An
example for Prometheus on the same host:

```sh
kt worker run --metrics-listen 127.0.0.1:9108
```

Scrape `/metrics` for agent status, the CPU available to the agent process, and
local volume generations. For a scraper on another host, use a restricted
private network or a TLS proxy, because this worker listener has no
authentication.

The master handler serves `/metrics` for worker scheduling status, heartbeats,
disk reports, and operation and move counts per phase. The
`/api/v1/metrics/targets` handler returns the list of scrape addresses
configured by the operator. Once the handler is mounted on the master API, set
`http_sd_configs.url` to that discovery endpoint's address. The master handler
is not mounted on the running API server yet. Observations of workloads,
instances, and ingress generations wait for the status sources to be
integrated.

The agent reads container resource usage from each instance's cgroup v2:
`kontiner_container_cpu_usage_seconds_total` (a counter, `usage_usec` from
`cpu.stat`; Prometheus computes the rate) and `kontiner_container_memory_bytes`
(`memory.current`), labeled `worker`, `workload`, and `instance`. A cgroup that
disappears mid-scrape is skipped without failing the scrape. The master exposes
HPA status: `kontiner_hpa_cpu_utilization_ratio`,
`kontiner_hpa_target_cpu_utilization_ratio`, `kontiner_hpa_replicas`
(`state=current|desired`), and `kontiner_hpa_pending_replicas` (replicas that
cannot be placed), labeled `workload` as `BOX/WORKLOAD`. The worker's
`/metrics` container series are not connected to the executor yet and stay
empty; the HPA gets its CPU samples from the worker's instance reports
instead (see below).

### Application metrics with OpenTelemetry

Kontiner has no sidecars and injects nothing into containers. Run one shared
OpenTelemetry Collector Box instead: applications send metrics to it over OTLP
and Prometheus scrapes it. Save this as `otel.yaml`, with your application Boxes
in the `shareWith` of `collector`:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: { name: otel }
spec:
  members:
    - { kind: Workload, name: collector }
    - { kind: Service, name: collector }
    - { kind: Service, name: metrics }
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata: { name: collector }
spec:
  image: docker.io/otel/opentelemetry-collector-contrib:0.167.0
  args: ["--config=/etc/otel/config.yaml"]
  replicas: 1
  resources:
    requests: { cpu: 100m, memory: 128Mi }
    limits: { cpu: 500m, memory: 256Mi, pids: 64 }
  readiness: { path: /, port: 13133 }
  files:
    - path: /etc/otel/config.yaml
      content: |
        extensions:
          health_check: { endpoint: 0.0.0.0:13133 }
        receivers:
          otlp:
            protocols:
              http: { endpoint: 0.0.0.0:4318 }
        exporters:
          prometheus:
            endpoint: 0.0.0.0:8889
        service:
          extensions: [health_check]
          pipelines:
            metrics:
              receivers: [otlp]
              exporters: [prometheus]
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata: { name: collector }
spec:
  workload: collector
  protocol: http
  port: 4318
  targetPort: 4318
  shareWith: [shop]
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata: { name: metrics }
spec:
  workload: collector
  protocol: http
  port: 8889
  targetPort: 8889
  shareWith: [monitoring]
```

```sh
kt apply -f otel.yaml --wait
kt setup monitoring --scrape otel=metrics.otel:8889
```

In the application's Workload, set `OTEL_EXPORTER_OTLP_ENDPOINT` to
`http://collector.otel:4318`, `OTEL_EXPORTER_OTLP_PROTOCOL` to `http/protobuf`,
`OTEL_SERVICE_NAME`, and `OTEL_TRACES_EXPORTER` and `OTEL_LOGS_EXPORTER` to
`none` (this collector takes only metrics). The image must already contain the
OpenTelemetry SDK or agent.

`--scrape` works for any HTTP metrics endpoint Prometheus can reach. An endpoint
in another Box needs a Service with `shareWith: [monitoring]`, addressed as
`SERVICE.BOX:targetPort`.

- Repeat the flag for more endpoints. The flags of one run replace all earlier
  ones; a run without the flag keeps them, and `--scrape ""` removes them.
- Changing them restarts Prometheus, which leaves a short gap in the metrics.
- Each job scrapes one address. A name with several ready replicas resolves to
  any of them, so expose metrics from a single-replica workload such as the
  collector.
- Labels in the scraped metrics win over Prometheus's own `job` and `instance`
  (`honor_labels`), so scrape only endpoints you trust.

### Autoscaling on CPU

An `Autoscaler` changes the replicas of a Workload between a minimum and a maximum. It is a member of the Box, like a Service:

```yaml
apiVersion: kontiner.io/v1alpha1
kind: Box
metadata: {name: shop}
spec: {members: [{kind: Workload, name: web}, {kind: Autoscaler, name: web}]}
---
apiVersion: kontiner.io/v1alpha1
kind: Autoscaler
metadata: {name: web}
spec:
  workload: web
  minReplicas: 2
  maxReplicas: 10
  targetCPUUtilization: 0.7   # of the CPU request; 0.7 is the default
```

```sh
kt get autoscalers            # bounds, current replicas, measured CPU, and target
```

- **Without an Autoscaler nothing scales.** The workload has exactly `replicas`.
- **The workload** is in the same Box, has a CPU request and no volumes, and is not `mode: global`. It has at most one Autoscaler.
- **`replicas` is where it starts,** within the minimum and maximum. Applying the same manifest again keeps the current count. A changed `replicas` applies as given.
- **`replicas: 0` stops the workload.** The Autoscaler does not start it.
- **Removing the Autoscaler stops nothing.** The workload keeps its current count until you change `replicas`.

How it decides, every 15 seconds:

- Utilization = CPU used / CPU requested, over the ready replicas that have a measurement. The new count = the current one × utilization / target, rounded up. Within 10% of the target nothing changes.
- **Up** at once. Replicas without a measurement, or not ready, count as idle, so a missing measurement never adds one.
- **Down** only with a measurement of every replica, all ready, and no rollout. It takes the highest count that the last 5 minutes asked for, and waits 3 minutes after the last change. So nothing goes down in the first 5 minutes of a workload, or after a restart of the master.
- A changed minimum or maximum applies at once.
- Replicas that find no room are reported as pending capacity.

Each change is a new Box revision by `system:autoscaler`, which only starts or stops instances. A Box with an operation in progress waits for that to end.

#### The `scaling` key goes away

The first release from February 2027 refuses it. Until then, an apply with it works and gives a warning.

The `scaling` key of a Workload still works, and `kt apply` warns about it. A later release refuses it.

| In the Workload | Instead |
| --- | --- |
| `scaling: {mode: horizontal, …}`, or only bounds | An Autoscaler. The warning of `kt apply` shows the one to add. |
| `scaling: {mode: manual}` | Nothing: remove it. |
| `scaling: {mode: verticalRecommend}` | Nothing: remove it. [Recommendations](#recommendations-for-cpu-and-memory) are for every workload. |

Moving to an Autoscaler replaces no instances and keeps the current count.

**Workloads without the key used to scale by default,** between 1 and 2 replicas. That ends. After an upgrade of the master they go on until the Box is next applied, and `kt describe box NAME` names them. The apply keeps the current count. To keep the scaling, add an Autoscaler.

### Recommendations for CPU and memory

Kontiner measures every workload, except the runs of CronJobs, and recommends requests and limits for it. Nothing is applied: change the manifest if you agree.

```sh
kt describe workload web --box shop
```

```
Recommendation, from the last 7 days:
  requests: {cpu: 120m, memory: 120Mi}
  limits: {memory: 120Mi}
  - cpu p90 0.100 cores + 15% headroom
  - memory peak 100 MiB + 20% headroom
```

It appears after a day of measurements. Every 30 minutes the master keeps what the busiest instance used:

- **CPU request:** 90% of the half hours stayed below it, plus 15%. Short peaks do not count. At least 10m.
- **Memory request:** the highest use, plus 20%. At least 16Mi. Cached files that the kernel can drop do not count.
- **After an out-of-memory kill** the measured use is too low, because the limit capped it. So the request becomes at least 1.2 times the limit, and the limit 1.5 times.
- **CPU limit:** 1.5 times higher when it stopped the instances in more than 10% of the time.
- **Without a memory limit** the request is the cap, so a limit is recommended too.
- **Close enough:** a difference of up to 10%, with the same limits, is not worth a change.

Kills and throttling under the old limits no longer count once you change them. A restart of the master loses at most the current half hour. The workers must be as new as the master: an older one does not report what this needs.

The numbers are also in `GET /api/v1/workloads`, in `ListWorkloads` of the SDK, and as the metrics `kontiner_vertical_cpu_cores` and `kontiner_vertical_memory_bytes` (`bound=request|limit`, `source=current|recommended`), and `kontiner_vertical_resize_recommended`, on the scaling dashboard.

[Prometheus metric format](https://prometheus.io/docs/instrumenting/exposition_formats/) · [HTTP service discovery](https://prometheus.io/docs/prometheus/latest/http_sd/)

### Boxes, workloads, and instances

The master exports what it records, so `kt setup monitoring` (which scrapes
only the master) shows every Box, workload, and instance with no worker
scraping:

| Metric | Labels | Meaning |
|---|---|---|
| `kontiner_box_revision` | `box`, `state=desired\|succeeded` | The Box's desired revision and its last successful one |
| `kontiner_workload_replicas` | `box`, `workload`, `state=desired\|running\|ready` | Replicas |
| `kontiner_workload_resources` | `box`, `workload`, `resource=cpu\|memory`, `bound=request\|limit` | Per replica, in cores and bytes |
| `kontiner_instance_info` | `box`, `workload`, `instance_id`, `worker`, `revision`, `phase` | One series per instance (value 1) |
| `kontiner_instance_cpu_cores` | `box`, `workload`, `instance_id` | CPU cores used over the worker's last report interval |
| `kontiner_instance_memory_bytes` | `box`, `workload`, `instance_id` | Memory used (`memory.current`) at the worker's last report |
| `kontiner_worker_host_cpu_used_cores`, `kontiner_worker_host_cpu_cores` | `worker` | CPU cores in use on the whole host, and how many it has |
| `kontiner_worker_host_memory_used_bytes`, `kontiner_worker_host_memory_bytes` | `worker` | memory in use on the whole host, without what the kernel can free, and how much it has |
| `kontiner_worker_disk_size_bytes` | `worker` | size of the filesystem of the worker's data directory |
| `kontiner_volume_used_bytes`, `kontiner_volume_limit_bytes` | `worker`, `volume` | what a volume uses, and its limit if it has one; only where the worker's Btrfs has quotas on |
| `kontiner_volume_standby_copied_timestamp_seconds` | `worker`, `volume` | when the volume was as its copy on the [standby node](deploy-box.md#keep-a-copy-on-another-node) (`worker`) is; no sample without a copy |
| `kontiner_volume_standby_late` | `worker`, `volume` | 1 when there is no copy, or none of the last 5 minutes: alert on `kontiner_volume_standby_late == 1` |

The instance label is `instance_id` because Prometheus sets `instance` to the
scrape target. CPU and memory come from the workers' instance reports, the
same samples the HPA uses. Workers older than the master report CPU only.

### Instance events

The worker writes what happens to an instance into its log, as an `event`
stream next to `stdout` and `stderr`:

```
2026-12-17T10:00:01.000Z event: started: image registry.example/web@sha256:…, revision 4, on worker-1
2026-12-17T10:00:03.000Z event: ready
2026-12-17T10:20:00.000Z event: killed: out of memory (limit 256Mi; killed by SIGKILL)
2026-12-17T10:25:00.000Z event: stopping: SIGTERM, then SIGKILL after 30s
2026-12-17T10:25:01.000Z event: stopped (exited with code 0)
```

The master also keeps the last out-of-memory kill of each workload, after the
instance is replaced. `GET /api/v1/workloads` returns it as `lastOOM`, which is
left out when there was none:

```json
{"instance": "shop-web-1a2b3c4d", "node": "worker-1", "revision": 4, "reportedAt": "2026-12-17T10:20:01Z"}
```

`reportedAt` is when the master first heard of it, so a worker that was cut off
reports it late. A kill is lost when the agent restarts before it reports it, or
when the master forgot the instance in the meantime, for example because its
node was fenced. Master and worker must both be new enough, and the worker needs runc 1.1 or
later: an earlier one removes the evidence, and the kill looks like any SIGKILL. The history of a
CronJob shows `killed: out of memory` as the reason of the run instead.

`event: failed to start: …` explains an instance that never ran (an image
that cannot be pulled, an unknown user, a volume). Events reach `kt logs` and
Loki like the rest of the log. In Loki, select them with
`{box="shop"} |~ "^\\S+ event: "`.

### Traffic and latency

Traefik writes its access log as JSON. The workers ship it to Loki like any
instance log, so traffic needs no extra scrape target. Each Ingress appears as
`ServiceName="BOX_INGRESS@http"`, with `DownstreamStatus` and `Duration` (in
nanoseconds). The dashboards compute request rate, 5xx ratio, and p50/p95/p99
latency per Ingress from it.

## The Prometheus and Grafana Box

The [observability Box](../examples/observability/README.md) example provides the images, manifest, volumes, Prometheus retention, and Grafana datasource provisioning.

## Grafana dashboards

The Grafana image in the [observability Box](../examples/observability/README.md)
provisions the built-in dashboards into the **Kontiner** folder at startup
(read-only, from the image, not from the data volume), so they appear even when
Grafana starts from an empty volume. Every dashboard uses the provisioned
datasources `kontiner-prometheus` and `kontiner-loki`. Dashboard and panel
titles are currently in Indonesian.

| UID | Contents |
|---|---|
| `kontiner-cluster` | Active agents, schedulable workers and those cordoned/draining/fenced, scrape targets down, heartbeat age, free disk, CPU, allocated capacity |
| `kontiner-workloads` | Pick a Box, workload, and instance. Counts, a table of every workload (replicas, CPU and memory against requests and limits) and of every instance (worker, revision, phase, CPU, memory), CPU and memory per workload and per instance, failed instances, traffic and latency per Ingress, instance events, logs. Rollouts and failed instances are marked on the graphs |
| `kontiner-volumes` | Running/failed/succeeded moves, moves per phase, volume generations, volume usage |
| `kontiner-ingress` | Services without backends (503), ingresses behind on generation, ready backends, configuration generation, then requests, 5xx ratio, latency, and status codes per Ingress from the Traefik access log |
| `kontiner-scaling` | CPU utilization against the HPA target, HPA replicas, container CPU and memory |
| `kontiner-control-plane` | etcd leader, leader changes, DB size, active operations and per phase, API requests |
| `kontiner-logs` | Historical Loki logs per workload |
| `kontiner-vault-demo` | Env verification at startup and applied or pending Vault syncs for the `vault-demo` Box |

Dashboard definitions live in `internal/dashboards` (the single source). The
JSON files in `examples/observability/dashboards/` are generated from it with
`go test ./internal/dashboards -update`. The tests reject files that are out of
sync, panels that use metrics that are neither exported nor planned, and
exported metrics that appear on no dashboard.

Some panels use metrics that are not exported yet (recorded in
`dashboards.Planned` with their tickets, for example KON-4.4 for workloads,
ingress, and the API; KON-4.7 for cgroups and the HPA). Those panels'
descriptions automatically name the metric and ticket they wait for, so "No
data" on such a panel is expected, not a provisioning failure. The etcd panels
need a scrape of the etcd metrics endpoint.

For Grafana outside the Box, [Kontiner Logs](grafana/kontiner-logs.json) can be
imported by hand (choose the Loki datasource when asked). Its UID is the same
as the provisioned dashboard, so use one or the other, not both.
[Importing Grafana dashboards](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/import-dashboards/) · [Dashboard provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/#dashboards)

After bootstrapping, check the **Kontiner** folder. Each panel's data depends
on metrics or logs having reached the datasource. Alerting can be added on top
of the Prometheus metrics as the deployment needs.

To see **Kontiner / Demo Vault**, run
`MONITORING=1 VAULT_DEMO=1 scripts/setup-demo.sh up`. Open the **Kontiner**
folder in Grafana and pick a time range that covers the demo's startup. The
panels read Loki history. Successful sync logs appear when Kontiner stores a
new version, while env check results appear when an instance is created. For a
demo stack that is already running, `up` rebuilds `kt` and updates the
dashboards and operator with the same flags.
