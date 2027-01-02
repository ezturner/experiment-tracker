# Observability: Prometheus, HAProxy, Grafana & Alerting

`trk-server` ships a native, zero-dependency Prometheus Text Exposition Format (`0.0.4`) exporter alongside its health and JSON diagnostics endpoints.

---

## 1. Operational Endpoints Overview

| Endpoint | Default Listener | Auth When `TRK_TOKEN` Is Set | Purpose |
| --- | --- | --- | --- |
| `GET /livez` | Main (`--listen`, `:8080`) | Unauthenticated | Kubernetes `livenessProbe`; static `"ok"` verifying the HTTP event loop is responsive. |
| `GET /readyz` | Main (`--listen`, `:8080`) | Unauthenticated | Kubernetes `readinessProbe` and HAProxy backend check (`runs.ping()` against the catalog only, preventing a transient object-store outage from draining all router backends simultaneously). |
| `GET /v1/stats` | Main (`--listen`, `:8080`) | Unauthenticated | Human- and CLI-friendly JSON snapshot of mode, version, store identity, engine counters, query cache, and SSE watch stats. |
| `GET /metrics` | Dedicated (`--metrics-listen`, e.g. `:9090`) **or** opt-in main (`--expose-metrics` / `TRK_METRICS=1`) | Unauthenticated on `--metrics-listen`; **Bearer/Basic token required** on `--listen` | Prometheus Text Exposition Format `0.0.4` (`text/plain; version=0.0.4; charset=utf-8`). |

---

## 2. Listener Configuration & Security Model

By default, `/metrics` is **disabled** (`404 NotFound`) on the public `--listen` socket so operational telemetry is never accidentally exposed on a public Ingress. Choose between two deployment patterns:

### Pattern A: Dedicated Internal Scrape Listener (Recommended for Kubernetes & Production)

Bind `--metrics-listen` (`TRK_METRICS_LISTEN`) to a separate port reachable only inside your private cluster or monitoring network:

```sh
trk serve \
  --mode cluster \
  --listen 0.0.0.0:8080 \
  --metrics-listen 0.0.0.0:9090 \
  --token "$TRK_TOKEN"
```

- **Strict route isolation:** The `--metrics-listen` socket serves **only** `GET /metrics`. Requests to `/v1/*`, `/livez`, `/readyz`, or non-`GET` methods return `404` / `405`.
- **Public port stays closed to scrapers:** `GET :8080/metrics` continues returning `404`, so HAProxy, Ingress, and Gateway API routes on `:8080` never expose Prometheus metrics externally.
- **Network isolation:** Pair `:9090` with a Kubernetes `NetworkPolicy` permitting ingress on TCP `9090` solely from the `monitoring` namespace (Prometheus / VictoriaMetrics / Grafana Alloy pods).
- **Graceful shutdown:** `Running::stop` drains and closes both listeners concurrently before sealing live tails and releasing the store lock.

### Pattern B: Single-Port Mode (`--expose-metrics` / `TRK_METRICS=1`)

For local workstations, Docker Compose, or single-port PaaS environments where binding a second port is inconvenient, enable `/metrics` on the main `--listen` port:

```sh
TRK_METRICS=1 TRK_TOKEN="$TRK_TOKEN" trk serve --mode sqlite --listen 0.0.0.0:8080
# or via CLI flag:
trk serve --mode file --listen 127.0.0.1:8080 --expose-metrics
```

- **Authenticated when `--token` (`TRK_TOKEN`) is set:** Unauthenticated `GET /metrics` requests on `:8080` return `401 Unauthorized` (`WWW-Authenticate: Bearer`). Prometheus must present `Authorization: Bearer <TRK_TOKEN>` (or HTTP Basic auth with password `<TRK_TOKEN>`).
- **Loopback CSRF protection when `--token` is unset:** On `127.0.0.1`, `guard::check` enforces localhost `Host` and `Origin` checks identically to `/v1/*`.
- Boolean environment values accepted by `TRK_METRICS`: `1`, `true`, `yes`, `on` (and `0`, `false`, `no`, `off` to disable).

### Label Cardinality & Data-Privacy Guarantees

`trk-server` enforces strict TSDB cardinality hygiene in `crates/trk-server/src/metrics.rs`:

1. **Matched route templates only:** The HTTP metrics middleware extracts `axum::extract::MatchedPath` (for example, `/v1/projects/{project}/runs/{run}/batches`). Unrouted `404` paths and static UI fallbacks map to `route="unmatched"`, while unknown `/v1/*` paths map to `route="/v1/{*rest}"`.
2. **Zero tenant data in `/metrics`:** Project slugs, run names, metric names, upload tokens, and query parameters **never** appear in Prometheus labels.
3. **Normalized verbs & bounded maps:** Non-standard HTTP methods collapse to `method="OTHER"`, and internal route/status tables enforce hard defensive caps (`256` routes, `64` statuses per route/method).

---

## 3. Complete Metric Catalog

### Process & Build Metadata

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `trk_build_info` | `gauge` | `version`, `mode` | Constant `1` carrying the `trk` binary version and active storage mode (`file`, `sqlite`, `local`, `cluster`). |
| `trk_uptime_seconds` | `gauge` | — | Elapsed wall-clock seconds since this server instance started. |

### HTTP API Traffic & Latency

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `trk_http_requests_total` | `counter` | `method`, `route`, `status` | Total HTTP requests completed on the main listener (including `401`/`403`/`412` guard rejections). |
| `trk_http_request_duration_seconds_bucket` | `histogram` | `method`, `route`, `le` | Cumulative request latency buckets (`0.005`, `0.01`, `0.025`, `0.05`, `0.1`, `0.25`, `0.5`, `1.0`, `2.5`, `5.0`, `10.0`, `+Inf` seconds). |
| `trk_http_request_duration_seconds_sum` | `histogram` | `method`, `route` | Total cumulative request handling time in seconds (`10 ns` resolution). |
| `trk_http_request_duration_seconds_count` | `histogram` | `method`, `route` | Total observations recorded in the latency histogram. |

### Query Singleflight & Result Cache

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `trk_queries_computed_total` | `counter` | — | Metric queries executed against storage (leader tasks on cache misses). |
| `trk_queries_joined_total` | `counter` | — | Identical concurrent metric queries coalesced onto an in-flight leader computation. |
| `trk_queries_cached_total` | `counter` | — | Metric queries answered directly from the snapshot-pinned in-memory Arrow IPC cache. |
| `trk_queries_listed_total` | `counter` | — | Run metric-catalog listings executed when the snapshot contents cache missed. |
| `trk_query_cache_bytes` | `gauge` | — | Current weighted memory footprint of cached query results, in bytes. |

### SSE Watch Control Plane

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `trk_watch_active_streams` | `gauge` | — | Currently open `POST /v1/watch` and `GET /v1/projects/{project}/runs/{run}/stream` SSE streams. |
| `trk_watch_events_sent_total` | `counter` | — | Total SSE events (`hello`, `run_tick`, `fleet_patch`, `tables_changed`, `draining`) delivered. |
| `trk_watch_ticks_sent_total` | `counter` | — | Total `RunTick` invalidation events delivered across all watch streams. |
| `trk_watch_fleet_patches_sent_total` | `counter` | — | Total `FleetPatch` delta events delivered across fleet watch streams. |
| `trk_watch_lagged_total` | `counter` | — | Internal broadcast channel lag recoveries (automatically healed via `Dirty::ALL` / fleet resync). |

### Storage Engine & Segment I/O

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `trk_engine_hot_runs` | `gauge` | — | Number of runs currently resident in the storage engine's hot working set. |
| `trk_engine_live_bytes` | `gauge` | — | Current unsealed in-memory live ring usage, in bytes. |
| `trk_engine_live_ring_capacity_bytes` | `gauge` | — | Configured live ring capacity (`--live-ring-mib`), in bytes. |
| `trk_engine_wal_bytes` | `gauge` | — | Total on-disk size of active local write-ahead log segment files, in bytes. |
| `trk_engine_wal_files` | `gauge` | — | Number of active local write-ahead log segment files on disk. |
| `trk_engine_batches_total` | `counter` | — | Total metric batches appended to the storage engine. |
| `trk_engine_points_total` | `counter` | — | Total scalar data points appended to the storage engine. |
| `trk_engine_group_commits_total` | `counter` | — | Total WAL group-commit flushes completed. |
| `trk_engine_seals_total` | `counter` | — | Total live-tail seal operations producing immutable Parquet segments. |
| `trk_engine_compactions_total` | `counter` | — | Total background segment compactions completed. |
| `trk_engine_range_reads_total` | `counter` | — | Total byte-range reads issued against local disk or S3/GCS/Azure segment storage. |
| `trk_engine_range_bytes_total` | `counter` | — | Total bytes transferred via segment range reads. |
| `trk_engine_tile_cache_bytes` | `gauge` | — | Current weighted memory footprint of decoded metric tiles (`--cache-mib`), in bytes. |

### Concurrency Admission Semaphores

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `trk_ingest_permits_available` | `gauge` | — | Free permits in the batch ingest admission pool (capacity `1024`). |
| `trk_watch_permits_available` | `gauge` | — | Free permits in the SSE watch stream admission pool (capacity `2048`). |

---

## 4. HAProxy Cluster Router Metrics (`:8404/metrics`)

In `cluster` mode, HAProxy 3.2 routes run-scoped writes and single-run streams via consistent hashing across two dedicated backend pools (`trackers` for API/ingest/queries, and `trackers_watch` for long-lived SSE streams).

HAProxy 3.2 includes a compiled-in Prometheus exporter (`prometheus-exporter`) that can be exposed on an internal management frontend (`:8404/metrics`) without sidecar containers:

```haproxy
frontend metrics
    bind :8404
    mode http
    http-request use-service prometheus-exporter if { path /metrics }
    http-request return status 404
```

> **Security:** Keep port `8404` off the public `Service` and `Ingress` resources—expose it only to in-cluster Prometheus scrapers alongside `trk-server`'s `:9090` port.

Key HAProxy metrics used by the bundled dashboard and alerts:

- `haproxy_backend_active_servers{proxy=~"trackers|trackers_watch"}` — healthy tracker replicas passing `GET /readyz`.
- `haproxy_backend_status{proxy=~"trackers|trackers_watch",state="UP"}` — `1` when the backend pool is `UP`, `0` otherwise.
- `haproxy_backend_current_sessions{proxy=~"trackers|trackers_watch"}` — active connections (isolating SSE watch fan-out from ingest budgets).
- `haproxy_backend_current_queue{proxy=~"trackers|trackers_watch"}` — requests queued waiting for a `maxconn` slot.
- `haproxy_backend_http_responses_total{proxy=~"trackers|trackers_watch",code="..."}` — response rate by HTTP status class (`2xx`, `4xx`, `5xx`).
- `haproxy_backend_response_time_average_seconds{proxy=~"trackers|trackers_watch"}` — rolling average backend response time.

---

## 5. Scraping with Prometheus

### Option 1: Prometheus Operator (`ServiceMonitor` & `PrometheusRule`)

Apply the alert rules directly:

```sh
kubectl -n monitoring apply -f deploy/monitoring/prometheus-alerts.yaml
```

Example `PodMonitor` / `ServiceMonitor` scraping the dedicated `:9090` port on tracker pods and `:8404` on router pods:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: experiment-tracker
  namespace: experiments
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: experiment-tracker
  podMetricsEndpoints:
    - port: metrics        # trk-server --metrics-listen 0.0.0.0:9090
      path: /metrics
      interval: 15s
    - port: router-metrics # optional HAProxy :8404
      path: /metrics
      interval: 15s
```

### Option 2: Standalone `prometheus.yml` Static Scrape Config

**Scraping dedicated `--metrics-listen` (`:9090`) and HAProxy (`:8404`):**

```yaml
rule_files:
  # When using standalone Prometheus (without Prometheus Operator), extract `spec.groups`
  # from deploy/monitoring/prometheus-alerts.yaml into a standard rules file.
  - /etc/prometheus/trk-alerts.rules.yml

scrape_configs:
  - job_name: experiment-tracker
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets:
          - tracker-0.internal:9090
          - tracker-1.internal:9090

  - job_name: experiment-tracker-router
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets:
          - tracker-router.internal:8404
```

**Scraping single-port `TRK_METRICS=1` (`:8080`) with `TRK_TOKEN`:**

```yaml
scrape_configs:
  - job_name: experiment-tracker
    scrape_interval: 15s
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/secrets/trk_token
    static_configs:
      - targets:
          - 127.0.0.1:8080
```

---

## 6. Importing the Grafana Dashboard

The repository ships a ready-to-import dashboard at [`deploy/monitoring/grafana-dashboard.json`](../deploy/monitoring/grafana-dashboard.json) (`uid: trk-observability`).

- **Grafana Web UI:** Open **Dashboards → New → Import**, upload `deploy/monitoring/grafana-dashboard.json`, select your Prometheus data source, and click **Import**.
- **Kubernetes ConfigMap Provisioning (`kube-prometheus-stack`):**
  ```sh
  kubectl -n monitoring create configmap grafana-dashboard-trk \
    --from-file=trk-dashboard.json=deploy/monitoring/grafana-dashboard.json
  kubectl -n monitoring label configmap grafana-dashboard-trk grafana_dashboard=1
  ```

---

## 7. Alert Runbook

Alert definitions live in [`deploy/monitoring/prometheus-alerts.yaml`](../deploy/monitoring/prometheus-alerts.yaml).

### `TrkDown`
- **Condition:** `up{job=~".*trk.*|.*experiment-tracker.*"} == 0` for `2m` (`critical`).
- **Impact:** One or more `trk` pods are unreachable or crashing; active run leases owned by a lost cluster pod expire after 15 seconds and fail over once clients retry.
- **Remediation:**
  1. Check pod state and restarts: `kubectl -n <ns> get pods -l app.kubernetes.io/name=experiment-tracker` and `kubectl -n <ns> logs statefulset/tracker --previous`.
  2. Check OOMKills (`Exit Code 137`): ensure pod memory limits leave headroom above `--live-ring-mib` + `--cache-mib` + query result cache (`128 MiB`).
  3. Verify `NetworkPolicy` allows TCP ingress from Prometheus to `--metrics-listen` (`9090`).

### `TrkHigh5xxRate`
- **Condition:** HTTP `5xx` responses exceed `5%` of total traffic (with `> 0.5 req/s`) for `5m` (`critical`).
- **Impact:** Clients are experiencing retries (`503 Service Unavailable`) or internal errors (`500`).
- **Remediation:**
  1. Inspect **HTTP 4xx & 5xx Error Rate by Route** in Grafana to identify failing routes (`/batches`, `/seal`, `/query`, or `/readyz`).
  2. Check PostgreSQL primary health, connection limits (allow at least 8 connections per tracker replica), and TLS certificate validity (`SSL_CERT_FILE`).
  3. In `cluster` mode, check object storage (`S3`/`GCS`/`Azure`) error logs and verify transient lease handoffs settle after rollout completion.

### `TrkHighQueryLatencyP99`
- **Condition:** Query route `p99` latency exceeds `2.5s` for `10m` (`warning`).
- **Impact:** Slow chart rendering, table scans, or DataFusion SQL responses.
- **Remediation:**
  1. Check **Query Cache + Singleflight Hit Ratio**: ensure `--no-cache` (`TRK_NO_CACHE`) is not enabled in production.
  2. Correlate with **Segment / S3 Range Read Throughput & IOPS**: high S3 tail latency or cold cache reads can be mitigated by increasing `--cache-mib` (`TRK_CACHE_MIB`) and enabling persistent NVMe block caching (`--nvme-cache-dir` / `--nvme-cache-mib`).
  3. Check `trk_engine_compactions_total` to verify background compaction is merging small segments.

### `TrkIngestBackpressure`
- **Condition:** `trk_ingest_permits_available < 64` or `/batches` `429`/`503` rate `> 0.1 req/s` for `5m` (`warning`).
- **Impact:** Writers receive `429 Too Many Requests` (`Retry-After: 1`) and buffer locally in `trk-client`'s durable disk spool.
- **Remediation:**
  1. Check storage I/O latency on the WAL volume (`trk_engine_wal_bytes`, `trk_engine_group_commits_total`). Slow network block storage stalls WAL group commits; place `--data` on low-latency SSD/NVMe.
  2. If `trk_engine_live_bytes` is near `trk_engine_live_ring_capacity_bytes`, see [`TrkLiveRingNearCapacity`](#trkliveringnearcapacity).
  3. In `cluster` mode, scale `replicaCount` via Helm so independent runs spread across more writer pods.

### `TrkWatchLaggedSpike`
- **Condition:** `increase(trk_watch_lagged_total[5m]) > 10` for `5m` (`warning`).
- **Impact:** No data is lost (lagged streams automatically coalesce into `Dirty::ALL` and `FleetPatch { resync_required: true }`), but viewers perform full table refreshes more frequently.
- **Remediation:**
  1. Check pod CPU throttling (`container_cpu_cfs_throttled_seconds_total`) and active stream fan-out (`trk_watch_active_streams`).
  2. Ensure reverse proxies / Ingress controllers disable response buffering (`X-Accel-Buffering: no`, `proxy-buffering: "off"`).

### `TrkLiveRingNearCapacity`
- **Condition:** `(trk_engine_live_bytes / trk_engine_live_ring_capacity_bytes) > 0.85 and (trk_engine_live_ring_capacity_bytes > 0)` for `5m` (`warning`).
- **Impact:** Unsealed batches are accumulating faster than background seal workers write Parquet segments. Reaching `100%` triggers `429 Busy` backpressure until sealing frees ring space.
- **Remediation:**
  1. Check whether `rate(trk_engine_seals_total[5m])` dropped to zero—this usually indicates object storage (`S3`) or segment disk write failures (`503` on seal).
  2. If `trk_engine_seals_total` is advancing normally under heavy write concurrency, increase `--live-ring-mib` (`TRK_LIVE_RING_MIB`) together with container memory limits, or add cluster replicas.

### `TrkRouterBackendDown`
- **Condition:** `haproxy_backend_active_servers == 0` or `haproxy_backend_status{state="UP"} == 0` on `trackers` or `trackers_watch` for `2m` (`critical`).
- **Impact:** Cluster router has zero healthy `trk-server` backends passing `GET /readyz`; all client traffic fails with `503`.
- **Remediation:**
  1. Because `/readyz` checks `runs.ping()` against PostgreSQL, a cluster-wide drop to zero active backends almost always indicates PostgreSQL unavailability, exhausted PG `max_connections`, or failed schema/credential rotation.
  2. Verify headless peer DNS resolution (`<release>-peers.<namespace>.svc.cluster.local`) from inside the router pod.
