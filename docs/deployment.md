# Deploy the server

Start with `file` for one machine. Choose `local` if you want a PostgreSQL catalog
and have a fast persistent disk. Choose `cluster` when multiple servers need to
share runs. A single run always has one writer node.

| k3s profile | Tracker pods | Routers | Catalog and unsealed batches | Sealed metrics |
| --- | ---: | ---: | --- | --- |
| [file](../deploy/k3s/file.yaml) | 1 | 0 | Local files | Same volume |
| [local](../deploy/k3s/local.yaml) | 1 | 0 | PostgreSQL 17 catalog and local write-ahead log | Local volume |
| [cluster](../deploy/k3s/cluster.yaml) | 2 | 1 | PostgreSQL 17 | RustFS |
| [external](../deploy/k3s/external.yaml) | 3 | 2 | Your PostgreSQL primary | Your S3-compatible bucket |

The [storage engine](../spec/architecture.md#storage-and-ownership) writes Parquet
segments and precomputes summaries at multiple resolutions for charts. Arrow IPC
carries query results. DataFusion handles read-only SQL inside the server.
ClickHouse appears in the storage research and has no role in deployment.

## Docker

From the repository root, build the server and browser UI image with Docker
BuildKit. It uses parallel multi-stage builds with BuildKit caches for Cargo,
`apt`, and `trunk`, and runs as UID and GID 10001. Pass `--target runtime-api`
to build a smaller API-only image without the WebAssembly UI. The desktop app
and optional adapter are separate from this build.

```sh
docker build -t experiment-tracker:0.1.0 .
export TRK_TOKEN="$(openssl rand -hex 32)"
docker run --rm --name tracker --stop-timeout 60 -d \
  -p 127.0.0.1:8080:8080 -e TRK_TOKEN \
  -v tracker-data:/var/lib/trk experiment-tracker:0.1.0
curl -fsS http://127.0.0.1:8080/readyz
TRK_SERVER=http://127.0.0.1:8080 python3 examples/log_metrics.py
docker stop tracker
```

The example fails unless its samples reach a Parquet segment and read back unchanged.
See [Verify a release](#verify-a-release) for the same check after a restart.

Or build, seed the Marin sample, and run everything with Docker Compose:

```sh
docker compose --profile app build
docker compose --profile app run --rm tracker bench seed-marin
docker compose --profile app up -d
```

Open <http://127.0.0.1:8080/> for the UI. The server requires `TRK_TOKEN`, and the
UI reads the same value from the browser's local storage. In the storage panel of
the browser developer tools, select local storage for `http://127.0.0.1:8080`, add
the key `trk_token` with the server's token as its value, then reload the page.
Compose uses your exported `TRK_TOKEN` if set and otherwise defaults to
`trk-local-dev-token`, which is only for loopback use. Remove the `trk_token`
entry when you are done.

A server that is stopped finishes open requests first. One that takes longer than
five seconds is cut off without an answer, so its client sends it again. The
server then still seals what it has and exits with status 1.

The named volume survives the container. The image and chart default to `file`.
The standalone CLI defaults to `local`. Set `TRK_MODE` and supply the variables
[below](#storage-and-credentials) to use another mode. Use addresses reachable
from inside the container. A bind mount at `/var/lib/trk` must be writable by
UID 10001.

## Prepare k3s

The examples use Helm 3.19 and kubectl. If you have a cluster already,
make the image available on each node and skip to [Start a lab](#start-a-lab)
or [Storage and credentials](#storage-and-credentials).

### Try k3s in Docker

With [k3d](https://k3d.io/) installed, create a disposable two-node cluster.
The commands keep its kubeconfig separate from your usual context.

```sh
k3d cluster create tracker-lab --agents 1 --api-port 127.0.0.1:16443 \
  --k3s-arg '--disable=traefik,servicelb,metrics-server@server:0' \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false
export KUBECONFIG="$(k3d kubeconfig write tracker-lab)"
k3d image import -c tracker-lab experiment-tracker:0.1.0
```

### Use Linux hosts

On a fresh single server, follow the [k3s quick start](https://docs.k3s.io/quick-start).
The installer sets up a system service. For a local admin session, make a private
copy of the [admin kubeconfig](https://docs.k3s.io/cluster-access).

```sh
curl -sfL https://get.k3s.io | sh -
export KUBECONFIG="$(mktemp)"
sudo cat /etc/rancher/k3s/k3s.yaml > "$KUBECONFIG"
docker save experiment-tracker:0.1.0 | sudo k3s ctr images import -
```

For additional workers, set `K3S_URL=https://<server>:6443` and `K3S_TOKEN`
in the installer's environment on each new host. Obtain the join token privately
from `/var/lib/rancher/k3s/server/node-token`. Give each node a unique hostname.
[Import the image](https://docs.k3s.io/add-ons/import-images) on each schedulable
node or use a registry via `image.repository` and `image.tag`. For private images,
set `imagePullSecrets` to a list of Kubernetes Secret references.

For a redundant control plane, start with the
[embedded etcd install](https://docs.k3s.io/datastore/ha-embedded). Initialize
the first server with `--cluster-init` and join two more servers with `--server`
and the shared token. That datastore belongs to Kubernetes. The tracker still
needs its own PostgreSQL and object storage for cluster mode.

## Start a lab

The [lab installer](../deploy/k3s/lab.sh) uses Bash, OpenSSL, kubectl and Helm.
Check the context and the `local-path` StorageClass. Run one profile at a time
or run several in their separate namespaces.

```sh
kubectl config current-context
kubectl get nodes
kubectl get storageclass local-path

deploy/k3s/lab.sh file       # trk-file
deploy/k3s/lab.sh local      # trk-local, adds PostgreSQL
deploy/k3s/lab.sh cluster    # trk-cluster, adds PostgreSQL and RustFS
```

Each lab gets its own generated Secret on first install. Rerun the same command
to upgrade, repeating any Helm overrides. The script manages the backing
services separately from the [tracker chart](../charts/experiment-tracker).
The lab databases and object store each have one pod using
[node-local storage](https://docs.k3s.io/storage/). Losing that node can take
the lab offline. For resilient storage use the external profile.

## Storage and credentials

For an independent Helm install, create a Secret named `trk-credentials` in
the release namespace or override `existingSecret`. Supply nonempty values for
the following keys using your secret manager.

| Applies to | Required keys |
| --- | --- |
| All modes | `TRK_TOKEN`, a random bearer token of at least 16 characters (or enable Google OAuth via `TRK_GOOGLE_CLIENT_ID` + `TRK_GOOGLE_CLIENT_SECRET`) |
| Google OAuth (`auth.google.enabled: true`) | `TRK_GOOGLE_CLIENT_ID`, `TRK_GOOGLE_CLIENT_SECRET`, and optional `TRK_AUTH_SECRET` (recommended across multi-replica clusters so OAuth state cookies and presigned upload tokens share one signing key) |
| `local` and `cluster` | `TRK_DATABASE_URL`, a PostgreSQL connection URL for a writable primary |
| `cluster` | `TRK_S3_ENDPOINT`, `TRK_S3_BUCKET`, `TRK_S3_REGION`, `TRK_S3_ACCESS_KEY`, `TRK_S3_SECRET_KEY` |

### Authentication, RBAC & Google OAuth

`trk` supports static admin tokens (`TRK_TOKEN`), interactive **Google OAuth 2.0 / OIDC** (Authorization Code + PKCE S256 + RS256/ES256 JWKS verification + `HttpOnly` session cookies), **scoped API keys** (`trk_k_...`), and **role-based access control** (`none < viewer < writer < admin`) globally and per project.

Configure Google OAuth via CLI flags or environment variables (or `auth.*` values in the Helm chart):

- `TRK_GOOGLE_CLIENT_ID` / `--google-client-id` and `TRK_GOOGLE_CLIENT_SECRET` / `--google-client-secret`
- `TRK_PUBLIC_URL` / `--public-url` (e.g. `https://trk.example.com`) or explicit `TRK_GOOGLE_REDIRECT_URI` / `--google-redirect-uri` (`https://trk.example.com/v1/auth/google/callback`)
- `TRK_GOOGLE_ALLOWED_DOMAINS` / `--google-allowed-domains` (comma-separated Google Workspace / email domains)
- `TRK_GOOGLE_ALLOWED_EMAILS` / `--google-allowed-emails` (optional explicit email allowlist)
- `TRK_GOOGLE_ADMIN_EMAILS` / `--google-admin-emails` (emails automatically promoted to system `admin`)
- `TRK_AUTH_DEFAULT_ROLE` / `--auth-default-role` (`none`, `viewer` [default], or `writer` for newly signed-in users)
- `TRK_AUTH_SESSION_TTL_SECS` / `--auth-session-ttl-secs` (default `604800`, 7 days)
- `TRK_AUTH_SECRET` / `--auth-secret` (shared 16+ char signing secret for cluster deployments)

Open `/auth/login` in a browser to sign in with Google and mint scoped API keys for training jobs (`TRK_TOKEN=trk_k_...`). Operators can also bootstrap users, roles, and API keys directly against a store with `trk auth create-user`, `trk auth set-role`, `trk auth create-key`, and `trk auth list-users`.

Use a dedicated database or set `databaseSchema`. The server creates and migrates
its tables on startup. Allow up to eight PostgreSQL connections per tracker pod
and leave headroom for replacements and administration. Non-loopback PostgreSQL
URLs default to `sslmode=verify-full` and validate certificates against the OS
trust store (`SSL_CERT_FILE` / `/etc/ssl/certs`, shared with S3 and HTTP); pass
`?sslmode=disable` explicitly only for private in-cluster lab pods without TLS.
Use an S3 endpoint with read-after-write consistency, list, read and write
access. Pre-create the bucket or grant permission to create it on the first
start. Later starts only accept the bucket that holds the cluster's objects.
Use TLS for remote storage.

For example, to install with external stores, place a protected `KEY=value`
file outside the checkout, set `TRK_ENV_FILE` to its path and run the following.

```sh
kubectl create namespace experiments
kubectl -n experiments create secret generic trk-credentials \
  --from-env-file="$TRK_ENV_FILE"
helm upgrade --install tracker charts/experiment-tracker \
  -n experiments -f deploy/k3s/external.yaml --wait
```

Use the same Helm command with `file.yaml` or `local.yaml` for independent
single-server installs. Override `persistence.storageClass` and `persistence.size`
before installation to suit the cluster. After rotating credentials, restart
the tracker pods with `kubectl -n experiments rollout restart statefulset/tracker`.

## Verify a release

Set `ns` to `trk-file`, `trk-local`, `trk-cluster` or `experiments`. Forward
the client Service on loopback. Keep the command running.

```sh
ns=trk-cluster
kubectl -n "$ns" get pods,pvc
kubectl -n "$ns" port-forward svc/tracker 8080:8080
```

In another terminal using the same kubeconfig, verify readiness and write a
small run. The example retries a batch, seals the run into segment storage, then
checks for exactly ten samples via SQL and compares their values with the segment.

```sh
ns=trk-cluster
curl -fsS http://127.0.0.1:8080/readyz
curl -fsS http://127.0.0.1:8080/v1/stats
TRK_TOKEN="$(kubectl -n "$ns" get secret trk-credentials -o jsonpath='{.data.TRK_TOKEN}' | base64 -d)" \
  TRK_SERVER=http://127.0.0.1:8080 python3 examples/log_metrics.py
```

It prints the run, such as `demo/example-0123456789ab`. Restart the servers, start
the port forward again and pass that name to check what outlived the processes.

```sh
kubectl -n "$ns" rollout restart statefulset/tracker
kubectl -n "$ns" rollout status statefulset/tracker
# with TRK_TOKEN and TRK_SERVER as above
python3 examples/log_metrics.py demo/example-0123456789ab
```

The Service is cluster-internal. The bearer token grants access to all projects.
Keep the endpoint private and terminate TLS at a trusted gateway for remote
clients. `/livez`, `/readyz` and `/v1/stats` are open. Readiness checks the
catalog alone, so that an outage of shared storage does not take every server out
of the router at once. A server whose segment storage is broken still reports
ready. The example is what catches that, with a `503` from the seal.

## Scale and operate

Use Helm to change the replica count so the router configuration rolls out
with the new set of server names. For example, scale the cluster lab as follows.

```sh
deploy/k3s/lab.sh cluster --set replicaCount=3,router.replicaCount=2
kubectl -n trk-cluster get pods -o wide
```

- **Writes.** Use the client Service, `tracker:8080`. HAProxy uses
  [consistent hashing](https://docs.haproxy.org/3.2/configuration.html#4.2-balance)
  on project and run for run-specific writes. Both routers make the same choice
  given the same healthy pods. GET and SQL requests can use any healthy server.
  The headless `tracker-peers` Service is for router discovery.
- **Resizing.** Scale across independent runs. The chart rejects extra replicas
  for `file` and `local`. Direct `kubectl scale` and autoscalers bypass the
  routing update. During rollouts or failures a run can move while the prior
  lease is still valid. Honor `503` and `Retry-After`, resending the original
  writer, sequence number and batch. A silent owner's lease expires after
  15 seconds. A healthy owner releases a run that nobody has written for a
  minute, once its last batches are sealed: five minutes after they arrived.
  Reading the run does not delay that. See [cluster behavior](guide.md#run-a-cluster).
- **Capacity.** Each replica holds the catalog and its own caches. Tune
  `liveRingMiB` and `cacheMiB` with the pod memory limit, leaving space for
  queries and compaction. Cluster pods use temporary disk for staging. Schedule
  across multiple hosts and plan for a replica to be unavailable during upgrades.
- **Recovery.** Treat a change of storage mode as a data migration. The profiles
  create independent stores. Back up the volume for `file`, the catalog and
  volume together for `local`, or the catalog and referenced objects together
  for `cluster`. Helm uninstall leaves StatefulSet volume claims and lab
  services in place. Deleting the lab namespace or its k3d cluster can erase
  all its data.

## Check deployment changes

Run `python3 deploy/test_chart.py` with Helm and PyYAML installed to render all
four profiles and check storage, router membership and replica limits without
a cluster. For a live check, repeat the [verification](#verify-a-release)
after changing the replica count. When you have finished with a disposable
k3d lab, `k3d cluster delete tracker-lab` removes the cluster and its data.
