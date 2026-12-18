# Deployment

## Configuration

Every role reads the same configuration: one TOML file (`--config`, else
`SCHEDR_CONFIG_FILE`, else `/etc/schedr/config.toml`) and environment variables mirroring
it, e.g. `SCHEDR_CONFIG__MASTER__GRPC_PORT` for `[master] grpc_port`. Flags win over the
environment, which wins over the file. Unknown keys are an error. Each role uses only its own
sections. The [configuration reference](../_generated/04-reference/01-configuration.md) lists
every key. Workers find DAG roots through `SCHEDR_DAG_PATH` and script roots through
`SCHEDR_SCRIPT_PATH`; see [Plain scripts](../02-dags/17-plain-scripts.md). `schedr standalone`
also takes them as options, `--dag-path PATH` and `--script-path PATH`, each repeated for more:
given, an option's list replaces the variable's and the file's. A relative path is taken from
the folder it starts in, so `--dag-path .` is that folder, a root named after it.

## The roles in a cluster

| Role | Replicas | Needs |
|---|---|---|
| `schedr master` | **one leads**; a second waits as a standby ([Failover](#failover)) | `[database] url`, a migrated schema (or `--migrate`); its gRPC port behind a Service the workers reach |
| `schedr webserver` | one or more | `[database] url` (it waits for the schema to be migrated, and stops on an earlier schedr's database, which needs a fresh one); its REST port behind a Service |
| `schedr worker` | as many as the load needs | `[worker] master_url`, the DAG code (e.g. a git-sync sidecar), a disk for its journal and logs; a StatefulSet with a headless Service, each pod's `log_address` set to its DNS name |
| `schedr ui` | one | `[ui] deployments` (each webserver's URL); no database. Listens on `[ui] port` (8082). The chart's distributed mode deploys it (`ui.enabled`); elsewhere, [run it yourself](#running-schedr-ui) |

- **The database belongs on an SSD,** SQLite's file and Postgres's data alike, and the workers' data
  directory with it: every step of a run is a commit flushed to disk. One machine finished 8 to 14
  times as many tasks a second on an SSD as on a hard disk
  ([measured](11-stress.md#how-far-one-standalone-goes-160-2026-12-18)). On Kubernetes, choose the
  volume's storage class accordingly.
- **Postgres** is the database for anything spread over several hosts. Migrate the schema
  with `schedr db migrate` before starting the master (it holds the master's lease while it
  migrates, so it is refused while a master runs; `--wait` waits for the lease instead), or
  start the master with **`schedr master --migrate`**, which migrates a schema that isn't up
  to date once it holds the lease. Either way, `[database] change_notifications` is applied
  once the lease is held, including when the schema is already up to date (see
  [Live updates](12-ui.md#live-updates)). Without either, the master refuses such a schema. The
  **webserver waits** for a schema it can use (`/readyz` not ready, checked every 5 s), so it
  can start before the migration. SQLite works for roles on one host with a local disk.
- **Upgrade the master first**, then the webservers and workers (see
  [Parsing and code versions](06-parsing.md#upgrades)). From protocol 2.3 (1.3.0) the workers
  follow at once: one older than 2.3 is refused after its first lost connection (see
  [The protocol](15-protocol.md#registering-and-heartbeats)).
- **Workers' `terminationGracePeriodSeconds`** should match `[worker]
  termination_grace_period`, so a draining worker has the time it expects.
- **Probes** go to the ops port: liveness on `/healthz` for every role, readiness on `/readyz`
  for the master, the webserver and `schedr ui` (ready once it listens). Workers need no
  readiness probe: nothing connects to them through a Service. A standby or paused master is
  not ready (503), so the master Service directs workers to the leader. A stream reaching a
  non-leading master is refused with `UNAVAILABLE` and the worker reconnects.
- **Connection files:** commands write these under `/dev/shm` by default. Docker and
  Podman typically give a container 64 MB there; size it for concurrent attempts and their
  connection files. In Kubernetes, mount an `emptyDir` with `medium: Memory` at `/dev/shm`
  or at a base chosen by `[worker] connection_dir`, and size it and the pod's memory for
  those files. The worker checks ownership and permissions on the path at startup; see
  [Commands' connection files](05-workers.md#commands-connection-files).
- **Memory:** a worker pod's memory limit is split between its slots (see
  [Workers](05-workers.md#memory)); size the pod for its slots. The chart turns the fork
  server on by default, and with its preload list the worker keeps two long-lived fork
  server processes, so size the pod for them too (see
  [Workers](05-workers.md#the-fork-server) and below).

### Example values

`examples/helm/` holds values for the common setups, each with the Secrets it expects and what to
replace; `make chart-check` renders every one, so they keep up with the chart:

| File | What |
|---|---|
| `standalone.yaml` | one pod on Postgres, its DAGs from git |
| `distributed-istio.yaml` | the roles in an Istio mesh (ambient mode), Keycloak's tokens, oauth2-proxy, a path prefix |
| `postman.yaml` | a federation's postman between two deployments and over Kafka, signed |
| `federated-ui.yaml` | the federated postman UI over two federations' postmen |

### The chart's `mode: distributed`

`charts/schedr/` with `mode: distributed` runs this layout. The shared settings mean the same as
in standalone (`database`, `serviceAccount`, `istio`, `vault`, `dags.files`, `gitSync`,
`passEnv`, `config`, `env`), and the API's Service keeps its name, so **moving from standalone
is one `helm upgrade` with `mode: distributed`** on the same Postgres: the history stays,
standalone's pod goes, the roles come (a short downtime). Standalone's volume stays behind
(NOTES say how to delete it). Distributed needs Postgres: SQLite is refused.

| Role | Kubernetes | Image | Notes |
|---|---|---|---|
| master | a Deployment, **`master.replicas` (1), `Recreate`** | `schedr-server` (`images/schedr-server`, 44 MB, no Python) | The old master stops (giving up the lease) before the new one starts. `migration`: an init container (`db migrate --wait`) or `onStart` (`master --migrate`). Its Service `<release>-master` (gRPC 8070). |
| webserver | a Deployment, `webserver.replicas` (1) | `schedr-server` | The API's Service `<release>` (8080). Waits for its schema, so during an upgrade the old one serves until the new one is ready. The web UI is a separate role (below). |
| workers | a **StatefulSet**, `worker.replicas` (2), one pod at a time on updates | `image` (the base image or yours) | A headless Service `<release>-worker`; each pod's `log_address` is its own DNS name; **a volume each** (`worker.persistence`: logs and the journal survive the pod moving); a PodDisruptionBudget (`worker.podDisruptionBudget`, at most 1 down); `terminationGracePeriodSeconds` mirrored into `[worker] termination_grace_period`; the DAGs (git-sync, `dags.files`) only here. |
| ui | a Deployment, `ui.replicas` (1), with `ui.enabled` (the default) | `schedr-server` | The web UI over the release's own webserver (`default`) and `ui.deployments`. Its Service `<release>-ui` (8082). No database, no DAG code. |

Each role has its own section (`master`, `webserver`, `worker`, `ui`: `replicas`, `resources`,
`image` for the server roles, `serviceAccountName`, `podAnnotations`, `nodeSelector`,
`tolerations`, `affinity`); standalone keeps the top-level ones. The top-level `config` and
`env` reach every role, the UI's too. The objects are named after the release
(`<release>-schedr`, or the release's name when it holds `schedr`), and Kubernetes allows 63
characters: the chart refuses a full name over 45 characters in this mode (52 in standalone),
its longest object's name being that and `-webserver-ui-port`.

**The fork server.** `worker.forkServer` turns it on for these workers and for standalone's
own worker, not for the master or the webserver. It is on by default.

- `enabled` is true.
- `path` is the image's Python, `/usr/local/bin/python3`. An image built `FROM` this one
  keeps that path; set `path` when the interpreter is somewhere else.
- `preload` is the modules the preloaded server imports. The default is the image's
  libraries except `polars`, kept in `images/schedr/preload.txt` (the image, below).
  Set it to add libraries an image of your own brings in. Leave out one that starts a
  thread: the preloaded server is then disabled, and the worker warns (see
  [Workers](05-workers.md#the-fork-server)).

The image's build imports that list and fails if a thread is still running. `make
chart-check` fails if this default differs from the file.

The chart sets that interpreter's `path`, `fork_server` and `preload`. The interpreter is
`config.DAGS__INTERPRETER`, or `python` when that is unset; the chart uppercases the name. It
names the interpreter in environment variables, so the chart refuses a name with other than
letters, digits and `_`; `dagsRoot` too, for the same reason.
A renamed DAG interpreter is the one it sets. To use an interpreter of your own in
`config`, turn `worker.forkServer.enabled` off. The chart refuses to render when both set
the DAG interpreter (`config.INTERPRETERS__PYTHON`, or `INTERPRETERS__PYTHON__PATH` and
the rest of that table; the same keys with the interpreter's name in upper case). With the
fork server off, set `path`, `fork_server` and `preload` in `config`. Or leave the
interpreter out of `config` and use `worker.forkServer.path`.

With the default list the worker keeps two long-lived processes, the preloaded server and
the bare one. Size the pod for them as well as its slots.

**TLS between the roles:** `tls.mode: app` (the default) is schedr's own mTLS, with a
certificate per role in a Secret of its own (`ca.crt`, `tls.crt`, `tls.key`), from, in order:

1. `tls.existingSecrets` (`master`, `webserver`, `worker`, and `ui` while the UI is deployed,
   as it is by default: one each): the master's certificate must name its Service
   (`<release>-master.<namespace>.svc`), the workers' must name `tls.workerName`
   (`schedr-worker`), the UI's `tls.uiName` (`schedr-ui`), and the webserver
   certificate must name its Service (`<release>.<namespace>.svc`). Each needs serverAuth
   and clientAuth;
2. cert-manager: `tls.certManager.issuerRef` creates a `Certificate` per role;
3. **generated by the chart** (`tls.generate`, on by default): a CA and a certificate
   per role at install, valid 10 years, kept on upgrades (made again when the names they
   must carry change, including `tls.workerName`, `tls.uiName` and `clusterDomain`). Helm
   reads them back from the cluster, which `helm template`, client dry runs and GitOps tools that render (ArgoCD)
   can't: they would make new ones on every render, so use cert-manager or your own Secrets
   there. To rotate, delete the `<release>-*-tls` Secrets and upgrade; schedr reloads the
   files without a restart.

**A certificate per worker:** `tls.workerIdentity: certificate` gives each worker pod a
certificate of its own, naming `<pod>.<tls.workerName>` and `tls.workerName`, from
cert-manager's CSI driver (`csi.cert-manager.io`, installed apart) and
`tls.certManager.issuerRef`. The driver makes it when the pod starts and renews it; its files
are the ones `[tls]` reads, the key readable by the pod's `fsGroup` (0 by default, the image's
group). The chart refuses it in `tls.mode: mesh`, and makes no shared worker certificate with
it. The master
then checks that a worker's certificate names its ID (`[tls] worker_identity`), so one
worker's key can't act as another. Use it where workers run extensions that control other
systems (see [What schedr trusts](23-trust.md)). The chart refuses it without an issuer.

`tls.mode: mesh` sends plain traffic for a service mesh to encrypt (Istio) and needs no
certificates.

**Accounts and Istio:** created without a `serviceAccount.name`, the ServiceAccounts are one per
role (`<release>-master`, `-webserver`, `-worker`, and `-ui` when enabled). With a name,
every role shares that account, as standalone did. This keeps any Vault role or policy
bound to the account when moving to distributed mode;
`serviceAccount.create: false` runs every role as one existing account (a role's
`serviceAccountName` overrides each of these). The Vault Secrets Operator authenticates as
`vault.auth.serviceAccount`, by default the pods' account (the master's when each role has its
own). In `tls.mode: app` the master's gRPC port and the workers' log port are named `tls-grpc`
and `tls-logs`, so Istio's sidecars pass schedr's own TLS through instead of parsing it. The
workers' addresses use `clusterDomain` (`cluster.local`).
The `istio.authorizationPolicy` adds a policy per role listing every port it serves: the
master's gRPC port for the workers, the workers' log endpoint for the webserver, by account
when each role has its own, else by namespace (and `sameNamespace` lets the whole namespace
in, as in standalone). In sidecar mode (`istio.mode: sidecar`) the chart also adds a
DestinationRule (`ISTIO_MUTUAL`) for the workers' headless Service: a sidecar sends calls to a
headless Service's pods without its automatic mTLS, so without it the webserver's log requests
would carry no identity and every policy would refuse them. In ambient mode ztunnel carries
every connection's mTLS, a headless Service's too.

**Tasks' environment:** tasks get a clean environment, so a variable of the workers' (a
MongoDB URI from a Secret, a proxy) reaches them only when listed in **`passEnv`**:

```yaml
env:
  - name: MONGO_URI
    valueFrom: {secretKeyRef: {name: mongo, key: uri}}
passEnv: [MONGO_URI]
```

`scripts/kind-distributed.sh` checks it on a local kind cluster: standalone on Postgres with a
run, then `mode: distributed` (the run still there), two workers over mTLS with generated
certificates, a DAG run, a task's log read through the webserver from its worker, the
certificates kept by an upgrade, and a worker deleted while its task runs (the task finishes
in the drain, one attempt). `MESH=1` does the same on the mesh cluster of `kind-mesh.sh`, in
`tls.mode: mesh`, with the internal links allowed by account only. Killing the master or a
worker without a drain is a separate check, below.

## One pod: `schedr standalone`, the production start

Production starts with **standalone in one pod**: first on SQLite, then on Postgres, and the
separate roles only if the load needs them (a full switch: the history stays in Postgres).

**The images.** Each release pushes three, for x86_64, each in two kinds (decision 454): on
glibc (Debian, `python:3.14.8-slim`) from its manylinux wheel, the plain tag, and on Alpine
from its musllinux wheel, the tag with `-alpine` (`1.5.0-alpine`):
`ghcr.io/ptutak/schedr` (this section's base image, for standalone and workers),
`ghcr.io/ptutak/schedr-slim` (Python and the package only, without the base image's task
libraries and connection clients: for tasks that need none of them, or an image of your own
with just what they use; `make image-slim`) and `ghcr.io/ptutak/schedr-server` (the binary
alone, for the master, the webserver and `schedr ui`; below). `make image`, `make image-slim`
and `make server-image` build the glibc ones; `make image-alpine`, `make image-slim-alpine`
and `make server-image-alpine` the Alpine ones. In 0.1.0 the plain tag was Alpine's.
Their tags are the version (`1.5.0`) and its series (`1.5`), and the same with `-alpine`
(`1.5.0-alpine`, `1.5-alpine`); a release candidate has only its own (`1.5.0rc1`). There is
no `latest`: a new version migrates the database (`schedr db migrate`), which a moving tag
would start unasked. The chart uses them by
default, tagged with its `appVersion` (`image`, and `master.image`, `webserver.image` and
`ui.image` for the server roles).

**The image.** `images/schedr/Dockerfile` builds the base image (`make image`; on Alpine,
`Dockerfile.alpine`): Python 3.14 and the `schedr` package, `tini` as PID 1, a data directory writable by group 0
for OpenShift's arbitrary UID, and **libraries for tasks** (about 410 MB in all, `polars` the
largest):

| For | Libraries |
|---|---|
| API calls | `requests`, `httpx`, `aiohttp`, `tenacity` |
| Data | `polars`, `orjson`, `pyyaml`, `python-dateutil` |
| Networking | `paramiko` (SSH, SFTP), `netmiko` (device CLIs), `ncclient` (NETCONF), `dnspython`, `netaddr` |
| MongoDB | `pymongo` (with its C extensions; on Alpine compiled in the image's builder stage: it has no musl wheel) |

They are listed in `images/schedr/requirements.in` and pinned with their dependencies in
`requirements.txt` (`make image-requirements`, no version newer than two weeks). The
preloaded fork server imports them except `polars`, by module name, from
`images/schedr/preload.txt`: `yaml` for PyYAML, `dateutil` for python-dateutil, `dns` for
dnspython, and the others under the names in the table. `polars` starts threads on import,
so preloading it would disable that server. The image's build imports the list and fails if
a thread is still running. Async task functions use the event loop available in their Python
environment; installing `uvloop` selects it automatically
([the event loop](../02-dags/02-tasks.md#the-event-loop)). Your DAGs' libraries go in an
image of your own built `FROM` it:
`examples/kubernetes/Dockerfile` does it in two stages, compiling in a builder stage what has
no wheel, so no compiler ends up in your image (on the glibc base nearly every library has
one; on `-alpine`, the builder takes its packages from apk and looks for musl wheels).

**The chart.** Each release publishes it to `oci://ghcr.io/ptutak/charts`, its version the
release's (`1.5.0`; a candidate's `1.5.0-rc1`), its images the release's by default:

```bash
helm install schedr oci://ghcr.io/ptutak/charts/schedr --version 1.5.0 -f my-values.yaml
```

The same chart is `charts/schedr/` in the repository. With `mode: standalone`:

- one replica (a StatefulSet) with a ReadWriteOnce volume on block storage for the data
  directory (task logs, the worker's journal, and on SQLite the database). SQLite runs in
  WAL mode: beside the database file are `-wal` (commits not yet copied into the file) and
  `-shm`; back up all three together, or copy the file only while schedr is stopped. WAL
  needs a local filesystem (block storage, an `emptyDir`), not a network share (NFS, SMB);
- **the database**, one of three: SQLite on the volume (nothing set: the start);
  **`database.postgres`**, the host, port, database name and URL parameters in values and the
  user and password from a Secret (`existingSecret`, keys `userKey` / `passwordKey`), put
  into the URL by Kubernetes (`$(SCHEDR_DB_USER)`), so they must not contain `@ : / ? # %` or
  a space; or `database.existingSecret`, a Secret holding the whole URL. Any connection pooler
  can sit in between. schedr keeps each query prepared on its connection
  (`[database] prepared_statements`, on by default): a pooler in transaction mode must carry
  prepared statements (PgBouncer 1.21 or later, `max_prepared_statements` above 0), or set it
  to `false`, and each query is then an unnamed statement. Behind one in transaction mode the master finds it
  and polls for new commands, and the webserver can't follow changes for the UI, so the live
  pages refresh on the [refresh interval](14-timings.md#fixed-timings) (15 s by default; see
  [the master](04-master.md)). To listen anyway,
  `database.notificationsUrlKey` names a key of the same Secret with a URL straight to
  Postgres. The master and the webserver both use it
  (`database.postgres.notificationsHost` with `database.postgres`);
- **what the database user needs:** its own database only. It owns the database (so it can
  create the schema in `public`, which Postgres 15 no longer lets everyone do), and can use
  PL/pgSQL (`DO` blocks: a master's lease check), which Postgres allows everyone by default; a
  server that revokes it refuses a master's writes;
- **`migration`**, how the schema is migrated (both hold the master's lease). When the schema
  is already up to date they leave it, and they still apply `[database]
  change_notifications` when the triggers differ from the setting (see
  [Live updates](12-ui.md#live-updates)):
  - `initContainer` (the default): an init container runs `schedr db migrate --wait` before
    schedr starts, so a failed migration shows as a failed init container, and the master
    (standalone's included) refuses a schema that isn't up to date;
  - `onStart`: schedr migrates at start (`--migrate`). Use it **under Istio with classic
    sidecars**: an init container runs before the pod's proxy exists, so it can't reach the
    database through the mesh. Native sidecars (Kubernetes 1.29 on, Istio's
    `ENABLE_NATIVE_SIDECARS`) start before init containers and don't have this problem;
- **`vault`**: Secrets kept in sync from Vault by the Vault Secrets Operator, e.g. the one
  `database.postgres.existingSecret` names: a VaultAuth (`auth.role`, `mount`, the Vault
  `namespace`) for the pod's ServiceAccount, and a VaultStaticSecret per `staticSecrets` item
  (each key of the Vault entry a key of the Secret). A change in Vault restarts schedr
  (`restartOnChange`, after a drain), since it reads its Secrets at start. Off by default:
  create the Secrets by hand;
- **`serviceAccount`**: the chart creates one by default, holding no permissions;
  `create: false` with a `name` runs the pod as an existing one (e.g. the account a namespace
  in the mesh already has). Its token isn't mounted (`automountToken: false`): schedr never
  calls the Kubernetes API. With a Vault secret storage on, a projected token of its own is
  mounted for Vault's login only ([Secret storage](13-secrets.md#in-the-chart));
- the pod's `fsGroup` is 0, so the volume is writable by the image's group, except on
  OpenShift (found by its API), which sets its own;
- `terminationGracePeriodSeconds` (600) is passed to schedr as `[worker]
  termination_grace_period`, so a drain always fits the pod's grace period;
- probes on the ops port, a Service with ports named for Istio (`http-api`, `http-ops`), an
  optional `ServiceMonitor`;
- the fork server on this pod's own worker, the same `worker.forkServer` as the
  [distributed workers](#the-charts-mode-distributed) (on by default);
- more settings as `config` (`WORKER__SLOTS: "4"` becomes `SCHEDR_CONFIG__WORKER__SLOTS`).

**The DAGs** reach the pod in three ways: `dags.files` is a root of its own, beside
`dagsPath`'s, which holds either git-sync's checkout or the image's DAGs (git-sync's volume
covers the image's folder), so at most two roots:

| Way | Values | A change reaches schedr | For |
|---|---|---|---|
| **A flat folder through `helm upgrade`** | `dags.files`, made by `charts/schedr/dags-values.sh <folder>` | within about a minute, **without a restart** | trying DAGs, a handful of files (up to 512 KiB together) |
| **git-sync** | `gitSync` (`repo`, `ref`, `period`, `credentials`) | within `period` (30 s) of a push, without a restart | the real way: a repository with history and review |
| **Baked into the image** | `dagsPath` (`/dags/current`) | with a new image (a restart, which drains) | DAGs that change with their libraries |

- **From a folder:** the script takes the folder's `*.py` files and its `.schedrignore`
  (hidden files, `__pycache__` and hidden folders left out) and prints values with each
  file's content in base64 (no file can break the YAML; the same folder always gives the same
  values). **The folder must be flat**: Python files in a subfolder are refused, since a
  ConfigMap's files can be put in subfolders only by the pod's spec, which would restart
  schedr whenever a file is added; helpers are top-level modules (`import helpers`), and
  packages go through git-sync. It needs only bash and coreutils, so it runs in
  any CI job with Helm; it checks everything before printing anything:

  ```bash
  charts/schedr/dags-values.sh dags/ > dags-values.yaml
  helm upgrade --install schedr charts/schedr -f my-values.yaml -f dags-values.yaml
  ```

  The chart makes a ConfigMap of them, mounted at `/dag-files` as the root **`files`**. The
  root is the ConfigMap's `..data` link, which the kubelet switches to each new version, as
  git-sync switches its link. The first upgrade with files adds a volume to the pod (a
  restart); adding, changing or removing files later only changes the ConfigMap.
- **git-sync** keeps a repository in `dagsPath` (root `dagsRoot`, `dags`). Credentials come
  from a Secret, `gitSync.credentials`: `type: token` for an HTTPS repository (a user and a
  token, e.g. a GitLab deploy token, keys `username` and `password`), `type: ssh` for an SSH
  one (keys `ssh-privatekey` and `known_hosts`, the line `ssh-keyscan <host>` prints). Under
  Istio with `REGISTRY_ONLY`, a repository outside the mesh needs a ServiceEntry
  (`istio.serviceEntries`: the host on 443, or 22).
- `dagsPath: ""` leaves out the image's root, for a deployment whose DAGs come only from
  `dags.files`.

**Switching from SQLite to Postgres** takes one `helm upgrade` with `database.postgres`
(or `database.existingSecret`) set. This does not copy the history to Postgres. The pod
drains and restarts on the new database, migrates it as `migration` says, and parses the
DAGs again. The volume keeps the task logs, journal and SQLite file with the old history.
Clearing those values switches back to SQLite.

```yaml
database:
  postgres:
    host: postgres.schedr.svc
    name: schedr
    params: sslmode=require
    existingSecret: schedr-pg     # keys username and password
```

Anything else built from a Secret goes in `env`, whose values may refer to earlier variables
as `$(NAME)`, and any configuration key in `config`.

What to know:

- **One master per database:** a second pod during a rollout waits as a standby (see [The
  master](04-master.md#one-master-per-database-the-lease)); on SQLite the volume lets only
  one pod in anyway. If the master part fails (another took its lease over), the whole pod's
  process exits and Kubernetes restarts it.
- **Memory:** the pod's limit is shared by tasks, schedr itself and, with the chart's
  default, the two long-lived fork server processes. Task budgets are (limit − 25 %) ÷ slots
  in standalone (`[worker] memory_reserve` to change it). schedr's own process used about
  20–25 MiB in measurements. Size the pod for those two processes as well as the slots.
- **Upgrades restart every role at once:** running tasks get the grace period, then are
  interrupted and run again.
- **Who may reach the REST API and the web UI** is set by `[webserver.auth]` (none, a
  sign-in proxy's header, or Basic against a users file; see
  [Sign-in](08-network.md#sign-in)); with none, keep the Service internal or put it behind
  the mesh (below). On this pod the UI is on the API's port, so that Service is the UI too.
- **The web UI** is at `/` on the API's port. Its deployment is named `default`. `/docs`
  serves the image's documentation. What the pages show is [The web UI](12-ui.md).
- `scripts/kind-standalone.sh` installs the chart on a local kind cluster on SQLite, switches
  it to Postgres with `database.postgres`, then to a URL Secret, then adds DAGs from a folder
  (a second upgrade without a restart) and from git-sync (a git server in the cluster), and
  runs a DAG each time.

### Inside an Istio mesh

In a namespace that is part of the mesh, nothing reaches schedr or leaves it without Istio's
objects. The chart's `istio` values create them, each optional and off by default:

| Value | Creates | For |
|---|---|---|
| `istio.enabled` | the pods' label for the mesh, as `istio.mode` says | the pods in the mesh: their mTLS, and the policies below enforced |
| `istio.mode` | `ambient` (the default): the label `istio.io/dataplane-mode: ambient`; `sidecar`: the sidecar's label and annotation, and the proxy's settings | ambient: ztunnel on each node carries the pods' mTLS, no proxy in the pod (OpenShift Service Mesh 3.0 supports it). sidecar: schedr starts once its proxy is ready (it reaches the database through it), and the proxy stays until schedr's connections close; without that, the proxy stops 5 s after SIGTERM and a drain's results never reach the database |
| `istio.waypoint` | in ambient mode with the policies below: a waypoint (`create`, on by default; or the `name` of one the namespace has) | where a token, its claims and paths are checked (see below) |
| `istio.virtualService` | a VirtualService on an existing Gateway (`gateways`, `hosts`, `prefix`) | the API from outside the namespace. On a standalone pod that is the web UI too, on the same port. A `prefix` other than `/` (e.g. `/service/schedr/`) is removed before the request reaches schedr and named to it in `X-Forwarded-Prefix`; the UI's links follow that header |
| `istio.requestAuthentication` | a RequestAuthentication (`issuer`, and `jwksUri` or the keys inline in `jwks`; `forwardOriginalToken`) | tokens (JWT, e.g. Keycloak's) checked at schedr's pod. It refuses only invalid tokens: a request without one passes, unless the policy below requires one |
| `istio.authorizationPolicy` | an ALLOW AuthorizationPolicy for schedr's pod | who may call it: anything from the same namespace (`sameNamespace`, on by default); the API with a valid token (`api.requireJwt`), carrying `api.claims` (every claim listed, each with any of its values); callers without a token by mesh identity (`api.principals`) or namespace (`api.namespaces`); the ops port from `ops.namespaces` (empty: anyone). `/api/v1/docs` and `/api/v1/openapi.json` are always open to everyone |
| `istio.peerAuthentication` | a STRICT PeerAuthentication | mTLS required, for a namespace that doesn't already require it |
| `istio.serviceEntries` | ServiceEntries (a name and a spec each) | destinations outside the mesh under `outboundTrafficPolicy: REGISTRY_ONLY`: a Postgres or a git server elsewhere |

- **An ALLOW policy denies whatever it doesn't list**, so the chart's policy lists every port
  schedr serves; adding a policy of your own for the API alone would cut off the ops port.
- The kubelet's probes pass whatever the policy says: Istio sends them from inside the pod.
- The objects use Istio's `v1` API where the cluster serves it (Istio 1.22 on), else
  `v1beta1` (older Istio, OpenShift Service Mesh 2).
- From outside, the CLI passes the prefix and the token: `schedr dags list --server
  https://<host>/service/schedr --token "$TOKEN"`. Swagger UI is at
  `https://<host>/service/schedr/api/v1/docs/`; paste a token into its **Authorize** button to
  call the API from it. Its page refers to the description by a relative URL, and the
  description names the prefix from `X-Forwarded-Prefix` as its server, so its calls go
  through the same prefix.
- **With an existing ServiceAccount** shared by other workloads, a policy can tell schedr's
  callers apart only by namespace or token, since Istio identifies a caller by its account.

#### Ambient mode

In ambient mode no proxy runs in schedr's pods: ztunnel, on each node, carries their mTLS and
checks who may connect to which port. It knows a caller's identity and the port, nothing of
the request: a token, its claims and a path are checked by a **waypoint**, a proxy of the
namespace's that the API's and the UI's Services are bound to. With
`istio.authorizationPolicy` or `istio.requestAuthentication` on, the chart

- makes the waypoint (`<release>-waypoint`, a Gateway of class `istio-waypoint`: the cluster
  needs the Gateway API's CRDs), or uses one the namespace has (`istio.waypoint.create: false`
  and `istio.waypoint.name`);
- binds the API's and the UI's Services to it (`istio.io/use-waypoint`), and their policies and
  RequestAuthentications to those Services (`targetRefs`): the waypoint enforces them, the
  mailbox's and the UI port's callers too;
- lets those pods take connections only from the waypoint, the namespace (`sameNamespace`) and
  the ops port's callers, a policy ztunnel checks at the pods, so nobody gets around the
  waypoint by a pod's address.

The rules of ports reached at a pod's address, not through a Service's waypoint (the master's
gRPC port, the workers' log endpoint, the ops port Prometheus scrapes), stay on the pods: they
name only callers and ports, which ztunnel checks.

**Callers outside the mesh** can't reach schedr's pods in ambient mode: they don't go through
the waypoint, and the pods take only the waypoint, the namespace and the ops port's callers. In
sidecar mode such a caller could still reach the open docs, the API with `requireJwt: false` or
the mailbox with a token. Before moving a release to ambient mode, list who calls it from outside
the mesh (a job in a namespace Istio doesn't manage, a Prometheus outside it) and bring them in,
or keep `istio.mode: sidecar`. People reach the UI as before: through the ingress gateway and
oauth2-proxy, all in the mesh.

**A cluster without ambient mode** (no ztunnel) leaves pods labelled for it outside the mesh,
unprotected; the chart can't see that when it renders. Check that ztunnel runs (`kubectl get
daemonset -A -l app=ztunnel`), or set `istio.mode: sidecar`.

`scripts/kind-mesh.sh` installs all of this on a local kind cluster with Istio
(`REGISTRY_ONLY`; `SIDECARS=native` or `classic`) and checks it: Swagger UI opens without a
token, the API is refused without one, with a forged one and without the required group, the
CLI through the gateway with
`--token`, a DAG run on Postgres migrated on start, a pod stopped while a task runs, whose
result still reaches the database through the sidecar, and a sign-in through the chart's
oauth2-proxy under the prefix, against a test issuer, landing back on the page asked for. Like the other kind scripts, it refuses a
context whose server isn't loopback, before calling anything on that cluster.

#### Signing in through Keycloak

Istio checks tokens, but a browser can't get one by itself: opening the web UI to everyone, or
adding `basic` sign-in beside Keycloak, would let people around the stronger sign-in. A login
proxy closes that gap with namespace objects only, no mesh-wide configuration. The chart runs
[oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/) in front of the web UI with
`oauth2Proxy.enabled`, its Service and AuthorizationPolicy, and routes through it:

```yaml
oauth2Proxy:
  enabled: true
  issuer: https://keycloak.example.com/realms/main
  redirectUrl: https://schedr.example.com/service/schedr/oauth2/callback
  existingSecret: schedr-oauth2-proxy   # client-id, client-secret, cookie-secret
  gatewayPrincipals: [cluster.local/ns/istio-ingress/sa/istio-ingressgateway]
istio:
  enabled: true
  virtualService: {enabled: true, gateways: [istio-ingress/main], hosts: [schedr.example.com], prefix: /service/schedr/}
  requestAuthentication:
    enabled: true
    issuer: https://keycloak.example.com/realms/main
    outputClaimToHeaders: [{header: x-forwarded-user, claim: preferred_username}]
  authorizationPolicy:
    enabled: true
    sameNamespace: false
    api: {requireJwt: true, claims: {groups: [schedr-users]}}
webserver:
  auth: {mode: none, identityHeader: x-forwarded-user}
```

Istio, not the proxy, decides who reaches the UI: by a valid token carrying the claims, and
nothing on the proxy's path may let a request through without one. So with `istio.enabled` the
chart refuses `oauth2Proxy` without Istio's token and authorization policies, with
`authorizationPolicy.sameNamespace` (the proxy is in the namespace: that rule would let what it
forwards through without the claims) or with `api.requireJwt: false`; also without the issuer, the
redirect URL or the Secret, and without saying who may reach the proxy: the ingress gateway's
identities (`gatewayPrincipals`), its namespaces (`gatewayNamespaces`), or both. Who may sign in
at all goes in `oauth2Proxy.emailDomains` (`["*"]`, or e.g. `[example.com]`). The Secret's `cookie-secret` is 32 random bytes in
base64 (`python3 -c 'import os,base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())'`).
The proxy's image is pinned by digest (`oauth2Proxy.image`); more flags go in
`oauth2Proxy.extraArgs`.

```text
browser ─► ingress gateway ─► oauth2-proxy ─► schedr ui      (its sidecar checks the token)
                  └─ /api/ ─────────────────► schedr webserver (the CLI's own token)
```

- **One sign-in for the API and the UI.** oauth2-proxy signs the person in with Keycloak and
  passes their ID token on as `Authorization: Bearer`. The chart's `requestAuthentication`
  checks it at the UI's pod as it does at the API's, `authorizationPolicy.api.claims` (e.g.
  `groups: [schedr-users]`) decides who gets in, and `outputClaimToHeaders` copies
  `preferred_username` into `x-forwarded-user`, the name schedr records (`webserver.auth`
  mode `none` with that `identityHeader`).
- **The pod doesn't trust the proxy.** Someone who reaches the UI's pod around it still needs a
  valid token with the group: set `authorizationPolicy.sameNamespace: false`, so nothing in the
  namespace passes without one.
- **LDAP comes through Keycloak**: its user federation signs LDAP users in, and a group mapper
  puts their groups in the token (with "Add to ID token" on: the proxy passes the ID token).
  schedr itself reads no LDAP.
- **Refresh the token before it expires.** schedr's pages keep an event stream open and
  reload every minute, and an expired token is refused at the pod: the page stops updating.
  `oauth2Proxy.cookieRefresh` must be shorter than the realm's access token lifespan
  (Keycloak's default, 5 minutes: `4m`, the chart's default).
- **Behind a prefix** (`istio.virtualService.prefix`), the gateway removes it before the proxy,
  so the chart's route also tells the proxy the address as asked (`X-Forwarded-Uri`): after
  signing in, a person lands back on the page they asked for, prefix and all.
- **Who can do what:** schedr has no roles (see
  [Sign-in](08-network.md#sign-in)), so the group claim decides who reaches a deployment, and
  everyone who does can do everything there. For finer control, separate deployments behind one
  UI (`ui.deployments`), each with its own policy.
- **From Keycloak** you need one confidential client, its redirect URI
  `https://<host><prefix>/oauth2/callback` (`oauth2Proxy.redirectUrl`), and the group mapper. Under `outboundTrafficPolicy:
  REGISTRY_ONLY`, the proxy reaches Keycloak through a ServiceEntry (`istio.serviceEntries`).

The same works with another proxy that passes a Keycloak token on, gogatekeeper for one. A proxy
that only names the person in a header (OpenShift's oauth-proxy) needs `proxy_header` mode
with `allowRemote`, and a policy that lets only the proxy reach the UI's pod: anyone else
reaching it could name any user.

Recent Istio (1.31, for one) injects **native sidecars**: the proxy starts before init
containers and stops after schedr, so neither the migration nor a drain needs anything there.
The chart's settings are for **classic sidecars** (older Istio, OpenShift Service Mesh 2), and
harmless otherwise. Which your cluster runs shows in the pod: `istio-proxy` among the init
containers is native, among the containers classic.

### Signing in without a mesh

Without Istio, `oauth2Proxy.enabled` puts oauth2-proxy inside the pod of each role people reach
(the UI, the webserver, a standalone) instead of in a Deployment of its own (decision 548). The
proxy takes the port the role's Service targets; schedr listens on 127.0.0.1 behind it, in
`proxy_header` mode, and takes the name the proxy passes on. Nothing reaches schedr around the
proxy: no network policy needed, which the chart can't check the cluster enforces.

```yaml
oauth2Proxy:
  enabled: true
  provider: oidc                        # keycloak-oidc for Keycloak
  issuer: https://dex.example.com/dex
  redirectUrl: https://schedr.example.com/oauth2/callback
  existingSecret: schedr-oauth2-proxy   # client-id, client-secret, cookie-secret
```

```text
browser, CLI ─► Service ─► pod: oauth2-proxy :4180 ─► schedr on 127.0.0.1
```

- **People sign in through the issuer** (Keycloak, Dex, or another OIDC issuer; a directory
  such as LDAP through one of them: schedr reads no LDAP). The proxy passes the user's name on
  as `X-Forwarded-User` (their e-mail by default), and drops any copy a person sends.
- **The CLI and the API take the issuer's tokens**: a request with `Authorization: Bearer
  <ID token>` is let through once the proxy has checked it (the issuer's signature, its
  audience the proxy's client, not expired). `schedr --token` (or `SCHEDR_TOKEN`) sends one.
- **Only the proxy's own headers name the user.** `webserver.auth.identityHeader` (and the
  UI's) may be `X-Forwarded-User` (the default), `X-Forwarded-Email` or
  `X-Forwarded-Preferred-Username`; another a person could send themselves, so the chart
  refuses it, as it refuses a sign-in of schedr's own (`basic`) beside the proxy.
- **The webserver's other ports stay reachable.** Only the API's moves to 127.0.0.1
  (`[webserver] api_bind`); the port for `schedr ui` and the postman's mailbox port keep their
  own addresses (`ui_bind`, `mailbox_bind`, each `bind` when unset; decision 550).
- **A separate UI reaches it over mTLS only.** A `schedr ui` proves itself to a webserver by a
  certificate (`tls.mode app`) or by a token on the API port; the proxy would send that token's
  calls to sign-in. So in mode distributed with the UI, the chart wants `tls.mode app`, and it
  refuses `webserver.uiTokenSecret`. In a mesh none of this applies: there the UI's token works
  as before.
- **Plain HTTP only for a try-out**: the proxy's cookie is sent over HTTPS only, unless
  `oauth2Proxy.cookieSecure: false`.

Outside Kubernetes it is the same beside each schedr process: the proxy on the host or in the
process's network namespace, schedr on 127.0.0.1 in `proxy_header` mode (a standalone's
default address). `examples/oauth2-proxy/compose.yaml` runs a standalone this way with Dex as
the issuer; `scripts/proxy-compose.sh` signs in through it, and `scripts/kind-proxy.sh` through
the chart's on a kind cluster.

### On a laptop

On a laptop, `schedr standalone --migrate` runs everything on localhost, with SQLite in the
data directory (`[worker] data_dir`, else `~/.local/share/schedr`), migrating the database at
start and applying `[database] change_notifications` once it holds the lease.

In this repository, **`make standalone`** does the same for trying things by hand (development
only): the debug binary just built, the Python environment of `uv sync` for DAG files and
tasks, and everything in `.schedr/` in the repository (git-ignored): the SQLite database
(`.schedr/schedr.db`, to open in an IDE), task logs and the journal. It runs the DAGs in
`examples/` unless `DAGS=<directory>` says otherwise. `examples/.schedrignore` leaves out
`test_*.py` and `conftest.py`: the examples' own tests, not DAG files. The API and the web UI are on
`0.0.0.0:8080` (`LISTEN`, all addresses by default, so it can be reached from outside WSL:
the UI at `http://<address>:8080/`, Swagger UI at `http://<address>:8080/api/v1/docs/`;
`schedr dags list` needs no `--server` with `0.0.0.0` or `127.0.0.1`) and the ops port on
8090. After `make docs`, the next `make standalone` points `[ui] docs_dir` at `site`,
so the UI serves the documentation at `/docs`. Python tasks fork from a fork
server, as in the chart's pods (see [The fork server](05-workers.md#the-fork-server));
`FORK_SERVER=false` spawns them, as the configuration's default does. It signs no one in
(auth mode `none`): on a network you don't trust, run `make standalone LISTEN=127.0.0.1`.
Ctrl-C stops it, after cutting the pages' open event streams about 3 seconds after the stop;
`make standalone-clean` starts afresh. A worker's code copies are read-only, so a task can't
change the code it runs; to delete a worker's `data_dir` by hand, make it writable first
(`chmod -R u+w <data_dir> && rm -r <data_dir>`).

**`make standalone-separate-ui`** runs a small federation, to see one UI over several
deployments of both kinds. `main` runs as separate roles on the DAGs of `DAGS`, and `second`
as a standalone with `--no-ui` on those of `DAGS2` (`examples/docs` by default). A folder's
subfolders are scanned too, so `main`, on `examples/`, has the DAGs under `examples/docs` as
well. A `schedr ui` in a process of its own serves both, at `http://<address>:8082/`. A
`schedr-postman` carries messages between them, and a second `schedr ui` listing it is the
federated postman UI, at `http://<address>:8084/` (see
[The federated postman UI](12-ui.md#the-federated-postman-ui)): the postman serves its view on
8097, proven by a token as in a mesh.

`main` is four schedr processes on one SQLite file, the links plain (`[tls] mode = "mesh"`)
as they are on this machine: a master, a standby master started once the API answers, a
webserver and a worker. The worker reaches the masters through
`scripts/master_proxy.py`, a stand-in for the chart's master Service: each new connection
goes to whichever master's `/readyz` answers. Kill the leading master and the standby takes
over within the [master lease period](14-timings.md#fixed-timings) (30 s), the worker
reconnects to it through the proxy, and runs go on. A worker has no database, so `main`'s
tasks can't read the `db` secret storage: the examples that read a secret fail there and
run on `second`.

`second` also has a root named `broken`, written to `.schedr/federation/broken/`. It holds
two DAG files that fail to import on purpose: one imports a module that is not installed,
and one raises an error that names an address with its password. `second`'s worker shows a
warning, and the Import errors page lists the two files, with the password masked. The
Deployments page shows the UI in a process of its own, `main`'s four processes with its
leader and standby, and `second` as one process holding its webserver, master and worker.

| `main` | Port | Ops port |
|---|---|---|
| the masters' address for the worker (the proxy) | 8070 | |
| the first master (gRPC) | 8072 | 8090 |
| the standby (gRPC) | 8071 | 8091 |
| the webserver (the API) | 8080 | 8093 |
| the worker (its log endpoint) | 8081 | 8094 |

`second` has its API on 8180, gRPC on 8170, its log endpoint on 8181 and ops on 8190. The
UI's ops port is 8092. `PORT_OFFSET` is added to every one of these ports, so
`PORT_OFFSET=10000` runs this next to a `make standalone`. Each deployment keeps its data in
`.schedr/federation/<name>/`, and the UI's configuration is written to
`.schedr/federation/ui.toml`. Ctrl-C stops them all; one process ending (a master killed to
see the takeover) leaves the others running.

## Running `schedr ui`

`schedr ui` is the web UI as its own process, over one or more webservers. It needs no
database and no DAG code. The server image is enough: it has the binary and the
documentation, and this role runs no user code. The base image has them too. The chart's
distributed mode deploys this process (`ui.enabled`, on by default), and its `mode: ui` deploys
it alone over other deployments; elsewhere, run it yourself. Standalone
already serves the same pages on its API port, and ignores `[ui] bind`, `[ui] port` and
`[ui] deployments`.

Point each deployment at that deployment's webserver. A name is letters, digits, `-` and
`_`, shown on the pages and used in their addresses, and each name once. With no list, or a
name that breaks those rules, `schedr ui` refuses to start and says what to fix.

```toml
[ui]
bind = "0.0.0.0"
port = 8082

[[ui.deployments]]
name = "etl"
url = "http://schedr-webserver.etl.svc:8080"

[[ui.deployments]]
name = "ml"
url = "http://schedr-webserver.ml.svc:8080"
```

It listens on `[ui] port` (8082), on all interfaces unless `[ui] bind` says otherwise.
Set `[ui.auth]` to choose how people sign in: `none`, `proxy_header` or `basic`
(see [Sign-in](08-network.md#sign-in)). With `none`, it warns when it listens beyond
localhost.

For each deployment, use `https://` to reach the webserver's `[webserver] ui_port` over
mTLS, with the UI's certificate configured in `[tls]`. Without mTLS, set `token_file`
to a file holding that webserver's `[webserver] ui_token_file` token. This lets the UI
pass the signed-in person's name to the webserver. The HTTP examples above send no
credentials; they suit APIs that allow callers without a token. The chart configures
this link for its own deployment.

Probes go to the ops port, as for the webserver: it is ready once it listens. `/docs`
serves the image's documentation when `[ui] docs_dir` points there. What the pages show, the themes and the times are [The web UI](12-ui.md).

## Running `schedr-postman` on Kubernetes

`schedr-postman` carries messages between deployments (see
[Running `schedr-postman`](../02-dags/22-events.md#running-schedr-postman)). It is a binary of
its own, so it always runs apart from schedr, a standalone's too: the chart's `mode: postman`
deploys it alone, in a release of its own, over the deployments it lists. Each of those sets
`mailbox.enabled`, which opens its mailbox port (8084) on its Service. For example, many
standalone releases without a UI of their own and one postman release for all of them:

```sh
# each deployment: its mailbox port, proven by a token from a Secret of its own
helm install eu charts/schedr --set standalone.ui=false --set mailbox.enabled=true \
  --set mailbox.tokenSecret.name=mailbox-tokens --set mailbox.tokenSecret.key=eu \
  --set config.MESSAGES__SENDER=eu
# the postman, over every one of them
helm install acme charts/schedr -f postman-values.yaml
```

```yaml
# postman-values.yaml
mode: postman
tls: {mode: mesh}        # plain HTTP with tokens; app: mTLS, below
postman:
  id: acme-postman
  federation: acme
  deployments:
    - name: eu
      url: http://eu-schedr.eu.svc.cluster.local:8084
      tokenSecret: {name: mailbox-tokens, key: eu}
    - name: us
      url: http://us-schedr.us.svc.cluster.local:8084
      tokenSecret: {name: mailbox-tokens, key: us}
```

How the mailbox port proves the postman:

| Release | Proof | Values |
|---|---|---|
| Standalone | A token, always: a standalone has no mTLS. | `mailbox.tokenSecret` |
| Distributed, `tls.mode: app` | The postman's certificate, naming `tls.postmanName` (`schedr-postman`). | the postman's from the CA this release's certificates come from |
| Distributed, `tls.mode: mesh`, Istio's policy on | The mesh: only the postmen's accounts reach the port, everyone else is denied there. | `istio.authorizationPolicy.mailbox.principals` |
| Distributed, `tls.mode: mesh` otherwise | A token. | `mailbox.tokenSecret` |

A pod reads only its own namespace's Secrets, so a token lives in two Secrets with the same
value: the deployment's (`mailbox.tokenSecret`) and the postman's (`tokenSecret` of that
deployment); at least 16 characters. Over mTLS (`tls.mode: app` in the postman release) the
postman's certificate must come from the CA the deployments trust: `tls.existingSecrets.postman`
or `tls.certManager.issuerRef` naming an issuer they share. The chart refuses to generate one,
since a generated CA is the release's own and no other release trusts it. For the same reason a
distributed release in `tls.mode: app` refuses `mailbox.enabled` over generated certificates:
their CA's key isn't kept, so no postman could get a certificate it trusts.

Copies (`postman.replicas`) split the deployments by a lease each. The postman's Service
serves its ops port: `/healthz`, `/readyz` and its metrics (`schedr_postman_left_out`,
`schedr_postman_down_seconds`; alert on the latter). It also serves its view for the federated
postman UI where it can prove the UI (`postman.view.port`, 8085; see
[The federated postman UI](12-ui.md#the-federated-postman-ui)):

| Postman release | Its view port | Values |
|---|---|---|
| `tls.mode: app` | Over mTLS: the UI's certificate, naming `tls.uiName`, from the CA the postman's comes from. The postman's cert-manager certificate also serves, naming its Service; one in `tls.existingSecrets.postman` must do the same (server auth, the Service's DNS names) | none |
| `tls.mode: mesh` | A token, from a Secret | `postman.view.tokenSecret` |
| `tls.mode: mesh`, no token | Not served | |

The federated postman UI is a release of its own, `mode: ui` with `ui.postmen` (never with
`ui.deployments`):

```yaml
# federated-postman-ui-values.yaml
mode: ui
tls: {mode: mesh}
ui:
  postmen:
    - name: acme
      url: http://acme-schedr-postman.msg.svc.cluster.local:8085
      tokenSecret: {name: postman-view, key: acme}
    - name: globex
      url: http://globex-schedr-postman.msg.svc.cluster.local:8085
      tokenSecret: {name: postman-view, key: globex}
```

To reach other federations, give the postman release its key, the peers it trusts and its buses
(see [Between federations](../02-dags/22-events.md#between-federations-kafka-and-rabbitmq)):

```sh
schedr-postman keys new acme.key        # prints the public key: give it to the other federations
kubectl -n msg create secret generic acme-postman-key --from-file=postman.key=acme.key
```

```yaml
postman:
  # ...the values above, and:
  keySecret: {name: acme-postman-key, key: postman.key}
  peers:
    - name: globex
      keys: ["AVzQdLeO/ueErQ/SrgRjG815yrtHqwGzoCqeamqOtqI="]
  buses:
    - name: main
      kind: kafka
      kafka:
        bootstrap.servers: kafka.kafka.svc.cluster.local:9092
        security.protocol: SASL_SSL
        sasl.mechanism: SCRAM-SHA-512
        sasl.username: schedr
        ssl.ca.location: /etc/kafka-ca/ca.crt
      passwordSecret: {name: kafka-schedr, key: password}    # becomes sasl.password_file
    - name: backup
      kind: rabbitmq
      rabbitmq: {url: "amqps://schedr@rabbitmq.rabbitmq.svc.cluster.local:5671/%2f"}
      passwordSecret: {name: rabbitmq-schedr, key: password}
  extraVolumes:
    - {name: kafka-ca, secret: {secretName: kafka-ca}}
  extraVolumeMounts:
    - {name: kafka-ca, mountPath: /etc/kafka-ca, readOnly: true}
```

The key is copied by an init container into memory, readable by the postman's user alone.
schedr-postman refuses a key others can read, and a Secret's files are readable by the pod's
group. A password or secret among a bus's `kafka` settings is refused, pointing to
`passwordSecret` or a file of `extraVolumes`.

## Failover

Only one master leads at a time (see [The master](04-master.md#one-master-per-database-the-lease)).
What happens when it goes away depends on the mode.

- **Standalone fails over by restarting.** Its worker reaches only its own process's master,
  on localhost. Restarted after a clean stop, it leads again at once; after a crash it waits
  up to the [master lease period](14-timings.md#fixed-timings) (30 s). In Kubernetes, the
  pod's restart is the failover.
- **A standby master beside a standalone doesn't help.** A `schedr master` on the same
  database takes over the lease when the standalone crashes, but it has no worker and no
  API, so the runs it creates wait. The restarted standalone then waits as a standby, and
  its own master refuses its worker ("not leading"), so nothing runs until the other master
  stops.
- **Distributed mode on Postgres fails over without stopping the tasks.** Workers run them
  on, reconnect, and send their results to whichever master leads next. With one
  master pod (`master.replicas: 1`, the default) the chart's failover is Kubernetes restarting it.
- **Hot standbys in the chart:** `master.replicas: 2` (mode distributed) runs a second master that
  waits while the first leads. It is never ready, so the master Service reaches the leader alone.
  When the leader dies the standby takes the lease, within the lease period (30 s) after a crash,
  at once after a clean stop; the workers reconnect through the Service. Each master migrates the
  schema once it leads (`--migrate`): the chart leaves out the migration init container, which
  would wait for the leader's lease. The pods prefer different nodes, unless `master.affinity`
  is set.
  - **An upgrade stops them all** (`strategy: Recreate`), as it does one: tasks run on, and the
    scheduling pauses until a new master leads.
  - **`helm upgrade --wait` waits for the standby** until its timeout, as it is never ready: leave
    `--wait` out, and watch `kubectl rollout status` of the webserver and the workers. For the
    same reason Kubernetes marks the masters' Deployment `ProgressDeadlineExceeded` after ten
    minutes; nothing is wrong.
- **Outside the chart** start a second `schedr master` on the same database, and give the workers a
  `[worker] master_url` that reaches only the master whose `/readyz` answers (a Service, or a load
  balancer with that health check). Stress scenarios 4 and 5 test that takeover
  ([Stress tests](11-stress.md)), `scripts/kind-standby.sh` the chart's on a local kind cluster of
  its own, and `make standalone-separate-ui` runs one on this machine, a small proxy standing in
  for the Service ([On a laptop](#on-a-laptop)).

## Killing the master or a worker

`kubectl delete pod` sends SIGTERM. The worker drains: a task that finishes within the grace
period ends `success` (one attempt), and one still running ends `interrupted` and runs again
without using a retry. `scripts/kind-distributed.sh` checks that with a worker deleted during
a 20 s task, and `scripts/kind-mesh.sh` checks it for standalone in the mesh.

A crash leaves no time to drain. `kubectl delete pod POD --force --grace-period=0` kills the
container at once. What schedr does then is in [State and failures](07-failures.md). With the
chart's defaults (one master, workers as a StatefulSet with a volume each, the [master lease period](14-timings.md#fixed-timings) of 30 s):

| Killed | The run | Attempts |
|---|---|---|
| The master pod | Finishes. Workers keep the task and register again with the new master. It holds the lease within the [master lease period](14-timings.md#fixed-timings) (30 s) of the old one's last renewal, after its pod has been scheduled and has started. The kind script allows 180 s for that. | The same attempt, `success`. No retry. Each worker is `disconnected` until it registers, then `active`. |
| A worker pod | Finishes when the task has a retry left. The default is `retries=0`, so a DAG that does not set `retries` fails the run here. The StatefulSet brings the pod back under the same name, with its volume, so the journal is still there. | `lost`, with `error_summary.exception` `WorkerRestarted` ("worker `<id>` restarted while the attempt ran (possibly out of memory)"), then `success`. The other worker stays `active`. |
| The standalone pod, SQLite on its volume | Finishes the same way. The volume keeps the database and the journal, so a run that already succeeded is still there. | `lost` / `WorkerRestarted`, then `success`, and the task needs a retry left. |

A worker listed `lost` after the master is killed means the downtime was counted against the
lease, which it must not be. A killed worker's attempt is `WorkerLost` instead of
`WorkerRestarted` when its new pod is not ready within the [worker lease](14-timings.md#fixed-timings) (60 s). That
is the rule, and the kind script prints it. The other worker has to stay `active`.

`scripts/kind-kill.sh` runs these three, in that order, on the local kind cluster `schedr-test`
(context `kind-schedr-test`; any other cluster name is refused). It is not part of `make check`.
The context's server has to be loopback; `scripts/kind-standalone.sh`,
`scripts/kind-distributed.sh` and `scripts/kind-mesh.sh` require the same, and all four
share `scripts/kind-lib.sh`.
It needs the images from `make image` and `make server-image`. `hold` sleeps 90 s with `retries=0`
(the master). `again` sleeps 30 s with `retries=1` and `retry_delay` of 0 (a worker, then
standalone). The default delay is 5 minutes, which would only postpone the same retry. `ping` is
a short run that has to still be `success` after the standalone pod is killed.

### On OpenShift, by hand

The same three checks, against a release that is already installed. Nothing in this repository
runs them: `scripts/kind-kill.sh` refuses every context except `kind-schedr-test`. A plain
`kubectl delete pod` is the drain above. The crash is the command with `--force
--grace-period=0`.

Put these DAGs where the workers or the standalone pod read their code. `ping` is the
short run whose history should survive the standalone crash:

```python
import time
from datetime import timedelta

from schedr import CommandOperator, Dag, task

with Dag("hold"):

    @task(retries=0)
    def hold() -> str:
        time.sleep(90)
        return "held"

    hold()

with Dag("again"):

    @task(retries=1, retry_delay=timedelta(0))
    def again() -> str:
        time.sleep(30)
        return "again"

    again()

with Dag("ping"):
    CommandOperator("ping", command="echo pong")
```

The call inside `with Dag` records the task. Decorating the function and not calling it
leaves a DAG with no tasks: a trigger still returns a run, and that run never starts `hold`
or `again`. `CommandOperator` records `ping` by being constructed there.

`CTX` and `NS` are the lab's context and namespace, `REL` the release name (`schedr` in the
kind scripts). Distributed, the CLI and the API are the webserver's. Standalone, the pod is
`schedr-0` and the same commands run there. The server image has no Python. Read the
attempts as JSON with `wget` and check them on the laptop.

```bash
CTX=<the lab context>
NS=<namespace>
REL=schedr
kubectl --context "$CTX" -n "$NS" exec "deploy/$REL-webserver" -c schedr -- \
  schedr runs trigger hold --server http://127.0.0.1:8080
```

When `hold`'s attempt has `started_at`, kill the master. The attempts stay that one attempt,
and it ends `success`. `schedr workers list` shows both workers `active` again;
`disconnected` in between is the lease starting over.

```bash
kubectl --context "$CTX" -n "$NS" delete pod \
  -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=master" \
  --force --grace-period=0
kubectl --context "$CTX" -n "$NS" exec "deploy/$REL-webserver" -c schedr -- \
  wget -qO- "http://127.0.0.1:8080/api/v1/runs/<run id>/tasks/hold/attempts"
```

Then `again`. Kill the pod named by that attempt's `worker_id` (`$REL-worker-0` or
`$REL-worker-1`), not a fixed pod:

```bash
kubectl --context "$CTX" -n "$NS" exec "deploy/$REL-webserver" -c schedr -- \
  schedr runs trigger again --server http://127.0.0.1:8080
kubectl --context "$CTX" -n "$NS" exec "deploy/$REL-webserver" -c schedr -- \
  wget -qO- "http://127.0.0.1:8080/api/v1/runs/<run id>/tasks/again/attempts"
kubectl --context "$CTX" -n "$NS" delete pod "<worker_id>" --force --grace-period=0
```

The attempts, oldest first, are `lost` with `WorkerRestarted`, then `success`. `WorkerLost`
instead, when the new pod was not ready within 60 s, is the same rule.

Standalone on SQLite: `ping` first, then `again`. The commands run in `$REL-0`. The attempt's
`worker_id` is that pod.

```bash
kubectl --context "$CTX" -n "$NS" exec "$REL-0" -c schedr -- \
  schedr runs trigger ping --server http://127.0.0.1:8080
kubectl --context "$CTX" -n "$NS" exec "$REL-0" -c schedr -- \
  schedr runs trigger again --server http://127.0.0.1:8080
kubectl --context "$CTX" -n "$NS" delete pod "<worker_id>" --force --grace-period=0
```

`ping` is still `success`. `again` is `lost` / `WorkerRestarted`, then `success` (`WorkerLost`
when the pod took longer than the 60 s lease).
