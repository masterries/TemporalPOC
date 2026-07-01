# Temporal File-Transfer POC

A self-contained proof-of-concept for a **central, Temporal-orchestrated file
sync** with **capability-isolated workers** and an **edge agent that holds no
storage credentials**.

An agent watches a share directory and keeps its files in an S3-compatible
object store (MinIO): new files are uploaded, changed files become new versions,
deleted files are archived, and metadata is recorded in Postgres. Temporal is
the **control plane** (it carries only references and metadata); the **file
bytes never travel through Temporal** — they go straight from the agent to the
object store via a short-lived presigned URL. So there is **no file-size limit**
(100s of MB work), and the agent needs **no long-lived storage credentials**.

Everything runs locally with one command.

---

## Contents

- [Quick start](#quick-start)
- [How it works](#how-it-works)
- [Using it](#using-it)
- [Verify](#verify)
- [Run the agent natively on Windows](#run-the-agent-natively-on-windows)
- [Configuration](#configuration)
- [A note on storage](#a-note-on-storage)
- [Project layout](#project-layout)
- [Gotchas](#gotchas)
- [Scope](#scope)

---

## Quick start

**Requirements:** Docker + Docker Compose v2. Free host ports `7233`, `8080`,
`8081`, `9000`, `9001`. Run from a **local disk** (Docker Desktop on Windows/
macOS cannot bind-mount a mapped network drive — see [Gotchas](#gotchas)).

```bash
docker compose up --build
```

That's the whole setup (auto-setup creates the Temporal schema + `default`
namespace, `minio-init` creates and versions the buckets). Then drop a file into
`./incoming/` and watch it sync.

**Web UIs**

| UI | URL | Login |
|---|---|---|
| Temporal Web (workflows) | <http://localhost:8080> | — |
| MinIO console (objects) | <http://localhost:9001> | `minioadmin` / `minioadmin` |
| pgweb (metadata DB) | <http://localhost:8081> | — |

---

## How it works

### Workers (one binary, five roles)

The same image runs every role; the role is picked at runtime with `--role`.
Routing between roles is done purely with **Temporal task queues**.

| Role / queue | What it does | Access it holds |
|---|---|---|
| `fileshare` — the **agent** | Reads a file from the share, computes its SHA256, and streams the bytes **directly** to the object store via a presigned URL. With `--watch` it continuously syncs the share. | Share mount + Temporal only. **No** storage credentials, **no** DB. |
| `upload` — **central** | Mints presigned URLs, checks/verifies the stored object, archives objects, sends notifications. | S3 credentials only. No share, no DB. |
| `database` | Writes one metadata row per event to Postgres. | `DATABASE_URL` only. No share, no S3. |
| `orchestrator` | Runs the workflows. | Temporal address only. |
| `starter` | One-shot client to trigger a single transfer (in the `tools` profile). | Temporal address only. |

Credentials never colocate: the agent touches file content but holds no
store/DB secrets (it only uses a temporary presigned URL); the upload worker
holds S3 secrets but never sees the share or DB; the database worker holds only
`DATABASE_URL`; the orchestrator holds nothing.

### The transfer workflow

`TransferWorkflow` routes each step to the worker that has the right access:

```
1. StatAndHash    (fileshare) → size, sha256, mtime, agent endpoint      [no bytes]
2. CheckObject    (upload)    → already stored with this size AND sha256?  → if yes, skip
3. MintUploadURL  (upload)    → presigned PUT URL; the sha256 is a SIGNED metadata header
4. UploadToURL    (fileshare) → agent streams the file bytes to the store   ── data plane
5. VerifyObject   (upload)    → independent central HEAD (existence + size + sha256)
6. WriteMetadata  (database)  → one row: version, sha256, size, mtime, verified
```

Steps 3–4 loop (up to 3 rounds): the presigned URL expires after 10 minutes, so
a retry that outlives it gets a fresh URL instead of hammering a stale one. The
long agent activities heartbeat while they stream, so a dead agent is detected
within ~30s instead of the full activity timeout, and every activity has
bounded retries — a permanent failure fails the workflow (and fires the
notification) rather than retrying forever.

`ArchiveWorkflow` (triggered when a file is deleted from the share) runs
centrally: `ArchiveObject` (upload) moves the object to the archive bucket with
a **server-side copy** (no bytes pass through the worker; the sha256 metadata
travels with the object), then `WriteMetadata` records an `archived` event. On
any step failure the workflow fires a notification and returns the error.

### Data plane vs control plane

```
Agent ── SHA + "give me an upload URL" ──► Temporal ──► central mints presigned URL
Agent ────────────── file bytes (PUT) ──────────────────► Object store   (never via Temporal)
central ── verify object, record metadata ──► Postgres
```

Only metadata crosses Temporal (hashes, the URL string, sizes). This keeps
Temporal's workflow history small even for large files, and lets the agent run
without storage credentials.

---

## Using it

### Automatic sync (the watcher, on by default)

The `fileshare` worker runs with `--watch`. Just work in `./incoming/`:

```bash
echo "v1"          > incoming/report.txt          # -> version 1
echo "v2 changed"  > incoming/report.txt          # -> version 2
mkdir -p incoming/sub && echo x > incoming/sub/a  # -> uploaded as sub/a
rm incoming/report.txt                            # -> archived to transfers-archive
docker compose logs -f worker-fileshare           # watch it happen
```

What it does:

- **Recursive** — subfolders are synced too; the relative path (with `/`) is the
  object key, so the folder structure is preserved in the bucket.
- **All files** — including dotfiles (`.env.example`, `.gitignore`, …). Only the
  watcher's own state file is skipped.
- **Only real changes are sent** — the agent hashes locally first; a `touch` or
  metadata-only change that leaves the content identical sends **nothing**.
- **Versioned** — each content change is a new object version (bucket versioning
  is on) and a new Postgres row with an incrementing `version`.
- **Deleted → archived** — a file removed from the share is moved to
  `transfers-archive` and recorded as `archived`.
- **Parallel** — up to `MAX_CONCURRENT_TRANSFERS` (default 4) transfers/archives
  run at once, so one large or stuck file does not block the rest of the share.
- **Self-healing** — on startup **and** every `RECONCILE_INTERVAL` (default 1h),
  every known file is re-verified against the **real object store** with a
  single bucket listing (not local state or the DB). Anything missing after a
  reset/drift is re-uploaded; deletes that happened while offline are archived.
  Failed uploads are retried with backoff (30s → 5min).
- **State** is kept **outside the share** — a Docker volume (`/state`) for the
  container, or `%AppData%\temporal-file-agent\` for the native Windows agent.

### Manual trigger (the one-shot starter, optional)

Mainly to demonstrate archive-bucket routing (the watcher always uses the active
bucket). It is in the `tools` profile, so it does not start on its own:

```bash
echo "demo" > incoming/demo.txt
docker compose run --rm starter --role=starter --file=demo.txt --archive
```

> With the watcher on, it will also pick up `demo.txt` and upload its own copy to
> the active bucket. Treat the starter as a demo tool; the watcher is the real
> ingestion path.

---

## Verify

```bash
# object(s) in MinIO
docker compose exec minio mc alias set local http://localhost:9000 minioadmin minioadmin
docker compose exec minio mc ls --recursive local/transfers-active

# metadata rows in Postgres (or browse them at http://localhost:8081)
docker compose exec app-postgres psql -U appuser -d filetransfers \
  -c "SELECT filename, version, action, size_bytes, verified FROM file_transfers ORDER BY id;"
```

In the Temporal UI (<http://localhost:8080>), the `transfer-...` workflow shows
**Completed** with its activities on the `fileshare`, `upload` and `database`
queues. Worker/poller info is on each **Task Queue** page.

---

## Run the agent natively on Windows

The `fileshare` role is the natural edge component: it talks to Temporal and the
object store **outbound only**, holds **no credentials**, and can run as a
native `.exe` while everything else stays in Docker.

**1. Build `watcher.exe`** (cross-compile in Docker; local Go may be too old):

```bash
docker run --rm -v "${PWD}/worker:/src" -w /src \
  -e GOOS=windows -e GOARCH=amd64 golang:1.24-bookworm \
  go build -trimpath -ldflags="-s -w" -o /src/watcher.exe .
```

**2. Stop the in-container agent** (only one watcher per share):

```bash
docker compose stop worker-fileshare
```

**3. Run it** (PowerShell) — no MinIO or DB credentials needed:

```powershell
.\run-watcher.ps1
# or explicitly:
.\run-watcher.ps1 -ShareDir "C:\path\to\share" -ObjectStoreEndpoint "http://localhost:9000" -ReconcileInterval 1h
```

`run-watcher.ps1` sets `TEMPORAL_ADDRESS`, `SHARE_DIR`, `S3_PUBLIC_ENDPOINT` and
`RECONCILE_INTERVAL`, and **auto-rebuilds `watcher.exe` if `main.go` is newer**.
Keep the window open — it is a foreground process (closing the terminal stops
it). Ctrl+C to quit.

**Unattended (survives reboot/crash):** run it as a Windows service, e.g. with
[NSSM](https://nssm.cc/):

```powershell
nssm install TemporalWatcher "C:\path\to\temporal-poc\worker\watcher.exe" "--role=fileshare --watch"
nssm set TemporalWatcher AppEnvironmentExtra TEMPORAL_ADDRESS=localhost:7233 SHARE_DIR=C:\path\to\temporal-poc\incoming S3_PUBLIC_ENDPOINT=http://localhost:9000 RECONCILE_INTERVAL=1h
nssm start TemporalWatcher
```

### Network model (outbound-only agent)

The agent makes **outbound** connections only: to Temporal (`:7233`, control) and
to the object store (`:9000`/443, data). The central **never** connects back to
the agent, tasks are pulled by the worker, and worker heartbeats are pushed by
the worker. So the Windows host needs **one outbound rule** (agent → central; no
inbound rule) — the central cannot reach into the machine. Worker heartbeats (so
the UI can list workers) are enabled via `dynamicconfig/docker.yaml`
(`frontend.workerHeartbeatsEnabled: true`).

---

## Configuration

Every value has an inline default, so no `.env` is needed. Copy `.env.example`
to `.env` to override. Key knobs:

| Variable | Default | Meaning |
|---|---|---|
| `WATCH_INTERVAL` | `3s` | How often the watcher polls the share. |
| `RECONCILE_INTERVAL` | `1h` | Full re-verification against the store (`0` disables the periodic one; startup always runs). |
| `MAX_CONCURRENT_TRANSFERS` | `4` | How many transfer/archive workflows the watcher runs at once. |
| `S3_PUBLIC_ENDPOINT` | `http://minio:9000` (Docker) / `http://localhost:9000` (native) | Where the agent PUTs the bytes; the central presigns for this. |
| `S3_ACTIVE_BUCKET` / `S3_ARCHIVE_BUCKET` | `transfers-active` / `transfers-archive` | Bucket names. |
| `NOTIFY_WEBHOOK_URL` | *(empty)* | If set, failed workflows POST `{"text": ...}` (Slack/Teams-compatible); else failures are only logged. |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `minioadmin` | MinIO root; also the upload worker's `AWS_ACCESS_KEY_ID` / `SECRET`. |
| `APP_POSTGRES_USER` / `_PASSWORD` / `_DB` | `appuser` / `apppass` / `filetransfers` | Application metadata DB. |
| `TEMPORAL_POSTGRES_USER` / `_PASSWORD` | `temporal` | Temporal's own DB. |

### `file_transfers` table

One row per event: `action = 'uploaded'` (new content version) or `'archived'`
(deleted from the share). Columns: `id, filename, s3_bucket, s3_key,
s3_version_id, version, size_bytes, sha256, verified, source_modified_at (real
mtime), action, recorded_at`.

---

## A note on storage

Bucket versioning is **on**, so nothing is overwritten and delete markers don't
free space. Re-uploading the same file (e.g. delete → re-add) keeps **all**
versions, and archiving keeps a full copy in `transfers-archive`. So a file
cycled a few times can consume several times its size. For real use, bound it
with an S3 lifecycle policy (`mc ilm rule add ... --noncurrent-expire-days N
--expire-delete-marker`, and an expiry on the archive bucket), or disable
versioning if you don't need content rollback.

---

## Project layout

```
docker-compose.yml            # the whole stack; the capability split is visible here
Dockerfile                    # multi-stage Go build; ONE image for all roles
.env.example / .env           # configurable values
dynamicconfig/docker.yaml     # Temporal server dynamic config (worker heartbeats)
init/app-postgres/schema.sql  # creates file_transfers on first DB init
incoming/                     # the simulated share (bind-mounted, RW) -- drop files here
run-watcher.ps1               # run the agent natively on Windows (auto-rebuilds the exe)
worker/                       # Go module: one binary, five roles
  main.go
  go.mod / go.sum
```

---

## Shut down

```bash
docker compose down          # stop and remove containers
docker compose down -v       # also remove the Postgres / MinIO / state volumes
```

---

## Gotchas

- **Run from a local disk.** Docker Desktop (WSL2) cannot bind-mount a mapped
  **network drive**, so `./incoming` and `./init` come up empty from there. Use
  a local path (e.g. `C:\...`) or a Linux host.
- **One watcher per share.** Don't run the Docker `worker-fileshare` and a native
  `watcher.exe` against the same folder at once — they race and create duplicate
  versions. Stop one before starting the other.
- **Rebuild both after code changes.** The Docker image and the native
  `watcher.exe` share `worker/main.go`. Rebuild the image (`docker compose build`,
  add `--no-cache` if a change doesn't take effect — the build cache can go stale
  on Windows mounts) **and** rebuild `watcher.exe` (`run-watcher.ps1` does this
  automatically). Mismatched builds cause `ActivityNotRegistered` errors.
- **Temporal UI "Workers" page shows 501.** UI 2.51 calls a `ListWorkers` API
  that server 1.29.7 doesn't implement. Harmless; use the per-Task-Queue pages
  for worker info instead.

---

## Scope

A POC for routing, capability isolation, an outbound-only credential-less edge
agent, and observability. Production hardening (TLS, managed Postgres, the
`temporalio/server` image instead of `auto-setup`, storage lifecycle policies,
concurrent uploads, a real notification channel) is intentionally out of scope.
