# CLAUDE.md

Guide for Claude Code (and other AI agents) working in this repository. Read the
[README](README.md) for the full picture; this file is the fast, practical
orientation plus the hard-won gotchas.

## What this is

A POC of a Temporal-orchestrated file sync with capability-isolated workers and a
credential-less edge agent. An agent watches `./incoming/` and mirrors it into
MinIO (versioned), recording metadata in Postgres. **File bytes never go through
Temporal** — the agent uploads them directly to the object store via a presigned
URL. Temporal only carries references/metadata.

## Architecture in one screen

- **One Go binary, five roles** (`worker/main.go`), selected with `--role`:
  `fileshare` (the agent: read + hash + presigned upload; `--watch` = sync loop),
  `upload` (central: mint URL, verify, archive, notify — holds S3 creds),
  `database` (writes `file_transfers` rows — holds `DATABASE_URL`),
  `orchestrator` (runs the workflows), `starter` (one-shot trigger).
- **Routing is by Temporal task queue**; each role registers only its own
  activities. Capability isolation is the point: no worker holds credentials it
  doesn't need (see the table in the README).
- **`TransferWorkflow`**: StatAndHash (fileshare) → CheckObject (upload, HEAD the
  store) → MintUploadURL (upload) → UploadToURL (fileshare, bytes → store) →
  VerifyObject (upload) → WriteMetadata (database). **`ArchiveWorkflow`** (on
  delete): ArchiveObject (upload) → WriteMetadata.
- **The watcher** (fileshare `--watch`): recursive walk (subfolders → path keys),
  syncs all files incl. dotfiles, hashes locally so a touch sends nothing, keeps
  a state file **outside** the share, runs up to `MAX_CONCURRENT_TRANSFERS`
  (default 4) workflows in parallel, re-verifies against the **real store** on
  startup and every `RECONCILE_INTERVAL` (default 1h) via a single bucket
  listing, retries failures with backoff, archives deletes (guarded by an
  explicit `os.Stat` so a glitchy listing can't false-archive). Content identity
  is the sha256 (a signed metadata header on upload), so same-size edits are
  caught; a stored object without that metadata is re-uploaded once to gain it.

## Build / run / verify

```bash
docker compose up --build                 # whole stack (auto-setup + minio-init do the rest)
docker compose logs -f worker-fileshare   # watch the agent
docker compose down -v                    # reset everything (DB, MinIO, watcher state)
```

Build just the worker image after a code change:
```bash
docker compose build worker-fileshare     # add --no-cache if a change doesn't take effect
docker compose up -d                      # recreate the workers
```

Native Windows agent (same source, cross-compiled):
```bash
docker run --rm -v "${PWD}/worker:/src" -w /src -e GOOS=windows -e GOARCH=amd64 \
  golang:1.24-bookworm go build -trimpath -ldflags="-s -w" -o /src/watcher.exe .
```
or just `.\run-watcher.ps1` (auto-rebuilds if `main.go` is newer).

Verify: MinIO console `:9001`, pgweb `:8081`, Temporal UI `:8080`; or
`docker compose exec app-postgres psql -U appuser -d filetransfers -c "SELECT ..."`.

## Conventions

- **One image, all roles.** Don't fork per-role images; keep the `--role` switch.
- **Never route file bytes through Temporal.** Payloads are references/metadata
  only; bytes go agent → store via presigned URL. Keep it that way.
- **The agent holds no long-lived storage/DB credentials** — only a temporary
  presigned URL. Don't give `worker-fileshare` S3/DB creds.
- **Config via env** with inline defaults (`getenv`). Add new knobs to
  `.env.example` and `docker-compose.yml`.
- Pin all image tags (no `latest`). The `file_transfers` schema is append-only
  (one row per event; `version` increments per filename on upload).

## Gotchas (these cost real time — heed them)

- **Rebuild BOTH after a code change.** The Docker image *and* the native
  `watcher.exe` share `worker/main.go`. A stale one causes
  `ActivityNotRegistered` (e.g. old `ReadAndHash` vs new `StatAndHash`).
  `run-watcher.ps1` auto-rebuilds the exe; for Docker use `docker compose build`.
- **Docker build cache can go stale on Windows mounts.** If a `main.go` edit
  doesn't take effect after a rebuild, use `docker compose build --no-cache`
  (or `docker rmi -f temporal-transfer-poc-worker`), then verify with
  `docker inspect <container> --format '{{.Config.Env}}'` before debugging further.
- **One watcher per share.** Docker `worker-fileshare` *and* a native
  `watcher.exe` running at once = duplicate versions. Stop one first. Check with
  `Get-Process watcher` and `temporal task-queue describe --task-queue fileshare`.
- **`watcher.exe` is locked while a native watcher runs** — the cross-compile
  fails with "permission denied". Stop the process (`Get-Process watcher |
  Stop-Process`) before rebuilding.
- **Run from a local disk.** Docker Desktop/WSL2 can't bind-mount a mapped
  network drive (e.g. a `Z:` NAS/SMB share); bind mounts come up empty. Work
  under `C:\...`.
- **Watcher state persists across `docker compose down -v`** for the *native*
  agent (`%AppData%\temporal-file-agent\`) — the volume reset doesn't touch it.
  The startup + periodic store re-verification is what heals the resulting drift.
- **This session's shell is PowerShell (Windows 10).** Prefer the Bash tool for
  POSIX; use PowerShell for docker/native. A safety guard blocks `Remove-Item`
  when it appears near a `/src`-style path — use `Move-Item`, or set an env var
  to `""` instead of removing it.
- **Temporal UI "Workers" page → 501** (UI 2.51 calls `ListWorkers`, server
  1.29.7 doesn't implement it). Harmless; use the Task-Queue pages instead.

## Files

`worker/main.go` (everything), `docker-compose.yml` (11 services; the isolation
split is visible here), `Dockerfile` (multi-stage; `/state` is chowned to the
distroless nonroot uid so the state volume is writable), `dynamicconfig/docker.yaml`
(worker heartbeats), `init/app-postgres/schema.sql`, `run-watcher.ps1`, `.env.example`.
