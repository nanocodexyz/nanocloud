# nanocloud

Horizontally scalable Rust scope services on Postgres 19, built like nanocode: TigerStyle, bounded and preallocated, and no dependencies outside the nanocode org (`Cargo.lock` has no registry packages). One Helm chart runs the whole thing on Kubernetes, with hands that are either sandboxless or kata VMs, as in Pyramid.

## Architecture

```mermaid
flowchart LR
  client[client] --> svc[Service]
  svc --> a1[api replica]
  svc --> a2[api replica]
  svc --> a3[api replica]
  a1 <-->|forward to owner| a2
  a2 <-->|forward to owner| a3
  a1 --> pg[(Postgres 19)]
  a2 --> pg
  a3 --> pg
  a1 -->|kata mode| h1[hand StatefulSet per scope]
  h1 --> pvc[(PVC /work)]
```

- **Scopes** hash to a fixed number of partitions (`parts`, 32 by default, fixed at install). Each partition is leased by one replica through Postgres (`nanocode-partitions`), fenced by an epoch, so exactly one replica writes a scope at a time.
- **Any replica** takes any request and forwards it to the partition owner over a bounded connection pool. A connection serves one request at a time, so it holds at most one forward, and `forwards_max` defaults to `connections_max`: a forward never finds the connection pool exhausted, and up to `forward_idle` (default: `buffers`, the most forwards that can be in flight) idle connections to each owner stay warm. With 8 drive processes of 512 clients sending each request to any replica, 3 and 6 replicas measured 682k and 843k ops/s against 1.02M and 961k sending to owners (p99 19 ms either way). Ownership moves on SIGTERM (drain, then leave), as soon as Postgres drops a crashed replica's membership session (each replica names its session in `application_name` and the others reap members that heartbeated on the running Postgres instance and whose session is gone, so a Postgres restart or failover reaps no one; connect directly, not through a transaction pooler), or on lease expiry when a host vanishes without closing its connections (`lease_ms`, 4 s).
- **Writes** append to a per-scope turn log (`nanocode-turnlog` over `nanocode-store-sql`) and are acknowledged only after Postgres commits them, batched per partition.
- **Lanes**: `threads` (default: the CPUs the process may use) single-worker executor lanes serve a replica, with connections and partition owners spread across them. One `drive` process tops out near 330k ops/s even read-only (its one reactor thread saturates), so a cluster is measured with several drive processes over disjoint scopes: `scope_first=N` starts a process's scopes at N (process i of k runs `scopes=S scope_first=i*S`), and their counts add. On one 128-vCPU host with Postgres 19 on local NVMe, 8 drive processes of 512 clients each (half writes, 15 s, `parts=32`) measured 1, 3, 6 and 12 replicas at 419k, 810k, 778k and 714k ops/s (p99 27 to 37 ms), and 306k, 636k, 631k and 468k ops/s with `parts=128`. Postgres executing the append inserts bounds the total there, not WAL flushes (fdatasync 32 µs): each append costs about 3 WAL records and 308 WAL bytes across the heap and both indexes, batches average 65 rows at 4 ms each with one batch in flight per partition, and `parts=128` adds WAL insert and index page contention. Committing several partitions' batches in one transaction measured 30 to 70% slower at 1 to 12 replicas, since one backend then runs them in turn and Postgres already groups concurrent commits. Under 8 drives a SIGKILL of one of 3, 6 or 12 replicas (kill at 8 s of 20) stalled the scopes it owned at most 394, 253 and 266 ms at 701k to 791k ops/s, a SIGTERM 68, 58 and 75 ms, with every acknowledged write read back.
- **Memory** is bounded by named limits: buffers, folds, queue depth, batch size, key/value bytes, hands. Connections and memory are sized apart: `connections_max` defaults to a third of the open-file limit, which `serve` raises to its hard limit, and `forwards_max` to `connections_max`, while a connection borrows its input and output buffers from a shared pool of `buffers` pairs only while it reads, routes and answers a request, and returns them before waiting for the next one, so idle and keep-alive connections hold none. `buffers` defaults to half of the memory (the cgroup limit, else MemTotal) beside the hands' share, `hands_memory_percent` of `hands_memory`, and never exceeds `connections_max + forwards_max`, the most pairs that can be lent; a forward holds two pairs, so it is at least 2. `folds_bytes` defaults to the memory the pool and hands leave. When every pair is lent, a new request is answered 503 `buffers_full` and a forward is refused as busy (`buffers_refused` counts both), so memory stays within the bounds.
- **Shards**: `shard1=URL shard2=URL ...` (or `NANOCLOUD_SHARD1`, ...) after the main database URL spread the partitions over several Postgres instances in contiguous ranges, shard i of n holding partitions `[i*parts/n, (i+1)*parts/n)` with their leases, fences, turn log rows and data. Membership, hands and workspaces stay on the main database; a crashed member reaped there has its fences expired on every shard, and each shard commits its own partitions exactly as a single database does, so durability is unchanged. `migrate` records each shard's index and the shard count in `nanocloud_shard`, and `serve` refuses to start when its shard list differs, since partitions map to shards by count. The chart runs `postgres.shards` Postgres pods, or reads `externalDatabase.shardSecretKeys`; `bin/nanocloud-dst` draws 1 to 3 shards per seed, each with its own clock skew. On one 96-vCPU host with four Postgres 19 instances of 8 cores each on tmpfs (fsync and synchronous commit on), 8 drive processes of 512 clients (half writes, 15 s, `parts=32`) against 12 replicas of 4 cores measured 157k, 271k and 366k ops/s on 1, 2 and 4 shards (p99 120, 78 and 74 ms), where one database tops out near 165k at any replica count; a SIGKILL of one of 3 or 6 replicas under 2 drives of 64 clients stalled its scopes at most 19 to 23 ms, every acknowledged write read back.

## API

[docs/API.md](docs/API.md) covers bearer auth and API keys, backends, sessions, turns, streaming, OpenAI-compatible chat completions and usage, with curl examples.

| Method | Path | Body | Answer |
|---|---|---|---|
| GET | `/scope/{s}` | | folded view `{"head":N,"values":{...}}` |
| POST | `/scope/{s}/append` | `{"k":"key","v":"value"}` | `{"seq":N}` |
| GET | `/scope/{s}/log?after=N` | | log rows |
| POST | `/scope/{s}/run` | `{"k":"<run id>","v":"<script>"}` | `{"run":..,"exit":..,"output":..,"seq":N,"replayed":bool}` |
| GET | `/healthz`, `/readyz`, `/metrics` | | liveness, readiness, Prometheus |
| GET | `/admin/held`, `/admin/stats` | | partitions held, counters |
| POST | `/admin/drain`, `/admin/abort` | | graceful drain, abort; only with `chaos=1` |

## Agents

With `platform=1` a replica also runs agent sessions through nanocode's own harnesses: Claude and Codex (the version-pinned Claude Code and Codex prompts), Antigravity and Pi, each with its harness's own tools (Claude's `Bash`, `Read`, `Write`, `Edit`, … and Code Mode), which run on the session's hand over nanocode's remote Code Mode: the scope's hosted hand, or a native hand, a user's machine connected with `nanocloud connect` (docs/API.md, Hands). A session belongs to a partition of the main database, its scope's partition modulo the main database's partition count (with no shards, simply its scope's partition), so its claim and that partition's fence share one database: the replica holding that partition's lease drives it, and claims it by bumping the session's epoch in a statement that only succeeds while `nanocode_log_fence` shows it holding that partition at that epoch. Every event a driver writes carries its session epoch, so a driver that lost the session can no longer write. The agent's durable state is nanocode's gate log in the same Postgres (`SqlGates::log`), with each session's state summary saved beside the session after every turn, since that log keeps no session index another process could read; so when a replica dies mid-turn the next lease holder reopens the session and resumes the turn from its last committed checkpoint (`turn.resumed`) instead of starting it over. Turns run one at a time per session, in order; each replica drives at most `drivers_max` sessions, oldest pending turn first, and lets a session go after `session_idle_ms` without input.

| Method | Path | Body | Answer |
|---|---|---|---|
[docs/API.md](docs/API.md) lists the session, turn, streaming, model, backend and usage routes with curl examples.

`state` is `queued` or `running` while a turn waits or runs, else `failed` with its `error` when the latest turn failed, else `idle`. `seq` is dense per session from 1, and `next` is the `after` to poll with. Event kinds: `session.opened` `{"epoch","part","lease","node","resumed"}` each time a replica claims the session, `turn.started` or `turn.resumed` `{"epoch","prompt","origin"}` (`origin` is `api`, `cron`, `manual` or `hook`), `assistant.delta` and `reasoning.delta` `{"text"}` coalesced every 250 ms, nanocode's own `tool.call`, `tool.result`, `assistant.message` and `run.error` payloads, then `turn.done` `{"final_message","usage"}`, `turn.failed` `{"error"}` or `turn.cancelled`, and `session.idle` when the driver lets the session go. A session that cannot open (its harness has no login on this server, or the runtime rejects its saved state) gets `session.failed` `{"error"}` and `turn.failed` for each waiting turn instead of being retried; a later prompt tries again. A transient failure (Postgres, the network) leaves the turn queued for the next claim. An event whose data does not fit in `event_bytes` is stored as `{"omitted_bytes":N}`, and a page shows one that does not fit its response as the same. A tool's output is cut to `tool_bytes`.

## Automations

An automation owns one session and appends its prompt to it as a new turn on a cron schedule, on a webhook, or by hand.

| Method | Path | Body | Answer |
|---|---|---|---|
| POST | `/v1/automations` | `{"scope","prompt","harness"?,"model"?,"cron"?}` | `{"id","session","hook","cron","next_ms"}` |
| GET | `/v1/automations?scope=S` | | `{"automations":[{"id","session","prompt","cron","next_ms","hook","paused","last_run":{"fired_at_ms","turn","outcome"}\|null}]}` |
| GET | `/v1/automations/{id}/runs` | | `{"id","runs":[{"fired_at_ms","session","turn","origin","outcome","error"?}]}`, newest first, at most `page_rows` |
| POST | `/v1/automations/{id}/run` | any text, optional | `{"session","turn"}` |
| POST | `/v1/automations/{id}/pause` | | `{"id","paused":true,"next_ms":null}` |
| POST | `/v1/automations/{id}/resume` | | `{"id","paused":false,"next_ms"}` |
| POST | `/v1/automations/{id}/delete` | | `{"id","deleted":true}` |
| POST | `/v1/hooks/{hook}` | any text, optional | `{"session","turn"}` |

Cron is five fields in UTC (`*`, numbers, ranges, lists and `/step`). The replica holding the automation's partition fires a due tick by moving `next_ms` forward with a compare-and-swap in the same statement that queues the turn, so a tick fires once even when two replicas briefly both think they hold the partition, and after downtime the missed ticks fire once together. A run or hook appends its request body to the prompt after a blank line. `hook` is a 32-character secret: anyone who has it can fire the automation. A paused automation fires no ticks and its hook answers 409 `paused`, while `run` still works; resuming schedules the next tick from now, so ticks missed while paused do not fire. Every firing records a run in the same statement that queues its turn, and a run's `outcome` is its turn's: `queued`, `running`, `cancelling`, `done`, `failed` or `cancelled`.

## Credentials

Claude and Codex sessions sign in with a Claude subscription and a ChatGPT (Codex) subscription (Claude also takes an Anthropic API key from `claude_api.json`); Antigravity and Pi take API keys (`antigravity.json`, `pi.json`, see [docs/API.md](docs/API.md)). `credentials=DIR` (the chart mounts `platform.credentialsSecret` there) seeds Postgres from `DIR/claude.json` (Claude Code's `~/.claude/.credentials.json`) and `DIR/codex.json` (Codex's `~/.codex/auth.json`) when Postgres has none yet; after that Postgres is the source of truth. With `platform=1`, `serve` starts with a Claude login, a Codex login, both or neither, and logs which it has; a session of a harness with no login fails with `session.failed` naming the missing file. A replica refreshes an expiring token and writes the result back with a compare-and-swap on the credential's revision, so replicas never race two refreshes onto one rotating refresh token, and the others read the new one. Refreshing rotates the refresh token away from wherever the files were copied from, which then has to sign in again: give nanocloud a login of its own (`claude setup-token`, a separate `codex login`) rather than a copy of one in use.

## Hands

`POST /scope/{s}/run` runs a shell script in that scope's hand, on the partition owner, and records `id exit output` under the reserved key `~run` in the scope's log. Retrying the latest run id answers from the log (`"replayed":true`, with the `seq` of the original record) instead of running again; a retry of an older id, such as one delayed in the network past a newer run, runs and records again. Runs are at least once across a crash between running and committing, and a run whose record does not commit answers 500 `uncertain` instead of running elsewhere. Output is stdout and stderr, cut to `value_bytes_max` minus the record syntax. Each run carries its partition's epoch: the owner records it as the workspace's fence before the run starts, every workspace commit checks that fence in the same transaction, and a kata hand refuses a run below the highest epoch it has seen, so a write from an owner whose partition has moved is refused. A run whose partition lease lapses or moves while it runs is cancelled and answers 500 `uncertain`. A replica keeps a partition the plan would move while a run or a session turn is in flight on it, and starts no new session turn there, so a replica that rejoins takes a partition back only once it is idle.

| | `hands=sandboxless` (default) | `hands=kata` |
|---|---|---|
| Runs in | the API replica, through nanocode's virtual shell (`nanocode-shell`, no processes), on `hands_running` runner threads shared by every open hand; an open hand holds only its table entry and cached files (about 9 KB idle, 1,000 open hands in 44 MB RSS) | one kata VM per scope: a StatefulSet `nch-<hash>` in `nanocloud-hands` running `nanocloud hand` |
| Files | `nanocode-workspace-fs` stored in Postgres, keyed by scope, so they follow the scope across failover | a PVC mounted at `/work`, kept while the hand sleeps |
| Start | instant | first run watches its pod (`hand_start_ms`, 180 s) and runs as soon as `nanocloud hand` answers `/healthz` inside it, without waiting for kubelet readiness; on kind a sleeping hand wakes in 0.9 s with `kata-clh` and the guest initrd stored uncompressed (`initrd=` instead of `image=` in the kata configuration), 2.6 s with kata-deploy's default qemu image, most of it guest boot |
| Idle | dropped from the open table after `hand_idle_ms` | scaled to 0 replicas, PVC retained; the partition owner also scales down any running hand of its scopes it has not opened, such as one a crashed replica left |
| Isolation | no network, no commands outside the virtual shell | kata VM, privileged inside the VM like Pyramid's hands, admission policy, network policies |

Exit codes: 124 timeout (`run_ms`), 125 refused, 126 unanswered, 130 cancelled. At most `hands_max` hands are open per replica; the least recently used idle one is evicted first, and a busy one answers 429.

Sandboxless hands share the replica, so `serve` bounds them from its own resources. `hands_running` (default: the CPUs the process may use) runs may execute at once; one more answers 429 `hand_busy`, and a slot stays taken until its shell has actually stopped, even after the caller's deadline. `hands_memory_percent` (default 100) of `hands_memory` (required; the chart passes the API memory limit through the downward API and `hands.memoryPercent`) is split in half: `hand_bytes` of files for each of `hands_max` open hands, and `run_bytes` of live memory for each running shell, which nanocode's shell counts and refuses past (exit 125), and function nesting stops at `run_bytes` over the shell's stack per level (`ENGINE_STACK` over 5000 levels, about 25 KiB), so a deep recursion's stack fits in `run_bytes` too (176 levels with 30 runners in a 512Mi pod, where 30 concurrent `f(){ f; }; f` runs stay at 102 MB RSS with 1,024 hands open); fuel and file operations are sized to `run_ms` from the measured shell rates (100M steps/s, 1,045 file operations/s), and `run_ms` stops every run. Each runner thread raises its nice value by `hand_nice` (default 10) so the event loop keeps answering while runs saturate the CPU. `nanocloud drive adversarial=N` adds N seeded tasks running adversarial scripts (busy loops, output floods, deep recursion, doubling strings, growing arrays, many files, pipes and background jobs) against the replicas while checking every acknowledged write; `adversarial_kinds` picks a subset of `busy,double,array,yes,fill,recurse,files,pipes,forks` (default: all).

Kata mode follows Pyramid's hand pods: `runtimeClassName: kata`, `OnDelete` updates, PVC retention Delete on delete and Retain on scale down, no service account token, no service links, RuntimeDefault seccomp, `fsGroup: 1000`, Istio off, the `security.tempo.xyz/exception-*` annotations, a namespace with PSA `privileged`, a ValidatingAdmissionPolicy that admits only kata pods without host namespaces, host paths or host ports, a ResourceQuota, and network policies that deny by default, allow ingress only from API pods on the hand port and egress only to DNS and the public internet.

## Run it

Local, against Postgres in Docker:

```sh
docker run -d --name ncpg -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:19
export DATABASE_URL=postgres://postgres:pw@127.0.0.1:55432/postgres
cargo build --release
target/release/nanocloud migrate parts=32
for p in 1 2 3; do NANOCLOUD_CHAOS=1 target/release/nanocloud serve listen=127.0.0.1:808$p parts=32 hands_memory=268435456 & done
curl -s -XPOST localhost:8081/scope/demo/run -d '{"k":"r1","v":"echo hi > f; cat f"}'
target/release/nanocloud drive $DATABASE_URL replicas=127.0.0.1:8081,127.0.0.1:8082,127.0.0.1:8083 parts=32 seconds=20 adversarial=8 kill=http@8 victim=127.0.0.1:8083
```

`nanocloud drive` prints a JSON report and exits non-zero when an acknowledged write is missing, mismatched, duplicated or leaves a gap in its scope's log (`acknowledged writes broken`), or when more than `unreadable_max` (default 0) acknowledged scopes could not be read back within `retry_ms` (`verification incomplete`; their writes count as `unverified_acks`, never as broken). A replica answering 503 `connections_full` refused the connection before reading the request, so drive retries it on the next replica within `retry_ms`.

Kubernetes:

```sh
docker build --target api -t ghcr.io/nanocodexyz/nanocloud:0.1.0 .
docker build --target hand -t ghcr.io/nanocodexyz/nanocloud-hand:0.1.0 .
helm upgrade --install nc charts/nanocloud -n nanocloud --create-namespace            # sandboxless
helm upgrade --install nc charts/nanocloud -n nanocloud --set hands.mode=kata          # kata VMs
```

`api.adminTokenSecret` names a Secret whose `api.adminTokenKey` (default `admin-token`) the API pods read as `admin_token` (`NANOCLOUD_ADMIN_TOKEN`).

`deploy/kind/e2e.sh [sandboxless|kata]` builds both images, installs the chart on kind, checks a run, its replay and file persistence, then runs a hard kill drill and a SIGTERM drill with `nanocloud drive` and fails on any lost, duplicated or mismatched acknowledged write. On kind, kata mode maps the `kata` RuntimeClass to runc unless `REAL_KATA=1`, which installs kata-deploy (`KATA_VERSION`) on the kind node and runs hands as kata VMs under `RUNTIME_CLASS` (default `kata-qemu`); it needs `/dev/kvm` and the `vhost_vsock` module on the host. `CLUSTER`, `TAG`, `PORT` and `OUT` pick the kind cluster, image tag, local port and log prefix; each run talks to its cluster through its own `$OUT/nanocloud-<cluster>-<mode>.kubeconfig` and leaves the current kubectl context alone, so several runs can share one machine.

## Terminal client

`bin/nanocloud-tui` is a terminal client for a scope's agent sessions and automations (the `/v1` API that `platform=1` serves), built on `nanocode-tui` and `nanocode-http`.

```sh
cargo build --release -p nanocloud-tui
target/release/nanocloud-tui --url http://127.0.0.1:8080 --scope demo
target/release/nanocloud-tui login     # check the server and scope and save them, with the API key from --key or the prompt
target/release/nanocloud-tui whoami    # which key the server sees
target/release/nanocloud-tui keys create ci   # mint an API key (admin keys only); also keys, keys revoke ID
```

The server comes from `--url`, `NANOCLOUD_URL`, the address saved by `login`, then `http://127.0.0.1:8080`; the scope from `--scope`, `NANOCLOUD_SCOPE`, the saved scope, then `default`; an API key (or the admin token, see [docs/API.md](docs/API.md)) from `--key`, `NANOCLOUD_API_KEY`, `NANOCLOUD_TOKEN` or the saved key (`l` on the home screen sets one).

Home lists sessions as Running (queued or started) and Recent, newest first, with a preview beside the list (`p`), a review of a session's file edits (`v`) and a filter (`/`); a session whose latest turn failed (`state` `failed`) shows under Needs you. `tab` switches to automations, with each one's schedule, next run or `paused`, prompt, session and recent runs: `enter` opens its session, `r` runs it now and `p` pauses or resumes it. `n` starts a session (`tab` picks claude or codex), `enter` opens one in a tab, and `alt+1..9`, `gt`/`gT` and `ctrl+w` move between and close tabs. In a session, `enter` sends a prompt (queued as the next turn while one runs), `esc` twice cancels the running and queued turns, `v` or `/review` shows as diffs the `apply_patch` patches the agent ran through `sandbox_shell` (and Claude `Edit`/`MultiEdit`/`Write` calls) that did not fail, and `?` lists every key. A turn shows its prompt when `turn.started` carries one, and a `turn N` divider otherwise; the title is the first prompt line.

Every request counts against the server, so the client asks only for what the screen needs and shows the running count in its header:

| Action | Requests |
| --- | --- |
| start | 1 `GET /v1/sessions?scope=` (automations load when their tab opens: 1 `GET /v1/automations?scope=`, then 1 `GET runs` for each automation selected) |
| preview | 1 `GET events?after=0&wait_ms=0`, cached until the session's `events` count changes |
| open a session | 1 long poll; a previewed session reuses its preview and starts waiting at its cursor |
| live tab | 1 `GET events?after=N&wait_ms=20000` in flight, so an idle tab costs 3 a minute; while a turn streams, each answer is followed by a 250 ms pause so events arrive in batches |
| new session | 2: `POST /v1/sessions`, then `POST prompt` |
| send, cancel, run now | 1 each, applied locally without reloading the list |
| pause, resume | 2: `POST pause` or `resume`, then `GET /v1/automations` |
| review | 0, built from the events the tab already has |
| back home | 1 `GET /v1/sessions` when the list is older than 30 s |

Failed polls retry after 1 s, doubling to 30 s; 401 or 403 asks for a token, and 404 closes the stream.

## CI and releases

[CI](.github/workflows/ci.yml) runs on GitHub-hosted runners for every push to master and every pull request: the lockfile check (`deploy/ci/lockfile.sh`), `cargo fmt`, `clippy -D warnings` and `cargo build --locked --release`, `helm lint` in both hand modes, and `deploy/kind/e2e.sh` for sandboxless hands and for kata hands as real VMs on the runner's KVM. The e2e jobs build the images from the CI binary (`--build-arg BIN=bin-prebuilt --build-context prebuilt=<dir>`); a plain `docker build` compiles from source.

To release, set the same version in `Cargo.toml`, `charts/nanocloud/Chart.yaml` (`version` and `appVersion`), land it on master and push the tag `vX.Y.Z`. [The release workflow](.github/workflows/release.yml) builds `linux/amd64` and `linux/arm64` images with provenance and SBOM attestations, pushes `ghcr.io/nanocodexyz/nanocloud:X.Y.Z` and `ghcr.io/nanocodexyz/nanocloud-hand:X.Y.Z` (and `latest` unless the version has a pre-release suffix), pushes the chart to `oci://ghcr.io/nanocodexyz/charts/nanocloud`, and creates a GitHub release with the packaged chart. Running it by hand (`workflow_dispatch`) builds everything without pushing.

```sh
helm install nc oci://ghcr.io/nanocodexyz/charts/nanocloud --version X.Y.Z -n nanocloud --create-namespace
```

`bin/nanocloud-dst` runs 2 to 4 replicas of the real replica code against a model Postgres under one seeded scheduler with simulated time, network cuts and latency, hard kills, SIGTERMs and store outages, then checks that no acknowledged append is lost, duplicated, reordered or gapped, that every row was written by the epoch holding its partition's fence, that reads and log pages are never stale, that definite refusals never land, that runs replay as documented and a replay answers as the first run did, `seq` included, that no epoch has two owners, that every scope is writable through every replica once faults stop, that a replica claims an agent session only under the partition epoch it holds and writes its events only at the session epoch it claimed, and that every session gets driven. `nanocloud-dst --seed N --trace` replays one seed, `bin/nanocloud-dst/sweep.sh 0 10000` sweeps seeds in parallel, `TWICE=1` reruns each seed to check determinism, and `bin/nanocloud-dst/mutations.sh` breaks each guarantee in turn and fails unless a seed catches it.

Every setting is a `key=value` argument or a `NANOCLOUD_<KEY>` environment variable; `nanocloud` with no arguments prints them all.
