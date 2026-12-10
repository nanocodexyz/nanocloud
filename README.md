# nanocloud

Horizontally scalable Rust scope services on Postgres 19, built like nanocode: TigerStyle, bounded and preallocated, and no dependencies outside the nanocode org (`Cargo.lock` has zero registry packages). One Helm chart runs the whole thing on Kubernetes, with hands that are either sandboxless or kata VMs, as in Pyramid.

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
- **Any replica** takes any request and forwards it to the partition owner over a bounded connection pool. A connection serves one request at a time, so it holds at most one forward, and `forwards_max` and `forward_idle` default to `connections_max`: a forward never finds the pool exhausted, and an idle connection to each owner stays warm. With 8 drive processes of 512 clients sending each request to any replica, 3 and 6 replicas measured 682k and 843k ops/s against 1.02M and 961k sending to owners (p99 19 ms either way). Ownership moves on SIGTERM (drain, then leave), as soon as Postgres drops a crashed replica's membership session (each replica names its session in `application_name` and the others reap members that heartbeated on the running Postgres instance and whose session is gone, so a Postgres restart or failover reaps no one; connect directly, not through a transaction pooler), or on lease expiry when a host vanishes without closing its connections (`lease_ms`, 4 s).
- **Writes** append to a per-scope turn log (`nanocode-turnlog` over `nanocode-store-sql`) and are acknowledged only after Postgres commits them, batched per partition.
- **Lanes**: `threads` (default: the CPUs the process may use) single-worker executor lanes serve a replica, with connections and partition owners spread across them. One `drive` process tops out near 330k ops/s even read-only (its one reactor thread saturates), so a cluster is measured with several drive processes over disjoint scopes: `scope_first=N` starts a process's scopes at N (process i of k runs `scopes=S scope_first=i*S`), and their counts add. On one 128-vCPU host with Postgres 19 on local NVMe, 8 drive processes of 512 clients each (half writes, 15 s, `parts=32`) measured 1, 3, 6 and 12 replicas at 419k, 810k, 778k and 714k ops/s (p99 27 to 37 ms), and 306k, 636k, 631k and 468k ops/s with `parts=128`. Postgres executing the append inserts bounds the total there, not WAL flushes (fdatasync 32 µs): each append costs about 3 WAL records and 308 WAL bytes across the heap and both indexes, batches average 65 rows at 4 ms each with one batch in flight per partition, and `parts=128` adds WAL insert and index page contention. Committing several partitions' batches in one transaction measured 30 to 70% slower at 1 to 12 replicas, since one backend then runs them in turn and Postgres already groups concurrent commits. Under 8 drives a SIGKILL of one of 3, 6 or 12 replicas (kill at 8 s of 20) stalled the scopes it owned at most 394, 253 and 266 ms at 701k to 791k ops/s, a SIGTERM 68, 58 and 75 ms, with every acknowledged write read back.
- **Memory** is bounded by named limits: connections, queue depth, batch size, key/value bytes, hands. `connections_max` defaults to a third of the open-file limit, which `serve` raises to its hard limit, and `forwards_max` to `connections_max`. A connection borrows its input and output buffers from a shared pool only while it reads, routes and answers a request, and returns them before waiting for the next one, so idle and keep-alive connections hold none and memory follows the requests in flight, never past the bounds.
- **Shards**: `shard1=URL shard2=URL ...` (or `NANOCLOUD_SHARD1`, ...) after the main database URL spread the partitions over several Postgres instances in contiguous ranges, shard i of n holding partitions `[i*parts/n, (i+1)*parts/n)` with their leases, fences, turn log rows and data. Membership, hands and workspaces stay on the main database; a crashed member reaped there has its fences expired on every shard, and each shard commits its own partitions exactly as a single database does, so durability is unchanged. `migrate` records each shard's index and the shard count in `nanocloud_shard`, and `serve` refuses to start when its shard list differs, since partitions map to shards by count. The chart runs `postgres.shards` Postgres pods, or reads `externalDatabase.shardSecretKeys`; `bin/nanocloud-dst` draws 1 to 3 shards per seed, each with its own clock skew. On one 96-vCPU host with four Postgres 19 instances of 8 cores each on tmpfs (fsync and synchronous commit on), 8 drive processes of 512 clients (half writes, 15 s, `parts=32`) against 12 replicas of 4 cores measured 157k, 271k and 366k ops/s on 1, 2 and 4 shards (p99 120, 78 and 74 ms), where one database tops out near 165k at any replica count; a SIGKILL of one of 3 or 6 replicas under 2 drives of 64 clients stalled its scopes at most 19 to 23 ms, every acknowledged write read back.

## API

| Method | Path | Body | Answer |
|---|---|---|---|
| GET | `/scope/{s}` | | folded view `{"head":N,"values":{...}}` |
| POST | `/scope/{s}/append` | `{"k":"key","v":"value"}` | `{"seq":N}` |
| GET | `/scope/{s}/log?after=N` | | log rows |
| POST | `/scope/{s}/run` | `{"k":"<run id>","v":"<script>"}` | `{"run":..,"exit":..,"output":..,"seq":N,"replayed":bool}` |
| GET | `/healthz`, `/readyz`, `/metrics` | | liveness, readiness, Prometheus |
| GET | `/admin/held`, `/admin/stats` | | partitions held, counters |
| POST | `/admin/drain`, `/admin/abort` | | graceful drain, abort; only with `chaos=1` |

## Hands

`POST /scope/{s}/run` runs a shell script in that scope's hand, on the partition owner, and records `id exit output` under the reserved key `~run` in the scope's log. Retrying the latest run id answers from the log (`"replayed":true`, with the `seq` of the original record) instead of running again; a retry of an older id, such as one delayed in the network past a newer run, runs and records again. Runs are at least once across a crash between running and committing, and a run whose record does not commit answers 500 `uncertain` instead of running elsewhere. Output is stdout and stderr, cut to `value_bytes_max` minus the record syntax.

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

`deploy/kind/e2e.sh [sandboxless|kata]` builds both images, installs the chart on kind, checks a run, its replay and file persistence, then runs a hard kill drill and a SIGTERM drill with `nanocloud drive` and fails on any lost, duplicated or mismatched acknowledged write. On kind, kata mode maps the `kata` RuntimeClass to runc unless `REAL_KATA=1`, which installs kata-deploy (`KATA_VERSION`) on the kind node and runs hands as kata VMs under `RUNTIME_CLASS` (default `kata-qemu`); it needs `/dev/kvm` and the `vhost_vsock` module on the host. `CLUSTER`, `TAG`, `PORT` and `OUT` pick the kind cluster, image tag, local port and log prefix; each run talks to its cluster through its own `$OUT/nanocloud-<cluster>-<mode>.kubeconfig` and leaves the current kubectl context alone, so several runs can share one machine.

## Terminal client

`bin/nanocloud-tui` is a terminal client for a scope's agent sessions and automations, built on `nanocode-tui` and `nanocode-http`.

```sh
cargo build --release -p nanocloud-tui
target/release/nanocloud-tui --url http://127.0.0.1:8080 --scope demo
target/release/nanocloud-tui login     # check the server and scope and save them (and a bearer token, if given)
```

The server comes from `--url`, `NANOCLOUD_URL`, the address saved by `login`, then `http://127.0.0.1:8080`; the scope from `--scope`, `NANOCLOUD_SCOPE`, the saved scope, then `default`; a bearer token, for a server behind an auth proxy, from `NANOCLOUD_TOKEN` or the saved token (`l` on the home screen sets one).

Home lists sessions as Running, Needs you and Recent, with a preview beside the list (`p`), a review of a session's file edits (`v`) and a filter (`/`); `tab` switches to automations, where `p` pauses or resumes, `r` runs one now and `enter` lists its runs and opens a run's session. `n` starts a session (`tab` picks claude or codex), `enter` opens one in a tab, and `alt+1..9`, `gt`/`gT` and `ctrl+w` move between and close tabs. In a session, `enter` sends a message (queued as the next turn while one runs), `esc` twice cancels the running turn, `v` or `/review` shows the files the agent's edit tools changed (Claude `Edit`/`MultiEdit`/`Write` and Codex `apply_patch` calls that did not fail) as diffs, and `?` lists every key.

Every request counts against the server, so the client asks only for what the screen needs and shows the running count in its header:

| Action | Requests |
| --- | --- |
| start | 1 `GET sessions` (automations load when their tab opens: 1 list and 1 runs page) |
| preview | 1 `GET events?after=0&wait_ms=0`, cached until the session's `updated_ms` changes |
| open a session | 1 long poll; a previewed session reuses its preview and starts waiting at its cursor |
| live tab | 1 `GET events?after=N&wait_ms=20000` in flight, so an idle tab costs 3 a minute; while a turn streams, each answer is followed by a 250 ms pause so events arrive in batches |
| new session, send, cancel | 1 each |
| review | 0, built from the events the tab already has |
| pause, resume, run now | 1 each, applied locally without reloading the list |
| back home | 1 `GET sessions` when the list is older than 30 s |

Failed polls retry after 1 s, doubling to 30 s; 401 or 403 asks for a token, and 404 closes the stream.

## CI and releases

[CI](.github/workflows/ci.yml) runs on GitHub-hosted runners for every push to master and every pull request: the lockfile check (no registry packages), `cargo fmt`, `clippy -D warnings` and `cargo build --locked --release`, `helm lint` in both hand modes, and `deploy/kind/e2e.sh` for sandboxless hands and for kata hands as real VMs on the runner's KVM. The e2e jobs build the images from the CI binary (`--build-arg BIN=bin-prebuilt --build-context prebuilt=<dir>`); a plain `docker build` compiles from source.

To release, set the same version in `Cargo.toml`, `charts/nanocloud/Chart.yaml` (`version` and `appVersion`), land it on master and push the tag `vX.Y.Z`. [The release workflow](.github/workflows/release.yml) builds `linux/amd64` and `linux/arm64` images with provenance and SBOM attestations, pushes `ghcr.io/nanocodexyz/nanocloud:X.Y.Z` and `ghcr.io/nanocodexyz/nanocloud-hand:X.Y.Z` (and `latest` unless the version has a pre-release suffix), pushes the chart to `oci://ghcr.io/nanocodexyz/charts/nanocloud`, and creates a GitHub release with the packaged chart. Running it by hand (`workflow_dispatch`) builds everything without pushing.

```sh
helm install nc oci://ghcr.io/nanocodexyz/charts/nanocloud --version X.Y.Z -n nanocloud --create-namespace
```

`bin/nanocloud-dst` runs 2 to 4 replicas of the real replica code against a model Postgres under one seeded scheduler with simulated time, network cuts and latency, hard kills, SIGTERMs and store outages, then checks that no acknowledged append is lost, duplicated, reordered or gapped, that every row was written by the epoch holding its partition's fence, that reads and log pages are never stale, that definite refusals never land, that runs replay as documented and a replay answers as the first run did, `seq` included, that no epoch has two owners and that every scope is writable through every replica once faults stop. `nanocloud-dst --seed N --trace` replays one seed, `bin/nanocloud-dst/sweep.sh 0 10000` sweeps seeds in parallel, `TWICE=1` reruns each seed to check determinism, and `bin/nanocloud-dst/mutations.sh` breaks each guarantee in turn and fails unless a seed catches it.

Every setting is a `key=value` argument or a `NANOCLOUD_<KEY>` environment variable; `nanocloud` with no arguments prints them all.
