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
- **Any replica** takes any request and forwards it to the partition owner over a bounded connection pool. Ownership moves on SIGTERM (drain, then leave) or on lease expiry after a crash (`lease_ms`, 4 s).
- **Writes** append to a per-scope turn log (`nanocode-turnlog` over `nanocode-store-sql`) and are acknowledged only after Postgres commits them, batched per partition.
- **Memory** is allocated up front from named bounds: connections, queue depth, batch size, key/value bytes, hands. Nothing grows with traffic.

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

`POST /scope/{s}/run` runs a shell script in that scope's hand, on the partition owner, and records `id exit output` under the reserved key `~run` in the scope's log. Retrying the latest run id answers from the log (`"replayed":true`) instead of running again. Runs are at least once across a crash between running and committing, and a run whose record does not commit answers 500 `uncertain` instead of running elsewhere. Output is stdout and stderr, cut to `value_bytes_max` minus the record syntax.

| | `hands=sandboxless` (default) | `hands=kata` |
|---|---|---|
| Runs in | the API replica, through nanocode's virtual shell (`nanocode-shell`, no processes) | one kata VM per scope: a StatefulSet `nch-<hash>` in `nanocloud-hands` running `nanocloud hand` |
| Files | `nanocode-workspace-fs` stored in Postgres, keyed by scope, so they follow the scope across failover | a PVC mounted at `/work`, kept while the hand sleeps |
| Start | instant | first run waits for the pod (`hand_start_ms`, 180 s) |
| Idle | dropped from the open table after `hand_idle_ms` | scaled to 0 replicas, PVC retained; the partition owner also scales down any running hand of its scopes it has not opened, such as one a crashed replica left |
| Isolation | no network, no commands outside the virtual shell | kata VM, privileged inside the VM like Pyramid's hands, admission policy, network policies |

Exit codes: 124 timeout (`run_ms`), 125 refused, 126 unanswered, 130 cancelled. At most `hands_max` hands are open per replica; the least recently used idle one is evicted first, and a busy one answers 429.

Sandboxless hands share the replica, so `serve` bounds them from its own resources. `hands_running` (default: CPUs minus `threads`, at least 1) runs may execute at once; one more answers 429 `hand_busy`, and a slot stays taken until its shell has actually stopped, even after the caller's deadline. `hands_memory_percent` (default 100) of `hands_memory` (required; the chart passes the API memory limit through the downward API and `hands.memoryPercent`) is split in half: `hand_bytes` of files for each of `hands_max` open hands, and `run_bytes` for each running shell, whose fuel (which counts every byte a run builds as well as its steps) is `run_bytes` over the measured 4 bytes a fuel unit can hold; file operations are sized to `run_ms` from the measured shell rate, and `run_ms` stops every run. Each shell worker thread raises its nice value by `hand_nice` (default 10) so the event loop keeps answering while runs saturate the CPU. `nanocloud drive adversarial=N` adds N seeded tasks running adversarial scripts (busy loops, output floods, deep recursion, many files and pipes) against the replicas while checking every acknowledged write; by default they run the kinds the replica bounds (`busy,yes,fill,recurse,files,pipes`), and `double`, `array` and `forks`, which grow shell memory that nanocode's shell does not yet cap, run only when `adversarial_kinds` names them.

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

Kubernetes:

```sh
docker build --target api -t ghcr.io/tempoxyz/nanocloud:0.1.0 .
docker build --target hand -t ghcr.io/tempoxyz/nanocloud-hand:0.1.0 .
helm upgrade --install nc charts/nanocloud -n nanocloud --create-namespace            # sandboxless
helm upgrade --install nc charts/nanocloud -n nanocloud --set hands.mode=kata          # kata VMs
```

`deploy/kind/e2e.sh [sandboxless|kata]` builds both images, installs the chart on kind, checks a run, its replay and file persistence, then runs a hard kill drill and a SIGTERM drill with `nanocloud drive` and fails on any lost, duplicated or mismatched acknowledged write. On kind, kata mode maps the `kata` RuntimeClass to runc unless `REAL_KATA=1`.

Every setting is a `key=value` argument or a `NANOCLOUD_<KEY>` environment variable; `nanocloud` with no arguments prints them all.
