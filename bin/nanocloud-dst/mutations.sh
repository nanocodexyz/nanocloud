#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
target=${CARGO_TARGET_DIR:-$root/target/mutants}
only=" $* "
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
replica=crates/nanocloud/src/replica.rs
db=bin/nanocloud-dst/src/db.rs
body=crates/nanocloud/src/body.rs
shards=crates/nanocloud/src/shards.rs
sessions=crates/nanocloud/src/sessions.rs
mutations=(
    "ack-wrong-seq@$replica@s/replies\.push\(\(scope, seq, reply\)\)/replies.push((scope, seq + 1, reply))/@0..200"
    "forward-retries-post@$replica@s/Err\(Refusal::Forward\) if request\.method == Method::Post =>/Err(Refusal::Forward) if false =>/@0..2000"
    "seq-skips@$replica@s/let seq = fold\.head \+ \*rows \+ 1;/let seq = fold.head + *rows + 2;/@0..50"
    "unfenced-commit@$replica@s/\.commit\(self\.part, Some\(self\.epoch\), &batch\)/.commit(self.part, None, \&batch)/@0..50"
    "stale-read@$replica@s/(Ask::Read => \{\n\s*let fold = folded_view\(owner, scope\)\.await\?;\n)\s*owner\.fresh\(shared\.settings\.lease_ms\)\?;\n/\$1/@0..500"
    "store-error-definite@$replica@s/Counters::bump\(&self\.shared\.counters\.uncertain\);/Counters::bump(&self.shared.counters.uncertain);\n                let _ = Refusal::Uncertain;/; s/drop\(reply\.send\(Err\(Refusal::Uncertain\)\)\);/drop(reply.send(Err(Refusal::Store)));/@0..1000"
    "forward-definite@$replica@s/return Refusal::Uncertain\.answer\(out\);/return Refusal::Forward.answer(out);/@0..2000"
    "run-no-replay@$replica@s/\.filter\(\|record\| record\.id == id\)/.filter(|_| false)/@0..300"
    "replay-unrecorded-seq@$body@s/self\.run_seq = seq;//@0..300"
    "epoch-reissued@$db@s/let claimed = self\.model\.claim_lease\(part, node, ttl_ms, grace_ms\)\.await\?;/let claimed = self.model.claim_lease(part, node, ttl_ms, grace_ms).await?.map(|(epoch, until)| (epoch.saturating_sub(1).max(1), until));/@0..300"
    "stray-lease-kept@$replica@s/\.filter\(\|part\| shared\.owner\(\*part\)\.is_none\(\) && shared\.log\.held\(\*part\)\.is_some\(\)\)/.filter(|_| false)/@0..1000"
    "pool-no-evict@$replica@s/ErrorKind::OutOfMemory && evict\(shared\)/ErrorKind::OutOfMemory \&\& false/@0..3000"
    "reap-any-instance@$replica@s/ \|\| '\x40' \|\| CAST\(pg_postmaster_start_time\(\) AS TEXT\)//g; s/m\.presence LIKE '%\x40' \|\| CAST\(pg_postmaster_start_time\(\) AS TEXT\) AND //@600..700"
    "session-unleased@$sessions@s/ AND EXISTS \(SELECT 1 FROM nanocode_log_fence.*?BIGINT\)\)//@0..500"
    "session-unfenced@$sessions@s/ AND epoch = CAST\(..::text AS BIGINT\) RETURNING events/ RETURNING events/@0..500"
    "driver-never-settles@$sessions@s/                    _ => false,/                    _ => true,/@0..500"
    "lapsed-owner-kept@$replica@s/if shared\.log\.held\(Partition\(part\)\) != Some\(epoch\) \{/if false \&\& Some(epoch).is_some() {/@300..400"
    "lost-agent-kept@$sessions@s/spawn\(agent\.stop\(\)\);/spawn(agent.leave());/@100..200"
    "run-not-cancelled@$replica@s/pin!\(lapsed\(shared, part, epoch\)\)/pin!(std::future::pending::<()>())/@0..2000"
    "run-unfenced@$replica@s/        shared\.hands\.fence\(scope, epoch\)\.await\?;\n//@0..2000"
    "busy-part-released@$replica@s/\.partition\(\|part\| !shared\.busy\(\*part\)\)/.partition(|_| true)/@0..2000"
    "shard-load-misrouted@$shards@s/self\.of\(part\)\.load\(part, scope\)/self.shards[0].load(part, scope)/@0..300"
    "hand-call-lapse-not-run@$replica@s/Err\(Interrupted::Lapsed\) => \{\n(\s*)return Err\(sessions::RunError::Unknown/Err(Interrupted::Lapsed) => {\n\$1return Err(sessions::RunError::NotRun/@0..2000"
    "hand-call-error-not-run@$replica@s/Err\(Interrupted::Hand\(error\)\) => \{\n(\s*)return Err\(sessions::RunError::Unknown/Err(Interrupted::Hand(error)) => {\n\$1return Err(sessions::RunError::NotRun/@0..2000"
)
caught=0
missed=0
for mutation in "${mutations[@]}"; do
    IFS='@' read -r name file expr range <<<"$mutation"
    if [ "$only" != "  " ] && [[ "$only" != *" $name "* ]]; then
        continue
    fi
    rm -rf "$work/src"
    mkdir -p "$work/src"
    git -C "$root" ls-files -co --exclude-standard -z | (cd "$root" && xargs -0 cp --parents -t "$work/src")
    before=$(sha256sum "$work/src/$file")
    perl -0pi -e "$expr" "$work/src/$file"
    if [ "$(sha256sum "$work/src/$file")" = "$before" ]; then
        echo "MUTATION $name did not apply"
        exit 2
    fi
    if ! (cd "$work/src" && CARGO_TARGET_DIR=$target cargo build --locked --release -p nanocloud-dst >"$work/build.log" 2>&1); then
        tail -20 "$work/build.log"
        echo "MUTATION $name does not build"
        exit 2
    fi
    first=$("$target/release/nanocloud-dst" --seeds "$range" | grep -m1 '^FAIL' || true)
    if [ -n "$first" ]; then
        caught=$((caught + 1))
        echo "CAUGHT $name $first"
    else
        missed=$((missed + 1))
        echo "MISSED $name in seeds $range"
    fi
done
echo "MUTATIONS caught=$caught missed=$missed"
[ "$missed" -eq 0 ]
