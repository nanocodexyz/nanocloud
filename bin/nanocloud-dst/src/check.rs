use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use nanocode_partitions::Partition;
use serde_json::Value;
use turnlog::parted::{ModelParts, place};

use crate::{
    sim::{Config, Kind, Op},
    world,
};

const RUN_KEY: &str = "~run";

struct Row {
    body: String,
    key: String,
    value: String,
    epoch: Option<u64>,
    fence: u64,
}

fn parsed(body: &str) -> Option<(String, String)> {
    let value: Value = serde_json::from_str(body).ok()?;
    Some((
        value.get("k")?.as_str()?.to_owned(),
        value.get("v")?.as_str()?.to_owned(),
    ))
}

fn final_rows(config: &Config, models: &[Arc<ModelParts>]) -> BTreeMap<String, BTreeMap<u64, Row>> {
    let mut scopes: BTreeMap<String, BTreeMap<u64, Row>> = BTreeMap::new();
    for (shard, model) in models.iter().enumerate() {
        for part in config.span(shard) {
            for (scope, seq, stored) in model.rows(Partition(part)) {
                let (key, value) = parsed(&stored.body).unwrap_or_default();
                scopes.entry(scope.to_string()).or_default().insert(
                    seq,
                    Row {
                        body: stored.body,
                        key,
                        value,
                        epoch: stored.epoch,
                        fence: stored.fence,
                    },
                );
            }
        }
    }
    scopes
}

fn fold(rows: &BTreeMap<u64, Row>, head: u64) -> BTreeMap<String, String> {
    let mut values = BTreeMap::new();
    for row in rows.range(1..head + 1).map(|(_, row)| row) {
        values.insert(row.key.clone(), row.value.clone());
    }
    values
}

fn uncertain(op: &Op) -> bool {
    match &op.answer {
        Err(_) => true,
        Ok((500, body)) => body.contains("\"uncertain\""),
        Ok(_) => false,
    }
}

fn acked_seq(op: &Op) -> Option<u64> {
    match &op.answer {
        Ok((200, body)) => serde_json::from_str::<Value>(body)
            .ok()?
            .get("seq")?
            .as_u64(),
        _ => None,
    }
}

pub fn audit(
    config: &Config,
    models: &[Arc<ModelParts>],
    ops: &[Op],
    notes: &mut Vec<String>,
) -> Vec<String> {
    let mut failures = Vec::new();
    let mut fail = |text: String| {
        if failures.len() < 8 {
            failures.push(text);
        }
    };
    let scopes = final_rows(config, models);
    let empty = BTreeMap::new();
    let rows_of = |scope: &str| scopes.get(scope).unwrap_or(&empty);

    for (scope, rows) in &scopes {
        if let Some((expected, seq)) = (1..)
            .zip(rows.keys())
            .find(|(expected, seq)| **seq != *expected)
        {
            fail(format!(
                "I3 gap: {scope} has seq {seq} where {expected} was next"
            ));
        }
        let mut tags = BTreeSet::new();
        for (seq, row) in rows {
            if row.key != RUN_KEY && !tags.insert(row.value.clone()) {
                fail(format!(
                    "I2 duplicate: {scope} holds tag {} twice (again at seq {seq})",
                    row.value
                ));
            }
            if row.epoch != Some(row.fence) {
                fail(format!(
                    "I4 fencing: {scope} seq {seq} carried epoch {:?} while the fence was {}",
                    row.epoch, row.fence
                ));
            }
        }
    }

    let mut acked: BTreeMap<&str, Vec<(u64, u64, u64)>> = BTreeMap::new();
    for op in ops {
        let Kind::Append { tag, .. } = &op.kind else {
            continue;
        };
        let rows = rows_of(&op.scope);
        let landed: Vec<u64> = rows
            .iter()
            .filter(|(_, row)| row.key != RUN_KEY && row.value == *tag)
            .map(|(seq, _)| *seq)
            .collect();
        match acked_seq(op) {
            Some(seq) => {
                acked
                    .entry(&op.scope)
                    .or_default()
                    .push((op.sent, op.done, seq));
                let body = format!("{{\"k\":\"{}\",\"v\":\"{tag}\"}}", key_of(&op.kind));
                match rows.get(&seq) {
                    Some(row) if row.body == body => {}
                    Some(row) => fail(format!(
                        "I1 lost: {} acked {tag} at seq {seq} via n{} but that seq holds {}",
                        op.scope, op.node, row.body
                    )),
                    None => fail(format!(
                        "I1 lost: {} acked {tag} at seq {seq} via n{} but no such row exists",
                        op.scope, op.node
                    )),
                }
            }
            None if !uncertain(op) && !landed.is_empty() => fail(format!(
                "I6 refused but landed: {} {tag} answered {:?} via n{} yet sits at seq {:?}",
                op.scope, op.answer, op.node, landed
            )),
            None => {}
        }
    }

    for (scope, list) in &acked {
        for (sent, _, seq) in list {
            for (_, other_done, other_seq) in list {
                if other_done < sent && other_seq >= seq {
                    fail(format!(
                        "I3 order: {scope} acked seq {other_seq} before an append sent later got seq {seq}"
                    ));
                }
            }
        }
    }

    let acked_before = |scope: &str, sent: u64| {
        acked
            .get(scope)
            .map(|list| {
                list.iter()
                    .filter(|(_, done, _)| *done < sent)
                    .map(|(_, _, seq)| *seq)
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0)
    };

    for op in ops {
        let Ok((200, body)) = &op.answer else {
            continue;
        };
        let rows = rows_of(&op.scope);
        match &op.kind {
            Kind::Read => {
                let Ok(value) = serde_json::from_str::<Value>(body) else {
                    fail(format!("I5 read: {} answered unparsable {body}", op.scope));
                    continue;
                };
                let head = value
                    .get("head")
                    .and_then(Value::as_u64)
                    .unwrap_or(u64::MAX);
                let values: BTreeMap<String, String> = value
                    .get("values")
                    .and_then(Value::as_object)
                    .map(|map| {
                        map.iter()
                            .map(|(key, value)| {
                                (key.clone(), value.as_str().unwrap_or("").to_owned())
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let floor = acked_before(&op.scope, op.sent);
                if head < floor {
                    fail(format!(
                        "I5 stale read: {} via n{} at {} us answered head {head} after seq {floor} was acked",
                        op.scope, op.node, op.sent
                    ));
                } else if head as usize > rows.len() || values != fold(rows, head) {
                    fail(format!(
                        "I5 read: {} via n{} answered {body} which is no prefix of the final log",
                        op.scope, op.node
                    ));
                }
            }
            Kind::Log { after } => {
                let Ok(value) = serde_json::from_str::<Value>(body) else {
                    fail(format!("I5 log: {} answered unparsable {body}", op.scope));
                    continue;
                };
                let page: Vec<(u64, String)> = value
                    .get("rows")
                    .and_then(Value::as_array)
                    .map(|rows| {
                        rows.iter()
                            .filter_map(|row| {
                                let seq = row.get(0)?.as_u64()?;
                                let body = row.get(1)?.to_string();
                                Some((seq, body))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let mut expected = after + 1;
                for (seq, got) in &page {
                    let normal = rows
                        .get(seq)
                        .and_then(|row| serde_json::from_str::<Value>(&row.body).ok())
                        .map(|value| value.to_string());
                    if *seq != expected || normal.as_ref() != Some(got) {
                        fail(format!(
                            "I5 log: {} after {after} via n{} answered {body} which is no slice of the final log",
                            op.scope, op.node
                        ));
                        break;
                    }
                    expected += 1;
                }
                let floor = acked_before(&op.scope, op.sent);
                if page.len() < config.page && expected <= floor {
                    fail(format!(
                        "I5 stale log: {} after {after} via n{} at {} us ended at {} after seq {floor} was acked",
                        op.scope,
                        op.node,
                        op.sent,
                        expected - 1
                    ));
                }
            }
            _ => {}
        }
    }

    let (executions, commits) =
        world::state(|state| (state.executions.clone(), state.commits.clone()));
    for index in 0..config.runs {
        let scope = crate::sim::run_scope(index);
        let committed_at = |seq: u64| {
            commits
                .iter()
                .filter(|commit| commit.scope == scope && commit.seq == seq)
                .map(|commit| commit.at_us)
                .min()
        };
        let mut records: Vec<(String, u64, String)> = Vec::new();
        for (seq, row) in rows_of(&scope) {
            if row.key != RUN_KEY {
                continue;
            }
            let id = row.value.split(' ').next().unwrap_or("").to_owned();
            match records.last() {
                Some((last, _, _)) if *last == id => {
                    fail(format!(
                        "I7 run twice recorded: {scope} records {id} again at seq {seq}"
                    ));
                }
                _ => {
                    if records.iter().any(|(earlier, _, _)| *earlier == id) {
                        notes.push(format!(
                            "a delayed retry of {id} in {scope} ran again after a newer run and recorded at seq {seq}"
                        ));
                    }
                }
            }
            records.push((id, *seq, row.value.clone()));
        }
        let mut first: BTreeMap<&str, (String, Option<u64>, &str)> = BTreeMap::new();
        for op in ops.iter().filter(|op| op.scope == scope) {
            let (Kind::Run { id }, Ok((200, body))) = (&op.kind, &op.answer) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(body) else {
                fail(format!("I7 run: {scope} answered unparsable {body}"));
                continue;
            };
            let answered = format!(
                "{} {} {}",
                value.get("run").and_then(Value::as_str).unwrap_or(""),
                value
                    .get("exit")
                    .and_then(Value::as_i64)
                    .unwrap_or(i64::MIN),
                value.get("output").and_then(Value::as_str).unwrap_or("")
            );
            let answered_seq = value.get("seq").and_then(Value::as_u64);
            let matches = records.iter().any(|(recorded, seq, record)| {
                recorded == id && *record == answered && answered_seq == Some(*seq)
            });
            if !matches {
                fail(format!(
                    "I7 run: {scope} answered {body} for {id} but the log records no such run"
                ));
            }
            let replayed = value.get("replayed").and_then(Value::as_bool) == Some(true);
            let recorded_once = records
                .iter()
                .filter(|(recorded, ..)| recorded == id)
                .count()
                == 1;
            match first.get(id.as_str()) {
                Some((earlier, earlier_seq, earlier_body))
                    if replayed
                        && recorded_once
                        && (*earlier != answered || *earlier_seq != answered_seq) =>
                {
                    fail(format!(
                        "I7 replay: {scope} answered {body} for {id} via n{} after first answering {earlier_body}",
                        op.node
                    ));
                }
                Some(_) => {}
                None => {
                    first.insert(id, (answered, answered_seq, body));
                }
            }
        }
        for (position, (id, seq, _)) in records.iter().enumerate() {
            let Some(committed) = committed_at(*seq) else {
                continue;
            };
            let superseded = records
                .get(position + 1)
                .and_then(|(_, next, _)| committed_at(*next))
                .unwrap_or(u64::MAX);
            let script = format!("echo {id}");
            if let Some(late) = executions.iter().find(|execution| {
                execution.scope == scope
                    && execution.script == script
                    && execution.at_us > committed
                    && execution.at_us < superseded
            }) {
                fail(format!(
                    "I7 rerun: {scope} ran {id} on n{} at {} us after its record committed at {committed} us",
                    late.node, late.at_us
                ));
            }
        }
    }

    let (writes, claimed, lease_ms, calls) = world::state(|state| {
        (
            state.writes.clone(),
            state.claimed_us.clone(),
            state.lease_ms,
            state.hand_calls.clone(),
        )
    });
    for call in calls.iter().filter(|call| call.not_run) {
        if let Some(write) = writes
            .iter()
            .find(|write| write.script == call.script && write.landed_us.is_some())
        {
            fail(format!(
                "I11 hand call reported not run yet applied: n{} told the session {} {} was not run at {} us, but its write from n{} at epoch {} landed at {:?} us, so a retry would apply it twice",
                call.node,
                call.scope,
                call.script,
                call.at_us,
                write.node,
                write.epoch,
                write.landed_us
            ));
        }
    }
    for write in &writes {
        if let Some(landed) = write.landed_us
            && let Some(rerun) = executions.iter().find(|execution| {
                execution.scope == write.scope
                    && execution.epoch > write.epoch
                    && execution.at_us < landed
            })
        {
            fail(format!(
                "I8 duplicate tool write: {} {} from n{} at epoch {} landed at {landed} us after n{} re-ran the step at epoch {} at {} us",
                write.scope,
                write.script,
                write.node,
                write.epoch,
                rerun.node,
                rerun.epoch,
                rerun.at_us
            ));
        }
        let part = place(&write.scope, config.count()).0;
        if let Some(((_, epoch), at)) = claimed
            .range((part, write.epoch + 1)..(part + 1, 0))
            .find(|(_, at)| write.sent_us > **at + lease_ms * 1000)
        {
            fail(format!(
                "I9 stale run kept going: n{} wrote {} {} at epoch {} at {} us, over a lease after part {part} moved to epoch {epoch} at {at} us",
                write.node, write.scope, write.script, write.epoch, write.sent_us
            ));
        }
    }
    failures
}

fn key_of(kind: &Kind) -> &str {
    match kind {
        Kind::Append { key, .. } => key,
        _ => "",
    }
}

pub fn fingerprint(ops: &[Op], now_us: u64) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    };
    for op in ops {
        eat(format!(
            "{} {:?} {} {} {} {:?};",
            op.scope, op.kind, op.node, op.sent, op.done, op.answer
        )
        .as_bytes());
    }
    eat(&now_us.to_le_bytes());
    hash
}
