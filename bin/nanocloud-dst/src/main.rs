extern crate self as nanocode_executor;
extern crate self as nanocode_store_sql;
extern crate self as nanocode_turnlog;

macro_rules! eprintln {
    ($($arg:tt)*) => {
        $crate::rt::note(format!("n{} {}", $crate::rt::current_node(), format!($($arg)*)))
    };
}

mod check;
mod db;
mod hands;
mod rt;
mod sim;
mod world;

mod clock {
    pub use crate::rt::Instant;
}

#[allow(dead_code)]
#[path = "../../../crates/nanocloud/src/body.rs"]
mod body;
#[allow(dead_code)]
#[path = "../../../crates/nanocloud/src/http.rs"]
mod http;
#[allow(dead_code)]
#[path = "../../../crates/nanocloud/src/replica.rs"]
mod replica;
#[allow(dead_code)]
#[path = "../../../crates/nanocloud/src/sessions.rs"]
mod sessions;
#[path = "../../../crates/nanocloud/src/shards.rs"]
mod shards;

pub use db::PgSql;
pub use rt::{Elapsed, Handle, TcpListener, TcpStream, sleep, spawn, timeout};
pub use turnlog::{Compaction, Extension, StoredCheckpoint};

pub mod signal {
    pub mod unix {
        pub use crate::rt::{Signal, SignalKind, signal};
    }
}

pub mod parted {
    pub use turnlog::parted::{Append, Entry, PartStore, PartedLog, Rows, Verdict, place};

    pub use crate::db::SqlParts;
}

use std::{
    io::Write,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

const USAGE: &str = "nanocloud-dst --seed N [--trace] [--twice] | --seeds A..B [--twice]";
const STACK_BYTES: usize = 32 << 20;

struct Verdict {
    seed: u64,
    failures: Vec<String>,
    notes: Vec<String>,
    fingerprint: u64,
    ops: usize,
    trace: Vec<String>,
}

fn one(seed: u64, tracing: bool, twice: bool) -> Verdict {
    let ran = std::thread::Builder::new()
        .stack_size(STACK_BYTES)
        .spawn(move || {
            let first = catch_unwind(AssertUnwindSafe(|| sim::simulate(seed, tracing)));
            let mut first = match first {
                Ok(outcome) => outcome,
                Err(panic) => {
                    let text = panic
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                        .unwrap_or_default();
                    let trace = rt::world(|world| std::mem::take(&mut world.trace));
                    rt::clear();
                    world::clear();
                    return Verdict {
                        seed,
                        failures: vec![format!("panic: {text}")],
                        notes: Vec::new(),
                        fingerprint: 0,
                        ops: 0,
                        trace,
                    };
                }
            };
            if twice {
                let second = catch_unwind(AssertUnwindSafe(|| sim::simulate(seed, false)));
                match second {
                    Ok(second) if second.fingerprint == first.fingerprint => {}
                    Ok(second) => first.failures.push(format!(
                        "nondeterministic: fingerprints {:016x} and {:016x}",
                        first.fingerprint, second.fingerprint
                    )),
                    Err(_) => first
                        .failures
                        .push("nondeterministic: the rerun panicked".to_owned()),
                }
            }
            Verdict {
                seed,
                failures: first.failures,
                notes: first.notes,
                fingerprint: first.fingerprint,
                ops: first.ops,
                trace: first.trace,
            }
        })
        .expect("spawn a seed thread")
        .join();
    ran.unwrap_or_else(|_| Verdict {
        seed,
        failures: vec!["the seed thread died".to_owned()],
        notes: Vec::new(),
        fingerprint: 0,
        ops: 0,
        trace: Vec::new(),
    })
}

fn seeds(text: &str) -> Option<Range<u64>> {
    let (from, to) = text.split_once("..")?;
    Some(from.parse().ok()?..to.parse().ok()?)
}

fn main() -> ExitCode {
    std::panic::set_hook(Box::new(|_| {}));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| args.iter().any(|arg| arg == name);
    let value = |name: &str| {
        args.iter()
            .position(|arg| arg == name)
            .and_then(|index| args.get(index + 1))
    };
    let (range, tracing) = match (value("--seed"), value("--seeds")) {
        (Some(seed), None) => match seed.parse::<u64>() {
            Ok(seed) => (seed..seed + 1, flag("--trace")),
            Err(_) => return usage(),
        },
        (None, Some(range)) => match seeds(range) {
            Some(range) => (range, false),
            None => return usage(),
        },
        _ => return usage(),
    };
    let twice = flag("--twice");
    let passed = Arc::new(AtomicU64::new(0));
    let mut failed = 0;
    let mut noted = 0;
    let mut out = std::io::stdout().lock();
    for seed in range {
        let verdict = one(seed, tracing, twice);
        for line in &verdict.trace {
            writeln!(out, "{line}").ok();
        }
        for note in &verdict.notes {
            writeln!(out, "NOTE seed={} {note}", verdict.seed).ok();
        }
        noted += u64::from(!verdict.notes.is_empty());
        if verdict.failures.is_empty() {
            passed.fetch_add(1, Ordering::Relaxed);
            if tracing {
                writeln!(
                    out,
                    "PASS seed={} ops={} fingerprint={:016x}",
                    verdict.seed, verdict.ops, verdict.fingerprint
                )
                .ok();
            }
        } else {
            failed += 1;
            for failure in &verdict.failures {
                writeln!(out, "FAIL seed={} {failure}", verdict.seed).ok();
            }
        }
    }
    writeln!(
        out,
        "RESULT passed={} failed={failed} noted={noted}",
        passed.load(Ordering::Relaxed)
    )
    .ok();
    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn usage() -> ExitCode {
    eprintln!("{USAGE}");
    ExitCode::from(2)
}
