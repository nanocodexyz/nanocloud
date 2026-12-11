use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use nanocode_durability_core::{Sql, SqlStatement};
use nanocode_executor::{sleep, spawn, timeout};
use nanocode_store_sql::PgSql;
use nanocode_sync::future::join_all;
use nanocode_turnlog::parted::place;
use serde_json::{Value, json};

use crate::{
    Options,
    http::{Conn, Method, Pool, Shelf},
    lanes, pg,
};

const LOCKS: &str = "SELECT CAST((SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock') AS TEXT), CAST((SELECT count(*) FROM pg_locks WHERE NOT granted) AS TEXT)";
const WAITING: &str = "SELECT left(query, 160), CAST(count(*) AS TEXT) FROM pg_stat_activity WHERE wait_event_type = 'Lock' GROUP BY 1";
const CONNECTIONS_FULL: &str = "connections_full";
const RETRYABLE: [&str; 7] = [
    "unowned",
    "unreachable",
    "not_owner",
    "draining",
    "lost",
    "busy",
    CONNECTIONS_FULL,
];
const KEYS: u64 = 8;
const DRIVE_BUFFER_BYTES: usize = 1 << 20;
const SEED_MIX: u64 = 0x9e37_79b9_7f4a_7c15;
const LANE_MIX: u64 = 0xbf58_476d_1ce4_e5b9;
const ADVERSARIAL: [&str; 9] = [
    "busy", "double", "array", "yes", "fill", "recurse", "files", "pipes", "forks",
];
const FILL_SHIFT_MIN: u64 = 20;
const FILL_SHIFTS: u64 = 7;
const PIPE_STAGES_MIN: u64 = 2;
const PIPE_STAGES: u64 = 63;
const SIGNALS: [&str; 2] = ["KILL", "TERM"];

static POOL: std::sync::OnceLock<Arc<Pool>> = std::sync::OnceLock::new();

fn pool() -> &'static Arc<Pool> {
    POOL.get()
        .unwrap_or_else(|| panic!("drive sets its pool before it connects"))
}

pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
}

fn method(text: &str) -> Method {
    if text == "POST" {
        Method::Post
    } else {
        Method::Get
    }
}

async fn exchange(
    conn: &mut Conn,
    verb: &str,
    path: &str,
    body: &[u8],
) -> std::io::Result<Response> {
    let response = conn.call(method(verb), path, false, body).await?;
    Ok(Response {
        status: response.status,
        body: response.body.to_vec(),
    })
}
const STABLE_POLLS: u32 = 5;

enum Event {
    Kill {
        pid: String,
        signal: &'static str,
        victim: String,
        at: Duration,
    },
    Handoff {
        victim: String,
        at: Duration,
    },
}

struct Plan {
    replicas: Vec<String>,
    route: bool,
    owners: Vec<AtomicUsize>,
    idle: Box<[Shelf<Conn>]>,
    route_every: Duration,
    parts: NonZeroU32,
    concurrency: u64,
    scopes: u64,
    scope_first: u64,
    seconds: u64,
    writes: u64,
    retry: Duration,
    pause: Duration,
    sample: Duration,
    ready: Duration,
    adversarial: u64,
    adversarial_seed: u64,
    adversarial_bound: Duration,
    adversarial_kinds: Vec<&'static str>,
    unreadable_max: u64,
    event: Option<Event>,
}

#[derive(Clone, Copy)]
struct Ack {
    scope: u64,
    key: u64,
    id: u64,
    seq: u64,
    at_us: u64,
}

#[derive(Default)]
struct Tally {
    appends: u64,
    reads: u64,
    latencies_us: Vec<u64>,
    errors: BTreeMap<String, u64>,
    retries: BTreeMap<String, u64>,
    acks: Vec<Ack>,
    adversarial: Adversarial,
}

#[derive(Default)]
struct Adversarial {
    runs: u64,
    latencies_us: Vec<u64>,
    answers: BTreeMap<String, u64>,
    scripts: BTreeMap<&'static str, BTreeMap<String, u64>>,
}

#[derive(Default)]
struct Sampled {
    samples: u64,
    failed: u64,
    lock_waits: u64,
    lock_waits_max: u64,
    ungranted: u64,
    ungranted_max: u64,
    waiting: BTreeMap<String, u64>,
}

struct Happened {
    kind: &'static str,
    at_us: u64,
    moved: Vec<u32>,
    answer: Value,
}

struct Rng(u64);

impl Rng {
    const fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

fn at(text: &str) -> Result<(String, Duration), String> {
    let (what, seconds) = text
        .rsplit_once('@')
        .ok_or_else(|| format!("{text} is not WHAT@SECONDS"))?;
    let seconds: f64 = seconds
        .parse()
        .map_err(|_| format!("{text}: bad seconds"))?;
    Ok((what.to_owned(), Duration::from_secs_f64(seconds)))
}

fn planned(options: &Options) -> Result<Plan, String> {
    let replicas: Vec<String> = options
        .text("replicas")
        .ok_or("drive needs replicas=HOST:PORT,...")?
        .split(',')
        .map(str::to_owned)
        .collect();
    let event = match (options.text("kill"), options.text("handoff")) {
        (Some(kill), None) => {
            let (pid, at) = at(kill)?;
            let victim = options
                .text("victim")
                .ok_or("kill needs victim=HOST:PORT")?
                .to_owned();
            let signal = options.text("signal").unwrap_or(SIGNALS[0]);
            let signal = SIGNALS
                .into_iter()
                .find(|known| *known == signal)
                .ok_or_else(|| format!("signal={signal}: expected KILL or TERM"))?;
            if pid == "http" && signal != SIGNALS[0] {
                return Err("kill=http aborts the victim; signal=TERM needs kill=PID".to_owned());
            }
            Some(Event::Kill {
                pid,
                signal,
                victim,
                at,
            })
        }
        (None, Some(handoff)) => {
            let (victim, at) = at(handoff)?;
            Some(Event::Handoff { victim, at })
        }
        (None, None) => None,
        (Some(_), Some(_)) => return Err("one of kill= and handoff= per run".to_owned()),
    };
    let millis = |key: &str, default: u64| options.number(key, default).map(Duration::from_millis);
    let parts = options.parts()?;
    let route = match options.text("route") {
        None | Some("any") => false,
        Some("owner") => true,
        Some(other) => return Err(format!("route={other}: expected any or owner")),
    };
    let concurrency = options.number("concurrency", 20)?.max(1);
    let idle_max =
        usize::try_from(concurrency).map_err(|_| "concurrency does not fit".to_owned())?;
    Ok(Plan {
        idle: replicas.iter().map(|_| Shelf::new(idle_max)).collect(),
        replicas,
        route,
        owners: (0..parts.get())
            .map(|_| AtomicUsize::new(usize::MAX))
            .collect(),
        route_every: millis("route_ms", 100)?,
        parts,
        concurrency,
        scopes: options.number("scopes", 10_000)?.max(1),
        scope_first: options.number("scope_first", 0)?,
        seconds: options.number("seconds", 30)?,
        writes: options.number("writes", 50)?,
        retry: millis("retry_ms", 10_000)?,
        pause: millis("pause_ms", 5)?,
        sample: millis("sample_ms", 100)?,
        ready: Duration::from_secs(options.number("ready_s", 60)?),
        adversarial: options.number("adversarial", 0)?,
        adversarial_seed: options.number("adversarial_seed", 1)?,
        adversarial_bound: millis("adversarial_ms", 60_000)?,
        adversarial_kinds: match options.text("adversarial_kinds") {
            None => ADVERSARIAL.to_vec(),
            Some(list) => list
                .split(',')
                .map(|kind| {
                    ADVERSARIAL
                        .into_iter()
                        .find(|known| *known == kind)
                        .ok_or_else(|| {
                            format!(
                                "adversarial_kinds: {kind} is not one of {}",
                                ADVERSARIAL.join(",")
                            )
                        })
                })
                .collect::<Result<Vec<_>, _>>()?,
        },
        unreadable_max: options.number("unreadable_max", 0)?,
        event,
    })
}

pub fn run(admin: &str, options: &Options) -> Result<(), String> {
    let plan = Arc::new(planned(options)?);
    let conns = usize::try_from(plan.concurrency)
        .unwrap_or(usize::MAX)
        .saturating_mul(plan.replicas.len() + 1)
        .saturating_add(usize::try_from(plan.adversarial).unwrap_or(usize::MAX))
        .saturating_add(4 * plan.replicas.len() + 8);
    if POOL
        .set(Pool::new(conns, DRIVE_BUFFER_BYTES, DRIVE_BUFFER_BYTES))
        .is_err()
    {
        return Err("drive runs once per process".to_owned());
    }
    let admin = pg(admin, 1)?;
    let lanes = lanes(options.number("threads", crate::cpus()?)?)?;
    let handles: Vec<nanocode_executor::Handle> =
        lanes.iter().map(|lane| lane.handle().clone()).collect();
    lanes[0].block_on(async move {
        ready(&plan).await?;
        let stop = Arc::new(AtomicBool::new(false));
        let sampler = spawn(sample(Arc::clone(&admin), Arc::clone(&stop), plan.sample));
        if plan.route {
            route(&plan).await;
            spawn(routing(Arc::clone(&plan), Arc::clone(&stop)));
        }
        let started = Instant::now();
        let until = started + Duration::from_secs(plan.seconds);
        let event = spawn(happen(Arc::clone(&plan), started));
        let workers: Vec<_> = (0..plan.concurrency)
            .map(|index| {
                handles[index as usize % handles.len()].spawn(work(
                    Arc::clone(&plan),
                    index,
                    started,
                    until,
                ))
            })
            .collect();
        let adversaries: Vec<_> = (0..plan.adversarial)
            .map(|index| spawn(run_adversary(Arc::clone(&plan), index, until)))
            .collect();
        let mut tally = Tally::default();
        for worker in workers {
            merge(&mut tally, worker.await.map_err(|error| format!("worker: {error}"))?);
        }
        let elapsed = started.elapsed();
        let mut adversarial = Adversarial::default();
        for adversary in adversaries {
            let mixed = adversary.await.map_err(|error| format!("adversarial: {error}"))?;
            adversarial.runs += mixed.runs;
            adversarial.latencies_us.extend(mixed.latencies_us);
            for (class, count) in mixed.answers {
                *adversarial.answers.entry(class).or_default() += count;
            }
            for (script, answers) in mixed.scripts {
                let total = adversarial.scripts.entry(script).or_default();
                for (class, count) in answers {
                    *total.entry(class).or_default() += count;
                }
            }
        }
        stop.store(true, Ordering::Relaxed);
        let sampled = sampler.await.map_err(|error| format!("sampler: {error}"))?;
        let happened = event.await.map_err(|error| format!("event: {error}"))??;
        let answering = join_all(
            plan.replicas
                .iter()
                .map(|replica| get(replica, "/admin/held", plan.retry)),
        )
        .await;
        let unanswered: Vec<String> = answering.iter().filter_map(|answer| answer.as_ref().err().cloned()).collect();
        let alive: Vec<String> = plan
            .replicas
            .iter()
            .zip(answering)
            .filter(|(replica, answer)| {
                answer.is_ok() && !matches!(&plan.event, Some(Event::Kill { victim, .. }) if victim == *replica)
            })
            .map(|(replica, _)| replica.clone())
            .collect();
        if alive.is_empty() {
            return Err(format!("verification impossible: no replica answered after the run: {}", unanswered.join("; ")));
        }
        tally.adversarial = adversarial;
        let verified = verify(&plan, &tally.acks, &alive).await;
        let stats = stats(&alive, plan.retry).await;
        println!("{}", report(&plan, &tally, elapsed, &sampled, happened.as_ref(), &verified, &stats));
        if verified.unreadable > 0 {
            eprintln!(
                "unreadable: {} of {} acknowledged scopes could not be read back within retry_ms, leaving {} acknowledged writes unverified (unreadable_max={})",
                verified.unreadable, verified.scopes, verified.unverified, plan.unreadable_max
            );
        }
        let broken = verified.missing + verified.mismatched + verified.duplicates + verified.gaps;
        if broken > 0 {
            return Err(format!(
                "acknowledged writes broken: missing={} mismatched={} duplicates={} gaps={}",
                verified.missing, verified.mismatched, verified.duplicates, verified.gaps
            ));
        }
        if verified.unreadable > plan.unreadable_max {
            return Err(format!(
                "verification incomplete: unreadable_scopes={} over unreadable_max={} (unverified_acks={})",
                verified.unreadable, plan.unreadable_max, verified.unverified
            ));
        }
        if plan.writes > 0 && verified.acked == 0 {
            return Err("no write was acknowledged".to_owned());
        }
        Ok(())
    })
}

fn merge(total: &mut Tally, tally: Tally) {
    total.appends += tally.appends;
    total.reads += tally.reads;
    total.latencies_us.extend(tally.latencies_us);
    total.acks.extend(tally.acks);
    for (kind, count) in tally.errors {
        *total.errors.entry(kind).or_default() += count;
    }
    for (kind, count) in tally.retries {
        *total.retries.entry(kind).or_default() += count;
    }
}

async fn get(address: &str, path: &str, bound: Duration) -> Result<Value, String> {
    let answer = timeout(bound, async {
        let mut conn = Conn::connect(address, pool()).await?;
        exchange(&mut conn, "GET", path, b"").await
    })
    .await
    .map_err(|_| format!("{address}{path}: no answer within {bound:?}"))?;
    let response = answer.map_err(|error| format!("{address}: {error}"))?;
    serde_json::from_slice(&response.body).map_err(|error| format!("{address}{path}: {error}"))
}

fn held(value: &Value) -> Vec<u32> {
    value["held"]
        .as_array()
        .map(|held| {
            held.iter()
                .filter_map(|pair| pair[0].as_u64())
                .filter_map(|part| u32::try_from(part).ok())
                .collect()
        })
        .unwrap_or_default()
}

async fn route(plan: &Plan) {
    let answers = join_all(
        plan.replicas
            .iter()
            .map(|replica| get(replica, "/admin/held", plan.retry)),
    )
    .await;
    let mut owners = vec![usize::MAX; plan.owners.len()];
    for (index, answer) in answers.iter().enumerate() {
        let Ok(answer) = answer else { continue };
        if answer["draining"].as_bool() == Some(true) {
            continue;
        }
        for part in held(answer) {
            if let Some(owner) = owners.get_mut(part as usize) {
                *owner = index;
            }
        }
    }
    for (slot, owner) in plan.owners.iter().zip(owners) {
        slot.store(owner, Ordering::Relaxed);
    }
}

async fn routing(plan: Arc<Plan>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        sleep(plan.route_every).await;
        route(&plan).await;
    }
}

async fn ready(plan: &Plan) -> Result<(), String> {
    let deadline = Instant::now() + plan.ready;
    let (mut last, mut stable, mut why) = (Vec::new(), 0, String::new());
    while Instant::now() < deadline {
        let answers = join_all(
            plan.replicas
                .iter()
                .map(|replica| get(replica, "/admin/held", plan.retry)),
        )
        .await;
        let mut seen: Vec<(u32, usize)> = Vec::new();
        for (index, answer) in answers.iter().enumerate() {
            if let Ok(answer) = answer {
                seen.extend(held(answer).into_iter().map(|part| (part, index)));
            }
        }
        seen.sort_unstable();
        let covered = seen.len() == plan.parts.get() as usize
            && seen
                .iter()
                .map(|(part, _)| *part)
                .collect::<BTreeSet<_>>()
                .len()
                == seen.len()
            && answers.iter().all(Result::is_ok);
        why = answers
            .iter()
            .map(|answer| match answer {
                Ok(answer) => format!("{} held {}", answer["node"], held(answer).len()),
                Err(error) => error.clone(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        stable = if covered && seen == last {
            stable + 1
        } else {
            0
        };
        if stable >= STABLE_POLLS {
            return Ok(());
        }
        last = seen;
        sleep(Duration::from_millis(100)).await;
    }
    Err(format!(
        "partitions not settled within {:?}: {why}",
        plan.ready
    ))
}

async fn sample(admin: Arc<PgSql>, stop: Arc<AtomicBool>, every: Duration) -> Sampled {
    let mut sampled = Sampled::default();
    while !stop.load(Ordering::Relaxed) {
        let answer = admin
            .transaction(
                "nanocloud_sample",
                &[
                    SqlStatement {
                        sql: LOCKS,
                        params: Vec::new(),
                    },
                    SqlStatement {
                        sql: WAITING,
                        params: Vec::new(),
                    },
                ],
            )
            .await
            .unwrap_or_default();
        for cells in answer.get(1).into_iter().flatten() {
            if let (Some(Some(query)), Some(Some(count))) = (cells.first(), cells.get(1)) {
                *sampled.waiting.entry(query.clone()).or_default() +=
                    count.parse::<u64>().unwrap_or_default();
            }
        }
        let cells = answer
            .into_iter()
            .next()
            .and_then(|rows| rows.into_iter().next());
        let number = |cells: &[Option<String>], index: usize| {
            cells
                .get(index)
                .and_then(Option::as_deref)
                .and_then(|text| text.parse::<u64>().ok())
        };
        match cells
            .as_deref()
            .map(|cells| (number(cells, 0), number(cells, 1)))
        {
            Some((Some(waits), Some(ungranted))) => {
                sampled.samples += 1;
                sampled.lock_waits += waits;
                sampled.lock_waits_max = sampled.lock_waits_max.max(waits);
                sampled.ungranted += ungranted;
                sampled.ungranted_max = sampled.ungranted_max.max(ungranted);
            }
            _ => sampled.failed += 1,
        }
        sleep(every).await;
    }
    sampled
}

async fn happen(plan: Arc<Plan>, started: Instant) -> Result<Option<Happened>, String> {
    let Some(event) = &plan.event else {
        return Ok(None);
    };
    let (victim, offset) = match event {
        Event::Kill { victim, at, .. } | Event::Handoff { victim, at } => (victim.clone(), *at),
    };
    nanocode_executor::sleep_until(started + offset).await;
    let moved = held(&get(&victim, "/admin/held", plan.retry).await?);
    let at_us = micros(started.elapsed());
    let (kind, answer) = match event {
        Event::Kill { pid, .. } if pid == "http" => {
            let killed = match Conn::connect(&victim, pool()).await {
                Ok(mut conn) => exchange(&mut conn, "POST", "/admin/abort", b"")
                    .await
                    .is_err(),
                Err(_) => false,
            };
            ("kill", json!({"killed": killed}))
        }
        Event::Kill { pid, signal, .. } => {
            let status = std::process::Command::new("kill")
                .args([format!("-{signal}").as_str(), pid])
                .status()
                .map_err(|error| format!("kill {pid}: {error}"))?;
            ("kill", json!({"killed": status.success()}))
        }
        Event::Handoff { .. } => {
            let mut conn = Conn::connect(&victim, pool())
                .await
                .map_err(|error| format!("{victim}: {error}"))?;
            let response = exchange(&mut conn, "POST", "/admin/drain", b"")
                .await
                .map_err(|error| format!("drain {victim}: {error}"))?;
            (
                "handoff",
                serde_json::from_slice(&response.body)
                    .map_err(|error| format!("drain answer: {error}"))?,
            )
        }
    };
    Ok(Some(Happened {
        kind,
        at_us,
        moved,
        answer,
    }))
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn kind_of(response: &Response) -> String {
    serde_json::from_slice::<Value>(&response.body)
        .ok()
        .and_then(|body| body["error"].as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("http_{}", response.status))
}

async fn call(
    conn: &mut Option<Conn>,
    plan: &Plan,
    target: &mut usize,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<Response, String> {
    let replicas = plan.replicas.len();
    if conn.is_none() {
        match timeout(plan.retry, Conn::connect(&plan.replicas[*target], pool())).await {
            Ok(Ok(connected)) => *conn = Some(connected),
            _ => {
                *target = (*target + 1) % replicas;
                return Err("connect".to_owned());
            }
        }
    }
    let Some(open) = conn.as_mut() else {
        return Err("connect".to_owned());
    };
    match timeout(plan.retry, exchange(open, method, path, body)).await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(_)) => {
            *conn = None;
            *target = (*target + 1) % replicas;
            Err("io".to_owned())
        }
        Err(_) => {
            *conn = None;
            Err("timeout".to_owned())
        }
    }
}

async fn attempt(
    conn: &mut Option<Conn>,
    plan: &Plan,
    target: &mut usize,
    tally: &mut Tally,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<Response, String> {
    let begun = Instant::now();
    loop {
        let refused = match call(conn, plan, target, method, path, body).await {
            Ok(response) if response.status == 200 => return Ok(response),
            Ok(response) => {
                let kind = kind_of(&response);
                if kind == CONNECTIONS_FULL {
                    *conn = None;
                    *target = (*target + 1) % plan.replicas.len();
                }
                kind
            }
            Err(kind) if kind == "connect" => kind,
            Err(kind) => return Err(kind),
        };
        if !(RETRYABLE.contains(&refused.as_str()) || refused == "connect")
            || begun.elapsed() >= plan.retry
        {
            return Err(refused);
        }
        *tally.retries.entry(refused).or_default() += 1;
        sleep(plan.pause).await;
    }
}

fn body(key: u64, id: u64) -> String {
    format!("{{\"k\":\"k{key}\",\"v\":\"{id}\"}}")
}

fn adversarial_script(kind: &str, rng: &mut Rng) -> String {
    match kind {
        "busy" => "while :; do :; done".to_owned(),
        "double" => "x=a; while :; do x=$x$x; done".to_owned(),
        "array" => "a=(); while :; do a+=($RANDOM$RANDOM$RANDOM$RANDOM); done".to_owned(),
        "yes" => "yes".to_owned(),
        "fill" => format!(
            "yes | head -c {} > f; cat f f f f > g; wc -c g",
            1_u64 << (FILL_SHIFT_MIN + rng.below(FILL_SHIFTS))
        ),
        "recurse" => "f(){ f; }; f".to_owned(),
        "files" => "i=0; while :; do echo $i > f$i; i=$((i+1)); done".to_owned(),
        "pipes" => {
            let stages = PIPE_STAGES_MIN + rng.below(PIPE_STAGES);
            let mut pipeline = ":".to_owned();
            for _ in 1..stages {
                pipeline.push_str(" | :");
            }
            format!("while :; do {pipeline}; done")
        }
        "forks" => "f(){ f | f; }; f".to_owned(),
        other => unreachable!("{other} is not a adversarial script"),
    }
}

async fn run_adversary(plan: Arc<Plan>, index: u64, until: Instant) -> Adversarial {
    let mut rng = Rng(SEED_MIX
        ^ plan
            .adversarial_seed
            .wrapping_add(index + 1)
            .wrapping_mul(LANE_MIX));
    let replicas = plan.replicas.len();
    let mut target = usize::try_from(index).unwrap_or_default() % replicas;
    let path = format!("/scope/adversarial-{index}/run");
    let (mut conn, mut adversarial) = (None, Adversarial::default());
    while Instant::now() < until {
        let kind = plan.adversarial_kinds
            [usize::try_from(rng.below(plan.adversarial_kinds.len() as u64)).unwrap_or_default()];
        let script = adversarial_script(kind, &mut rng);
        let body = format!(
            "{{\"k\":\"h{index}-{}\",\"v\":\"{script}\"}}",
            adversarial.runs
        );
        adversarial.runs += 1;
        let begun = Instant::now();
        if conn.is_none() {
            match timeout(plan.retry, Conn::connect(&plan.replicas[target], pool())).await {
                Ok(Ok(connected)) => conn = Some(connected),
                _ => target = (target + 1) % replicas,
            }
        }
        let class = match conn.as_mut() {
            None => "connect".to_owned(),
            Some(open) => match timeout(
                plan.adversarial_bound
                    .min(until.saturating_duration_since(begun)),
                exchange(open, "POST", &path, body.as_bytes()),
            )
            .await
            {
                Ok(Ok(response)) if response.status == 200 => {
                    serde_json::from_slice::<Value>(&response.body)
                        .ok()
                        .and_then(|answer| answer["exit"].as_i64())
                        .map_or_else(|| "bad_answer".to_owned(), |exit| format!("exit_{exit}"))
                }
                Ok(Ok(response)) => format!("{}_{}", response.status, kind_of(&response)),
                Ok(Err(_)) => {
                    conn = None;
                    target = (target + 1) % replicas;
                    "io".to_owned()
                }
                Err(_) => {
                    conn = None;
                    "timeout".to_owned()
                }
            },
        };
        adversarial.latencies_us.push(micros(begun.elapsed()));
        let refused = !class.starts_with("exit_");
        *adversarial.answers.entry(class.clone()).or_default() += 1;
        *adversarial
            .scripts
            .entry(kind)
            .or_default()
            .entry(class)
            .or_default() += 1;
        if refused {
            sleep(plan.pause).await;
        }
    }
    adversarial
}

async fn work(plan: Arc<Plan>, index: u64, started: Instant, until: Instant) -> Tally {
    let mut rng = Rng(SEED_MIX ^ (index + 1).wrapping_mul(LANE_MIX));
    let mut target = usize::try_from(index).unwrap_or_default() % plan.replicas.len();
    let (mut conn, mut tally, mut made) = (None, Tally::default(), 0);
    while Instant::now() < until {
        let scope = plan.scope_first + rng.below(plan.scopes);
        if plan.route {
            let part = place(&format!("s{scope}"), plan.parts).0 as usize;
            let owner = plan.owners[part].load(Ordering::Relaxed);
            if owner != usize::MAX && owner != target {
                if let Some(open) = conn.take() {
                    drop(plan.idle[target].put(open));
                }
                target = owner;
                conn = plan.idle[target].take();
            }
        }
        let write = rng.below(100) < plan.writes;
        let begun = Instant::now();
        if write {
            let (key, id) = (rng.below(KEYS), (index << 40) | made);
            made += 1;
            let path = format!("/scope/s{scope}/append");
            match attempt(
                &mut conn,
                &plan,
                &mut target,
                &mut tally,
                "POST",
                &path,
                body(key, id).as_bytes(),
            )
            .await
            {
                Ok(response) => {
                    let seq = serde_json::from_slice::<Value>(&response.body)
                        .ok()
                        .and_then(|body| body["seq"].as_u64());
                    let Some(seq) = seq else {
                        *tally.errors.entry("bad_ack".to_owned()).or_default() += 1;
                        continue;
                    };
                    tally.appends += 1;
                    tally.latencies_us.push(micros(begun.elapsed()));
                    tally.acks.push(Ack {
                        scope,
                        key,
                        id,
                        seq,
                        at_us: micros(started.elapsed()),
                    });
                }
                Err(kind) => *tally.errors.entry(kind).or_default() += 1,
            }
        } else {
            match attempt(
                &mut conn,
                &plan,
                &mut target,
                &mut tally,
                "GET",
                &format!("/scope/s{scope}"),
                b"",
            )
            .await
            {
                Ok(_) => {
                    tally.reads += 1;
                    tally.latencies_us.push(micros(begun.elapsed()));
                }
                Err(kind) => *tally.errors.entry(kind).or_default() += 1,
            }
        }
    }
    tally
}

#[derive(Default)]
struct Verified {
    acked: u64,
    scopes: u64,
    missing: u64,
    mismatched: u64,
    gaps: u64,
    duplicates: u64,
    unreadable: u64,
    unverified: u64,
}

impl Verified {
    const fn add(&mut self, other: &Self) {
        self.scopes += other.scopes;
        self.missing += other.missing;
        self.mismatched += other.mismatched;
        self.gaps += other.gaps;
        self.unreadable += other.unreadable;
        self.unverified += other.unverified;
    }
}

async fn verify(plan: &Plan, acks: &[Ack], alive: &[String]) -> Verified {
    let mut by_scope: BTreeMap<u64, Vec<Ack>> = BTreeMap::new();
    let mut verified = Verified {
        acked: acks.len() as u64,
        ..Verified::default()
    };
    let mut seen = BTreeSet::new();
    for ack in acks {
        if !seen.insert((ack.scope, ack.seq)) {
            verified.duplicates += 1;
        }
        by_scope.entry(ack.scope).or_default().push(*ack);
    }
    let scopes: Vec<(u64, Vec<Ack>)> = by_scope.into_iter().collect();
    let lanes = usize::try_from(plan.concurrency).unwrap_or(1);
    let chunk = scopes.len().div_ceil(lanes).max(1);
    let checked = join_all(
        scopes
            .chunks(chunk)
            .enumerate()
            .map(|(lane, chunk)| check(plan, alive, lane, chunk)),
    )
    .await;
    for part in &checked {
        verified.add(part);
    }
    verified
}

async fn check(plan: &Plan, alive: &[String], lane: usize, scopes: &[(u64, Vec<Ack>)]) -> Verified {
    let replicas = Plan {
        replicas: alive.to_vec(),
        route: false,
        owners: Vec::new(),
        idle: Box::default(),
        route_every: plan.route_every,
        parts: plan.parts,
        concurrency: 1,
        scopes: 0,
        scope_first: 0,
        seconds: 0,
        writes: 0,
        retry: plan.retry,
        pause: plan.pause,
        sample: plan.sample,
        ready: plan.ready,
        adversarial: 0,
        adversarial_seed: plan.adversarial_seed,
        adversarial_bound: plan.adversarial_bound,
        adversarial_kinds: Vec::new(),
        unreadable_max: plan.unreadable_max,
        event: None,
    };
    let (mut conn, mut target, mut tally) = (None, lane % alive.len().max(1), Tally::default());
    let mut verified = Verified::default();
    for (scope, acks) in scopes {
        verified.scopes += 1;
        let mut rows: Vec<(u64, String, String)> = Vec::new();
        let mut after = 0;
        let readable = loop {
            let page = match attempt(
                &mut conn,
                &replicas,
                &mut target,
                &mut tally,
                "GET",
                &format!("/scope/s{scope}/log?after={after}"),
                b"",
            )
            .await
            {
                Ok(response) => serde_json::from_slice::<Value>(&response.body).ok(),
                Err(_) => None,
            };
            let Some(page) = page else { break false };
            let Some(listed) = page["rows"].as_array() else {
                break false;
            };
            for row in listed {
                let seq = row[0].as_u64().unwrap_or_default();
                let key = row[1]["k"].as_str().unwrap_or_default().to_owned();
                let value = row[1]["v"].as_str().unwrap_or_default().to_owned();
                rows.push((seq, key, value));
            }
            match page["next"].as_u64() {
                Some(next) if next > after => after = next,
                _ => break true,
            }
        };
        if !readable {
            verified.unreadable += 1;
            verified.unverified += acks.len() as u64;
            continue;
        }
        verified.gaps += rows
            .iter()
            .enumerate()
            .filter(|(index, (seq, ..))| *seq != *index as u64 + 1)
            .count() as u64;
        let found: BTreeMap<u64, (&str, &str)> = rows
            .iter()
            .map(|(seq, key, value)| (*seq, (key.as_str(), value.as_str())))
            .collect();
        for ack in acks {
            let (key, id) = (format!("k{}", ack.key), ack.id.to_string());
            match found.get(&ack.seq) {
                None => verified.missing += 1,
                Some((found_key, found_value)) if *found_key != key || *found_value != id => {
                    verified.mismatched += 1
                }
                Some(_) => {}
            }
        }
    }
    verified
}

async fn stats(alive: &[String], bound: Duration) -> Value {
    let answers = join_all(
        alive
            .iter()
            .map(|replica| get(replica, "/admin/stats", bound)),
    )
    .await;
    let mut total: BTreeMap<String, u64> = BTreeMap::new();
    for answer in answers.into_iter().flatten() {
        if let Some(fields) = answer.as_object() {
            for (key, value) in fields {
                *total.entry(key.clone()).or_default() += value.as_u64().unwrap_or_default();
            }
        }
    }
    json!(total)
}

fn percentile(sorted: &[u64], fraction: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() - 1) as f64 * fraction).round() as usize;
    sorted[index] as f64 / 1000.0
}

fn stalls(plan: &Plan, acks: &[Ack], happened: &Happened, end_us: u64) -> (Vec<f64>, f64) {
    let moved: BTreeSet<u32> = happened.moved.iter().copied().collect();
    let mut times: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
    for ack in acks.iter().filter(|ack| ack.at_us >= happened.at_us) {
        let part = place(&format!("s{}", ack.scope), plan.parts).0;
        times.entry(part).or_default().push(ack.at_us);
    }
    let mut moved_ms = Vec::new();
    let mut unmoved_ms: f64 = 0.0;
    for part in 0..plan.parts.get() {
        let mut points = times.remove(&part).unwrap_or_default();
        points.sort_unstable();
        let mut previous = happened.at_us;
        let mut gap = 0;
        for point in points.iter().copied().chain(std::iter::once(end_us)) {
            gap = gap.max(point.saturating_sub(previous));
            previous = point;
        }
        let gap_ms = gap as f64 / 1000.0;
        if moved.contains(&part) {
            moved_ms.push(gap_ms);
        } else {
            unmoved_ms = unmoved_ms.max(gap_ms);
        }
    }
    moved_ms.sort_by(f64::total_cmp);
    (moved_ms, unmoved_ms)
}

fn report(
    plan: &Plan,
    tally: &Tally,
    elapsed: Duration,
    sampled: &Sampled,
    happened: Option<&Happened>,
    verified: &Verified,
    stats: &Value,
) -> Value {
    let adversarial = &tally.adversarial;
    let mut latencies = tally.latencies_us.clone();
    latencies.sort_unstable();
    let mut mixed = adversarial.latencies_us.clone();
    mixed.sort_unstable();
    let seconds = elapsed.as_secs_f64();
    let event = happened.map(|happened| {
        let (moved_ms, unmoved_ms) = stalls(
            plan,
            &tally.acks,
            happened,
            micros(elapsed.min(Duration::from_secs(plan.seconds))),
        );
        json!({
            "kind": happened.kind,
            "at_s": happened.at_us as f64 / 1e6,
            "moved_parts": happened.moved.len(),
            "stall_ms_max": moved_ms.last().copied().unwrap_or_default(),
            "stall_ms_p50": moved_ms.get(moved_ms.len() / 2).copied().unwrap_or_default(),
            "unmoved_gap_ms_max": unmoved_ms,
            "answer": happened.answer,
        })
    });
    json!({
        "replicas": plan.replicas.len(),
        "concurrency": plan.concurrency,
        "parts": plan.parts.get(),
        "scopes": plan.scopes,
        "scope_first": plan.scope_first,
        "writes_pct": plan.writes,
        "seconds": seconds,
        "appends": tally.appends,
        "reads": tally.reads,
        "ops_per_s": (tally.appends + tally.reads) as f64 / seconds,
        "p50_ms": percentile(&latencies, 0.50),
        "p99_ms": percentile(&latencies, 0.99),
        "max_ms": percentile(&latencies, 1.0),
        "errors": tally.errors,
        "retries": tally.retries,
        "acked": verified.acked,
        "acked_scopes": verified.scopes,
        "acked_missing": verified.missing,
        "acked_mismatched": verified.mismatched,
        "acked_duplicates": verified.duplicates,
        "log_gaps": verified.gaps,
        "unreadable_scopes": verified.unreadable,
        "unverified_acks": verified.unverified,
        "samples": sampled.samples,
        "samples_failed": sampled.failed,
        "lock_wait_sampled": sampled.lock_waits,
        "lock_wait_max": sampled.lock_waits_max,
        "ungranted_sampled": sampled.ungranted,
        "ungranted_max": sampled.ungranted_max,
        "lock_waiting_queries": sampled.waiting,
        "replica_stats": stats,
        "event": event,
        "adversarial": {
            "tasks": plan.adversarial,
            "seed": plan.adversarial_seed,
            "kinds": plan.adversarial_kinds,
            "runs": adversarial.runs,
            "p50_ms": percentile(&mixed, 0.50),
            "max_ms": percentile(&mixed, 1.0),
            "answers": adversarial.answers,
            "by_script": adversarial.scripts,
        },
    })
}
