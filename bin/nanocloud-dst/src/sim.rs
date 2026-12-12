use std::{
    cell::RefCell,
    num::NonZeroU32,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use nanocode_sync::mpsc;

use nanocode_partitions::Partition;
use turnlog::parted::{ModelParts, PartStore, PartedLog};

use nanocode_durability_core::{Sql, StoreError};

use crate::{
    body::Limits,
    check,
    db::{PgSql, SqlParts},
    hands,
    http::{Conn, Method, Pool},
    replica,
    rt::{self, CLIENT, Node, PG},
    sessions::{self, Boxed, Claimed, Host, Platform},
    shards::{Shards, span},
    world,
};

const CLIENT_TIMEOUT_MS: u64 = 10_000;
const DATA_BOUND_MS: u64 = 35_000;
const FIRST: Node = 2;
const RESTART_MS: u64 = 1_000;
const SHARDS_MAX: u32 = 3;
const SKEW_MS_MAX: u64 = 1_000;
const SESSIONS_PER_PART: u32 = 2;
const DRIVERS_MAX: usize = 3;
const DRIVE_TICKS: (u64, u64) = (5, 40);
const DRIVE_GAP_MS: (u64, u64) = (50, 500);
const FENCED_DRIVES_MAX: u64 = 3;
const HAND_CALLS_PER_MILLE: u64 = 250;
const HAND_CALL_BYTES: usize = 64;

struct Mock {
    sql: Arc<PgSql>,
}

impl Platform for Mock {
    fn sql(&self) -> &dyn Sql {
        &*self.sql
    }

    fn tick_ms(&self) -> u64 {
        200
    }

    fn rest_ms(&self) -> u64 {
        1_000
    }

    fn drivers_max(&self) -> usize {
        DRIVERS_MAX
    }

    fn route<'a>(
        &'a self,
        _host: &'a dyn Host,
        _request: &'a crate::http::Request<'a>,
        _out: &'a mut crate::http::Out,
        _sink: &'a mut crate::http::Sink<'_>,
    ) -> Boxed<'a, Option<u16>> {
        Box::pin(async { None })
    }

    fn drive(
        self: Arc<Self>,
        host: Arc<dyn Host>,
        claimed: Claimed,
    ) -> Boxed<'static, Result<(), String>> {
        Box::pin(async move {
            claimed.turning.store(true, Ordering::Release);
            let ticks = rt::range(DRIVE_TICKS.0, DRIVE_TICKS.1);
            let head =
                world::state(|state| state.driven.get(&claimed.id).map(|driven| driven.gate))
                    .ok_or_else(|| format!("session {} is not modelled", claimed.id))?;
            let stopped = Arc::new(AtomicBool::new(false));
            let (wrote, mut writes) = mpsc::unbounded_channel();
            rt::spawn(turn(
                claimed.id.clone(),
                head,
                Arc::clone(&stopped),
                ticks,
                wrote,
            ));
            let held = sessions::Held::new(Agent { stopped });
            let mut tick = 0;
            let ended = loop {
                let Some(written) = writes.recv().await else {
                    break Ok(false);
                };
                if !written {
                    fenced(&claimed.id);
                    break Err("durability state owner was fenced".to_owned());
                }
                unfenced(&claimed.id);
                if rt::chance(HAND_CALLS_PER_MILLE) {
                    hand_call(&*host, &claimed).await;
                }
                let kind = if tick == ticks { "idle" } else { "tick" };
                match sessions::event(&*self.sql, &claimed, 1, kind, "{}").await {
                    Ok(Some(_)) if tick == ticks => break Ok(true),
                    Ok(Some(_)) => {}
                    Ok(None) => break Ok(false),
                    Err(error) => break Err(error.to_string()),
                }
                tick += 1;
            };
            held.leave(matches!(ended, Ok(true))).await;
            ended.map(drop)
        })
    }

    fn automate<'a>(&'a self, _holding: &'a [(u32, u64)]) -> Boxed<'a, Result<(), StoreError>> {
        Box::pin(async { Ok(()) })
    }
}

async fn hand_call(host: &dyn Host, claimed: &Claimed) {
    if host.partition(&claimed.scope) != claimed.part {
        return;
    }
    let script = world::call_script();
    let answer = host
        .run(&claimed.scope, claimed.lease, &script, HAND_CALL_BYTES)
        .await;
    let not_run = matches!(answer, Err(sessions::RunError::NotRun(_)));
    world::answered(rt::current_node(), &claimed.scope, &script, not_run);
}

struct Agent {
    stopped: Arc<AtomicBool>,
}

impl sessions::Stop for Agent {
    fn stop(&self) -> Boxed<'static, ()> {
        let stopped = Arc::clone(&self.stopped);
        Box::pin(async move { stopped.store(true, Ordering::Release) })
    }

    fn leave(&self) -> Boxed<'static, ()> {
        Box::pin(async {})
    }
}

async fn turn(
    id: String,
    head: u64,
    stopped: Arc<AtomicBool>,
    ticks: u64,
    wrote: mpsc::UnboundedSender<bool>,
) {
    let mut seen = head;
    for _ in 0..=ticks {
        rt::sleep_ms(rt::range(DRIVE_GAP_MS.0, DRIVE_GAP_MS.1)).await;
        if stopped.load(Ordering::Acquire) {
            return;
        }
        let written = world::state(|state| {
            let driven = state.driven.get_mut(&id).expect("a modelled session");
            if driven.gate != seen {
                return None;
            }
            driven.gate += 1;
            Some(driven.gate)
        });
        let _ = wrote.send(written.is_some());
        let Some(gate) = written else {
            return;
        };
        seen = gate;
    }
}

fn fenced(id: &str) {
    let node = rt::current_node();
    let count = world::state(|state| {
        let driven = state.driven.get_mut(id).expect("a modelled session");
        driven.fenced = match driven.fenced {
            Some((on, count)) if on == node => Some((node, count + 1)),
            _ => Some((node, 1)),
        };
        driven.fenced.map_or(0, |(_, count)| count)
    });
    if count > FENCED_DRIVES_MAX {
        world::violation(format!(
            "session {id} was fenced on n{node} {count} drives in a row: a replica that lost it keeps its agent writing"
        ));
    }
}

fn unfenced(id: &str) {
    world::state(|state| {
        state.driven.get_mut(id).expect("a modelled session").fenced = None;
    });
}

const FOLDS_BYTES_MIN: u64 = 1;
const FOLDS_BYTES_MAX: u64 = 1_024;
const CONNECTIONS_MAX: usize = 24;
const FORWARDS_MAX: usize = 8;
const FORWARD_PAIRS: u64 = 2;

#[derive(Clone, Debug)]
pub struct Config {
    pub servers: usize,
    pub parts: u32,
    pub lease_ms: u64,
    pub scopes: usize,
    pub runs: usize,
    pub appenders: usize,
    pub readers: usize,
    pub fault_ms: u64,
    pub faults: world::Faults,
    pub page: usize,
    pub skews_ms: Vec<u64>,
    pub folds_bytes: usize,
    pub buffers: usize,
}

impl Config {
    pub fn new(seed: u64) -> Self {
        let mut rng = rt::Rng::new(seed ^ 0x5EED_C0DE);
        let lease_ms = [2_000, 4_000][rng.below(2) as usize];
        let servers = rng.range(2, 4) as usize;
        let parts = rng.range(2, 6) as u32;
        Self {
            servers,
            parts,
            lease_ms,
            scopes: rng.range(3, 8) as usize,
            runs: rng.range(1, 2) as usize,
            appenders: rng.range(2, 6) as usize,
            readers: rng.range(1, 3) as usize,
            fault_ms: rng.range(20, 60) * 1000,
            faults: world::Faults {
                pg_before: rng.below(20),
                pg_after: rng.below(20),
                hand_errors: rng.below(50),
            },
            page: rng.range(2, 8) as usize,
            skews_ms: (0..rng.range(1, u64::from(parts.min(SHARDS_MAX))))
                .map(|shard| {
                    if shard == 0 {
                        0
                    } else {
                        rng.below(SKEW_MS_MAX)
                    }
                })
                .collect(),
            folds_bytes: rng.range(FOLDS_BYTES_MIN, FOLDS_BYTES_MAX) as usize,
            buffers: rng.range(FORWARD_PAIRS, (CONNECTIONS_MAX + FORWARDS_MAX) as u64) as usize,
        }
    }

    fn shards(&self) -> usize {
        self.skews_ms.len()
    }

    pub fn count(&self) -> NonZeroU32 {
        NonZeroU32::new(self.parts).expect("parts are positive")
    }

    pub fn span(&self, shard: usize) -> std::ops::Range<u32> {
        span(shard, self.shards(), self.count())
    }

    pub fn nodes(&self) -> std::ops::Range<Node> {
        FIRST..FIRST + self.servers
    }

    fn limits(&self) -> Limits {
        Limits {
            scope_bytes_max: 64,
            key_bytes_max: 32,
            value_bytes_max: 96,
            scope_keys_max: 12,
            scope_rows_max: 65_536,
            log_page_rows: self.page,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Kind {
    Append { key: String, tag: String },
    Read,
    Log { after: u64 },
    Run { id: String },
}

#[derive(Clone, Debug)]
pub struct Op {
    pub scope: String,
    pub kind: Kind,
    pub node: Node,
    pub sent: u64,
    pub done: u64,
    pub answer: Result<(u16, String), String>,
}

struct Context {
    config: Config,
    models: Vec<Arc<ModelParts>>,
    pool: Arc<Pool>,
    ops: RefCell<Vec<Op>>,
    stop: std::cell::Cell<bool>,
    active: std::cell::Cell<usize>,
    done: std::cell::Cell<bool>,
    failure: RefCell<Option<String>>,
}

thread_local! {
    static CONTEXT: RefCell<Option<Rc<Context>>> = const { RefCell::new(None) };
}

fn context() -> Rc<Context> {
    CONTEXT.with(|context| Rc::clone(context.borrow().as_ref().expect("a running simulation")))
}

pub fn address(node: Node) -> String {
    format!("n{node}:7000")
}

pub fn append_scope(index: usize) -> String {
    format!("s{index}")
}

pub fn run_scope(index: usize) -> String {
    format!("r{index}")
}

fn settings(config: &Config, node: Node) -> replica::Settings {
    let lease_ms = config.lease_ms;
    replica::Settings {
        listen: address(node),
        advertise: address(node),
        parts: NonZeroU32::new(config.parts).expect("parts are positive"),
        lease_ms,
        member_ms: 2_000,
        grace_ms: 0,
        tick_ms: 100,
        renew_ms: lease_ms / 10,
        renew_deadline_ms: lease_ms / 10,
        linger_ms: 2_000,
        idle_ms: 30_000,
        chaos: false,
        batch: 64,
        queue: 256,
        folds_bytes: config.folds_bytes,
        connections_max: CONNECTIONS_MAX,
        forwards_max: FORWARDS_MAX,
        buffers: config.buffers,
        forward_idle: 4,
        members_max: 16,
        platform_bytes: 0,
        limits: config.limits(),
    }
}

fn boot(node: Node) {
    if rt::world(|world| world.nodes[node].up) {
        return;
    }
    let context = context();
    let config = context.config.clone();
    let models = context.models.clone();
    let incarnation = rt::start(node);
    rt::note(format!("n{node} boots incarnation {incarnation}"));
    rt::spawn_on(node, async move {
        let settings = settings(&config, node);
        let bound = settings.renew_deadline_ms * 3 / 2;
        let parts = settings.parts;
        let sharded = |bound_ms: u64| {
            Shards::new(
                models
                    .iter()
                    .map(|model| Arc::new(SqlParts::new(node, bound_ms, Arc::clone(model))))
                    .collect(),
                parts,
            )
            .expect("the simulator gives each shard a partition")
        };
        let log = Arc::new(
            PartedLog::fenced(Arc::new(sharded(bound)), parts, &settings.advertise)
                .with_clock(Arc::new(rt::now_ms)),
        );
        for shard in 0..log.store().len() {
            let last = Partition(log.store().span(shard).end - 1);
            if let Err(error) = log.store().fence(last).await {
                rt::note(format!("n{node} start failed on shard {shard}: {error}"));
                rt::spawn_on(CLIENT, restart_later(node, RESTART_MS));
                return rt::exit_current();
            }
        }
        let pgs: Vec<Arc<PgSql>> = models
            .iter()
            .enumerate()
            .map(|(shard, model)| {
                Arc::new(PgSql::new(
                    node,
                    bound,
                    Arc::clone(model),
                    config.span(shard),
                ))
            })
            .collect();
        let platform: Arc<dyn Platform> = Arc::new(Mock {
            sql: Arc::clone(&pgs[0]),
        });
        let stores = replica::Stores {
            members: Arc::clone(&pgs[0]),
            expiring: pgs[1..].iter().cloned().collect(),
            platform: Some(platform),
            guard: None,
            log,
            data: Arc::new(sharded(DATA_BOUND_MS)),
        };
        let hands = hands::Hands::new(
            hands::Settings {
                run_ms: 10_000,
                idle_ms: 30_000,
                script_bytes: 64,
                output_bytes: 64,
                parts,
            },
            node,
        );
        let served = replica::serve(stores, settings, hands).await;
        rt::note(format!("n{node} serve ended: {served:?}"));
        rt::spawn_on(CLIENT, restart_later(node, RESTART_MS));
        rt::exit_current();
    });
}

async fn request(
    node: Node,
    method: Method,
    path: &str,
    body: &str,
) -> Result<(u16, String), String> {
    let pool = Arc::clone(&context().pool);
    let address = address(node);
    let called = rt::timeout(Duration::from_millis(CLIENT_TIMEOUT_MS), async {
        let mut conn = Conn::connect(&address, &pool)
            .await
            .map_err(|error| format!("connect: {error}"))?;
        let response = conn
            .call(method, path, false, "", body.as_bytes())
            .await
            .map_err(|error| format!("call: {error}"))?;
        Ok((
            response.status,
            String::from_utf8_lossy(response.body).into_owned(),
        ))
    })
    .await;
    called.unwrap_or_else(|_| Err("client timeout".to_owned()))
}

async fn perform(scope: &str, kind: Kind, node: Node) -> Op {
    let sent = rt::now_us();
    let answer = match &kind {
        Kind::Append { key, tag } => {
            let body = format!("{{\"k\":\"{key}\",\"v\":\"{tag}\"}}");
            request(node, Method::Post, &format!("/scope/{scope}/append"), &body).await
        }
        Kind::Read => request(node, Method::Get, &format!("/scope/{scope}"), "").await,
        Kind::Log { after } => {
            request(
                node,
                Method::Get,
                &format!("/scope/{scope}/log?after={after}"),
                "",
            )
            .await
        }
        Kind::Run { id } => {
            let body = format!("{{\"k\":\"{id}\",\"v\":\"echo {id}\"}}");
            request(node, Method::Post, &format!("/scope/{scope}/run"), &body).await
        }
    };
    let op = Op {
        scope: scope.to_owned(),
        kind,
        node,
        sent,
        done: rt::now_us(),
        answer,
    };
    rt::note(format!(
        "client {} {:?} via n{} -> {:?}",
        op.scope, op.kind, op.node, op.answer
    ));
    context().ops.borrow_mut().push(op.clone());
    op
}

fn any_server(config: &Config) -> Node {
    FIRST + rt::random(config.servers as u64) as usize
}

async fn appender(index: usize) {
    let context = context();
    let config = context.config.clone();
    let mut count = 0;
    while !context.stop.get() {
        count += 1;
        let scope = append_scope(rt::random(config.scopes as u64) as usize);
        let kind = Kind::Append {
            key: format!("k{}", rt::random(8)),
            tag: format!("a{index}-{count}"),
        };
        perform(&scope, kind, any_server(&config)).await;
        rt::sleep_ms(rt::random(300)).await;
    }
    context.active.set(context.active.get() - 1);
}

async fn reader() {
    let context = context();
    let config = context.config.clone();
    while !context.stop.get() {
        let scope = append_scope(rt::random(config.scopes as u64) as usize);
        let kind = if rt::chance(500) {
            Kind::Read
        } else {
            Kind::Log {
                after: rt::random(12),
            }
        };
        perform(&scope, kind, any_server(&config)).await;
        rt::sleep_ms(rt::random(400)).await;
    }
    context.active.set(context.active.get() - 1);
}

async fn runner(index: usize) {
    let context = context();
    let config = context.config.clone();
    let scope = run_scope(index);
    let mut count = 0;
    while !context.stop.get() {
        count += 1;
        let id = format!("q{index}-{count}");
        loop {
            let op = perform(&scope, Kind::Run { id: id.clone() }, any_server(&config)).await;
            if matches!(op.answer, Ok((200, _))) {
                if rt::chance(300) {
                    perform(&scope, Kind::Run { id: id.clone() }, any_server(&config)).await;
                }
                break;
            }
            if context.stop.get() {
                break;
            }
            rt::sleep_ms(rt::range(50, 500)).await;
        }
        rt::sleep_ms(rt::random(500)).await;
    }
    context.active.set(context.active.get() - 1);
}

fn pick_up(config: &Config) -> Option<Node> {
    let up: Vec<Node> = config
        .nodes()
        .filter(|node| rt::world(|world| world.nodes[*node].up))
        .collect();
    (!up.is_empty()).then(|| up[rt::random(up.len() as u64) as usize])
}

async fn restart_later(node: Node, delay_ms: u64) {
    rt::sleep_ms(delay_ms).await;
    if !context().done.get() {
        boot(node);
    }
}

async fn terminate(node: Node) {
    let incarnation = rt::world(|world| world.nodes[node].incarnation);
    rt::note(format!("fault: SIGTERM n{node}"));
    rt::sigterm(node);
    let deadline = rt::now_us() + 30_000_000;
    while rt::now_us() < deadline {
        let alive =
            rt::world(|world| world.nodes[node].up && world.nodes[node].incarnation == incarnation);
        if !alive {
            break;
        }
        rt::sleep_ms(100).await;
    }
    if rt::world(|world| world.nodes[node].up && world.nodes[node].incarnation == incarnation) {
        rt::note(format!(
            "fault: n{node} did not exit within 30 s of SIGTERM, killing"
        ));
        rt::kill(node, true);
    }
    restart_later(node, rt::range(0, 5_000)).await;
}

async fn cut_for(a: Node, b: Node, ms: u64) {
    rt::note(format!("fault: cut n{a} <-> n{b} for {ms} ms"));
    rt::set_cut(a, b, true);
    rt::sleep_ms(ms).await;
    rt::set_cut(a, b, false);
    rt::note(format!("fault: healed n{a} <-> n{b}"));
}

const KEEPALIVE_MS: u64 = 10_000;

async fn session_dropped(node: Node, after_ms: u64) {
    let incarnation = rt::world(|world| world.nodes[node].incarnation);
    rt::sleep_ms(after_ms).await;
    if rt::cut_for_ms(node, PG).is_some_and(|cut_ms| cut_ms >= after_ms) {
        world::drop_session(node, incarnation);
    }
}

async fn pg_down(ms: u64) {
    rt::note(format!("fault: postgres down for {ms} ms"));
    world::state(|state| {
        state.pg_up = false;
        state.pg_generation += 1;
    });
    rt::sleep_ms(ms).await;
    world::state(|state| state.pg_up = true);
    rt::note("fault: postgres up".to_owned());
}

async fn driver() {
    let context = context();
    let config = context.config.clone();
    while rt::now_ms() < context.config.fault_ms {
        rt::sleep_ms(rt::range(300, 5_000)).await;
        match rt::random(9) {
            0 | 1 => {
                if let Some(node) = pick_up(&config) {
                    let loud = rt::chance(700);
                    rt::note(format!("fault: kill n{node} loud={loud}"));
                    if !loud {
                        world::linger(node, rt::now_ms() + rt::range(0, 20_000));
                    }
                    rt::kill(node, loud);
                    rt::spawn(restart_later(node, rt::range(100, 8_000)));
                }
            }
            2 => {
                if let Some(node) = pick_up(&config) {
                    rt::spawn(terminate(node));
                }
            }
            3 => {
                if world::state(|state| state.pg_up) {
                    rt::spawn(pg_down(rt::range(100, 6_000)));
                }
            }
            4 => {
                let node = any_server(&config);
                let ms = rt::range(200, 15_000);
                rt::spawn(cut_for(node, PG, ms));
                let keepalive_ms = rt::range(KEEPALIVE_MS, 2 * KEEPALIVE_MS);
                if ms > keepalive_ms {
                    rt::spawn(session_dropped(node, keepalive_ms));
                }
            }
            5 | 6 => {
                let (a, b) = (any_server(&config), any_server(&config));
                if a != b {
                    rt::spawn(cut_for(a, b, rt::range(200, 15_000)));
                }
            }
            7 => {
                let node = any_server(&config);
                rt::spawn(cut_for(CLIENT, node, rt::range(200, 10_000)));
            }
            _ => {
                let slow = rt::chance(500);
                rt::world(|world| {
                    world.latency_us = if slow { (1_000, 80_000) } else { (50, 2_000) };
                });
            }
        }
    }
}

async fn wait_ms(ms: u64) {
    rt::sleep_ms(ms).await;
}

async fn live(config: &Config) -> Result<(), String> {
    for scope in 0..config.scopes {
        let scope = append_scope(scope);
        for node in config.nodes() {
            let deadline = rt::now_us() + 30_000_000;
            let mut attempt = 0;
            loop {
                attempt += 1;
                let kind = Kind::Append {
                    key: "live".to_owned(),
                    tag: format!("L{node}-{attempt}"),
                };
                let op = perform(&scope, kind, node).await;
                if matches!(op.answer, Ok((200, _))) {
                    break;
                }
                if rt::now_us() > deadline {
                    return Err(format!(
                        "liveness: append to {scope} via n{node} still failing 30 s after the calm phase began: {:?}",
                        op.answer
                    ));
                }
                rt::sleep_ms(200).await;
            }
        }
        perform(&scope, Kind::Read, any_server(config)).await;
        perform(&scope, Kind::Log { after: 0 }, any_server(config)).await;
    }
    Ok(())
}

async fn main_task() {
    let context = context();
    let config = context.config.clone();
    for node in config.nodes() {
        boot(node);
    }
    let workers = config.appenders + config.readers + config.runs;
    context.active.set(workers);
    for index in 0..config.appenders {
        rt::spawn(appender(index));
    }
    for _ in 0..config.readers {
        rt::spawn(reader());
    }
    for index in 0..config.runs {
        rt::spawn(runner(index));
    }
    driver().await;
    context.stop.set(true);
    while context.active.get() > 0 {
        wait_ms(100).await;
    }
    rt::note("calm phase".to_owned());
    rt::heal_all();
    rt::world(|world| world.latency_us = (50, 2_000));
    while !world::state(|state| state.pg_up) {
        wait_ms(100).await;
    }
    for node in config.nodes() {
        boot(node);
    }
    wait_ms(config.lease_ms * 2 + 2_000).await;
    if let Err(failure) = live(&config).await {
        *context.failure.borrow_mut() = Some(failure);
    }
    let sessions = u64::from(config.parts * SESSIONS_PER_PART);
    let rounds = sessions.div_ceil(DRIVERS_MAX as u64);
    let drive_ms = (DRIVE_TICKS.1 + 1) * DRIVE_GAP_MS.1;
    let deadline = rt::now_ms() + config.lease_ms * 2 + rounds * drive_ms;
    while rt::now_ms() < deadline
        && world::state(|state| state.driven.values().any(|driven| driven.events == 0))
    {
        wait_ms(100).await;
    }
    context.done.set(true);
}

pub struct Outcome {
    pub failures: Vec<String>,
    pub notes: Vec<String>,
    pub fingerprint: u64,
    pub trace: Vec<String>,
    pub ops: usize,
}

pub fn simulate(seed: u64, tracing: bool) -> Outcome {
    let config = Config::new(seed);
    rt::reset(seed, FIRST + config.servers);
    rt::world(|world| world.tracing = tracing);
    world::reset(config.faults, config.lease_ms);
    world::state(|state| {
        for index in 0..config.parts * SESSIONS_PER_PART {
            state.driven.insert(
                format!("x{index}"),
                world::Driven {
                    part: index % config.span(0).end,
                    epoch: 0,
                    holder: None,
                    events: 0,
                    since_ms: 0,
                    gate: 0,
                    fenced: None,
                },
            );
        }
    });
    for node in config.nodes() {
        rt::address(node, &address(node));
    }
    let models: Vec<Arc<ModelParts>> = config
        .skews_ms
        .iter()
        .map(|skew_ms| {
            let skew_ms = *skew_ms;
            Arc::new(ModelParts::new().with_clock(Arc::new(move || rt::now_ms() + skew_ms)))
        })
        .collect();
    let parts = config.count();
    let migrated = models.clone();
    let limits = config.limits();
    let probe = replica::Settings {
        limits,
        ..settings(&config, FIRST)
    };
    let pool = Pool::new(64, probe.input_bytes(), probe.output_bytes());
    let context = Rc::new(Context {
        config: config.clone(),
        models,
        pool,
        ops: RefCell::new(Vec::new()),
        stop: std::cell::Cell::new(false),
        active: std::cell::Cell::new(0),
        done: std::cell::Cell::new(false),
        failure: RefCell::new(None),
    });
    CONTEXT.with(|slot| *slot.borrow_mut() = Some(Rc::clone(&context)));
    rt::note(format!("config {config:?}"));
    rt::spawn_on(CLIENT, async move {
        for model in &migrated {
            if let Err(error) = model.migrate(parts).await {
                panic!("migrate: {error}");
            }
        }
        main_task().await;
    });
    let limit_us = (config.fault_ms + 600_000) * 1000;
    let ran = rt::run(&|| context.done.get(), limit_us);
    let mut failures = Vec::new();
    if let Err(error) = ran {
        failures.push(error);
    }
    if let Some(failure) = context.failure.borrow_mut().take() {
        failures.push(failure);
    }
    let ops = context.ops.borrow().clone();
    let mut notes = Vec::new();
    failures.extend(check::audit(&config, &context.models, &ops, &mut notes));
    failures.extend(world::state(|state| std::mem::take(&mut state.violations)));
    if failures.is_empty() {
        let idle = world::state(|state| {
            state
                .driven
                .iter()
                .filter(|(_, driven)| driven.events == 0)
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>()
        });
        if !idle.is_empty() {
            failures.push(format!("liveness: sessions {idle:?} never wrote an event"));
        }
    }
    let fingerprint = check::fingerprint(&ops, rt::now_us());
    let trace = rt::world(|world| std::mem::take(&mut world.trace));
    CONTEXT.with(|slot| slot.borrow_mut().take());
    drop(context);
    rt::clear();
    world::clear();
    Outcome {
        failures,
        notes,
        fingerprint,
        trace,
        ops: ops.len(),
    }
}
