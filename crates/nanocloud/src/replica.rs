use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU32,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{Sql, SqlStatement, StoreError};
use nanocode_executor::{TcpListener, sleep, spawn, timeout};
use nanocode_partitions::{Member, Partition, Row, live, plan};
use nanocode_scope::{Leases, PartedLeases};
use nanocode_store_sql::PgSql;
use nanocode_sync::{
    Atom, Map, Notify,
    future::{Either, join_all, select},
    mpsc, oneshot,
};
use nanocode_turnlog::parted::{Append, PartStore, PartedLog, SqlParts, Verdict};

use crate::{
    body::{self, BodyError, Fold, FoldError, Limits},
    clock::Instant,
    hands::{CALL_SLACK_MS, Claim, HandError, Hands, Ran},
    http::{self, Conn, Method, Out, Overflow, Pool, Request, Shelf, Sink, Store},
    sessions,
    shards::Shards,
};

pub type Parts = Shards<SqlParts<PgSql>>;
pub type Log = PartedLog<Parts>;

pub struct Settings {
    pub listen: String,
    pub advertise: String,
    pub parts: NonZeroU32,
    pub lease_ms: u64,
    pub member_ms: u64,
    pub grace_ms: u64,
    pub tick_ms: u64,
    pub renew_ms: u64,
    pub renew_deadline_ms: u64,
    pub linger_ms: u64,
    pub idle_ms: u64,
    pub chaos: bool,
    pub batch: usize,
    pub queue: usize,
    pub folds_bytes: usize,
    pub connections_max: usize,
    pub forwards_max: usize,
    pub buffers: usize,
    pub forward_idle: usize,
    pub members_max: usize,
    pub platform_bytes: usize,
    pub limits: Limits,
}

const HELD_ENTRY_BYTES: usize = 32;
const ADMIN_BYTES: usize = 4096;
const SESSION_PART: &str = "SELECT CAST(part AS TEXT) FROM nanocloud_session WHERE id = $1::text";

impl Settings {
    pub fn input_bytes(&self) -> usize {
        crate::http::HEAD_BYTES_MAX + self.limits.body_bytes_max().max(self.response_bytes_max())
    }

    pub fn response_bytes_max(&self) -> usize {
        let admin =
            ADMIN_BYTES + 2 * self.advertise.len() + self.parts.get() as usize * HELD_ENTRY_BYTES;
        self.limits
            .fold_bytes_max()
            .max(self.limits.log_bytes_max())
            .max(admin)
            .max(self.platform_bytes)
    }

    pub fn output_bytes(&self) -> usize {
        crate::http::RESPONSE_HEAD_BYTES_MAX
            + crate::http::HEAD_BYTES_MAX
            + self.response_bytes_max().max(self.limits.body_bytes_max())
    }
}

#[derive(Clone, Debug)]
pub enum Refusal {
    NotOwner,
    Draining,
    Lost,
    Unowned,
    Unreachable,
    Busy,
    Conflict,
    Uncertain,
    Store,
    Gap,
    Body(BodyError),
    Scope,
    ScopeFull,
    ScopeKeysFull,
    Forward,
    ResponseBytes,
    Reserved,
    RunId,
    Hand(HandError),
}

impl Refusal {
    const fn kind(&self) -> &'static str {
        match self {
            Self::NotOwner => "not_owner",
            Self::Draining => "draining",
            Self::Lost => "lost",
            Self::Unowned => "unowned",
            Self::Unreachable => "unreachable",
            Self::Busy => "busy",
            Self::Conflict => "conflict",
            Self::Uncertain => "uncertain",
            Self::Store => "store",
            Self::Gap => "gap",
            Self::Body(error) => error.kind(),
            Self::Scope => "scope",
            Self::ScopeFull => "scope_full",
            Self::ScopeKeysFull => "scope_keys_full",
            Self::Forward => "forward",
            Self::ResponseBytes => "response_bytes",
            Self::Reserved => "reserved_key",
            Self::RunId => "run_id",
            Self::Hand(error) => error.kind(),
        }
    }

    const fn status(&self) -> u16 {
        match self {
            Self::NotOwner
            | Self::Draining
            | Self::Lost
            | Self::Conflict
            | Self::ScopeFull
            | Self::ScopeKeysFull => 409,
            Self::Unowned | Self::Unreachable | Self::Busy => 503,
            Self::Body(_) | Self::Scope | Self::Reserved | Self::RunId => 400,
            Self::Hand(HandError::Busy) => 429,
            Self::Hand(_) => 502,
            Self::Uncertain | Self::Store | Self::Gap | Self::Forward | Self::ResponseBytes => 500,
        }
    }

    fn answer(&self, out: &mut Out) -> u16 {
        if body::error(self.kind(), out).is_err() {
            panic!("an error answer fits every output buffer");
        }
        self.status()
    }
}

fn folded(error: FoldError) -> Refusal {
    match error {
        FoldError::Gap => Refusal::Gap,
        FoldError::Body(error) => Refusal::Body(error),
    }
}

enum Work {
    Append {
        scope: Arc<str>,
        body: String,
        reply: oneshot::Sender<Result<u64, Refusal>>,
    },
    Read {
        scope: Arc<str>,
        reply: oneshot::Sender<Result<Arc<Fold>, Refusal>>,
    },
    Log {
        scope: Arc<str>,
        after: u64,
        reply: oneshot::Sender<Result<Vec<(u64, String)>, Refusal>>,
    },
    Drain {
        reply: oneshot::Sender<()>,
    },
}

type View = Arc<Atom<Map<Arc<str>, Arc<Fold>>>>;

#[derive(Clone)]
struct Owner {
    epoch: u64,
    work: mpsc::Sender<Work>,
    view: View,
    renewed: Arc<Atom<Instant>>,
}

impl Owner {
    fn fresh(&self, lease_ms: u64) -> Result<(), Refusal> {
        let held = self.renewed.read(Instant::elapsed);
        if held < Duration::from_millis(lease_ms) {
            Ok(())
        } else {
            Err(Refusal::Lost)
        }
    }
}

enum Command {
    Wake,
    Drain { reply: oneshot::Sender<Drained> },
}

#[derive(Clone)]
struct Drained {
    released: Vec<u32>,
    left: bool,
    ms: u64,
}

macro_rules! counters {
    ($($name:ident),* $(,)?) => {
        #[derive(Default)]
        pub struct Counters { $($name: AtomicU64,)* }

        impl Counters {
            fn each(&self, mut visit: impl FnMut(&'static str, u64)) {
                $(visit(stringify!($name), self.$name.load(Ordering::Relaxed));)*
            }
        }
    };
}

counters!(
    requests,
    forwarded,
    commits,
    rows,
    lost,
    uncertain,
    statement_timeouts,
    lock_timeouts,
    store_errors,
    claims,
    releases,
    renew_failures,
    renew_retries,
    connections_refused,
    buffers_refused,
    forwards_refused,
    peers_refused,
    evictions,
    runs,
    runs_replayed,
    hand_errors,
    hands_retired,
    runs_cancelled,
    releases_held,
);

impl Counters {
    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn store(&self, error: &StoreError) {
        let text = error.to_string();
        eprintln!("nanocloud: store error: {text}");
        if text.contains("57014") {
            Self::bump(&self.statement_timeouts);
        } else if text.contains("55P03") {
            Self::bump(&self.lock_timeouts);
        }
        Self::bump(&self.store_errors);
    }

    fn json(&self, out: &mut Out) -> Result<(), Overflow> {
        out.text("{")?;
        let mut result = Ok(());
        let mut first = true;
        self.each(|name, value| {
            if result.is_ok() {
                result = (|| {
                    if !first {
                        out.text(",")?;
                    }
                    out.text("\"")?;
                    out.text(name)?;
                    out.text("\":")?;
                    out.number(value)
                })();
                first = false;
            }
        });
        result?;
        out.text("}")
    }

    fn prometheus(&self, shared: &Shared, out: &mut Out) -> Result<(), Overflow> {
        let mut result = Ok(());
        self.each(|name, value| {
            if result.is_ok() {
                result = (|| {
                    out.text("# TYPE nanocloud_")?;
                    out.text(name)?;
                    out.text("_total counter\nnanocloud_")?;
                    out.text(name)?;
                    out.text("_total ")?;
                    out.number(value)?;
                    out.text("\n")
                })();
            }
        });
        result?;
        let gauges = [
            ("partitions", u64::from(shared.settings.parts.get())),
            ("partitions_held", shared.held() as u64),
            (
                "draining",
                u64::from(shared.draining.load(Ordering::Relaxed)),
            ),
            ("connections_free", shared.inbound.free() as u64),
            ("forwards_free", shared.outbound.free() as u64),
            ("hands_open", shared.hands.opened() as u64),
            ("hands_running", shared.hands.running() as u64),
            ("buffer_bytes", shared.buffers.bytes() as u64),
            ("fold_bytes", shared.resident.load(Ordering::Relaxed) as u64),
        ];
        for (name, value) in gauges {
            out.text("# TYPE nanocloud_")?;
            out.text(name)?;
            out.text(" gauge\nnanocloud_")?;
            out.text(name)?;
            out.text(" ")?;
            out.number(value)?;
            out.text("\n")?;
        }
        Ok(())
    }
}

struct Peer {
    idle: Shelf<Conn>,
}

impl Peer {
    fn take(&self) -> Option<Conn> {
        loop {
            let conn = self.idle.take()?;
            if conn.reusable() {
                return Some(conn);
            }
        }
    }

    fn put(&self, conn: Conn) {
        let mut conn = conn;
        conn.release();
        drop(self.idle.put(conn));
    }
}

pub struct Shared {
    me: String,
    log: Arc<Log>,
    leases: PartedLeases<Parts>,
    sql: Arc<PgSql>,
    expiring: Box<[Arc<PgSql>]>,
    data: Arc<Parts>,
    settings: Settings,
    owners: Box<[Atom<Option<Owner>>]>,
    holders: Box<[Atom<Option<Arc<str>>>]>,
    peers: Atom<BTreeMap<Arc<str>, Arc<Peer>>>,
    buffers: Arc<Store>,
    inbound: Arc<Pool>,
    outbound: Arc<Pool>,
    commands: mpsc::Sender<Command>,
    draining: AtomicBool,
    resident: AtomicUsize,
    beat: Atom<Option<Instant>>,
    counters: Counters,
    hands: Hands,
    platform: Option<Arc<dyn sessions::Platform>>,
    guard: Option<Arc<dyn sessions::Guard>>,
    seats: Notify,
    runs: Box<[AtomicUsize]>,
    turning: Atom<BTreeSet<u32>>,
    leaving: Atom<BTreeSet<u32>>,
}

impl Shared {
    fn owner(&self, part: Partition) -> Option<Owner> {
        self.owners[part.0 as usize].read(Clone::clone)
    }

    fn unseat(&self, part: Partition) -> Option<Owner> {
        let owner = self.owners[part.0 as usize].update(Option::take);
        self.seats.notify_waiters();
        owner
    }

    fn busy(&self, part: Partition) -> bool {
        self.runs[part.0 as usize].load(Ordering::Acquire) > 0
            || self.turning.read(|turning| turning.contains(&part.0))
    }

    fn held(&self) -> usize {
        self.owners
            .iter()
            .filter(|owner| owner.read(Option::is_some))
            .count()
    }

    fn holding(&self) -> Vec<(u32, u64)> {
        (0..self.settings.parts.get())
            .filter_map(|part| self.owner(Partition(part)).map(|owner| (part, owner.epoch)))
            .collect()
    }
}

pub struct Stores {
    pub members: Arc<PgSql>,
    pub expiring: Box<[Arc<PgSql>]>,
    pub log: Arc<Log>,
    pub data: Arc<Parts>,
    pub platform: Option<Arc<dyn sessions::Platform>>,
    pub guard: Option<Arc<dyn sessions::Guard>>,
}

pub async fn serve(stores: Stores, settings: Settings, hands: Hands) -> Result<(), String> {
    let listener = TcpListener::bind(settings.listen.as_str())
        .await
        .map_err(|error| format!("bind {}: {error}", settings.listen))?;
    let listener = listening(listener, settings.connections_max)?;
    let (commands, received) = mpsc::channel(settings.queue);
    let leases = PartedLeases::new(
        Arc::clone(&stores.log),
        &settings.advertise,
        settings.lease_ms,
    );
    let parts = settings.parts.get() as usize;
    let buffers = Store::new(
        settings.buffers,
        settings.input_bytes(),
        settings.output_bytes(),
    );
    let inbound = Pool::sharing(settings.connections_max, &buffers);
    let outbound = Pool::sharing(settings.forwards_max, &buffers);
    let shared = Arc::new(Shared {
        me: settings.advertise.clone(),
        log: stores.log,
        leases,
        sql: stores.members,
        expiring: stores.expiring,
        data: stores.data,
        owners: (0..parts).map(|_| Atom::new(None)).collect(),
        holders: (0..parts).map(|_| Atom::new(None)).collect(),
        peers: Atom::default(),
        buffers,
        inbound,
        outbound,
        commands,
        draining: AtomicBool::new(false),
        resident: AtomicUsize::new(0),
        beat: Atom::new(None),
        counters: Counters::default(),
        settings,
        hands,
        platform: stores.platform,
        guard: stores.guard,
        seats: Notify::new(),
        runs: (0..parts).map(|_| AtomicUsize::new(0)).collect(),
        turning: Atom::default(),
        leaving: Atom::default(),
    });
    if let Some(platform) = shared.platform.clone() {
        spawn(reconcile(Arc::clone(&shared), platform));
    }
    spawn(keep(Arc::clone(&shared), received));
    spawn(reap(Arc::clone(&shared)));
    spawn(renew(Arc::clone(&shared)));
    spawn(terminate(Arc::clone(&shared)));
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .map_err(|error| format!("accept: {error}"))?;
        let shared = Arc::clone(&shared);
        spawn(async move {
            let stream = match shared.platform.clone() {
                Some(platform) => {
                    let host = Arc::clone(&shared) as Arc<dyn sessions::Host>;
                    match platform.socket(host, stream).await {
                        Some(stream) => stream,
                        None => return,
                    }
                }
                None => stream,
            };
            if shared.inbound.free() == 0 {
                Counters::bump(&shared.counters.connections_refused);
                return Conn::refuse(stream).await;
            }
            match Conn::new(stream, &shared.inbound) {
                Ok(conn) => connection(shared, conn).await,
                Err(_) => Counters::bump(&shared.counters.connections_refused),
            }
        });
    }
}

fn listening(listener: TcpListener, backlog: usize) -> Result<TcpListener, String> {
    unsafe extern "C" {
        fn listen(fd: i32, backlog: i32) -> i32;
    }
    let backlog = i32::try_from(backlog)
        .map_err(|_| format!("connections_max={backlog} does not fit a listen backlog"))?;
    let listener = listener
        .into_std()
        .map_err(|error| format!("listener: {error}"))?;
    if unsafe { listen(std::os::fd::AsRawFd::as_raw_fd(&listener), backlog) } != 0 {
        return Err(format!(
            "listen backlog {backlog}: {}",
            std::io::Error::last_os_error()
        ));
    }
    TcpListener::from_std(listener).map_err(|error| format!("listener: {error}"))
}

async fn connection(shared: Arc<Shared>, conn: Conn) {
    let mut conn = conn;
    let idle = Duration::from_millis(shared.settings.idle_ms);
    loop {
        let frame = match timeout(idle, conn.frame()).await {
            Ok(Ok(Some(frame))) => frame,
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::ResourceBusy => {
                Counters::bump(&shared.counters.buffers_refused);
                return conn.shed().await;
            }
            _ => return,
        };
        Counters::bump(&shared.counters.requests);
        let (request, out, mut sink) = conn.split(&frame);
        let status = route(&shared, &request, out, &mut sink).await;
        if status == http::STREAMED {
            return;
        }
        if conn.respond(status, frame.close()).await.is_err() || frame.close() {
            return;
        }
    }
}

fn written(result: Result<(), Overflow>, out: &mut Out) -> u16 {
    match result {
        Ok(()) => 200,
        Err(Overflow) => Refusal::ResponseBytes.answer(out),
    }
}

fn missing(out: &mut Out) -> u16 {
    out.clear();
    if body::error("no_route", out).is_err() {
        panic!("an error answer fits every output buffer");
    }
    404
}

fn denied(denied: &sessions::Denied, out: &mut Out) -> u16 {
    out.clear();
    let (status, kind) = match denied {
        sessions::Denied::Missing => (401, "unauthorized"),
        sessions::Denied::Invalid => (401, "invalid_api_key"),
        sessions::Denied::Store => (503, "store"),
    };
    if body::error(kind, out).is_err() {
        panic!("an error answer fits every output buffer");
    }
    status
}

fn forbidden(out: &mut Out) -> u16 {
    out.clear();
    if body::error("admin_only", out).is_err() {
        panic!("an error answer fits every output buffer");
    }
    403
}

async fn route(
    shared: &Arc<Shared>,
    request: &Request<'_>,
    out: &mut Out,
    sink: &mut Sink<'_>,
) -> u16 {
    let (path, query) = request.path.split_once('?').unwrap_or((request.path, ""));
    let path = path.trim_start_matches('/');
    let public = matches!(
        (request.method, path),
        (Method::Get, "healthz" | "readyz" | "metrics")
    ) || path.starts_with("v1/hooks/");
    let access = match &shared.guard {
        Some(guard) if !public => match guard.check(request.authorization).await {
            Ok(access) => Some(access),
            Err(refused) => return denied(&refused, out),
        },
        _ => None,
    };
    if let (Some(guard), Some(access)) = (&shared.guard, &access) {
        if path.starts_with("admin/") && !access.admin {
            return forbidden(out);
        }
        if let Some(status) = guard.route(access, request, out).await {
            return status;
        }
    }
    match (request.method, path) {
        (Method::Get, "healthz") => written(out.text("{\"ok\":true}"), out),
        (Method::Get, "readyz") => ready(shared, out),
        (Method::Get, "metrics") => written(shared.counters.prometheus(shared, out), out),
        (Method::Get, "admin/held") => written(held(shared, out), out),
        (Method::Get, "admin/stats") => written(shared.counters.json(out), out),
        (Method::Post, "admin/drain") if shared.settings.chaos => drain_route(shared, out).await,
        (Method::Post, "admin/abort") if shared.settings.chaos => {
            eprintln!("nanocloud: aborting on /admin/abort");
            std::process::abort()
        }
        (method, path) => match path.strip_prefix("scope/") {
            Some(rest) => scoped(shared, request, method, rest, query, out).await,
            None => match &shared.platform {
                Some(platform) if path.starts_with("v1/") => {
                    if let Some(part) = elsewhere(shared, request, path) {
                        return forward(shared, part, request, out).await;
                    }
                    if let Some(part) = session_elsewhere(shared, request, path).await {
                        return forward(shared, part, request, out).await;
                    }
                    platform
                        .route(&**shared, request, out, sink)
                        .await
                        .unwrap_or_else(|| missing(out))
                }
                _ => missing(out),
            },
        },
    }
}

async fn session_elsewhere(
    shared: &Shared,
    request: &Request<'_>,
    path: &str,
) -> Option<Partition> {
    let (id, rest) = path.strip_prefix("v1/sessions/")?.split_once('/')?;
    if request.forwarded
        || !(rest == "subagents" || rest.starts_with("subagents/"))
        || id.is_empty()
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return None;
    }
    let rows = shared
        .sql
        .transaction(
            "nanocloud_session_part",
            &[SqlStatement {
                sql: SESSION_PART,
                params: vec![id],
            }],
        )
        .await
        .ok()?;
    let part = rows
        .into_iter()
        .flatten()
        .next()?
        .into_iter()
        .next()??
        .parse::<u32>()
        .ok()?;
    sessions::Host::leased(shared, part)
        .is_none()
        .then_some(Partition(part))
}

fn elsewhere(shared: &Shared, request: &Request<'_>, path: &str) -> Option<Partition> {
    let (scope, rest) = path.strip_prefix("v1/scopes/")?.split_once('/')?;
    if request.forwarded
        || !(rest == "files" || rest.starts_with("files/"))
        || !body::scope_valid(scope, &shared.settings.limits)
    {
        return None;
    }
    let part = shared.log.partition(scope);
    sessions::Host::leased(shared, part.0)
        .is_none()
        .then_some(part)
}

async fn drain_route(shared: &Arc<Shared>, out: &mut Out) -> u16 {
    let (reply, answer) = oneshot::channel();
    if shared
        .commands
        .send(Command::Drain { reply })
        .await
        .is_err()
    {
        return Refusal::Lost.answer(out);
    }
    let Ok(drained) = answer.await else {
        return Refusal::Lost.answer(out);
    };
    let result = (|| {
        out.text("{\"released\":[")?;
        for (index, part) in drained.released.iter().enumerate() {
            if index > 0 {
                out.text(",")?;
            }
            out.number(u64::from(*part))?;
        }
        out.text("],\"left\":")?;
        out.text(if drained.left { "true" } else { "false" })?;
        out.text(",\"ms\":")?;
        out.number(drained.ms)?;
        out.text("}")
    })();
    written(result, out)
}

fn held(shared: &Shared, out: &mut Out) -> Result<(), Overflow> {
    out.text("{\"node\":")?;
    out.string(&shared.me)?;
    out.text(",\"held\":[")?;
    for (index, (part, epoch)) in shared.holding().into_iter().enumerate() {
        if index > 0 {
            out.text(",")?;
        }
        out.text("[")?;
        out.number(u64::from(part))?;
        out.text(",")?;
        out.number(epoch)?;
        out.text("]")?;
    }
    out.text("],\"draining\":")?;
    out.text(if shared.draining.load(Ordering::Relaxed) {
        "true"
    } else {
        "false"
    })?;
    out.text("}")
}

fn ready(shared: &Shared, out: &mut Out) -> u16 {
    let draining = shared.draining.load(Ordering::Relaxed);
    let member = Duration::from_millis(shared.settings.member_ms);
    let fresh = shared
        .beat
        .read(|beat| beat.is_some_and(|at| at.elapsed() < member));
    let ready = fresh && !draining;
    let result = (|| {
        out.text("{\"ready\":")?;
        out.text(if ready { "true" } else { "false" })?;
        out.text(",\"draining\":")?;
        out.text(if draining { "true" } else { "false" })?;
        out.text(",\"heartbeat\":")?;
        out.text(if fresh { "true" } else { "false" })?;
        out.text("}")
    })();
    let status = written(result, out);
    if status == 200 && !ready { 503 } else { status }
}

#[derive(Clone, Copy)]
enum Ask {
    Read,
    Append,
    Run,
    Log { after: u64 },
}

fn asked<'a>(method: Method, rest: &'a str, query: &str) -> Option<(&'a str, Ask)> {
    match (method, rest.split_once('/')) {
        (Method::Get, None) => Some((rest, Ask::Read)),
        (Method::Post, Some((scope, "append"))) => Some((scope, Ask::Append)),
        (Method::Post, Some((scope, "run"))) => Some((scope, Ask::Run)),
        (Method::Get, Some((scope, "log"))) => {
            let after = match query.strip_prefix("after=") {
                Some(after) => after.parse().ok()?,
                None if query.is_empty() => 0,
                None => return None,
            };
            Some((scope, Ask::Log { after }))
        }
        _ => None,
    }
}

async fn scoped(
    shared: &Arc<Shared>,
    request: &Request<'_>,
    method: Method,
    rest: &str,
    query: &str,
    out: &mut Out,
) -> u16 {
    let Some((scope, ask)) = asked(method, rest, query) else {
        return missing(out);
    };
    let limits = &shared.settings.limits;
    if !body::scope_valid(scope, limits) {
        return Refusal::Scope.answer(out);
    }
    if matches!(ask, Ask::Append | Ask::Run) {
        let parsed = match body::append(request.body, limits) {
            Ok(parsed) => parsed,
            Err(error) => return Refusal::Body(error).answer(out),
        };
        if matches!(ask, Ask::Append) && parsed.key == body::RUN_KEY {
            return Refusal::Reserved.answer(out);
        }
        if matches!(ask, Ask::Run) && !body::run_id_valid(parsed.key) {
            return Refusal::RunId.answer(out);
        }
    }
    let part = shared.log.partition(scope);
    let answer = match shared.owner(part) {
        Some(owner) => local(shared, &owner, request, scope, ask, out).await,
        None => Err(Refusal::NotOwner),
    };
    match answer {
        Ok(()) => 200,
        Err(Refusal::NotOwner | Refusal::Draining | Refusal::Lost) if !request.forwarded => {
            forward(shared, part, request, out).await
        }
        Err(refusal) => refusal.answer(out),
    }
}

async fn local(
    shared: &Shared,
    owner: &Owner,
    request: &Request<'_>,
    scope: &str,
    ask: Ask,
    out: &mut Out,
) -> Result<(), Refusal> {
    let written = |result: Result<(), Overflow>| result.map_err(|Overflow| Refusal::ResponseBytes);
    match ask {
        Ask::Read => {
            let fold = folded_view(owner, scope).await?;
            owner.fresh(shared.settings.lease_ms)?;
            written(fold.encode(out))
        }
        Ask::Run => run(shared, owner, request, scope, out).await,
        Ask::Log { after } => {
            let (reply, answer) = oneshot::channel();
            submit(
                owner,
                Work::Log {
                    scope: Arc::from(scope),
                    after,
                    reply,
                },
            )?;
            let rows = answer.await.map_err(|_| Refusal::Lost)??;
            owner.fresh(shared.settings.lease_ms)?;
            let limits = &shared.settings.limits;
            for (_, row) in &rows {
                body::append(row.as_bytes(), limits).map_err(Refusal::Body)?;
            }
            let next = (rows.len() == limits.log_page_rows)
                .then(|| rows.last().map_or(after, |(seq, _)| *seq));
            written(body::log(&rows, next, out))
        }
        Ask::Append => {
            let Ok(body) = std::str::from_utf8(request.body) else {
                return Err(Refusal::Body(BodyError::Utf8));
            };
            let seq = appended(owner, scope, body.to_owned()).await?;
            written((|| {
                out.text("{\"seq\":")?;
                out.number(seq)?;
                out.text("}")
            })())
        }
    }
}

async fn folded_view(owner: &Owner, scope: &str) -> Result<Arc<Fold>, Refusal> {
    if let Some(fold) = owner.view.read(|view| view.get(scope).cloned()) {
        return Ok(fold);
    }
    let (reply, answer) = oneshot::channel();
    submit(
        owner,
        Work::Read {
            scope: Arc::from(scope),
            reply,
        },
    )?;
    answer.await.map_err(|_| Refusal::Lost)?
}

async fn appended(owner: &Owner, scope: &str, body: String) -> Result<u64, Refusal> {
    let (reply, answer) = oneshot::channel();
    submit(
        owner,
        Work::Append {
            scope: Arc::from(scope),
            body,
            reply,
        },
    )?;
    answer.await.map_err(|_| Refusal::Lost)?
}

fn exit_digits(exit: i64) -> usize {
    exit.unsigned_abs()
        .checked_ilog10()
        .map_or(1, |digits| digits as usize + 1)
        + usize::from(exit < 0)
}

async fn run(
    shared: &Shared,
    owner: &Owner,
    request: &Request<'_>,
    scope: &str,
    out: &mut Out,
) -> Result<(), Refusal> {
    let limits = &shared.settings.limits;
    let parsed = body::append(request.body, limits).map_err(Refusal::Body)?;
    let id = parsed.key;
    let script = body::unescape(parsed.value).map_err(Refusal::Body)?;
    let written = |result: Result<(), Overflow>| result.map_err(|Overflow| Refusal::ResponseBytes);
    let fold = folded_view(owner, scope).await?;
    owner.fresh(shared.settings.lease_ms)?;
    if let Some(record) = fold
        .values
        .get(body::RUN_KEY)
        .and_then(|value| body::run_record(value))
        .filter(|record| record.id == id)
    {
        Counters::bump(&shared.counters.runs_replayed);
        return written(body::run_answer(&record, fold.run_seq, true, out));
    }
    let (mut claim, retired) = shared
        .hands
        .claim(scope, owner.epoch)
        .map_err(Refusal::Hand)?;
    if let Some(retired) = retired {
        Counters::bump(&shared.counters.hands_retired);
        let epoch = shared
            .owner(shared.log.partition(&retired.scope))
            .map(|owner| owner.epoch);
        shared.hands.retire(retired, epoch).await;
    }
    let reserve = id.len() + body::RUN_RECORD_SYNTAX_BYTES;
    let budget = limits
        .value_bytes_max
        .saturating_sub(reserve)
        .min(shared.hands.settings().output_bytes);
    if budget == 0 {
        return Err(Refusal::Body(BodyError::ValueBytes));
    }
    let ran = match hand_run(shared, scope, owner.epoch, &mut claim, &script, budget).await {
        Ok(ran) => ran,
        Err(Interrupted::Hand(HandError::Fenced)) => return Err(Refusal::Lost),
        Err(Interrupted::Hand(error)) => return Err(Refusal::Hand(error)),
        Err(Interrupted::Lapsed) => return Err(Refusal::Uncertain),
    };
    let mut value = String::with_capacity(id.len() + exit_digits(ran.exit) + ran.output.len() + 2);
    value.push_str(id);
    value.push(' ');
    value.push_str(&ran.exit.to_string());
    value.push(' ');
    value.push_str(&ran.output);
    assert!(
        value.len() <= limits.value_bytes_max,
        "a run record fits value_bytes_max"
    );
    let mut row = String::with_capacity(value.len() + body::RUN_KEY.len() + 16);
    row.push_str("{\"k\":\"");
    row.push_str(body::RUN_KEY);
    row.push_str("\",\"v\":\"");
    row.push_str(&value);
    row.push_str("\"}");
    let seq = appended(owner, scope, row)
        .await
        .map_err(|_| Refusal::Uncertain)?;
    drop(claim);
    let record = body::RunRecord {
        id,
        exit: ran.exit,
        output: &ran.output,
    };
    written(body::run_answer(&record, seq, false, out))
}

enum Interrupted {
    Hand(HandError),
    Lapsed,
}

struct Running<'a>(&'a AtomicUsize);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn lapsed(shared: &Shared, part: Partition, epoch: u64) {
    let lease = Duration::from_millis(shared.settings.lease_ms);
    loop {
        let mut seated = pin!(shared.seats.notified());
        seated.as_mut().enable();
        let Some(owner) = shared.owner(part).filter(|owner| owner.epoch == epoch) else {
            return;
        };
        let left = lease.saturating_sub(owner.renewed.read(Instant::elapsed));
        if left.is_zero() {
            return;
        }
        let _ = select(seated, pin!(sleep(left))).await;
    }
}

async fn hand_run(
    shared: &Shared,
    scope: &str,
    epoch: u64,
    claim: &mut Claim<'_>,
    script: &str,
    budget: usize,
) -> Result<Ran, Interrupted> {
    let part = shared.log.partition(scope);
    let runs = &shared.runs[part.0 as usize];
    runs.fetch_add(1, Ordering::AcqRel);
    let _running = Running(runs);
    let work = async {
        shared.hands.fence(scope, epoch).await?;
        Counters::bump(&shared.counters.runs);
        shared.hands.run(claim, script, budget).await
    };
    match select(pin!(work), pin!(lapsed(shared, part, epoch))).await {
        Either::Left((ran, _)) => ran
            .inspect_err(|_| Counters::bump(&shared.counters.hand_errors))
            .map_err(Interrupted::Hand),
        Either::Right(_) => {
            Counters::bump(&shared.counters.runs_cancelled);
            Err(Interrupted::Lapsed)
        }
    }
}

async fn reap(shared: Arc<Shared>) {
    let tick = Duration::from_millis((shared.hands.settings().idle_ms / 4).clamp(1_000, 60_000));
    loop {
        sleep(tick).await;
        let owned = |scope: &str| {
            shared
                .owner(shared.log.partition(scope))
                .map(|owner| owner.epoch)
        };
        for retired in shared.hands.expired(owned) {
            Counters::bump(&shared.counters.hands_retired);
            let epoch = owned(&retired.scope);
            shared.hands.retire(retired, epoch).await;
        }
        let swept = shared.hands.sweep(|scope| owned(scope).is_some()).await;
        shared
            .counters
            .hands_retired
            .fetch_add(swept, Ordering::Relaxed);
    }
}

fn submit(owner: &Owner, work: Work) -> Result<(), Refusal> {
    owner.work.try_send(work).map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => Refusal::Busy,
        mpsc::error::TrySendError::Closed(_) => Refusal::Lost,
    })
}

async fn holder(
    shared: &Shared,
    part: Partition,
    cached: bool,
) -> Result<Option<Arc<str>>, Refusal> {
    let slot = &shared.holders[part.0 as usize];
    if cached && let Some(holder) = slot.read(Clone::clone) {
        return Ok(Some(holder));
    }
    let row = shared.data.fence(part).await.map_err(|error| {
        shared.counters.store(&error);
        Refusal::Store
    })?;
    let holder: Option<Arc<str>> = row
        .holder()
        .filter(|holder| holder.as_str() != shared.me)
        .map(|holder| Arc::from(holder.as_str()));
    slot.set(holder.clone());
    Ok(holder)
}

async fn forward(
    shared: &Arc<Shared>,
    part: Partition,
    request: &Request<'_>,
    out: &mut Out,
) -> u16 {
    let mut last: Result<u16, Refusal> = Err(Refusal::Unowned);
    for cached in [true, false] {
        let holder = match holder(shared, part, cached).await {
            Ok(Some(holder)) => holder,
            Ok(None) => {
                wake(shared);
                last = Err(Refusal::Unowned);
                continue;
            }
            Err(refusal) => return refusal.answer(out),
        };
        Counters::bump(&shared.counters.forwarded);
        match send(shared, &holder, request, out).await {
            Ok(status) if status != 409 && status != 503 => return status,
            Ok(status) => last = Ok(status),
            Err(Refusal::Forward) if request.method == Method::Post => {
                wake(shared);
                return Refusal::Uncertain.answer(out);
            }
            Err(refusal) => {
                if matches!(refusal, Refusal::Forward) {
                    wake(shared);
                }
                last = Err(refusal);
            }
        }
        shared.holders[part.0 as usize].set(None);
    }
    match last {
        Ok(status) => status,
        Err(refusal) => refusal.answer(out),
    }
}

fn wake(shared: &Shared) {
    match shared.commands.try_send(Command::Wake) {
        Ok(()) | Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
        }
    }
}

fn peer(shared: &Shared, address: &Arc<str>) -> Option<Arc<Peer>> {
    if let Some(peer) = shared.peers.read(|peers| peers.get(address).cloned()) {
        return Some(peer);
    }
    let made = Arc::new(Peer {
        idle: Shelf::new(shared.settings.forward_idle),
    });
    shared.peers.update(|peers| {
        if let Some(peer) = peers.get(address) {
            return Some(Arc::clone(peer));
        }
        if peers.len() >= shared.settings.members_max {
            return None;
        }
        peers.insert(Arc::clone(address), Arc::clone(&made));
        Some(Arc::clone(&made))
    })
}

fn evict(shared: &Shared) -> bool {
    shared
        .peers
        .read(|peers| peers.values().any(|peer| peer.idle.take().is_some()))
}

async fn connect(shared: &Shared, address: &str) -> std::io::Result<Conn> {
    match Conn::connect(address, &shared.outbound).await {
        Err(error) if error.kind() == std::io::ErrorKind::OutOfMemory && evict(shared) => {
            Conn::connect(address, &shared.outbound).await
        }
        connected => connected,
    }
}

async fn send(
    shared: &Shared,
    address: &Arc<str>,
    request: &Request<'_>,
    out: &mut Out,
) -> Result<u16, Refusal> {
    let Some(peer) = peer(shared, address) else {
        Counters::bump(&shared.counters.peers_refused);
        return Err(Refusal::Busy);
    };
    let mut conn = match peer.take() {
        Some(conn) => conn,
        None => match connect(shared, address).await {
            Ok(conn) => conn,
            Err(error) if error.kind() == std::io::ErrorKind::OutOfMemory => {
                Counters::bump(&shared.counters.forwards_refused);
                return Err(Refusal::Busy);
            }
            Err(_) => {
                wake(shared);
                return Err(Refusal::Unreachable);
            }
        },
    };
    if conn.lend().is_err() {
        Counters::bump(&shared.counters.buffers_refused);
        peer.put(conn);
        return Err(Refusal::Busy);
    }
    let bound = match request.path.ends_with("/run") {
        true => Duration::from_millis(
            shared.settings.lease_ms
                + shared.hands.settings().run_ms
                + shared.hands.settings().start_ms()
                + CALL_SLACK_MS,
        ),
        false => Duration::from_millis(shared.settings.lease_ms),
    };
    let status = {
        let called = timeout(
            bound,
            conn.call(
                request.method,
                request.path,
                true,
                request.authorization,
                request.body,
            ),
        )
        .await;
        let response = match called {
            Ok(Ok(response)) => response,
            Ok(Err(_)) | Err(_) => return Err(Refusal::Forward),
        };
        out.clear();
        if response.body.len() > out.capacity() || out.push(response.body).is_err() {
            return Err(Refusal::ResponseBytes);
        }
        response.status
    };
    peer.put(conn);
    Ok(status)
}

const PRESENCE: &str =
    "SELECT set_config('application_name', 'nanocloud ' || md5($1::text), false)";
const HEARTBEAT: &str = "INSERT INTO nanocloud_member (node, seen_ms, presence) VALUES ($1::text, CAST(extract(epoch FROM clock_timestamp()) * 1000 AS BIGINT), current_setting('application_name') || '@' || CAST(pg_postmaster_start_time() AS TEXT)) ON CONFLICT (node) DO UPDATE SET seen_ms = EXCLUDED.seen_ms, presence = EXCLUDED.presence RETURNING CAST(xmax = 0 AS TEXT)";
const REAP: &str = "WITH gone AS (DELETE FROM nanocloud_member m WHERE m.node <> $1::text AND m.presence LIKE '%@' || CAST(pg_postmaster_start_time() AS TEXT) AND EXISTS (SELECT 1 FROM pg_stat_activity s WHERE s.pid = pg_backend_pid() AND s.application_name = current_setting('application_name')) AND NOT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datname = current_database() AND a.application_name || '@' || CAST(pg_postmaster_start_time() AS TEXT) = m.presence) RETURNING m.node), expired AS (UPDATE nanocode_log_fence f SET expires_ms = 0 FROM gone WHERE f.holder = gone.node RETURNING f.part) SELECT node FROM gone";
const EXPIRE: &str = "UPDATE nanocode_log_fence SET expires_ms = 0 WHERE holder = $1::text RETURNING CAST(part AS TEXT)";
const MEMBERS: &str = "SELECT node, CAST(seen_ms AS TEXT), CAST(CAST(extract(epoch FROM clock_timestamp()) * 1000 AS BIGINT) AS TEXT) FROM nanocloud_member";
const LEAVE: &str = "DELETE FROM nanocloud_member WHERE node = $1::text";
pub const HAND_FENCE_CREATE: &str = "CREATE TABLE IF NOT EXISTS nanocloud_hand_fence (workspace TEXT PRIMARY KEY, epoch BIGINT NOT NULL)";
pub const HAND_FENCE: &str = "WITH f AS (INSERT INTO nanocloud_hand_fence (workspace, epoch) VALUES ($1::text, CAST($2::text AS BIGINT)) ON CONFLICT (workspace) DO UPDATE SET epoch = EXCLUDED.epoch WHERE nanocloud_hand_fence.epoch <= EXCLUDED.epoch RETURNING CAST(epoch AS TEXT)) SELECT CAST(COALESCE((SELECT epoch FROM f), 'stale partition epoch') AS BIGINT)";
pub const HAND_FENCE_STALE: &str = "stale partition epoch";

fn start(shared: &Arc<Shared>, part: Partition, epoch: u64, since: Instant) -> Owner {
    let (work, inbox) = mpsc::channel(shared.settings.queue);
    let view: View = Arc::default();
    let owning = Owning {
        shared: Arc::clone(shared),
        part,
        epoch,
        view: Arc::clone(&view),
        folds: BTreeMap::new(),
        order: VecDeque::new(),
        bytes: 0,
    };
    spawn(owning.run(inbox));
    Owner {
        epoch,
        work,
        view,
        renewed: Arc::new(Atom::new(since)),
    }
}

struct Owning {
    shared: Arc<Shared>,
    part: Partition,
    epoch: u64,
    view: View,
    folds: BTreeMap<Arc<str>, Arc<Fold>>,
    order: VecDeque<Arc<str>>,
    bytes: usize,
}

fn resident(scope: &str, fold: &Fold) -> usize {
    size_of::<(Arc<str>, Arc<Fold>)>()
        + size_of::<Fold>()
        + scope.len()
        + fold
            .values
            .iter()
            .map(|(key, value)| size_of::<(Box<str>, Box<str>)>() + key.len() + value.len())
            .sum::<usize>()
}

impl Drop for Owning {
    fn drop(&mut self) {
        self.shared
            .resident
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

enum Next {
    Serve,
    Lost,
    Drained(Vec<oneshot::Sender<()>>),
}

type Appending = (Arc<str>, String, oneshot::Sender<Result<u64, Refusal>>);
type Acked = (Arc<str>, u64, oneshot::Sender<Result<u64, Refusal>>);
type Logging = (
    Arc<str>,
    u64,
    oneshot::Sender<Result<Vec<(u64, String)>, Refusal>>,
);

fn refuse(work: Work, refusal: &Refusal) {
    match work {
        Work::Append { reply, .. } => drop(reply.send(Err(refusal.clone()))),
        Work::Read { reply, .. } => drop(reply.send(Err(refusal.clone()))),
        Work::Log { reply, .. } => drop(reply.send(Err(refusal.clone()))),
        Work::Drain { reply } => drop(reply.send(())),
    }
}

impl Owning {
    async fn run(mut self, inbox: mpsc::Receiver<Work>) {
        let mut inbox = inbox;
        let mut works = Vec::with_capacity(self.shared.settings.batch);
        loop {
            if inbox
                .recv_many(&mut works, self.shared.settings.batch)
                .await
                == 0
            {
                return;
            }
            assert!(
                works.len() <= self.shared.settings.batch,
                "a step takes at most batch works"
            );
            let (refusal, drained) = match self.step(&mut works).await {
                Next::Serve => continue,
                Next::Lost => (Refusal::Lost, Vec::new()),
                Next::Drained(drained) => (Refusal::Draining, drained),
            };
            inbox.close();
            while let Ok(work) = inbox.try_recv() {
                refuse(work, &refusal);
            }
            for reply in drained {
                reply.send(()).ok();
            }
            return;
        }
    }

    async fn step(&mut self, works: &mut Vec<Work>) -> Next {
        let (mut appends, mut reads, mut logs, mut drains) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for work in works.drain(..) {
            match work {
                Work::Append { scope, body, reply } => appends.push((scope, body, reply)),
                Work::Read { scope, reply } => reads.push((scope, reply)),
                Work::Log {
                    scope,
                    after,
                    reply,
                } => logs.push((scope, after, reply)),
                Work::Drain { reply } => drains.push(reply),
            }
        }
        let wanted: BTreeSet<Arc<str>> = appends
            .iter()
            .map(|(scope, ..)| scope)
            .chain(reads.iter().map(|(scope, _)| scope))
            .filter(|scope| !self.folds.contains_key(*scope))
            .cloned()
            .collect();
        let failed = self.load(wanted).await;
        for (scope, reply) in reads {
            let answer = match failed.get(&scope) {
                Some(refusal) => Err(refusal.clone()),
                None => Ok(Arc::clone(&self.folds[&scope])),
            };
            drop(reply.send(answer));
        }
        if !appends.is_empty() && self.commit(appends, &failed).await {
            for (_, _, reply) in logs {
                drop(reply.send(Err(Refusal::Lost)));
            }
            return Next::Lost;
        }
        self.scan(logs).await;
        self.evict();
        if drains.is_empty() {
            Next::Serve
        } else {
            Next::Drained(drains)
        }
    }

    async fn load(&mut self, wanted: BTreeSet<Arc<str>>) -> BTreeMap<Arc<str>, Refusal> {
        let store = &self.shared.data;
        let limits = self.shared.settings.limits;
        let loaded = join_all(wanted.iter().map(|scope| store.load(self.part, scope))).await;
        let mut failed = BTreeMap::new();
        let mut published = Vec::with_capacity(wanted.len());
        for (scope, rows) in wanted.into_iter().zip(loaded) {
            let folded = rows
                .map_err(|error| {
                    self.shared.counters.store(&error);
                    Refusal::Store
                })
                .and_then(|rows| {
                    let mut fold = Fold::default();
                    for (seq, body) in &rows {
                        fold.apply(*seq, body, &limits).map_err(folded)?;
                    }
                    Ok(fold)
                });
            match folded {
                Ok(fold) => {
                    self.hold(resident(&scope, &fold));
                    self.folds.insert(Arc::clone(&scope), Arc::new(fold));
                    self.order.push_back(Arc::clone(&scope));
                    published.push(scope);
                }
                Err(refusal) => {
                    failed.insert(scope, refusal);
                }
            }
        }
        self.publish(&published);
        failed
    }

    fn hold(&mut self, bytes: usize) {
        self.bytes += bytes;
        self.shared.resident.fetch_add(bytes, Ordering::Relaxed);
    }

    fn release(&mut self, bytes: usize) {
        assert!(
            bytes <= self.bytes,
            "an owner releases only fold bytes it holds"
        );
        self.bytes -= bytes;
        self.shared.resident.fetch_sub(bytes, Ordering::Relaxed);
    }

    fn evict(&mut self) {
        let mut evicted = Vec::new();
        while self.shared.resident.load(Ordering::Relaxed) > self.shared.settings.folds_bytes {
            let Some(scope) = self.order.pop_front() else {
                break;
            };
            let Some(fold) = self.folds.remove(&scope) else {
                panic!("every scope in the load order is resident");
            };
            self.release(resident(&scope, &fold));
            Counters::bump(&self.shared.counters.evictions);
            evicted.push(scope);
        }
        self.publish(&evicted);
        assert_eq!(
            self.order.len(),
            self.folds.len(),
            "the load order holds each resident fold once"
        );
    }

    fn forget(&mut self, scope: &Arc<str>) {
        if let Some(fold) = self.folds.remove(scope) {
            self.release(resident(scope, &fold));
            self.order.retain(|kept| kept != scope);
        }
    }

    fn publish(&self, scopes: &[Arc<str>]) {
        if scopes.is_empty() {
            return;
        }
        let folds = &self.folds;
        self.view.update(|view| {
            for scope in scopes {
                match folds.get(scope) {
                    Some(fold) => view.insert(Arc::clone(scope), Arc::clone(fold)),
                    None => view.remove(scope),
                };
            }
        });
    }

    fn admit(
        &self,
        scope: &Arc<str>,
        body: &str,
        pending: &mut BTreeMap<Arc<str>, (u64, BTreeSet<Box<str>>)>,
    ) -> Result<u64, Refusal> {
        let limits = &self.shared.settings.limits;
        let Some(fold) = self.folds.get(scope) else {
            panic!("an append's scope is loaded before its commit");
        };
        let parsed = body::append(body.as_bytes(), limits).map_err(Refusal::Body)?;
        let (rows, keys) = pending.entry(Arc::clone(scope)).or_default();
        let seq = fold.head + *rows + 1;
        if seq > limits.scope_rows_max {
            return Err(Refusal::ScopeFull);
        }
        let known = fold.values.contains_key(parsed.key) || keys.contains(parsed.key);
        if !known && fold.values.len() + keys.len() >= limits.scope_keys_max {
            return Err(Refusal::ScopeKeysFull);
        }
        if !known {
            keys.insert(parsed.key.into());
        }
        *rows += 1;
        Ok(seq)
    }

    async fn commit(
        &mut self,
        appends: Vec<Appending>,
        failed: &BTreeMap<Arc<str>, Refusal>,
    ) -> bool {
        let mut grouped: BTreeMap<Arc<str>, Vec<(u64, String)>> = BTreeMap::new();
        let mut pending = BTreeMap::new();
        let mut replies = Vec::with_capacity(appends.len());
        for (scope, body, reply) in appends {
            if let Some(refusal) = failed.get(&scope) {
                drop(reply.send(Err(refusal.clone())));
                continue;
            }
            match self.admit(&scope, &body, &mut pending) {
                Ok(seq) => {
                    grouped
                        .entry(Arc::clone(&scope))
                        .or_default()
                        .push((seq, body));
                    replies.push((scope, seq, reply));
                }
                Err(refusal) => drop(reply.send(Err(refusal))),
            }
        }
        if grouped.is_empty() {
            return false;
        }
        let batch: Vec<Append> = grouped
            .into_iter()
            .map(|(scope, rows)| Append { scope, rows })
            .collect();
        let answer = self
            .shared
            .data
            .commit(self.part, Some(self.epoch), &batch)
            .await;
        match answer {
            Ok(verdicts) => {
                self.landed(&batch, &verdicts, replies);
                false
            }
            Err(StoreError::Fenced) => {
                for (_, _, reply) in replies {
                    drop(reply.send(Err(Refusal::Lost)));
                }
                self.lost();
                true
            }
            Err(error) => {
                self.shared.counters.store(&error);
                Counters::bump(&self.shared.counters.uncertain);
                let scopes: Vec<Arc<str>> = batch
                    .iter()
                    .map(|append| Arc::clone(&append.scope))
                    .collect();
                for scope in &scopes {
                    self.forget(scope);
                }
                self.publish(&scopes);
                for (_, _, reply) in replies {
                    drop(reply.send(Err(Refusal::Uncertain)));
                }
                false
            }
        }
    }

    fn landed(&mut self, batch: &[Append], verdicts: &[Verdict], replies: Vec<Acked>) {
        assert_eq!(batch.len(), verdicts.len(), "one verdict per append");
        let limits = self.shared.settings.limits;
        let mut conflicted = BTreeSet::new();
        let mut rows = 0;
        for (append, verdict) in batch.iter().zip(verdicts) {
            match verdict {
                Verdict::Committed => {
                    let Some(fold) = self.folds.get_mut(&append.scope) else {
                        panic!("a committed scope stays loaded");
                    };
                    let fold = Arc::make_mut(fold);
                    let before = resident(&append.scope, fold);
                    for (seq, body) in &append.rows {
                        if let Err(error) = fold.apply(*seq, body, &limits) {
                            panic!("an admitted append folds: {error:?}");
                        }
                    }
                    assert!(
                        fold.head <= limits.scope_rows_max,
                        "an admitted scope stays within scope_rows_max"
                    );
                    let after = resident(&append.scope, fold);
                    self.release(before);
                    self.hold(after);
                    rows += append.rows.len() as u64;
                }
                Verdict::Conflict => {
                    self.forget(&append.scope);
                    conflicted.insert(Arc::clone(&append.scope));
                }
            }
        }
        Counters::bump(&self.shared.counters.commits);
        self.shared.counters.rows.fetch_add(rows, Ordering::Relaxed);
        let scopes: Vec<Arc<str>> = batch
            .iter()
            .map(|append| Arc::clone(&append.scope))
            .collect();
        self.publish(&scopes);
        for (scope, seq, reply) in replies {
            let answer = if conflicted.contains(&scope) {
                Err(Refusal::Conflict)
            } else {
                Ok(seq)
            };
            drop(reply.send(answer));
        }
    }

    async fn scan(&self, logs: Vec<Logging>) {
        let store = &self.shared.data;
        let page = self.shared.settings.limits.log_page_rows as u64;
        let scanned = join_all(logs.iter().map(|(scope, after, _)| {
            let from = after.saturating_add(1);
            store.scan(self.part, scope, from, from.saturating_add(page))
        }))
        .await;
        for ((_, _, reply), rows) in logs.into_iter().zip(scanned) {
            drop(reply.send(rows.map_err(|error| {
                self.shared.counters.store(&error);
                Refusal::Store
            })));
        }
    }

    fn lost(&self) {
        Counters::bump(&self.shared.counters.lost);
        self.shared.log.forget(self.part);
        let slot = &self.shared.owners[self.part.0 as usize];
        let epoch = self.epoch;
        slot.update(|owner| {
            if owner.as_ref().is_some_and(|owner| owner.epoch == epoch) {
                *owner = None;
            }
        });
        self.shared.seats.notify_waiters();
        wake(&self.shared);
    }
}

async fn keep(shared: Arc<Shared>, commands: mpsc::Receiver<Command>) {
    let mut commands = commands;
    let tick = Duration::from_millis(shared.settings.tick_ms);
    loop {
        let mut drains = Vec::new();
        match timeout(tick, commands.recv()).await {
            Ok(None) => return,
            Ok(Some(Command::Drain { reply })) => drains.push(reply),
            Ok(Some(Command::Wake)) | Err(_) => {}
        }
        while let Ok(command) = commands.try_recv() {
            if let Command::Drain { reply } = command {
                drains.push(reply);
            }
        }
        if !drains.is_empty() {
            let drained = drain(&shared).await;
            for reply in drains {
                drop(reply.send(drained.clone()));
            }
        }
        if shared.draining.load(Ordering::Relaxed) {
            continue;
        }
        if let Err(error) = balance(&shared).await {
            shared.counters.store(&error);
        }
    }
}

fn number(cells: &[Option<String>], index: usize) -> Result<u64, StoreError> {
    cells
        .get(index)
        .and_then(Option::as_deref)
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| StoreError::Backend(format!("membership row lacks number {index}")))
}

struct Beat {
    now: u64,
    members: Vec<Member<String>>,
    gone: Vec<String>,
    rejoined: bool,
}

async fn heartbeat(shared: &Shared) -> Result<Beat, StoreError> {
    let statements = [
        SqlStatement {
            sql: PRESENCE,
            params: vec![&*shared.me],
        },
        SqlStatement {
            sql: HEARTBEAT,
            params: vec![&*shared.me],
        },
        SqlStatement {
            sql: REAP,
            params: vec![&*shared.me],
        },
        SqlStatement {
            sql: MEMBERS,
            params: Vec::new(),
        },
    ];
    let answer = shared
        .sql
        .transaction("nanocloud_heartbeat", &statements)
        .await?;
    let rejoined = answer
        .get(1)
        .and_then(|rows| rows.first())
        .and_then(|cells| cells.first())
        .and_then(Option::as_deref)
        == Some("true");
    let gone = answer
        .get(2)
        .map(|rows| {
            rows.iter()
                .filter_map(|cells| cells.first().cloned().flatten())
                .collect()
        })
        .unwrap_or_default();
    let rows = answer.get(3).cloned().unwrap_or_default();
    if rows.len() > shared.settings.members_max {
        return Err(StoreError::Backend(format!(
            "{} members over members_max {}",
            rows.len(),
            shared.settings.members_max
        )));
    }
    let mut now = None;
    let mut members = Vec::with_capacity(rows.len());
    for cells in &rows {
        let node = cells
            .first()
            .and_then(Option::as_deref)
            .ok_or_else(|| StoreError::Backend("membership row lacks a node".to_owned()))?;
        members.push(Member {
            node: node.to_owned(),
            seen_at: number(cells, 1)?,
        });
        now = Some(number(cells, 2)?);
    }
    let now =
        now.ok_or_else(|| StoreError::Backend("membership lacks this node's own row".to_owned()))?;
    Ok(Beat {
        now,
        members,
        gone,
        rejoined,
    })
}

async fn expire(shared: &Shared, gone: &[String]) {
    if gone.is_empty() || shared.expiring.is_empty() {
        return;
    }
    let statements: Vec<SqlStatement<'_>> = gone
        .iter()
        .map(|node| SqlStatement {
            sql: EXPIRE,
            params: vec![node.as_str()],
        })
        .collect();
    let expired = join_all(
        shared
            .expiring
            .iter()
            .map(|sql| sql.transaction("nanocloud_expire", &statements)),
    )
    .await;
    for answer in expired {
        if let Err(error) = answer {
            shared.counters.store(&error);
        }
    }
}

async fn balance(shared: &Arc<Shared>) -> Result<(), StoreError> {
    let Beat {
        now,
        members,
        gone,
        rejoined,
    } = heartbeat(shared).await?;
    expire(shared, &gone).await;
    shared.beat.set(Some(Instant::now()));
    if rejoined {
        for (part, _) in shared.holding() {
            Counters::bump(&shared.counters.lost);
            shared.log.forget(Partition(part));
            shared.unseat(Partition(part));
        }
    }
    for (part, epoch) in shared.holding() {
        if shared.log.held(Partition(part)) != Some(epoch) {
            Counters::bump(&shared.counters.lost);
            shared.unseat(Partition(part));
        }
    }
    let stray: Vec<Partition> = (0..shared.settings.parts.get())
        .map(Partition)
        .filter(|part| shared.owner(*part).is_none() && shared.log.held(*part).is_some())
        .collect();
    join_all(stray.iter().map(|part| release(shared, *part))).await;
    let live = live(&members, now, shared.settings.member_ms);
    shared.peers.update(|peers| {
        peers.retain(|address, _| live.iter().any(|node| node.as_str() == &**address))
    });
    let held: BTreeMap<Partition, u64> = shared
        .holding()
        .into_iter()
        .map(|(part, epoch)| (Partition(part), epoch))
        .collect();
    let planned = plan(
        &shared.me,
        shared.settings.parts,
        &live,
        &held,
        &BTreeMap::new(),
        now,
        shared.settings.grace_ms,
    );
    let (moving, kept): (Vec<Partition>, Vec<Partition>) = planned
        .release
        .iter()
        .map(|token| token.partition)
        .partition(|part| !shared.busy(*part));
    shared
        .counters
        .releases_held
        .fetch_add(kept.len() as u64, Ordering::Relaxed);
    shared.leaving.set(kept.iter().map(|part| part.0).collect());
    join_all(moving.iter().map(|part| release(shared, *part))).await;
    join_all(planned.claim.iter().map(|part| claim(shared, *part, now))).await;
    Ok(())
}

async fn claim(shared: &Arc<Shared>, part: Partition, now: u64) {
    let row: Row<String> = match shared.log.store().fence(part).await {
        Ok(row) => row,
        Err(error) => return shared.counters.store(&error),
    };
    if !row.claimable(&shared.me, now, shared.settings.grace_ms) {
        return;
    }
    let since = Instant::now();
    match Leases::claim(&shared.leases, part).await {
        Ok(epoch) => {
            Counters::bump(&shared.counters.claims);
            let owner = start(shared, part, epoch, since);
            let previous =
                shared.owners[part.0 as usize].update(|slot| slot.replace(owner.clone()));
            shared.seats.notify_waiters();
            assert!(
                previous.is_none_or(|previous| previous.epoch < epoch),
                "a claim's epoch passes the one it replaces"
            );
            shared.holders[part.0 as usize].set(None);
        }
        Err(StoreError::Fenced) => {}
        Err(error) => shared.counters.store(&error),
    }
}

async fn renew(shared: Arc<Shared>) {
    let every = Duration::from_millis(shared.settings.renew_ms);
    let bound = Duration::from_millis(shared.settings.renew_deadline_ms);
    let pause = Duration::from_millis(shared.settings.tick_ms).min(bound);
    loop {
        let round = Instant::now();
        loop {
            let sent = Instant::now();
            let asked: Vec<(Partition, u64)> = (0..shared.settings.parts.get())
                .map(Partition)
                .filter_map(|part| shared.log.held(part).map(|epoch| (part, epoch)))
                .collect();
            match timeout(bound, Leases::renew(&shared.leases)).await {
                Ok(Ok(lost)) => {
                    for part in &lost {
                        Counters::bump(&shared.counters.renew_failures);
                        shared.unseat(*part);
                    }
                    for (part, epoch) in asked {
                        if !lost.contains(&part)
                            && let Some(owner) = shared.owner(part)
                            && owner.epoch == epoch
                        {
                            owner.renewed.set(sent);
                        }
                    }
                    break;
                }
                Ok(Err(error)) => {
                    shared.counters.store(&error);
                    Counters::bump(&shared.counters.renew_retries);
                    sleep(pause).await;
                }
                Err(_) => Counters::bump(&shared.counters.renew_retries),
            }
            if round.elapsed() >= every {
                break;
            }
        }
        sleep(every.saturating_sub(round.elapsed())).await;
    }
}

async fn release(shared: &Shared, part: Partition) {
    let owner = shared.unseat(part);
    shared.holders[part.0 as usize].set(None);
    let bound = Duration::from_millis(shared.settings.lease_ms);
    if let Some(owner) = owner {
        let (reply, done) = oneshot::channel();
        let drained = timeout(bound, async {
            if owner.work.send(Work::Drain { reply }).await.is_ok() {
                drop(done.await);
            }
        })
        .await;
        if drained.is_err() {
            return Counters::bump(&shared.counters.store_errors);
        }
    }
    match Leases::release(&shared.leases, part).await {
        Ok(()) => Counters::bump(&shared.counters.releases),
        Err(error) => shared.counters.store(&error),
    }
}

async fn drain(shared: &Arc<Shared>) -> Drained {
    let started = Instant::now();
    shared.draining.store(true, Ordering::Relaxed);
    let left = shared
        .sql
        .transaction(
            "nanocloud_leave",
            &[SqlStatement {
                sql: LEAVE,
                params: vec![&*shared.me],
            }],
        )
        .await;
    if let Err(error) = &left {
        shared.counters.store(error);
    }
    let parts: Vec<u32> = shared.holding().into_iter().map(|(part, _)| part).collect();
    join_all(parts.iter().map(|part| release(shared, Partition(*part)))).await;
    Drained {
        released: parts,
        left: left.is_ok(),
        ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    }
}

async fn terminate(shared: Arc<Shared>) {
    use nanocode_executor::signal::unix::{SignalKind, signal};
    let Ok(mut term) = signal(SignalKind::terminate()) else {
        return eprintln!("nanocloud: no SIGTERM handler");
    };
    if term.recv().await.is_none() {
        return;
    }
    eprintln!("nanocloud: SIGTERM, draining");
    let (reply, answer) = oneshot::channel();
    if shared.commands.send(Command::Drain { reply }).await.is_ok()
        && let Ok(drained) = answer.await
    {
        eprintln!(
            "nanocloud: drained {} partitions in {} ms, left={}",
            drained.released.len(),
            drained.ms,
            drained.left
        );
    }
    sleep(Duration::from_millis(shared.settings.linger_ms)).await;
    std::process::exit(0);
}

async fn reconcile(shared: Arc<Shared>, platform: Arc<dyn sessions::Platform>) {
    let host: Arc<dyn sessions::Host> = Arc::clone(&shared) as Arc<dyn sessions::Host>;
    let mut drivers = sessions::Drivers::default();
    loop {
        sessions::wait(platform.tick_ms()).await;
        let holding: Vec<(u32, u64)> = if shared.draining.load(Ordering::Relaxed) {
            Vec::new()
        } else {
            shared
                .holding()
                .into_iter()
                .filter(|(part, _)| {
                    shared
                        .owner(Partition(*part))
                        .is_some_and(|owner| owner.fresh(shared.settings.lease_ms).is_ok())
                })
                .collect()
        };
        let leaving = shared.leaving.read(Clone::clone);
        let ticked = drivers
            .tick(&platform, &host, &shared.me, &holding, &leaving)
            .await;
        shared.turning.set(drivers.parts());
        if let Err(error) = ticked {
            eprintln!("nanocloud: sessions reconcile: {error}");
        }
        if let Err(error) = platform.automate(&holding).await {
            eprintln!("nanocloud: automations: {error}");
        }
    }
}

impl sessions::Host for Shared {
    fn partition(&self, scope: &str) -> u32 {
        self.log.partition(scope).0 % self.log.store().span(0).end
    }

    fn leased(&self, part: u32) -> Option<u64> {
        self.owner(Partition(part))
            .filter(|owner| owner.fresh(self.settings.lease_ms).is_ok())
            .map(|owner| owner.epoch)
    }

    fn scope_valid(&self, scope: &str) -> bool {
        body::scope_valid(scope, &self.settings.limits)
    }

    fn holder(&self, part: u32) -> sessions::Boxed<'_, Option<String>> {
        Box::pin(async move {
            holder(self, Partition(part), true)
                .await
                .ok()
                .flatten()
                .map(|holder| holder.to_string())
        })
    }

    fn run<'a>(
        &'a self,
        scope: &'a str,
        lease: u64,
        script: &'a str,
        budget: usize,
    ) -> sessions::Boxed<'a, Result<(i64, String), sessions::RunError>> {
        Box::pin(async move {
            let part = self.log.partition(scope);
            if self.leased(part.0) != Some(lease) {
                return Err(sessions::RunError::NotRun(format!(
                    "partition {} lease {lease} is no longer held here",
                    part.0
                )));
            }
            let settings = self.hands.settings();
            if script.len() > settings.script_bytes {
                return Err(sessions::RunError::NotRun(format!(
                    "script has {} bytes, over the {} byte limit",
                    script.len(),
                    settings.script_bytes
                )));
            }
            let budget = budget.min(settings.output_bytes);
            let (mut claim, retired) = self.hands.claim(scope, lease).map_err(|error| {
                sessions::RunError::NotRun(format!("sandbox: {}", error.kind()))
            })?;
            if let Some(retired) = retired {
                Counters::bump(&self.counters.hands_retired);
                let epoch = self
                    .owner(self.log.partition(&retired.scope))
                    .map(|owner| owner.epoch);
                self.hands.retire(retired, epoch).await;
            }
            let ran = match hand_run(self, scope, lease, &mut claim, script, budget).await {
                Ok(ran) => ran,
                Err(Interrupted::Hand(HandError::Fenced)) => {
                    return Err(sessions::RunError::NotRun(format!(
                        "sandbox: {}",
                        HandError::Fenced.kind()
                    )));
                }
                Err(Interrupted::Hand(error)) => {
                    return Err(sessions::RunError::Unknown(format!(
                        "sandbox: {}",
                        error.kind()
                    )));
                }
                Err(Interrupted::Lapsed) => {
                    return Err(sessions::RunError::Unknown(format!(
                        "partition {} lease {lease} lapsed during the run, which was cancelled",
                        part.0
                    )));
                }
            };
            drop(claim);
            let output = body::unescape(&ran.output).map_err(|_| {
                sessions::RunError::Unknown("sandbox output is not escaped text".to_owned())
            })?;
            Ok((ran.exit, output))
        })
    }
}
