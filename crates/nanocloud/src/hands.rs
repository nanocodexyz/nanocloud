use std::{
    cell::RefCell,
    collections::BTreeMap,
    ffi::c_int,
    io,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use nanocode_bytes::Bytes;
use nanocode_digest::Sha256;
use nanocode_durability_core::{
    Migrated, Settle, Sql, SqlAccess, SqlDialect, SqlQuery, SqlRow, SqlSink, SqlStatement,
    StoreError, StoreFuture,
};
use nanocode_executor::{sleep, spawn, timeout};
use nanocode_kube::{
    Client, Error as KubeError, Event, HttpTransport, Resource, object_name,
    object_resource_version,
};
use nanocode_shell::{
    Commands, DEFAULT_DEPTH, ENGINE_STACK, FileDownload, FileSystem, FileUpload, HostInfo,
    Identity, Kind, Links, Machine, NoCommands, Remove, Reply, SHA256_BYTES, Stat, WholeFile,
    Write, Wrote,
};
use nanocode_sync::{
    Atom, Inbox, Map, Slot,
    future::{AbortHandle, abortable},
    oneshot,
};
use nanocode_workspace::{Config, Ended, Platform, Workspace};
use nanocode_workspace_fs::{Caps, SqlStore, Store, WorkspaceFs};
use serde_json::{Value, json};

use crate::{
    body,
    http::{Conn, HEAD_BYTES_MAX, Method, Pool, RESPONSE_HEAD_BYTES_MAX},
    replica::{HAND_FENCE, HAND_FENCE_STALE},
};

pub const WORK: &str = "/work";
const TMP: &str = "/tmp";
pub const HAND_PORT_DEFAULT: u16 = 8090;
pub const EXIT_TIMEOUT: i64 = 124;
const EXIT_REFUSED: i64 = 125;
const EXIT_UNANSWERED: i64 = 126;
const EXIT_CANCELLED: i64 = 130;
const FIELD_MANAGER: &str = "nanocloud";
const SCOPE_ANNOTATION: &str = "nanocloud.tempo.xyz/scope";
const HAND_LABEL: &str = "nanocloud.tempo.xyz/hand";
pub const CALL_SLACK_MS: u64 = 5_000;
const PROBE_RETRY_MS: u64 = 10;
const DIRECTORY: u32 = 0o755;
const SLICE: u32 = 4_096;
const USER: &str = "nanocloud";
const PATH: &str = "/usr/local/bin:/usr/bin:/bin";
const WORKER_THREAD: &str = "workspace";
const CONTROL: &[u8] = b"/.nanocloud-control";
const NICE_FAILED: c_int = -1;
pub const NICE_MAX: i32 = 19;
const HAND_NAME_PREFIX: &str = "nch-";
const HAND_NAME_HASH_BYTES: usize = 16;
const WORKSPACE_COMMIT: &str = "workspace_commit";
const STATUS_FENCED: u16 = 409;
const KUBE_LIMITS: nanocode_kube::Limits = nanocode_kube::Limits {
    response_bytes_max: 4 << 20,
    line_bytes_max: 1 << 20,
    events_buffered_max: 64,
};
const STATEFUL_SET: Resource = Resource {
    group: "apps",
    version: "v1",
    kind: "StatefulSet",
    plural: "statefulsets",
    namespaced: true,
};
const POD: Resource = Resource {
    group: "",
    version: "v1",
    kind: "Pod",
    plural: "pods",
    namespaced: true,
};

#[derive(Clone, Debug)]
pub struct Kata {
    pub namespace: String,
    pub runtime_class: String,
    pub image: String,
    pub port: u16,
    pub cpu: String,
    pub memory: String,
    pub storage: String,
    pub storage_class: Option<String>,
    pub privileged: bool,
    pub start_ms: u64,
}

#[derive(Clone, Debug)]
pub struct Sandboxless {
    pub running: usize,
    pub nice: i32,
    pub caps: Caps,
    pub limits: nanocode_shell::Limits,
}

#[derive(Clone, Debug)]
pub enum Mode {
    Sandboxless(Sandboxless),
    Kata(Kata),
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub mode: Mode,
    pub hands_max: usize,
    pub run_ms: u64,
    pub idle_ms: u64,
    pub script_bytes: usize,
    pub output_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandError {
    Busy,
    Store,
    Kube,
    Start,
    Call,
    Collision,
    Fenced,
}

impl Settings {
    pub const fn start_ms(&self) -> u64 {
        match &self.mode {
            Mode::Sandboxless(_) => 0,
            Mode::Kata(kata) => kata.start_ms,
        }
    }
}

impl HandError {
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Busy => "hand_busy",
            Self::Store => "hand_store",
            Self::Kube => "hand_kube",
            Self::Start => "hand_start",
            Self::Call => "hand_call",
            Self::Collision => "hand_collision",
            Self::Fenced => "hand_fenced",
        }
    }
}

#[derive(Clone)]
enum Opened {
    Files(usize),
    Pod(Arc<str>),
}

#[derive(Clone)]
struct Open {
    epoch: u64,
    used: Instant,
    busy: bool,
    opened: Option<Opened>,
}

enum Backend {
    Sandboxless(Box<[Runner]>, Arc<dyn Sql>),
    Kata(Box<Pods>),
}

struct Select {
    scope: Arc<str>,
    fresh: bool,
    epoch: u64,
}

type Selected = Arc<Atom<Option<(Arc<str>, u64)>>>;

struct Fenced {
    sql: Arc<dyn Sql>,
    selected: Selected,
}

struct Cancel(Option<AbortHandle>);

impl Drop for Cancel {
    fn drop(&mut self) {
        if let Some(abort) = self.0.take() {
            abort.abort();
        }
    }
}

struct Runner {
    workspace: Workspace,
    select: Arc<Slot<Select>>,
    evicts: Arc<Inbox<Arc<str>>>,
    busy: Arc<AtomicBool>,
}

struct Router {
    store: Arc<dyn Store>,
    caps: Caps,
    selected: Selected,
    select: Arc<Slot<Select>>,
    evicts: Arc<Inbox<Arc<str>>>,
    current: RefCell<Option<WorkspaceFs>>,
    cached: RefCell<BTreeMap<Arc<str>, WorkspaceFs>>,
}

struct Files(Rc<Router>);

struct Pods {
    client: Client<HttpTransport>,
    kata: Kata,
    pool: Arc<Pool>,
}

pub struct Hands {
    settings: Settings,
    backend: Backend,
    open: Atom<Map<Arc<str>, Open>>,
}

struct Running(Arc<AtomicBool>);

impl Running {
    fn admit(busy: &Arc<AtomicBool>) -> Option<Self> {
        busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        Some(Self(Arc::clone(busy)))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let before = self.0.swap(false, Ordering::AcqRel);
        assert!(before, "a running slot is released once");
    }
}

pub struct Claim<'a> {
    hands: &'a Hands,
    scope: Arc<str>,
    epoch: u64,
    opened: Option<Opened>,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        let opened = self.opened.take();
        let now = Instant::now();
        self.hands.open.update(|open| {
            let held = open.get(&self.scope).is_some_and(|entry| entry.busy);
            assert!(
                held,
                "a claimed hand stays in the open table until released"
            );
            open.insert(
                Arc::clone(&self.scope),
                Open {
                    epoch: self.epoch,
                    used: now,
                    busy: false,
                    opened: opened.clone(),
                },
            );
        });
    }
}

pub struct Retired {
    pub scope: Arc<str>,
    epoch: u64,
    opened: Option<Opened>,
}

pub struct Ran {
    pub exit: i64,
    pub output: String,
}

pub fn hand_name(scope: &str) -> String {
    let digest = Sha256::digest(scope.as_bytes());
    let mut name = String::with_capacity(HAND_NAME_PREFIX.len() + 2 * HAND_NAME_HASH_BYTES);
    name.push_str(HAND_NAME_PREFIX);
    for byte in &digest[..HAND_NAME_HASH_BYTES] {
        name.push_str(&format!("{byte:02x}"));
    }
    name
}

fn exit_of(ended: &Ended, timed_out: bool) -> i64 {
    if timed_out {
        return EXIT_TIMEOUT;
    }
    match ended {
        Ended::Exited(code) => i64::from(*code),
        Ended::Cancelled => EXIT_CANCELLED,
        Ended::Refused(_) => EXIT_REFUSED,
        Ended::Unanswered(_) => EXIT_UNANSWERED,
    }
}

async fn open_files(store: Arc<dyn Store>, key: String, caps: Caps) -> io::Result<WorkspaceFs> {
    let files = WorkspaceFs::open(store, key, caps, Rc::new(Platform)).await?;
    for directory in [WORK, TMP] {
        match files.mkdir(directory.as_bytes(), DIRECTORY).get().await {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
    }
    Ok(files)
}

fn workspace_key(scope: &str) -> String {
    format!("nanocloud:{scope}")
}

#[cfg(target_os = "linux")]
fn lower_priority(nice_increment: i32) -> io::Result<()> {
    unsafe extern "C" {
        fn nice(increment: c_int) -> c_int;
        fn __errno_location() -> *mut c_int;
    }
    unsafe { *__errno_location() = 0 };
    let niced = unsafe { nice(nice_increment) };
    match (niced, io::Error::last_os_error().raw_os_error()) {
        (NICE_FAILED, Some(code)) if code != 0 => Err(io::Error::from_raw_os_error(code)),
        _ => Ok(()),
    }
}

#[cfg(not(target_os = "linux"))]
fn lower_priority(nice: i32) -> io::Result<()> {
    match nice {
        0 => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "lowering one thread's priority needs Linux",
        )),
    }
}

impl Router {
    fn evict(&self) -> io::Result<()> {
        let evicts = self.evicts.drain();
        if evicts.is_empty() {
            return Err(io::ErrorKind::NotFound.into());
        }
        let mut cached = self.cached.borrow_mut();
        for scope in evicts {
            cached.remove(&scope);
        }
        Ok(())
    }

    async fn select(&self, scope: Arc<str>, fresh: bool, epoch: u64) -> io::Result<()> {
        self.current.replace(None);
        self.selected
            .set(Some((Arc::from(workspace_key(&scope)), epoch)));
        let cached = self.cached.borrow_mut().remove(&scope);
        let files = match cached {
            Some(files) if fresh => files,
            Some(files) => {
                files.refresh().await?;
                files
            }
            None => open_files(Arc::clone(&self.store), workspace_key(&scope), self.caps).await?,
        };
        self.cached.borrow_mut().insert(scope, files.clone());
        self.current.replace(Some(files));
        Ok(())
    }
}

impl Files {
    fn current(&self) -> Option<WorkspaceFs> {
        self.0.current.borrow().clone()
    }

    fn with<T>(&self, call: impl FnOnce(&WorkspaceFs) -> Reply<T>) -> Reply<T> {
        match self.current() {
            Some(files) => call(&files),
            None => Reply::Now(Err(io::ErrorKind::NotFound.into())),
        }
    }
}

impl FileSystem for Files {
    fn stat(&self, path: &[u8], follow: bool) -> Reply<Stat> {
        self.with(|files| FileSystem::stat(files, path, follow))
    }

    fn read(&self, path: &[u8], limit: u64) -> Reply<Bytes> {
        self.with(|files| FileSystem::read(files, path, limit))
    }

    fn write(&self, path: &[u8], data: &[u8], how: Write) -> Reply<()> {
        if path != CONTROL {
            return self.with(|files| FileSystem::write(files, path, data, how));
        }
        if data.is_empty() {
            return Reply::Now(self.0.evict());
        }
        match self.0.select.take() {
            Some(Select {
                scope,
                fresh,
                epoch,
            }) if scope.as_bytes() == data => {
                let router = Rc::clone(&self.0);
                Reply::Later(Box::pin(
                    async move { router.select(scope, fresh, epoch).await },
                ))
            }
            _ => Reply::Now(Err(io::ErrorKind::NotFound.into())),
        }
    }

    fn list(&self, path: &[u8]) -> Reply<Vec<Vec<u8>>> {
        self.with(|files| FileSystem::list(files, path))
    }

    fn list_kinds(&self, path: &[u8]) -> Reply<Vec<(Vec<u8>, Option<Kind>)>> {
        self.with(|files| FileSystem::list_kinds(files, path))
    }

    fn mkdir(&self, path: &[u8], mode: u32) -> Reply<()> {
        self.with(|files| FileSystem::mkdir(files, path, mode))
    }

    fn remove(&self, path: &[u8], what: Remove) -> Reply<()> {
        self.with(|files| FileSystem::remove(files, path, what))
    }

    fn rename(&self, from: &[u8], to: &[u8]) -> Reply<()> {
        self.with(|files| FileSystem::rename(files, from, to))
    }

    fn symlink(&self, target: &[u8], link: &[u8]) -> Reply<()> {
        self.with(|files| FileSystem::symlink(files, target, link))
    }

    fn read_link(&self, path: &[u8]) -> Reply<Vec<u8>> {
        self.with(|files| FileSystem::read_link(files, path))
    }

    fn hard_link(&self, existing: &[u8], link: &[u8]) -> Reply<()> {
        self.with(|files| FileSystem::hard_link(files, existing, link))
    }

    fn links(&self, path: &[u8], follow: bool) -> Option<Links> {
        FileSystem::links(&self.current()?, path, follow)
    }

    fn set_mode(&self, path: &[u8], mode: u32) -> Reply<()> {
        self.with(|files| FileSystem::set_mode(files, path, mode))
    }

    fn set_mtime(&self, path: &[u8], mtime_ns: i64) -> Reply<()> {
        self.with(|files| FileSystem::set_mtime(files, path, mtime_ns))
    }

    fn upload(&self, path: &[u8], sha256: [u8; SHA256_BYTES]) -> Reply<Box<dyn FileUpload>> {
        self.with(|files| FileSystem::upload(files, path, sha256))
    }

    fn download(&self, path: &[u8], limit: u64) -> Reply<FileDownload> {
        self.with(|files| FileSystem::download(files, path, limit))
    }

    fn write_files(&self, list: &[WholeFile<'_>], dir_mode: u32) -> Reply<Wrote> {
        self.with(|files| FileSystem::write_files(files, list, dir_mode))
    }

    fn answers_now(&self) -> bool {
        self.current()
            .is_some_and(|files| FileSystem::answers_now(&files))
    }
}

impl Fenced {
    fn guarded<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async move {
            let workspace = statements
                .first()
                .and_then(|statement| statement.params.first())
                .copied()
                .ok_or_else(|| {
                    StoreError::Backend("a workspace commit names no workspace".to_owned())
                })?;
            let Some((_, epoch)) = self
                .selected
                .read(Clone::clone)
                .filter(|(selected, _)| **selected == *workspace)
            else {
                return Err(StoreError::Fenced);
            };
            let epoch = epoch.to_string();
            let mut fenced = Vec::with_capacity(statements.len() + 1);
            fenced.push(SqlStatement {
                sql: HAND_FENCE,
                params: vec![workspace, &epoch],
            });
            fenced.extend(statements.iter().cloned());
            let mut answers = self.sql.transaction(operation, &fenced).await?;
            if answers.is_empty() {
                return Err(StoreError::Backend(
                    "a fenced workspace commit answered no fence".to_owned(),
                ));
            }
            answers.remove(0);
            Ok(answers)
        })
    }
}

impl Sql for Fenced {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        if operation == WORKSPACE_COMMIT {
            return self.guarded(operation, statements);
        }
        self.sql.transaction(operation, statements)
    }

    fn call_bound(&self) -> Option<Duration> {
        self.sql.call_bound()
    }

    fn read_capacity(&self) -> u32 {
        self.sql.read_capacity()
    }

    fn row_bytes_max(&self) -> Option<u64> {
        self.sql.row_bytes_max()
    }

    fn run<'a>(
        &'a self,
        access: SqlAccess,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        if operation == WORKSPACE_COMMIT {
            return self.guarded(operation, statements);
        }
        self.sql.run(access, operation, statements)
    }

    fn write<'a>(
        &'a self,
        settle: Settle,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        if operation == WORKSPACE_COMMIT {
            return self.guarded(operation, statements);
        }
        self.sql.write(settle, operation, statements)
    }

    fn dialect(&self) -> SqlDialect {
        self.sql.dialect()
    }

    fn writers(&self) -> usize {
        self.sql.writers()
    }

    fn readers(&self) -> usize {
        self.sql.readers()
    }

    fn binary_rows(&self) -> bool {
        self.sql.binary_rows()
    }

    fn stream<'a>(
        &'a self,
        access: SqlAccess,
        settle: Settle,
        operation: &'static str,
        statements: &'a [SqlQuery<'a>],
        sink: &'a mut dyn SqlSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        if operation == WORKSPACE_COMMIT {
            return Box::pin(async {
                Err(StoreError::Backend(
                    "a workspace commit streams no rows".to_owned(),
                ))
            });
        }
        self.sql.stream(access, settle, operation, statements, sink)
    }
}

impl Runner {
    fn start(
        sql: &Arc<dyn Sql>,
        migrated: &Migrated,
        sandboxless: &Sandboxless,
    ) -> io::Result<Self> {
        let (caps, limits, nice) = (sandboxless.caps, sandboxless.limits, sandboxless.nice);
        let select = Arc::new(Slot::new(None));
        let evicts = Arc::new(Inbox::default());
        let fenced: Selected = Arc::new(Atom::new(None));
        let store: Arc<dyn Store> = Arc::new(SqlStore::open(
            Arc::new(Fenced {
                sql: Arc::clone(sql),
                selected: Arc::clone(&fenced),
            }),
            migrated,
        ));
        let (selected, evicted) = (Arc::clone(&select), Arc::clone(&evicts));
        let workspace = Workspace::start(Config {
            files: Arc::new(move || -> Rc<dyn FileSystem> {
                assert_eq!(
                    std::thread::current().name(),
                    Some(WORKER_THREAD),
                    "a runner routes files on its own worker thread"
                );
                if let Err(error) = lower_priority(nice) {
                    panic!("the workspace worker keeps hand_nice={nice}: {error}");
                }
                Rc::new(Files(Rc::new(Router {
                    store: Arc::clone(&store),
                    caps,
                    selected: Arc::clone(&fenced),
                    select: Arc::clone(&selected),
                    evicts: Arc::clone(&evicted),
                    current: RefCell::new(None),
                    cached: RefCell::new(BTreeMap::new()),
                })))
            }),
            machine: Arc::new(|| -> Rc<dyn Machine> { Rc::new(Platform) }),
            fetch: None,
            credentials: None,
            commands: Arc::new(|| -> Rc<dyn Commands> { Rc::new(NoCommands) }),
            identity: Identity {
                info: HostInfo::default(),
                pid: std::process::id(),
                user: USER.as_bytes().to_vec(),
                group: USER.as_bytes().to_vec(),
                home: WORK.as_bytes().to_vec(),
            },
            limits: nanocode_shell::Limits {
                depth: stack_depth(limits.memory),
                ..limits
            },
            env: vec![
                (b"HOME".to_vec(), WORK.as_bytes().to_vec()),
                (b"PWD".to_vec(), WORK.as_bytes().to_vec()),
                (b"USER".to_vec(), USER.as_bytes().to_vec()),
                (b"PATH".to_vec(), PATH.as_bytes().to_vec()),
            ],
            without: Vec::new(),
            strict: false,
            git: true,
            slice: SLICE,
        })?;
        Ok(Self {
            workspace,
            select,
            evicts,
            busy: Arc::new(AtomicBool::new(false)),
        })
    }

    fn arm(&self, scope: Arc<str>, fresh: bool, epoch: u64) -> Vec<u8> {
        let data = scope.as_bytes().to_vec();
        let stale = self.select.put(Select {
            scope,
            fresh,
            epoch,
        });
        assert!(stale.is_none(), "a runner holds one select at a time");
        data
    }

    fn evict(&self, scope: Arc<str>) {
        self.evicts.push(scope);
        let workspace = self.workspace.clone();
        spawn(async move {
            drop(workspace.write(CONTROL, &[]).await);
        });
    }
}

impl Hands {
    pub fn new(
        settings: Settings,
        store: Option<(Arc<dyn Sql>, Migrated)>,
    ) -> Result<Self, String> {
        assert!(settings.hands_max > 0, "hands_max is positive");
        assert!(settings.run_ms > 0, "run_ms is positive");
        assert!(
            settings.output_bytes > 0,
            "a run answer has room for output"
        );
        let backend = match (&settings.mode, store) {
            (Mode::Sandboxless(sandboxless), Some((sql, migrated))) => {
                assert!(sandboxless.running > 0, "hands_running is positive");
                assert!(
                    sandboxless.nice >= 0 && sandboxless.nice <= NICE_MAX,
                    "hand_nice is a nice value"
                );
                let runners = (0..sandboxless.running)
                    .map(|_| Runner::start(&sql, &migrated, sandboxless))
                    .collect::<io::Result<Box<[Runner]>>>()
                    .map_err(|error| format!("hand runners: {error}"))?;
                Backend::Sandboxless(runners, sql)
            }
            (Mode::Sandboxless(_), None) => {
                return Err("sandboxless hands need a store".to_owned());
            }
            (Mode::Kata(kata), _) => {
                let client = Client::in_cluster(KUBE_LIMITS)
                    .map_err(|error| format!("kata hands need in-cluster credentials: {error}"))?;
                let pool = Pool::new(
                    settings.hands_max,
                    HEAD_BYTES_MAX + settings.output_bytes + body::RUN_RECORD_SYNTAX_BYTES,
                    RESPONSE_HEAD_BYTES_MAX + HEAD_BYTES_MAX + settings.script_bytes,
                );
                Backend::Kata(Box::new(Pods {
                    client,
                    kata: kata.clone(),
                    pool,
                }))
            }
        };
        Ok(Self {
            settings,
            backend,
            open: Atom::new(Map::new()),
        })
    }

    pub const fn settings(&self) -> &Settings {
        &self.settings
    }

    pub const fn mode(&self) -> &'static str {
        match self.backend {
            Backend::Sandboxless(..) => "sandboxless",
            Backend::Kata(..) => "kata",
        }
    }

    pub fn running(&self) -> usize {
        match &self.backend {
            Backend::Sandboxless(runners, _) => runners
                .iter()
                .filter(|runner| runner.busy.load(Ordering::Acquire))
                .count(),
            Backend::Kata(..) => 0,
        }
    }

    pub const fn running_max(&self) -> usize {
        match &self.backend {
            Backend::Sandboxless(runners, _) => runners.len(),
            Backend::Kata(..) => self.settings.hands_max,
        }
    }

    pub fn opened(&self) -> usize {
        self.open.read(|open| open.len())
    }

    pub fn claim(
        &self,
        scope: &str,
        epoch: u64,
    ) -> Result<(Claim<'_>, Option<Retired>), HandError> {
        let scope: Arc<str> = Arc::from(scope);
        let hands_max = self.settings.hands_max;
        let (claimed, retired) = self.open.update(|open| {
            if let Some(entry) = open.get(&scope) {
                if entry.busy {
                    return (Err(HandError::Busy), None);
                }
                let mut entry = entry.clone();
                let opened = entry.opened.take().filter(|_| entry.epoch == epoch);
                entry.busy = true;
                entry.epoch = epoch;
                open.insert(Arc::clone(&scope), entry);
                return (Ok(opened), None);
            }
            let mut retired = None;
            if open.len() >= hands_max {
                let oldest = open
                    .iter()
                    .filter(|(_, entry)| !entry.busy)
                    .min_by_key(|(_, entry)| entry.used)
                    .map(|(scope, entry)| (Arc::clone(scope), entry.clone()));
                let Some((evicted, entry)) = oldest else {
                    return (Err(HandError::Busy), None);
                };
                open.remove(&evicted);
                retired = Some(Retired {
                    opened: entry.opened,
                    scope: evicted,
                    epoch: entry.epoch,
                });
            }
            open.insert(
                Arc::clone(&scope),
                Open {
                    epoch,
                    used: Instant::now(),
                    busy: true,
                    opened: None,
                },
            );
            (Ok(None), retired)
        });
        let opened = claimed?;
        assert!(
            self.opened() <= hands_max,
            "the open table stays within hands_max"
        );
        Ok((
            Claim {
                hands: self,
                scope,
                epoch,
                opened,
            },
            retired,
        ))
    }

    pub fn expired(&self, owned: impl Fn(&str) -> Option<u64>) -> Vec<Retired> {
        let idle = Duration::from_millis(self.settings.idle_ms);
        let now = Instant::now();
        let mut retired = Vec::new();
        self.open.update(|open| {
            retired.clear();
            let gone: Vec<(Arc<str>, Open)> = open
                .iter()
                .filter(|(scope, entry)| {
                    !entry.busy
                        && (now.duration_since(entry.used) >= idle
                            || owned(scope) != Some(entry.epoch))
                })
                .map(|(scope, entry)| (Arc::clone(scope), entry.clone()))
                .collect();
            for (scope, entry) in gone {
                open.remove(&scope);
                retired.push(Retired {
                    opened: entry.opened,
                    scope,
                    epoch: entry.epoch,
                });
            }
        });
        retired
    }

    pub async fn retire(&self, retired: Retired, owner_epoch: Option<u64>) {
        match (&self.backend, retired.opened) {
            (Backend::Sandboxless(runners, _), Some(Opened::Files(index))) => {
                runners[index].evict(retired.scope);
            }
            (Backend::Kata(pods), Some(Opened::Pod(_))) if owner_epoch == Some(retired.epoch) => {
                self.scale_down(pods, &retired.scope).await;
            }
            _ => {}
        }
    }

    pub async fn fence(&self, scope: &str, epoch: u64) -> Result<(), HandError> {
        let Backend::Sandboxless(_, sql) = &self.backend else {
            return Ok(());
        };
        let (workspace, epoch) = (workspace_key(scope), epoch.to_string());
        let fenced = sql
            .transaction(
                "nanocloud_hand_fence",
                &[SqlStatement {
                    sql: HAND_FENCE,
                    params: vec![&workspace, &epoch],
                }],
            )
            .await;
        match fenced {
            Ok(_) => Ok(()),
            Err(error) if error.to_string().contains(HAND_FENCE_STALE) => Err(HandError::Fenced),
            Err(error) => {
                eprintln!("nanocloud: workspace {scope} fence: {error}");
                Err(HandError::Store)
            }
        }
    }

    pub async fn sweep(&self, owned: impl Fn(&str) -> bool) -> u64 {
        let Backend::Kata(pods) = &self.backend else {
            return 0;
        };
        let list = match pods
            .client
            .list(STATEFUL_SET, Some(&pods.kata.namespace))
            .await
        {
            Ok(list) => list,
            Err(error) => {
                eprintln!("nanocloud: hands list: {error}");
                return 0;
            }
        };
        let mut swept = 0;
        for item in &list.items {
            let metadata = &item["metadata"];
            let (Some(name), Some(scope)) = (
                metadata["labels"][HAND_LABEL].as_str(),
                metadata["annotations"][SCOPE_ANNOTATION].as_str(),
            ) else {
                continue;
            };
            if item["spec"]["replicas"].as_u64() == Some(0)
                || hand_name(scope) != name
                || !owned(scope)
                || self.open.read(|open| open.contains_key(scope))
            {
                continue;
            }
            self.scale_down(pods, scope).await;
            swept += 1;
        }
        swept
    }

    async fn scale_down(&self, pods: &Pods, scope: &str) {
        let name = hand_name(scope);
        let manifest = manifest(&pods.kata, &self.settings, scope, &name, 0);
        if let Err(error) = pods
            .client
            .apply(
                STATEFUL_SET,
                Some(&pods.kata.namespace),
                &name,
                &manifest,
                FIELD_MANAGER,
                true,
            )
            .await
        {
            eprintln!("nanocloud: hand {name} scale down: {error}");
        }
    }

    pub async fn run(
        &self,
        claim: &mut Claim<'_>,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        assert!(
            budget > 0 && budget <= self.settings.output_bytes,
            "a run answer fits its budget"
        );
        assert!(
            script.len() <= self.settings.script_bytes,
            "a script fits script_bytes"
        );
        let ran = match &self.backend {
            Backend::Sandboxless(runners, _) => {
                self.sandboxless(runners, claim, script, budget).await
            }
            Backend::Kata(pods) => self.kata(pods, claim, script, budget).await,
        };
        if ran.as_ref().is_err_and(|error| *error != HandError::Busy) {
            claim.opened = None;
        }
        ran
    }

    async fn sandboxless(
        &self,
        runners: &[Runner],
        claim: &mut Claim<'_>,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        let held = match &claim.opened {
            Some(Opened::Files(index)) => Some(*index),
            Some(Opened::Pod(_)) => unreachable!("sandboxless hands never open pods"),
            None => None,
        };
        let (index, running) = held
            .into_iter()
            .chain(0..runners.len())
            .find_map(|index| Some((index, Running::admit(&runners[index].busy)?)))
            .ok_or(HandError::Busy)?;
        let runner = &runners[index];
        claim.opened = None;
        if let Some(held) = held.filter(|held| *held != index) {
            runners[held].evict(Arc::clone(&claim.scope));
        }
        let ran = self
            .on_runner(runner, running, claim, held == Some(index), script, budget)
            .await;
        match &ran {
            Ok(_) => claim.opened = Some(Opened::Files(index)),
            Err(_) => runner.evict(Arc::clone(&claim.scope)),
        }
        ran
    }

    async fn on_runner(
        &self,
        runner: &Runner,
        running: Running,
        claim: &Claim<'_>,
        fresh: bool,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        let command = nanocode_workspace::Command {
            script: script.to_owned(),
            cwd: WORK.as_bytes().to_vec(),
            env: Vec::new(),
            stdin: None,
            timeout: Some(Duration::from_millis(self.settings.run_ms)),
        };
        let selected = runner.arm(Arc::clone(&claim.scope), fresh, claim.epoch);
        let (told, answer) = oneshot::channel();
        let workspace = runner.workspace.clone();
        let (task, abort) = abortable(async move {
            let finished = match workspace.write(CONTROL, &selected).await {
                Ok(()) => workspace.run(command).await,
                Err(error) => Err(format!("select: {error}")),
            };
            drop(running);
            let _ = told.send(finished);
        });
        spawn(task);
        let mut cancel = Cancel(Some(abort));
        let bound = Duration::from_millis(self.settings.run_ms + CALL_SLACK_MS);
        let finished = match timeout(bound, answer).await {
            Ok(Ok(Ok(finished))) => finished,
            Ok(Ok(Err(error))) => {
                eprintln!("nanocloud: workspace {} run: {error}", claim.scope);
                return Err(HandError::Store);
            }
            Ok(Err(_)) => {
                eprintln!("nanocloud: workspace {} run dropped", claim.scope);
                return Err(HandError::Store);
            }
            Err(_) => {
                cancel.0 = None;
                eprintln!(
                    "nanocloud: workspace {} run outlived {bound:?}, its slot held until its worker stops",
                    claim.scope
                );
                return Err(HandError::Store);
            }
        };
        let mut output = String::with_capacity(budget);
        let mut joined = finished.ran.stdout;
        joined.extend_from_slice(&finished.ran.stderr);
        body::escape(&joined, budget, &mut output);
        Ok(Ran {
            exit: exit_of(&finished.ran.ended, finished.timed_out),
            output,
        })
    }

    async fn kata(
        &self,
        pods: &Pods,
        claim: &mut Claim<'_>,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        for attempt in 0..2 {
            let mut conn = match &claim.opened {
                Some(Opened::Pod(address)) => match Conn::connect(address, &pods.pool).await {
                    Ok(conn) => conn,
                    Err(_) if attempt == 0 => {
                        claim.opened = None;
                        continue;
                    }
                    Err(_) => return Err(HandError::Call),
                },
                Some(Opened::Files(_)) => unreachable!("kata hands never open workspaces"),
                None => {
                    let (address, conn) = start_pod(pods, &self.settings, &claim.scope).await?;
                    claim.opened = Some(Opened::Pod(address));
                    conn
                }
            };
            return self.call(&mut conn, script, budget, claim.epoch).await;
        }
        Err(HandError::Call)
    }

    async fn call(
        &self,
        conn: &mut Conn,
        script: &str,
        budget: usize,
        epoch: u64,
    ) -> Result<Ran, HandError> {
        let path = format!("/run?budget={budget}&epoch={epoch}");
        let bound = Duration::from_millis(self.settings.run_ms + CALL_SLACK_MS);
        let response = timeout(
            bound,
            conn.call(Method::Post, &path, false, "", script.as_bytes()),
        )
        .await
        .map_err(|_| HandError::Call)?
        .map_err(|_| HandError::Call)?;
        if response.status == STATUS_FENCED {
            return Err(HandError::Fenced);
        }
        if response.status != 200 {
            return Err(HandError::Call);
        }
        let text = std::str::from_utf8(response.body).map_err(|_| HandError::Call)?;
        let (exit, output) = text.split_once(' ').ok_or(HandError::Call)?;
        let exit = exit.parse().map_err(|_| HandError::Call)?;
        if output.len() > budget {
            return Err(HandError::Call);
        }
        Ok(Ran {
            exit,
            output: output.to_owned(),
        })
    }
}

fn manifest(kata: &Kata, settings: &Settings, scope: &str, name: &str, replicas: u32) -> Value {
    let labels = json!({
        "app.kubernetes.io/name": "nanocloud-hand",
        "app.kubernetes.io/part-of": "nanocloud",
        "app.kubernetes.io/managed-by": "nanocloud",
        HAND_LABEL: name,
    });
    let mut pod_labels = labels.clone();
    pod_labels["sidecar.istio.io/inject"] = json!("false");
    pod_labels["istio.io/dataplane-mode"] = json!("none");
    let mut claim = json!({
        "accessModes": ["ReadWriteOnce"],
        "resources": {"requests": {"storage": kata.storage}},
    });
    if let Some(class) = &kata.storage_class {
        claim["storageClassName"] = json!(class);
    }
    let port = kata.port;
    json!({
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": {
            "name": name,
            "namespace": kata.namespace,
            "labels": labels,
            "annotations": {SCOPE_ANNOTATION: scope},
        },
        "spec": {
            "replicas": replicas,
            "serviceName": "nanocloud-hands",
            "podManagementPolicy": "Parallel",
            "updateStrategy": {"type": "OnDelete"},
            "persistentVolumeClaimRetentionPolicy": {"whenDeleted": "Delete", "whenScaled": "Retain"},
            "selector": {"matchLabels": {HAND_LABEL: name}},
            "template": {
                "metadata": {
                    "labels": pod_labels,
                    "annotations": {
                        SCOPE_ANNOTATION: scope,
                        "security.tempo.xyz/exception-controls": "C-0013,C-0016,C-0017,C-0055,C-0057",
                        "security.tempo.xyz/exception-reason": "nanocloud hands run scripts inside a kata VM, the isolation boundary",
                        "security.tempo.xyz/exception-owner": "infra",
                    },
                },
                "spec": {
                    "runtimeClassName": kata.runtime_class,
                    "automountServiceAccountToken": false,
                    "enableServiceLinks": false,
                    "terminationGracePeriodSeconds": 10,
                    "securityContext": {"seccompProfile": {"type": "RuntimeDefault"}, "fsGroup": 1000},
                    "containers": [{
                        "name": "hand",
                        "image": kata.image,
                        "imagePullPolicy": "IfNotPresent",
                        "args": [
                            "hand",
                            format!("listen=0.0.0.0:{port}"),
                            format!("root={WORK}"),
                            format!("run_ms={}", settings.run_ms),
                            format!("script_bytes={}", settings.script_bytes),
                            format!("output_bytes={}", settings.output_bytes),
                        ],
                        "ports": [{"name": "hand", "containerPort": port}],
                        "readinessProbe": {"httpGet": {"path": "/healthz", "port": port}, "periodSeconds": 1},
                        "securityContext": {"privileged": kata.privileged},
                        "resources": {
                            "requests": {"cpu": kata.cpu, "memory": kata.memory},
                            "limits": {"cpu": kata.cpu, "memory": kata.memory},
                        },
                        "volumeMounts": [{"name": "work", "mountPath": WORK}],
                    }],
                },
            },
            "volumeClaimTemplates": [{"metadata": {"name": "work"}, "spec": claim}],
        },
    })
}

fn stack_depth(memory: u64) -> u32 {
    let level = (ENGINE_STACK / DEFAULT_DEPTH as usize) as u64;
    u32::try_from(memory / level).map_or(DEFAULT_DEPTH, |depth| depth.min(DEFAULT_DEPTH))
}

fn started_address(pod: &Value, port: u16) -> Option<Arc<str>> {
    let status = pod.get("status")?;
    let started = status
        .get("containerStatuses")?
        .as_array()?
        .iter()
        .any(|container| container["state"].get("running").is_some());
    let ip = status.get("podIP")?.as_str()?;
    if !started || ip.is_empty() {
        return None;
    }
    Some(match ip.contains(':') {
        true => Arc::from(format!("[{ip}]:{port}")),
        false => Arc::from(format!("{ip}:{port}")),
    })
}

async fn probe(pods: &Pods, pod: &Value) -> Option<(Arc<str>, Conn)> {
    let address = started_address(pod, pods.kata.port)?;
    loop {
        if let Ok(mut conn) = Conn::connect(&address, &pods.pool).await
            && let Ok(head) = conn.call(Method::Get, "/healthz", false, "", &[]).await
            && head.status == 200
        {
            return Some((address, conn));
        }
        sleep(Duration::from_millis(PROBE_RETRY_MS)).await;
    }
}

async fn start_pod(
    pods: &Pods,
    settings: &Settings,
    scope: &str,
) -> Result<(Arc<str>, Conn), HandError> {
    let (client, kata) = (&pods.client, &pods.kata);
    let name = hand_name(scope);
    let applied = client
        .apply(
            STATEFUL_SET,
            Some(&kata.namespace),
            &name,
            &manifest(kata, settings, scope, &name, 1),
            FIELD_MANAGER,
            true,
        )
        .await
        .map_err(|error| {
            eprintln!("nanocloud: hand {name} apply: {error}");
            HandError::Kube
        })?;
    if applied["metadata"]["annotations"][SCOPE_ANNOTATION] != scope {
        return Err(HandError::Collision);
    }
    let pod = format!("{name}-0");
    let deadline = Instant::now() + Duration::from_millis(kata.start_ms);
    let mut version = object_resource_version(&applied)
        .ok_or(HandError::Kube)?
        .to_owned();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let current = timeout(left, client.get(POD, Some(&kata.namespace), &pod))
            .await
            .map_err(|_| HandError::Start)?;
        match current {
            Ok(Some(value)) => {
                if let Some(started) = timeout(left, probe(pods, &value)).await.ok().flatten() {
                    return Ok(started);
                }
                if let Some(seen) = object_resource_version(&value) {
                    version = seen.to_owned();
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("nanocloud: hand {pod} get: {error}");
                return Err(HandError::Kube);
            }
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(HandError::Start);
        }
        let seconds = u32::try_from(left.as_secs() + 1).map_err(|_| HandError::Start)?;
        let mut watch = client
            .watch(POD, Some(&kata.namespace), &version, seconds)
            .await
            .map_err(|error| {
                eprintln!("nanocloud: hand {pod} watch: {error}");
                HandError::Kube
            })?;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let value = match timeout(left, watch.next()).await {
                Err(_) => return Err(HandError::Start),
                Ok(Ok(None) | Err(KubeError::Gone { .. })) => break,
                Ok(Err(error)) => {
                    eprintln!("nanocloud: hand {pod} watch: {error}");
                    return Err(HandError::Kube);
                }
                Ok(Ok(Some(Event::Bookmark { resource_version }))) => {
                    version = resource_version;
                    continue;
                }
                Ok(Ok(Some(
                    Event::Added(value) | Event::Modified(value) | Event::Deleted(value),
                ))) => value,
            };
            if let Some(seen) = object_resource_version(&value) {
                version = seen.to_owned();
            }
            if object_name(&value) != Some(pod.as_str()) {
                continue;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if let Some(started) = timeout(left, probe(pods, &value)).await.ok().flatten() {
                return Ok(started);
            }
        }
    }
}
