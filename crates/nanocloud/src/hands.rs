use std::{
    ffi::c_int,
    io,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use nanocode_digest::Sha256;
use nanocode_executor::{sleep, spawn, spawn_blocking, timeout};
use nanocode_kube::{Client, HttpTransport, Resource};
use nanocode_shell::{Commands, FileSystem, HostInfo, Identity, Machine, NoCommands};
use nanocode_sync::{Atom, Map, oneshot};
use nanocode_workspace::{Config, Ended, Platform, Workspace};
use nanocode_workspace_fs::{Caps, Store, WorkspaceFs};
use serde_json::{Value, json};

use crate::{
    body,
    http::{Conn, HEAD_BYTES_MAX, Method, Pool, RESPONSE_HEAD_BYTES_MAX},
};

pub const WORK: &str = "/work";
pub const HAND_PORT_DEFAULT: u16 = 8090;
pub const EXIT_TIMEOUT: i64 = 124;
const EXIT_REFUSED: i64 = 125;
const EXIT_UNANSWERED: i64 = 126;
const EXIT_CANCELLED: i64 = 130;
const FIELD_MANAGER: &str = "nanocloud";
const SCOPE_ANNOTATION: &str = "nanocloud.tempo.xyz/scope";
const HAND_LABEL: &str = "nanocloud.tempo.xyz/hand";
const POLL_MS: u64 = 500;
pub const CALL_SLACK_MS: u64 = 5_000;
const DIRECTORY: u32 = 0o755;
const SLICE: u32 = 4_096;
const USER: &str = "nanocloud";
const PATH: &str = "/usr/local/bin:/usr/bin:/bin";
const WORKER_THREAD: &str = "workspace";
const NICE_FAILED: c_int = -1;
pub const NICE_MAX: i32 = 19;
const HAND_NAME_PREFIX: &str = "nch-";
const HAND_NAME_HASH_BYTES: usize = 16;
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
        }
    }
}

#[derive(Clone)]
enum Opened {
    Workspace(Workspace),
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
    Sandboxless(Arc<dyn Store>, Sandboxless),
    Kata(Box<Pods>),
}

struct Pods {
    client: Client<HttpTransport>,
    kata: Kata,
    pool: Arc<Pool>,
}

pub struct Hands {
    settings: Settings,
    backend: Backend,
    open: Atom<Map<Arc<str>, Open>>,
    running: Arc<AtomicUsize>,
}

struct Running(Arc<AtomicUsize>);

impl Running {
    fn admit(running: &Arc<AtomicUsize>, max: usize) -> Option<Self> {
        running
            .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < max).then_some(count + 1)
            })
            .ok()?;
        Some(Self(Arc::clone(running)))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let before = self.0.fetch_sub(1, Ordering::AcqRel);
        assert!(before > 0, "a running slot is released once");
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
    pod: bool,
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
    match files.mkdir(WORK.as_bytes(), DIRECTORY).get().await {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
        _ => Ok(files),
    }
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

impl Hands {
    pub fn new(settings: Settings, store: Option<Arc<dyn Store>>) -> Result<Self, String> {
        assert!(settings.hands_max > 0, "hands_max is positive");
        assert!(settings.run_ms > 0, "run_ms is positive");
        assert!(
            settings.output_bytes > 0,
            "a run answer has room for output"
        );
        let backend = match (&settings.mode, store) {
            (Mode::Sandboxless(sandboxless), Some(store)) => {
                assert!(sandboxless.running > 0, "hands_running is positive");
                assert!(
                    sandboxless.nice >= 0 && sandboxless.nice <= NICE_MAX,
                    "hand_nice is a nice value"
                );
                Backend::Sandboxless(store, sandboxless.clone())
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
            running: Arc::new(AtomicUsize::new(0)),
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
        self.running.load(Ordering::Acquire)
    }

    pub const fn running_max(&self) -> usize {
        match &self.backend {
            Backend::Sandboxless(_, sandboxless) => sandboxless.running,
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
                    pod: matches!(entry.opened, Some(Opened::Pod(_))),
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
                    pod: matches!(entry.opened, Some(Opened::Pod(_))),
                    scope,
                    epoch: entry.epoch,
                });
            }
        });
        retired
    }

    pub async fn retire(&self, retired: Retired, owner_epoch: Option<u64>) {
        let Backend::Kata(pods) = &self.backend else {
            return;
        };
        if !retired.pod || owner_epoch != Some(retired.epoch) {
            return;
        }
        self.scale_down(pods, &retired.scope).await;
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
            Backend::Sandboxless(store, sandboxless) => {
                self.sandboxless(store, sandboxless, claim, script, budget)
                    .await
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
        store: &Arc<dyn Store>,
        sandboxless: &Sandboxless,
        claim: &mut Claim<'_>,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        let running = Running::admit(&self.running, sandboxless.running).ok_or(HandError::Busy)?;
        let workspace = match &claim.opened {
            Some(Opened::Workspace(workspace)) => workspace.clone(),
            Some(Opened::Pod(_)) => unreachable!("sandboxless hands never open pods"),
            None => {
                let workspace = self
                    .start_workspace(store, sandboxless, &claim.scope)
                    .await?;
                claim.opened = Some(Opened::Workspace(workspace.clone()));
                workspace
            }
        };
        let command = nanocode_workspace::Command {
            script: script.to_owned(),
            cwd: WORK.as_bytes().to_vec(),
            env: Vec::new(),
            stdin: None,
            timeout: Some(Duration::from_millis(self.settings.run_ms)),
        };
        let (told, answer) = oneshot::channel();
        spawn(async move {
            let finished = workspace.run(command).await;
            drop(running);
            let _ = told.send(finished);
        });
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

    async fn start_workspace(
        &self,
        store: &Arc<dyn Store>,
        sandboxless: &Sandboxless,
        scope: &str,
    ) -> Result<Workspace, HandError> {
        let key = workspace_key(scope);
        store.load(&key).await.map_err(|error| {
            eprintln!("nanocloud: workspace {key} load: {error}");
            HandError::Store
        })?;
        let (caps, limits, nice) = (sandboxless.caps, sandboxless.limits, sandboxless.nice);
        let store = Arc::clone(store);
        let started = spawn_blocking(move || {
            Workspace::start(Config {
                files: Arc::new(move || -> Rc<dyn FileSystem> {
                    assert_eq!(
                        std::thread::current().name(),
                        Some(WORKER_THREAD),
                        "a workspace opens its files on its own worker thread"
                    );
                    if let Err(error) = lower_priority(nice) {
                        panic!("the workspace worker keeps hand_nice={nice}: {error}");
                    }
                    let opened =
                        nanocode_sync::block_on(open_files(Arc::clone(&store), key.clone(), caps));
                    Rc::new(opened.expect("the workspace loaded once before its worker started"))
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
                limits,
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
            })
        })
        .await;
        match started {
            Ok(Ok(workspace)) => Ok(workspace),
            Ok(Err(error)) => {
                eprintln!("nanocloud: workspace start: {error}");
                Err(HandError::Store)
            }
            Err(_) => Err(HandError::Store),
        }
    }

    async fn kata(
        &self,
        pods: &Pods,
        claim: &mut Claim<'_>,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        for attempt in 0..2 {
            let address = match &claim.opened {
                Some(Opened::Pod(address)) => Arc::clone(address),
                Some(Opened::Workspace(_)) => unreachable!("kata hands never open workspaces"),
                None => {
                    let address =
                        start_pod(&pods.client, &pods.kata, &self.settings, &claim.scope).await?;
                    claim.opened = Some(Opened::Pod(Arc::clone(&address)));
                    address
                }
            };
            match Conn::connect(&address, &pods.pool).await {
                Ok(mut conn) => return self.call(&mut conn, script, budget).await,
                Err(_) if attempt == 0 => claim.opened = None,
                Err(_) => return Err(HandError::Call),
            }
        }
        Err(HandError::Call)
    }

    async fn call(&self, conn: &mut Conn, script: &str, budget: usize) -> Result<Ran, HandError> {
        let path = format!("/run?budget={budget}");
        let bound = Duration::from_millis(self.settings.run_ms + CALL_SLACK_MS);
        let response = timeout(
            bound,
            conn.call(Method::Post, &path, false, script.as_bytes()),
        )
        .await
        .map_err(|_| HandError::Call)?
        .map_err(|_| HandError::Call)?;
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

fn ready_address(pod: &Value, port: u16) -> Option<Arc<str>> {
    let status = pod.get("status")?;
    let ready = status
        .get("conditions")?
        .as_array()?
        .iter()
        .any(|condition| condition["type"] == "Ready" && condition["status"] == "True");
    let ip = status.get("podIP")?.as_str()?;
    if !ready || ip.is_empty() {
        return None;
    }
    Some(match ip.contains(':') {
        true => Arc::from(format!("[{ip}]:{port}")),
        false => Arc::from(format!("{ip}:{port}")),
    })
}

async fn start_pod(
    client: &Client<HttpTransport>,
    kata: &Kata,
    settings: &Settings,
    scope: &str,
) -> Result<Arc<str>, HandError> {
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
    while Instant::now() < deadline {
        match client.get(POD, Some(&kata.namespace), &pod).await {
            Ok(Some(value)) => {
                if let Some(address) = ready_address(&value, kata.port) {
                    return Ok(address);
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("nanocloud: hand {pod} get: {error}");
                return Err(HandError::Kube);
            }
        }
        sleep(Duration::from_millis(POLL_MS)).await;
    }
    Err(HandError::Start)
}
