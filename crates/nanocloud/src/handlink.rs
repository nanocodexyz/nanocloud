use std::{collections::BTreeMap, path::Path, path::PathBuf, sync::Arc, time::Duration};

use nanocode_backend_claude::{HandFiles, hand_tools_with, host_tools};
use nanocode_digest::Sha256;
use nanocode_durability_core::{Migrated, Sql, StoreError};
use nanocode_executor::{TcpListener, TcpStream, sleep, spawn, timeout};
use nanocode_process_contracts::{
    FileHost, ForegroundCommand, ForegroundExecutor, ForegroundOutput, ProcessFuture,
};
use nanocode_store_sql::PgSql;
use nanocode_sync::{
    Atom,
    future::{AbortHandle, abortable},
};
use nanocode_sys::base64::STANDARD;
use nanocode_tool_host::{
    Tool, ToolDefinition,
    embedded::{CodeModeExecution, CodeModeHostError, CodeModeObserver, HandCalls, HostFuture},
};
use nanocode_tool_runtime::remote::{
    Hand, HandEvent, RemoteCodeModeHost, RemoteContext, RemoteOperation, RemoteTransport,
    accept::{Acceptor, AcceptorOptions, AcceptorRoute, Binding, Refusal, SqlRequests},
};
use serde_json::{Value, json};

use crate::{
    files,
    hands::{WORK, hand_name},
    platform::{cell, number, one},
    sessions::{Guard, Host},
};

pub const CONNECT_PATH: &str = "/v1/hands/connect";
const HAND_HEADER: &str = "x-nanocloud-hand";
const OS_HEADER: &str = "x-nanocloud-os";
const DIRECTORY_HEADER: &str = "x-nanocloud-directory";
const BEARER: &str = "Bearer ";
const HOSTED_PREFIX: &str = "hosted:";
const NATIVE_SCOPE_PREFIX: &str = "hand:";
const KIND_NATIVE: &str = "native";
const KIND_HOSTED: &str = "hosted";
const ID_PREFIX: &str = "h";
const ID_HASH_BYTES: usize = 8;
const NAME_BYTES_MAX: usize = 64;
const HEAD_BYTES_MAX: usize = 16 * 1024;
const HEAD_POLL_MS: u64 = 2;
const HEAD_TIMEOUT_MS: u64 = 30_000;
const FRAME_BYTES_MAX: usize = 1024 * 1024;
const CATALOG_TIMEOUT_MS: u64 = 5_000;
const PING_MS: u64 = 15_000;
const HEARTBEAT_TIMEOUT_MS: u64 = 45_000;
const OPERATION_TIMEOUT_MS: u64 = 625_000;
const RECONNECT_GRACE_MS: u64 = 15_000;
const LINKS_MAX: usize = 4_096;
const ATTACHES_QUEUED_MAX: usize = 1_024;
const SEEN_MS: u64 = 10_000;
const ONLINE_MISSED_BEATS: u64 = 3;
const UNAUTHORIZED: &str = r#"{"error":{"type":"unauthorized"}}"#;
const NO_SESSION: &str = "this session has no hand; the operation was not dispatched";
const NO_SCOPE: &str = "this replica no longer holds the hand's scope";

pub const TABLES: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS nanocloud_hand (id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL, os TEXT NOT NULL DEFAULT '', directory TEXT NOT NULL DEFAULT '', created_ms BIGINT NOT NULL, seen_ms BIGINT NOT NULL, node TEXT NOT NULL DEFAULT '', online BOOLEAN NOT NULL DEFAULT FALSE)",
    "CREATE UNIQUE INDEX IF NOT EXISTS nanocloud_hand_owner_name ON nanocloud_hand (owner, name)",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS hand TEXT",
];
const UPSERT: &str = "INSERT INTO nanocloud_hand (id, owner, name, kind, os, directory, created_ms, seen_ms, node, online) VALUES ($1::text, $2::text, $3::text, $4::text, $5::text, $6::text, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), $7::text, TRUE) ON CONFLICT (id) DO UPDATE SET os = excluded.os, directory = excluded.directory, seen_ms = excluded.seen_ms, node = excluded.node, online = TRUE RETURNING id";
const SEEN: &str = "UPDATE nanocloud_hand SET seen_ms = CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), node = $2::text, online = TRUE WHERE id = $1::text RETURNING id";
const GONE: &str =
    "UPDATE nanocloud_hand SET online = FALSE WHERE id = $1::text AND node = $2::text RETURNING id";
const LIST: &str = "SELECT id, name, kind, os, directory, CAST(created_ms AS TEXT), CAST(seen_ms AS TEXT), CASE WHEN online AND seen_ms > CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) - CAST($3::text AS BIGINT) THEN '1' ELSE '0' END FROM nanocloud_hand WHERE kind = 'native' AND ($1::text = '1' OR owner = $2::text) ORDER BY name, id";
const DESCRIBE: &str = "SELECT name, os, directory FROM nanocloud_hand WHERE id = $1::text";
const FIND: &str = "SELECT id FROM nanocloud_hand WHERE kind = 'native' AND ($1::text = '1' OR owner = $2::text) AND (id = $3::text OR name = $3::text) ORDER BY id LIMIT 2";

#[derive(Clone)]
struct Registration {
    owner: String,
    name: String,
    kind: &'static str,
    os: String,
    directory: String,
}

#[derive(Clone)]
struct Hosted {
    users: usize,
    abort: Option<AbortHandle>,
}

pub struct Links {
    acceptor: Arc<Acceptor>,
    sql: Arc<PgSql>,
    guard: Option<Arc<dyn Guard>>,
    me: String,
    port: u16,
    hosted_token: String,
    budget: usize,
    owners: Atom<BTreeMap<String, String>>,
    registered: Atom<BTreeMap<String, Registration>>,
    bound: Atom<BTreeMap<String, String>>,
    aliases: Atom<BTreeMap<String, String>>,
    routes: Atom<BTreeMap<String, Arc<AcceptorRoute>>>,
    hands: Atom<Option<Arc<dyn HandCalls>>>,
    hosted: Atom<BTreeMap<String, Hosted>>,
}

pub struct Bound {
    links: Arc<Links>,
    session: String,
    hosted: Option<String>,
}

impl Drop for Bound {
    fn drop(&mut self) {
        let session = self.session.clone();
        self.links.bound.update(|bound| bound.remove(&session));
        self.links
            .aliases
            .update(|aliases| aliases.retain(|_, root| *root != session));
        if let Some(scope) = self.hosted.take() {
            self.links.hosted_down(&scope);
        }
    }
}

struct SessionRoutes(Arc<Links>);

struct ScopeHost {
    host: Arc<dyn Host>,
    scope: String,
    budget: usize,
}

fn digest_hex(text: &str, bytes: usize) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut hex = String::with_capacity(2 * bytes);
    for byte in &digest[..bytes.min(digest.len())] {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

pub fn hand_id(owner: &str, name: &str) -> String {
    format!(
        "{ID_PREFIX}{}",
        digest_hex(&format!("{owner}\0{name}"), ID_HASH_BYTES)
    )
}

pub const HOSTED: &str = "hosted";

pub fn name_valid(name: &str) -> bool {
    !name.is_empty()
        && name != HOSTED
        && name.len() <= NAME_BYTES_MAX
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

pub fn hosted_key(scope: &str) -> String {
    format!("{HOSTED_PREFIX}{}", hand_name(scope))
}

pub fn native_scope(id: &str) -> String {
    format!("{NATIVE_SCOPE_PREFIX}{id}")
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.split("\r\n").skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

fn unsent(message: &str) -> CodeModeHostError {
    CodeModeHostError::unsent(message)
}

fn session_of(operation: &RemoteOperation) -> Option<(&str, Option<&str>)> {
    match operation {
        RemoteOperation::Execute { context, .. }
        | RemoteOperation::Wait { context, .. }
        | RemoteOperation::Call { context, .. } => Some((
            context.session_id.as_str(),
            context.root_session_id.as_deref(),
        )),
        RemoteOperation::DetachTurn { session_id }
        | RemoteOperation::CancelTurn { session_id, .. }
        | RemoteOperation::Cancel { session_id }
        | RemoteOperation::CancelCall { session_id, .. }
        | RemoteOperation::BeginTurn { session_id }
        | RemoteOperation::Preempt { session_id }
        | RemoteOperation::SettlePreempt { session_id }
        | RemoteOperation::EndTurn { session_id, .. }
        | RemoteOperation::Notices { session_id, .. } => Some((session_id.as_str(), None)),
        _ => None,
    }
}

pub fn definitions() -> Result<Vec<ToolDefinition>, String> {
    let tools = hand_tools_with(std::env::temp_dir(), HandFiles::Machine)
        .map_err(|error| format!("hand tools: {error}"))?;
    Ok(tools
        .registered_tools()
        .map(|tool| tool.definition())
        .collect())
}

pub async fn migrate(sql: &dyn Sql) -> Result<Migrated, StoreError> {
    SqlRequests::migrate(sql).await
}

impl Links {
    pub async fn open(
        sql: Arc<PgSql>,
        guard: Option<Arc<dyn Guard>>,
        me: String,
        port: u16,
        budget: usize,
    ) -> Result<Arc<Self>, String> {
        let migrated = SqlRequests::check(&*sql)
            .await
            .map_err(|error| format!("hand requests (run migrate): {error}"))?;
        let requests = Arc::new(SqlRequests::new(
            Arc::clone(&sql) as Arc<dyn Sql>,
            &migrated,
        ));
        let options = AcceptorOptions {
            path: CONNECT_PATH.to_owned(),
            frame_bytes_max: FRAME_BYTES_MAX,
            head_timeout: Duration::from_millis(HEAD_TIMEOUT_MS),
            catalog_timeout: Duration::from_millis(CATALOG_TIMEOUT_MS),
            ping: Duration::from_millis(PING_MS),
            heartbeat_timeout: Duration::from_millis(HEARTBEAT_TIMEOUT_MS),
            operation_timeout: Some(Duration::from_millis(OPERATION_TIMEOUT_MS)),
            reconnect_grace: Duration::from_millis(RECONNECT_GRACE_MS),
            runtimes_max: LINKS_MAX,
            attaches_queued_max: ATTACHES_QUEUED_MAX,
        };
        let mut secret = [0_u8; ID_HASH_BYTES * 4];
        nanocode_sys::fill_random(&mut secret).map_err(|error| format!("random: {error}"))?;
        let hosted_token = format!(
            "hosted-{}",
            digest_hex(&String::from_utf8_lossy(&secret), ID_HASH_BYTES * 4)
        );
        let links = Arc::new_cyclic(|weak: &std::sync::Weak<Self>| {
            let watcher = weak.clone();
            let weak = weak.clone();
            let token = hosted_token.clone();
            let (acceptor, attaches) = Acceptor::new(options, requests, move |_, headers| {
                let refused = || Refusal {
                    status: nanocode_http::StatusCode::UNAUTHORIZED,
                    body: UNAUTHORIZED.to_owned(),
                };
                let links = weak.upgrade().ok_or_else(refused)?;
                let text = |name: &str| {
                    headers
                        .get(name)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_owned()
                };
                let bearer = text("authorization");
                let bearer = bearer.strip_prefix(BEARER).ok_or_else(refused)?.trim();
                let name = text(HAND_HEADER);
                if !name_valid(&name) {
                    return Err(refused());
                }
                let (key, registration) = if bearer == token {
                    (
                        format!("{HOSTED_PREFIX}{name}"),
                        Registration {
                            owner: String::new(),
                            name: name.clone(),
                            kind: KIND_HOSTED,
                            os: std::env::consts::OS.to_owned(),
                            directory: WORK.to_owned(),
                        },
                    )
                } else {
                    let owner = links
                        .owners
                        .read(|owners| owners.get(&digest_hex(bearer, ID_HASH_BYTES * 4)).cloned())
                        .ok_or_else(refused)?;
                    (
                        hand_id(&owner, &name),
                        Registration {
                            owner,
                            name: name.clone(),
                            kind: KIND_NATIVE,
                            os: text(OS_HEADER),
                            directory: text(DIRECTORY_HEADER),
                        },
                    )
                };
                links
                    .registered
                    .update(|registered| registered.insert(key.clone(), registration.clone()));
                Ok(Binding { key })
            });
            spawn(attached(watcher, attaches));
            Self {
                acceptor,
                sql,
                guard,
                me,
                port,
                hosted_token,
                budget,
                owners: Atom::new(BTreeMap::new()),
                registered: Atom::new(BTreeMap::new()),
                bound: Atom::new(BTreeMap::new()),
                aliases: Atom::new(BTreeMap::new()),
                routes: Atom::new(BTreeMap::new()),
                hands: Atom::new(None),
                hosted: Atom::new(BTreeMap::new()),
            }
        });
        spawn(beat(Arc::downgrade(&links)));
        Ok(links)
    }

    pub fn code_mode_host(
        self: &Arc<Self>,
        definitions: Vec<ToolDefinition>,
    ) -> RemoteCodeModeHost {
        RemoteCodeModeHost::new(SessionRoutes(Arc::clone(self)), definitions)
    }

    pub async fn socket(
        self: Arc<Self>,
        host: Arc<dyn Host>,
        stream: TcpStream,
    ) -> Option<TcpStream> {
        let mut buffer = vec![0_u8; HEAD_BYTES_MAX];
        let prefix = format!("GET {CONNECT_PATH}");
        let waited = timeout(Duration::from_millis(HEAD_TIMEOUT_MS), async {
            loop {
                let seen = stream.peek(&mut buffer).await.ok()?;
                if seen == 0 {
                    return None;
                }
                let head = &buffer[..seen];
                let compared = seen.min(prefix.len());
                if head[..compared] != prefix.as_bytes()[..compared] {
                    return Some(None);
                }
                if let Some(end) = head.windows(4).position(|window| window == b"\r\n\r\n") {
                    return Some(Some(String::from_utf8_lossy(&head[..end]).into_owned()));
                }
                if seen == buffer.len() {
                    return Some(None);
                }
                sleep(Duration::from_millis(HEAD_POLL_MS)).await;
            }
        })
        .await;
        let head = match waited {
            Ok(Some(Some(head))) => head,
            Ok(Some(None)) => return Some(stream),
            _ => return None,
        };
        let bearer = header(&head, "authorization")
            .and_then(|value| value.strip_prefix(BEARER))
            .map(str::trim)
            .unwrap_or_default()
            .to_owned();
        let name = header(&head, HAND_HEADER).unwrap_or_default().to_owned();
        if bearer == self.hosted_token {
            self.serve(stream).await;
            return None;
        }
        let owner = match &self.guard {
            Some(guard) => match guard.check(&format!("{BEARER}{bearer}")).await {
                Ok(access) => access.id,
                Err(_) => {
                    eprintln!("nanocloud: hand {name} refused: invalid API key");
                    self.serve(stream).await;
                    return None;
                }
            },
            None => String::new(),
        };
        self.owners
            .update(|owners| owners.insert(digest_hex(&bearer, ID_HASH_BYTES * 4), owner.clone()));
        let part = host.partition(&native_scope(&hand_id(&owner, &name)));
        if host.leased(part).is_some() {
            self.serve(stream).await;
            return None;
        }
        match host.holder(part).await {
            Some(holder) => match TcpStream::connect(holder.as_str()).await {
                Ok(mut upstream) => {
                    let mut stream = stream;
                    drop(nanocode_io::copy_bidirectional(&mut stream, &mut upstream).await);
                }
                Err(error) => eprintln!("nanocloud: hand {name} relay to {holder}: {error}"),
            },
            None => eprintln!("nanocloud: hand {name} refused: partition {part} has no holder"),
        }
        None
    }

    async fn serve(&self, stream: TcpStream) {
        self.acceptor
            .serve(Box::new(stream), |_| async {
                nanocode_http::server::Reply::new(
                    nanocode_http::StatusCode::NOT_FOUND,
                    nanocode_http::server::Outgoing::Empty,
                )
            })
            .await;
    }

    pub fn bind(
        self: &Arc<Self>,
        session: &str,
        scope: &str,
        hand: &str,
        host: &Arc<dyn Host>,
    ) -> Bound {
        let (key, hosted) = if hand.is_empty() {
            self.hosted_up(scope, host);
            (hosted_key(scope), Some(scope.to_owned()))
        } else {
            (hand.to_owned(), None)
        };
        self.bound
            .update(|bound| bound.insert(session.to_owned(), key.clone()));
        Bound {
            links: Arc::clone(self),
            session: session.to_owned(),
            hosted,
        }
    }

    fn hosted_up(self: &Arc<Self>, scope: &str, host: &Arc<dyn Host>) {
        let start = self.hosted.update(|hosted| {
            let entry = hosted.entry(scope.to_owned()).or_insert(Hosted {
                users: 0,
                abort: None,
            });
            entry.users += 1;
            entry.abort.is_none() && entry.users == 1
        });
        if !start {
            return;
        }
        let shell = Arc::new(ScopeHost {
            host: Arc::clone(host),
            scope: scope.to_owned(),
            budget: self.budget,
        });
        let tools = match host_tools(
            PathBuf::from(WORK),
            Arc::clone(&shell) as Arc<dyn FileHost>,
            shell as Arc<dyn ForegroundExecutor>,
        ) {
            Ok(tools) => tools,
            Err(error) => {
                eprintln!("nanocloud: hosted hand for {scope}: {error}");
                return;
            }
        };
        let name = hand_name(scope);
        let endpoint = format!("ws://127.0.0.1:{}{CONNECT_PATH}", self.port);
        let hand = Hand::connect(endpoint, self.hosted_token.clone(), tools)
            .name(name.clone())
            .header(HAND_HEADER, name.clone())
            .directory(std::env::temp_dir());
        let (run, abort) = abortable(hand.run(move |event| match event {
            HandEvent::Connected { .. } | HandEvent::Connecting { .. } => {}
            other => eprintln!("nanocloud: hosted hand {name}: {other:?}"),
        }));
        let scope = scope.to_owned();
        let kept = self.hosted.update(|hosted| match hosted.get_mut(&scope) {
            Some(entry) if entry.users > 0 && entry.abort.is_none() => {
                entry.abort = Some(abort.clone());
                true
            }
            _ => false,
        });
        if !kept {
            abort.abort();
        }
        spawn(async move {
            if let Ok(Err(error)) = run.await {
                eprintln!("nanocloud: hosted hand for {scope} ended: {error}");
            }
        });
    }

    fn hosted_down(&self, scope: &str) {
        let stop = self.hosted.update(|hosted| {
            let entry = hosted.get_mut(scope)?;
            entry.users = entry.users.saturating_sub(1);
            if entry.users > 0 {
                return None;
            }
            hosted.remove(scope).and_then(|entry| entry.abort)
        });
        if let Some(abort) = stop {
            abort.abort();
        }
    }

    fn route_for(&self, session: &str, root: Option<&str>) -> Option<Arc<AcceptorRoute>> {
        let found = self.bound.read(|bound| {
            if let Some(key) = bound.get(session) {
                return Some((key.clone(), false));
            }
            root.and_then(|root| bound.get(root).map(|key| (key.clone(), true)))
        });
        let key = match found {
            Some((key, aliased)) => {
                if aliased && let Some(root) = root {
                    self.aliases
                        .update(|aliases| aliases.insert(session.to_owned(), root.to_owned()));
                }
                key
            }
            None => {
                let root = self.aliases.read(|aliases| aliases.get(session).cloned())?;
                self.bound.read(|bound| bound.get(&root).cloned())?
            }
        };
        Some(self.route(&key))
    }

    fn route(&self, key: &str) -> Arc<AcceptorRoute> {
        if let Some(route) = self.routes.read(|routes| routes.get(key).cloned()) {
            return route;
        }
        let owned = key.to_owned();
        let fresh = Arc::new(self.acceptor.route(Arc::new(move || {
            let key = owned.clone();
            Box::pin(async move { Some(key) })
        })));
        if let Some(hands) = Option::clone(&self.hands.get()) {
            fresh.route_hands(hands);
        }
        self.routes.update(|routes| {
            Arc::clone(
                routes
                    .entry(key.to_owned())
                    .or_insert_with(|| Arc::clone(&fresh)),
            )
        })
    }

    pub async fn list(&self, authorization: &str) -> Result<Value, String> {
        let (admin, owner) = self.caller(authorization).await?;
        let window = (SEEN_MS * ONLINE_MISSED_BEATS).to_string();
        let rows = one(
            &*self.sql,
            "nanocloud_hands",
            LIST,
            &[if admin { "1" } else { "0" }, &owner, &window],
        )
        .await
        .map_err(|error| error.to_string())?;
        let mut hands = Vec::with_capacity(rows.len());
        for row in &rows {
            let text = |index| cell(row, index).map_err(|error| error.to_string());
            let count = |index| number(row, index).map_err(|error| error.to_string());
            let id = text(0)?;
            hands.push(json!({
                "id": id,
                "name": text(1)?,
                "kind": text(2)?,
                "os": text(3)?,
                "directory": text(4)?,
                "created_ms": count(5)?,
                "seen_ms": count(6)?,
                "online": text(7)? == "1" || self.acceptor.connected(id),
            }));
        }
        Ok(json!({ "hands": hands }))
    }

    pub async fn resolve(&self, authorization: &str, hand: &str) -> Result<Option<String>, String> {
        let (admin, owner) = self.caller(authorization).await?;
        let rows = one(
            &*self.sql,
            "nanocloud_hand_find",
            FIND,
            &[if admin { "1" } else { "0" }, &owner, hand],
        )
        .await
        .map_err(|error| error.to_string())?;
        match rows.as_slice() {
            [row] => Ok(Some(
                cell(row, 0).map_err(|error| error.to_string())?.to_owned(),
            )),
            _ => Ok(None),
        }
    }

    pub async fn note(&self, hand: &str) -> Result<String, String> {
        if hand.is_empty() {
            return Ok(format!(
                "Your tools run on this scope's hosted hand, a sandbox whose working directory {WORK} persists across sessions of the scope. Work under {WORK} with absolute paths."
            ));
        }
        let rows = one(&*self.sql, "nanocloud_hand_describe", DESCRIBE, &[hand])
            .await
            .map_err(|error| error.to_string())?;
        let row = rows
            .first()
            .ok_or_else(|| format!("hand {hand} is not registered"))?;
        let text = |index| cell(row, index).map_err(|error| error.to_string());
        Ok(format!(
            "Your tools run on the hand {} ({}), the user's own machine. Its working directory is {}: work there with absolute paths unless asked otherwise.",
            text(0)?,
            text(1)?,
            text(2)?
        ))
    }

    async fn caller(&self, authorization: &str) -> Result<(bool, String), String> {
        match &self.guard {
            Some(guard) => guard
                .check(authorization)
                .await
                .map(|access| (access.admin, access.id))
                .map_err(|_| "unauthorized".to_owned()),
            None => Ok((true, String::new())),
        }
    }
}

async fn attached(
    links: std::sync::Weak<Links>,
    mut attaches: nanocode_sync::mpsc::Receiver<String>,
) {
    while let Some(key) = attaches.recv().await {
        let Some(links) = links.upgrade() else {
            return;
        };
        eprintln!("nanocloud: hand {key} attached");
        let Some(registration) = links
            .registered
            .read(|registered| registered.get(&key).cloned())
        else {
            continue;
        };
        if let Err(error) = one(
            &*links.sql,
            "nanocloud_hand_upsert",
            UPSERT,
            &[
                &key,
                &registration.owner,
                &registration.name,
                registration.kind,
                &registration.os,
                &registration.directory,
                &links.me,
            ],
        )
        .await
        {
            eprintln!("nanocloud: hand {key} record: {error}");
        }
    }
}

async fn beat(links: std::sync::Weak<Links>) {
    let mut online: BTreeMap<String, bool> = BTreeMap::new();
    loop {
        let Some(links) = links.upgrade() else {
            return;
        };
        let registered = links.registered.read(Clone::clone);
        for (key, registration) in &registered {
            let connected = links.acceptor.connected(key);
            let was = online.get(key).copied().unwrap_or(false);
            let written = if connected && !was {
                one(
                    &*links.sql,
                    "nanocloud_hand_upsert",
                    UPSERT,
                    &[
                        key,
                        &registration.owner,
                        &registration.name,
                        registration.kind,
                        &registration.os,
                        &registration.directory,
                        &links.me,
                    ],
                )
                .await
            } else if connected {
                one(&*links.sql, "nanocloud_hand_seen", SEEN, &[key, &links.me]).await
            } else if was {
                one(&*links.sql, "nanocloud_hand_gone", GONE, &[key, &links.me]).await
            } else {
                Ok(Vec::new())
            };
            match written {
                Ok(_) => {
                    online.insert(key.clone(), connected);
                }
                Err(error) => eprintln!("nanocloud: hand {key} record: {error}"),
            }
        }
        drop(links);
        sleep(Duration::from_millis(SEEN_MS)).await;
    }
}

impl RemoteTransport for SessionRoutes {
    fn request<'a>(
        &'a self,
        operation: RemoteOperation,
        local_tools: Vec<Arc<dyn Tool>>,
        observer: Option<&'a mut dyn CodeModeObserver>,
    ) -> HostFuture<'a, Result<Option<CodeModeExecution>, CodeModeHostError>> {
        Box::pin(async move {
            let route = session_of(&operation)
                .and_then(|(session, root)| self.0.route_for(session, root))
                .ok_or_else(|| unsent(NO_SESSION))?;
            let observer = observer.map(|observer| observer as &mut dyn CodeModeObserver);
            route.request(operation, local_tools, observer).await
        })
    }

    fn call(&self, operation: RemoteOperation) -> HostFuture<'_, Result<Value, CodeModeHostError>> {
        Box::pin(async move {
            let route = session_of(&operation)
                .and_then(|(session, root)| self.0.route_for(session, root))
                .ok_or_else(|| unsent(NO_SESSION))?;
            route.call(operation).await
        })
    }

    fn recover<'a>(
        &'a self,
        context: &'a RemoteContext,
    ) -> Option<HostFuture<'a, Result<Option<Value>, CodeModeHostError>>> {
        let route = self
            .0
            .route_for(&context.session_id, context.root_session_id.as_deref())?;
        Some(Box::pin(async move {
            match route.recover(context) {
                Some(recovering) => recovering.await,
                None => Ok(None),
            }
        }))
    }

    fn adopt(&self, context: &RemoteContext, tools: Vec<Arc<dyn Tool>>) {
        if let Some(route) = self
            .0
            .route_for(&context.session_id, context.root_session_id.as_deref())
        {
            route.adopt(context, tools);
        }
    }

    fn delivered(&self, context: &RemoteContext, execution: &CodeModeExecution) {
        if let Some(route) = self
            .0
            .route_for(&context.session_id, context.root_session_id.as_deref())
        {
            route.delivered(context, execution);
        }
    }

    fn route_hands(&self, hands: Arc<dyn HandCalls>) {
        self.0.hands.set(Some(Arc::clone(&hands)));
        let routes = self.0.routes.read(Clone::clone);
        for route in routes.values() {
            route.route_hands(Arc::clone(&hands));
        }
    }

    fn notify(&self, operation: RemoteOperation) -> Result<(), CodeModeHostError> {
        match session_of(&operation).and_then(|(session, root)| self.0.route_for(session, root)) {
            Some(route) => route.notify(operation),
            None => Ok(()),
        }
    }

    fn detach_turn(
        &self,
        session_id: &str,
        observer: &mut (dyn FnMut(&str) -> Box<dyn CodeModeObserver> + Send),
    ) -> Result<(), CodeModeHostError> {
        match self.0.route_for(session_id, None) {
            Some(route) => route.detach_turn(session_id, observer),
            None => Ok(()),
        }
    }
}

impl ScopeHost {
    async fn script(&self, script: &str, budget: usize) -> Result<(i64, String), String> {
        let lease = self
            .host
            .leased(self.host.partition(&self.scope))
            .ok_or(NO_SCOPE)?;
        self.host
            .run(&self.scope, lease, script, budget)
            .await
            .map_err(|error| error.to_string())
    }

    async fn file(
        &self,
        script: &str,
        variables: &[(&str, &str)],
    ) -> Result<Option<String>, String> {
        let mut full = String::new();
        for (name, value) in variables {
            full.push_str(&format!("{name}={}\n", files::quoted(value)));
        }
        full.push_str(script);
        let (exit, output) = self.script(&full, self.budget).await?;
        match exit {
            0 => output
                .strip_suffix(files::DONE)
                .map(|text| Some(text.to_owned()))
                .ok_or_else(|| "the file is larger than the hand's output budget".to_owned()),
            files::EXIT_MISSING => Ok(None),
            files::EXIT_NOT_FILE => Err("not a regular file".to_owned()),
            other => Err(format!("the hand answered exit {other}: {output}")),
        }
    }
}

fn path_text(path: &Path) -> Result<&str, String> {
    path.to_str()
        .ok_or_else(|| format!("{} is not UTF-8", path.display()))
}

impl FileHost for ScopeHost {
    fn read<'a>(&'a self, path: &'a Path) -> ProcessFuture<'a, Result<Option<String>, String>> {
        Box::pin(async move {
            self.read_bytes(path)
                .await?
                .map(|bytes| {
                    String::from_utf8(bytes)
                        .map_err(|_| format!("{}: the file is not UTF-8 text", path.display()))
                })
                .transpose()
        })
    }

    fn write<'a>(
        &'a self,
        path: &'a Path,
        contents: &'a str,
    ) -> ProcessFuture<'a, Result<(), String>> {
        self.write_bytes(path, contents.as_bytes())
    }

    fn remove<'a>(&'a self, path: &'a Path) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.file(files::REMOVE, &[("P", path_text(path)?)])
                .await
                .map(drop)
        })
    }

    fn read_bytes<'a>(
        &'a self,
        path: &'a Path,
    ) -> ProcessFuture<'a, Result<Option<Vec<u8>>, String>> {
        Box::pin(async move {
            let Some(text) = self.file(files::READ, &[("P", path_text(path)?)]).await? else {
                return Ok(None);
            };
            STANDARD
                .decode(text.trim())
                .map(Some)
                .map_err(|_| "the hand answered a file that is not base64".to_owned())
        })
    }

    fn write_bytes<'a>(
        &'a self,
        path: &'a Path,
        bytes: &'a [u8],
    ) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let encoded = STANDARD.encode(bytes);
            self.file(files::WRITE, &[("P", path_text(path)?), ("C", &encoded)])
                .await
                .map(drop)
        })
    }
}

impl ForegroundExecutor for ScopeHost {
    fn execute<'a>(
        &'a self,
        command: ForegroundCommand<'a>,
    ) -> ProcessFuture<'a, Result<ForegroundOutput, String>> {
        Box::pin(async move {
            let script = format!(
                "cd {} 2>/dev/null || cd {WORK}\n{}",
                files::quoted(path_text(command.workspace)?),
                command.command
            );
            let budget = command.max_stdout.max(command.max_stderr);
            let (exit, output) = self.script(&script, budget).await?;
            if let Some(sink) = command.output {
                sink.write(output.as_bytes());
            }
            Ok(ForegroundOutput {
                stdout: output,
                stderr: String::new(),
                exit_code: i32::try_from(exit).unwrap_or(i32::MAX),
                truncated: false,
            })
        })
    }
}

pub async fn connect(url: &str, key: &str, name: &str, directory: PathBuf) -> Result<(), String> {
    if !name_valid(name) {
        return Err(format!(
            "name={name} must be 1..={NAME_BYTES_MAX} lowercase letters, digits, '.', '_' or '-', other than {HOSTED}"
        ));
    }
    std::fs::create_dir_all(&directory)
        .map_err(|error| format!("dir {}: {error}", directory.display()))?;
    let directory = std::fs::canonicalize(&directory)
        .map_err(|error| format!("dir {}: {error}", directory.display()))?;
    let endpoint = endpoint(url).await?;
    let tools = hand_tools_with(directory.clone(), HandFiles::Machine)
        .map_err(|error| format!("hand tools: {error}"))?;
    eprintln!(
        "nanocloud hand {name} serving {} through {url}",
        directory.display()
    );
    Hand::connect(endpoint, key.to_owned(), tools)
        .name(name.to_owned())
        .header(HAND_HEADER, name.to_owned())
        .header(OS_HEADER, std::env::consts::OS.to_owned())
        .header(DIRECTORY_HEADER, directory.display().to_string())
        .directory(directory)
        .run(|event| match event {
            HandEvent::Connected { .. } => eprintln!("hand: connected"),
            HandEvent::Disconnected { reason } => eprintln!("hand: disconnected ({reason})"),
            HandEvent::Retrying { delay } => {
                eprintln!("hand: retrying in {} ms", delay.as_millis())
            }
            HandEvent::Rejected { status } => eprintln!("hand: refused with status {status}"),
            HandEvent::Connecting { .. } => {}
            other => eprintln!("hand: {other:?}"),
        })
        .await
        .map_err(|error| error.to_string())
}

async fn endpoint(url: &str) -> Result<String, String> {
    let url = url.trim_end_matches('/');
    if let Some(rest) = url.strip_prefix("https://") {
        return Ok(format!("wss://{rest}{CONNECT_PATH}"));
    }
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("{url} is not an http or https URL"))?;
    let authority = rest.split('/').next().unwrap_or_default().to_owned();
    let host = authority
        .rsplit_once(':')
        .map_or(authority.as_str(), |(host, _)| host);
    if host == "127.0.0.1" || host == "localhost" || host == "[::1]" {
        return Ok(format!("ws://{authority}{CONNECT_PATH}"));
    }
    let relay = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| format!("relay: {error}"))?;
    let port = relay
        .local_addr()
        .map_err(|error| format!("relay: {error}"))?
        .port();
    eprintln!(
        "nanocloud: {url} is plain http: the hand dials it through a loopback relay on port {port}; use https outside a private network"
    );
    spawn(async move {
        loop {
            let Ok((mut inbound, _)) = relay.accept().await else {
                return;
            };
            let authority = authority.clone();
            spawn(async move {
                match TcpStream::connect(authority.as_str()).await {
                    Ok(mut outbound) => {
                        drop(nanocode_io::copy_bidirectional(&mut inbound, &mut outbound).await);
                    }
                    Err(error) => eprintln!("nanocloud: relay to {authority}: {error}"),
                }
            });
        }
    });
    Ok(format!("ws://127.0.0.1:{port}{CONNECT_PATH}"))
}
