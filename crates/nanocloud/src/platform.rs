use std::{
    collections::BTreeMap,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use nanocode_agent::{
    Agent, ExecutionPolicyDisposition, HarnessFamily, ModelSelection, NanocodeError, PromptRequest,
    Thinking, Turn, events::AgentEventKind,
};
use nanocode_agent_host::GateLogs;
use nanocode_backend_claude::{
    ClaudeAuthFuture, ClaudeClient, ClaudeHarness,
    durability::ClaudeExtract,
    subscription::{
        ClaudeSubscription, ClaudeSubscriptionCommit, ClaudeSubscriptionConfig,
        ClaudeSubscriptionHost, ClaudeSubscriptionHostError, ClaudeSubscriptionHttpRequest,
        ClaudeSubscriptionHttpResponse, ClaudeSubscriptionStoreValue,
    },
};
use nanocode_backend_codex::{
    CodexHarness,
    client::{
        OpenAi,
        auth::{
            ChatGptCredentialSeed, ChatGptSubscription, ChatGptSubscriptionHost,
            SubscriptionCommit, SubscriptionFuture, SubscriptionHostError, SubscriptionHttpRequest,
            SubscriptionHttpResponse, SubscriptionStoreValue,
        },
    },
};
use nanocode_durability_core::{
    KnownSummary, Sql, SqlStatement, StateStore, StateSummary, StoreError,
};
use nanocode_gates::GateStateStore;
use nanocode_store_sql::PgSql;
use nanocode_subagents::SubagentControl;
use nanocode_sync::Atom;
use nanocode_tool_host::{FunctionHandler, FunctionTool, ToolContext, Tools, embedded::HostFuture};
use serde_json::{Value, json};

use crate::{
    backends, body,
    clock::Instant,
    http::{Method, Out, Request, Sink},
    sessions::{self, Boxed, Claimed, Host},
};

const SHELL_TOOL: &str = "sandbox_shell";
const CLAUDE_KEY: &str = "claude";
const CODEX_KEY: &str = "codex";
pub(crate) const ID_BYTES_MAX: usize = 64;
const DELTA_MS: u64 = 250;
const AUTH_TIMEOUT: Duration = Duration::from_secs(30);
const MINUTE_MS: u64 = 60_000;
const DAY_MINUTES: u64 = 1_440;
const CRON_DAYS_MAX: u64 = 4 * 366;
const ENVELOPE_VERSION: u64 = 1;
const EVENT_SYNTAX_BYTES: usize = 96;
const PAGE_SYNTAX_BYTES: usize = 48;

type Defaults = nanocode_agent_host::Defaults<CodexHarness, ClaudeHarness, backends::Formats>;
type Nanocode = nanocode_agent::Runtime<Defaults>;

pub const TABLES: [&str; 25] = [
    "CREATE TABLE IF NOT EXISTS nanocloud_session (id TEXT PRIMARY KEY, scope TEXT NOT NULL, part INTEGER NOT NULL, harness TEXT NOT NULL, model TEXT NOT NULL, created_ms BIGINT NOT NULL, epoch BIGINT NOT NULL DEFAULT 0, node TEXT, turns BIGINT NOT NULL DEFAULT 0, events BIGINT NOT NULL DEFAULT 0)",
    "CREATE INDEX IF NOT EXISTS nanocloud_session_scope ON nanocloud_session (scope, created_ms)",
    "CREATE TABLE IF NOT EXISTS nanocloud_session_input (session TEXT NOT NULL, turn BIGINT NOT NULL, prompt TEXT NOT NULL, created_ms BIGINT NOT NULL, state TEXT NOT NULL, cancel BOOLEAN NOT NULL DEFAULT FALSE, origin TEXT NOT NULL, PRIMARY KEY (session, turn))",
    "CREATE INDEX IF NOT EXISTS nanocloud_session_input_open ON nanocloud_session_input (session, turn) WHERE state IN ('queued', 'started')",
    "CREATE TABLE IF NOT EXISTS nanocloud_session_event (session TEXT NOT NULL, seq BIGINT NOT NULL, at_ms BIGINT NOT NULL, turn BIGINT NOT NULL, kind TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY (session, seq))",
    "CREATE TABLE IF NOT EXISTS nanocloud_automation (id TEXT PRIMARY KEY, scope TEXT NOT NULL, part INTEGER NOT NULL, session TEXT NOT NULL, prompt TEXT NOT NULL, cron TEXT, next_ms BIGINT, hook TEXT NOT NULL UNIQUE, created_ms BIGINT NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE)",
    "CREATE INDEX IF NOT EXISTS nanocloud_automation_due ON nanocloud_automation (next_ms) WHERE deleted = FALSE AND cron IS NOT NULL",
    "CREATE TABLE IF NOT EXISTS nanocloud_credential (name TEXT PRIMARY KEY, revision BIGINT NOT NULL, payload TEXT NOT NULL)",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS summary TEXT",
    "ALTER TABLE nanocloud_session_input ADD COLUMN IF NOT EXISTS error TEXT",
    "ALTER TABLE nanocloud_automation ADD COLUMN IF NOT EXISTS paused BOOLEAN NOT NULL DEFAULT FALSE",
    "CREATE TABLE IF NOT EXISTS nanocloud_automation_run (automation TEXT NOT NULL, session TEXT NOT NULL, turn BIGINT NOT NULL, fired_at_ms BIGINT NOT NULL, origin TEXT NOT NULL, PRIMARY KEY (automation, session, turn))",
    "CREATE INDEX IF NOT EXISTS nanocloud_automation_run_recent ON nanocloud_automation_run (automation, fired_at_ms)",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS title TEXT",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS thinking TEXT",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS instructions TEXT",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS deleted_ms BIGINT",
    "ALTER TABLE nanocloud_session ADD COLUMN IF NOT EXISTS idempotency TEXT",
    "CREATE UNIQUE INDEX IF NOT EXISTS nanocloud_session_idempotency ON nanocloud_session (scope, idempotency) WHERE idempotency IS NOT NULL",
    "ALTER TABLE nanocloud_session_input ADD COLUMN IF NOT EXISTS request_id TEXT",
    "CREATE UNIQUE INDEX IF NOT EXISTS nanocloud_session_input_request ON nanocloud_session_input (session, request_id) WHERE request_id IS NOT NULL",
    "ALTER TABLE nanocloud_session_input ADD COLUMN IF NOT EXISTS started_ms BIGINT",
    "ALTER TABLE nanocloud_session_input ADD COLUMN IF NOT EXISTS ended_ms BIGINT",
    "ALTER TABLE nanocloud_session_input ADD COLUMN IF NOT EXISTS final_message TEXT",
    "ALTER TABLE nanocloud_session_input ADD COLUMN IF NOT EXISTS usage TEXT",
];
pub const CHECK: &str = "SELECT CAST(count(*) AS TEXT) FROM nanocloud_automation_run r JOIN nanocloud_automation a ON a.id = r.automation JOIN nanocloud_session_input i ON i.session = r.session JOIN nanocloud_session s ON s.id = i.session WHERE a.paused AND i.error IS NULL AND i.request_id IS NULL AND i.started_ms IS NULL AND i.ended_ms IS NULL AND i.final_message IS NULL AND i.usage IS NULL AND s.title IS NULL AND s.thinking IS NULL AND s.instructions IS NULL AND s.deleted_ms IS NULL AND s.idempotency IS NULL AND false";

macro_rules! session_columns {
    () => {
        "SELECT s.id, s.scope, s.harness, s.model, CAST(s.created_ms AS TEXT), CAST(s.epoch AS TEXT), coalesce(s.node, ''), CAST(s.turns AS TEXT), CAST(s.events AS TEXT), coalesce((SELECT max(i.state) FROM nanocloud_session_input i WHERE i.session = s.id AND i.state IN ('queued', 'started')), (SELECT CASE WHEN i.state = 'failed' THEN 'failed' ELSE 'idle' END FROM nanocloud_session_input i WHERE i.session = s.id ORDER BY i.turn DESC LIMIT 1), 'idle'), coalesce((SELECT i.error FROM nanocloud_session_input i WHERE i.session = s.id ORDER BY i.turn DESC LIMIT 1), ''), coalesce(s.title, ''), coalesce(s.thinking, ''), coalesce(CAST(s.deleted_ms AS TEXT), ''), u.counted, u.input, u.cached, u.output, u.reasoning, u.cost FROM nanocloud_session s LEFT JOIN LATERAL (SELECT CAST(count(i.usage) AS TEXT) AS counted, CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'input_tokens' AS BIGINT)), 0) AS TEXT) AS input, CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'cached_input_tokens' AS BIGINT)), 0) AS TEXT) AS cached, CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'output_tokens' AS BIGINT)), 0) AS TEXT) AS output, CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'reasoning_output_tokens' AS BIGINT)), 0) AS TEXT) AS reasoning, coalesce(CAST(sum(CAST(i.usage::jsonb ->> 'cost_nano_usd' AS BIGINT)) AS TEXT), '') AS cost FROM nanocloud_session_input i WHERE i.session = s.id) u ON TRUE"
    };
}
pub(crate) use session_columns;
pub(crate) const SESSION_ONE: &str = concat!(session_columns!(), " WHERE s.id = $1::text");
const CANCEL: &str = "UPDATE nanocloud_session_input SET cancel = TRUE WHERE session = $1::text AND state IN ('queued', 'started') RETURNING CAST(turn AS TEXT)";
pub(crate) const EVENTS: &str = "SELECT CAST(seq AS TEXT), CAST(at_ms AS TEXT), CAST(turn AS TEXT), kind, data FROM nanocloud_session_event WHERE session = $1::text AND seq > CAST($2::text AS BIGINT) ORDER BY nanocloud_session_event.seq LIMIT CAST($3::text AS BIGINT)";
const LOADED: &str = "SELECT harness, model, summary, coalesce(thinking, ''), coalesce(instructions, '') FROM nanocloud_session WHERE id = $1::text AND epoch = CAST($2::text AS BIGINT)";
const SUMMARY: &str = "UPDATE nanocloud_session SET summary = $3::text WHERE id = $1::text AND epoch = CAST($2::text AS BIGINT) RETURNING id";
const NEXT_INPUT: &str = "SELECT CAST(turn AS TEXT), prompt, state, CASE WHEN cancel THEN '1' ELSE '0' END, origin FROM nanocloud_session_input WHERE session = $1::text AND state IN ('queued', 'started') ORDER BY nanocloud_session_input.turn LIMIT 1";
const CANCELLED: &str = "SELECT CASE WHEN cancel THEN '1' ELSE '0' END FROM nanocloud_session_input WHERE session = $1::text AND turn = CAST($2::text AS BIGINT)";
const SETTLE: &str = "UPDATE nanocloud_session_input SET state = $4::text, error = NULLIF($5::text, ''), started_ms = CASE WHEN $4::text = 'started' THEN coalesce(started_ms, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)) ELSE started_ms END, ended_ms = CASE WHEN $4::text IN ('done', 'failed', 'cancelled') THEN CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) ELSE ended_ms END, final_message = coalesce(NULLIF($6::text, ''), final_message), usage = coalesce(NULLIF($7::text, ''), usage) WHERE session = $1::text AND turn = CAST($3::text AS BIGINT) AND EXISTS (SELECT 1 FROM nanocloud_session s WHERE s.id = $1::text AND s.epoch = CAST($2::text AS BIGINT)) RETURNING state";
const FAIL_OPEN: &str = "UPDATE nanocloud_session_input SET state = 'failed', error = $3::text, ended_ms = CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) WHERE session = $1::text AND state IN ('queued', 'started') AND EXISTS (SELECT 1 FROM nanocloud_session s WHERE s.id = $1::text AND s.epoch = CAST($2::text AS BIGINT)) RETURNING CAST(turn AS TEXT)";
const AUTOMATION_NEW: &str = "WITH s AS (INSERT INTO nanocloud_session (id, scope, part, harness, model, created_ms) VALUES (uuidv7()::text, $1::text, CAST($2::text AS INTEGER), $3::text, $4::text, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)) RETURNING id) INSERT INTO nanocloud_automation (id, scope, part, session, prompt, cron, next_ms, hook, created_ms) SELECT substr(md5(random()::text || 'automation' || clock_timestamp()::text), 1, 20), $1::text, CAST($2::text AS INTEGER), s.id, $5::text, NULLIF($6::text, ''), CAST(NULLIF($7::text, '') AS BIGINT), substr(md5(random()::text || 'hook' || clock_timestamp()::text), 1, 32), CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) FROM s RETURNING id, session, hook";
const AUTOMATIONS: &str = "SELECT a.id, a.session, a.prompt, coalesce(a.cron, ''), coalesce(CAST(a.next_ms AS TEXT), ''), a.hook, CASE WHEN a.paused THEN '1' ELSE '0' END, coalesce(CAST(l.fired_at_ms AS TEXT), ''), coalesce(CAST(l.turn AS TEXT), ''), coalesce(i.state, ''), CASE WHEN i.cancel THEN '1' ELSE '0' END FROM nanocloud_automation a LEFT JOIN LATERAL (SELECT r.session, r.turn, r.fired_at_ms FROM nanocloud_automation_run r WHERE r.automation = a.id ORDER BY r.fired_at_ms DESC, r.turn DESC LIMIT 1) l ON TRUE LEFT JOIN nanocloud_session_input i ON i.session = l.session AND i.turn = l.turn WHERE a.scope = $1::text AND a.deleted = FALSE ORDER BY a.created_ms LIMIT CAST($2::text AS BIGINT)";
const AUTOMATION_CRON: &str =
    "SELECT coalesce(cron, '') FROM nanocloud_automation WHERE id = $1::text AND deleted = FALSE";
const AUTOMATION_PAUSE: &str = "UPDATE nanocloud_automation SET paused = TRUE WHERE id = $1::text AND deleted = FALSE RETURNING id";
const AUTOMATION_RESUME: &str = "UPDATE nanocloud_automation SET paused = FALSE, next_ms = CAST(NULLIF($2::text, '') AS BIGINT) WHERE id = $1::text AND deleted = FALSE RETURNING id";
const AUTOMATION_RUNS: &str = "SELECT CAST(r.fired_at_ms AS TEXT), r.session, CAST(r.turn AS TEXT), r.origin, coalesce(i.state, ''), CASE WHEN i.cancel THEN '1' ELSE '0' END, coalesce(i.error, '') FROM nanocloud_automation_run r LEFT JOIN nanocloud_session_input i ON i.session = r.session AND i.turn = r.turn WHERE r.automation = $1::text ORDER BY r.fired_at_ms DESC, r.turn DESC LIMIT CAST($2::text AS BIGINT)";
const HOOK_PAUSED: &str = "SELECT id FROM nanocloud_automation WHERE hook = $1::text AND deleted = FALSE AND paused = TRUE";
const AUTOMATION_DELETE: &str = "UPDATE nanocloud_automation SET deleted = TRUE WHERE id = $1::text AND deleted = FALSE RETURNING id";
const RUN_BY_ID: &str = "WITH a AS (SELECT id, session, prompt FROM nanocloud_automation WHERE id = $1::text AND deleted = FALSE), t AS (UPDATE nanocloud_session SET turns = turns + 1 WHERE id = (SELECT session FROM a) RETURNING id, turns), i AS (INSERT INTO nanocloud_session_input (session, turn, prompt, created_ms, state, origin) SELECT t.id, t.turns, (SELECT prompt FROM a) || $2::text, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), 'queued', $3::text FROM t RETURNING session, turn, created_ms), r AS (INSERT INTO nanocloud_automation_run (automation, session, turn, fired_at_ms, origin) SELECT (SELECT id FROM a), i.session, i.turn, i.created_ms, $3::text FROM i) SELECT i.session, CAST(i.turn AS TEXT) FROM i";
const RUN_BY_HOOK: &str = "WITH a AS (SELECT id, session, prompt FROM nanocloud_automation WHERE hook = $1::text AND deleted = FALSE AND paused = FALSE), t AS (UPDATE nanocloud_session SET turns = turns + 1 WHERE id = (SELECT session FROM a) RETURNING id, turns), i AS (INSERT INTO nanocloud_session_input (session, turn, prompt, created_ms, state, origin) SELECT t.id, t.turns, (SELECT prompt FROM a) || $2::text, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), 'queued', $3::text FROM t RETURNING session, turn, created_ms), r AS (INSERT INTO nanocloud_automation_run (automation, session, turn, fired_at_ms, origin) SELECT (SELECT id FROM a), i.session, i.turn, i.created_ms, $3::text FROM i) SELECT i.session, CAST(i.turn AS TEXT) FROM i";
const DUE: &str = "SELECT id, cron, CAST(next_ms AS TEXT), CAST(CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) AS TEXT) FROM nanocloud_automation WHERE deleted = FALSE AND paused = FALSE AND cron IS NOT NULL AND next_ms <= CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) AND CAST(part AS TEXT) = ANY(string_to_array($1::text, ',')) ORDER BY nanocloud_automation.next_ms LIMIT CAST($2::text AS BIGINT)";
const FIRE: &str = "WITH a AS (UPDATE nanocloud_automation SET next_ms = CAST($3::text AS BIGINT) WHERE id = $1::text AND next_ms = CAST($2::text AS BIGINT) AND deleted = FALSE AND paused = FALSE RETURNING id, session, prompt), t AS (UPDATE nanocloud_session SET turns = turns + 1 WHERE id = (SELECT session FROM a) RETURNING id, turns), i AS (INSERT INTO nanocloud_session_input (session, turn, prompt, created_ms, state, origin) SELECT t.id, t.turns, (SELECT prompt FROM a), CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), 'queued', 'cron' FROM t RETURNING session, turn, created_ms), r AS (INSERT INTO nanocloud_automation_run (automation, session, turn, fired_at_ms, origin) SELECT (SELECT id FROM a), i.session, i.turn, i.created_ms, 'cron' FROM i) SELECT i.session, CAST(i.turn AS TEXT) FROM i";
const CREDENTIAL: &str =
    "SELECT CAST(revision AS TEXT), payload FROM nanocloud_credential WHERE name = $1::text";
const CREDENTIAL_FIRST: &str = "INSERT INTO nanocloud_credential (name, revision, payload) VALUES ($1::text, 1, $2::text) ON CONFLICT (name) DO NOTHING RETURNING CAST(revision AS TEXT)";
const CREDENTIAL_NEXT: &str = "UPDATE nanocloud_credential SET revision = revision + 1, payload = $3::text WHERE name = $1::text AND revision = CAST($2::text AS BIGINT) RETURNING CAST(revision AS TEXT)";

pub struct Settings {
    pub credentials: Option<PathBuf>,
    pub stream_ms_max: u64,
    pub keepalive_ms: u64,
    pub tick_ms: u64,
    pub rest_ms: u64,
    pub idle_ms: u64,
    pub drivers_max: usize,
    pub tool_bytes: usize,
    pub event_bytes: usize,
    pub wait_ms_max: u64,
    pub page_rows: usize,
    pub fires_max: usize,
    pub harness: String,
    pub models: Vec<(String, String)>,
}

#[derive(Clone)]
struct Route {
    scope: String,
    lease: u64,
    host: Arc<dyn Host>,
}

type Routes = Arc<Atom<BTreeMap<String, Route>>>;

pub(crate) type Logins = BTreeMap<&'static str, Result<(), String>>;

pub struct Engine {
    pub(crate) settings: Settings,
    pub(crate) sql: Arc<PgSql>,
    runtime: Option<Nanocode>,
    pub(crate) logins: Logins,
    pub(crate) pi_providers: Vec<&'static str>,
    logs: GateLogs,
    routes: Routes,
    me: String,
}

struct Routed {
    routes: Routes,
    id: String,
}

impl Drop for Routed {
    fn drop(&mut self) {
        self.routes.update(|routes| routes.remove(&self.id));
    }
}

struct Live(Agent, Option<SubagentControl>);

impl sessions::Stop for Live {
    fn stop(&self) -> Boxed<'static, ()> {
        let (agent, control) = (self.0.clone(), self.1.clone());
        Box::pin(async move {
            if let Some(control) = control {
                control.cancel_all(agent.session_id()).await;
            }
            if let Err(error) = agent.shutdown().await {
                eprintln!(
                    "nanocloud: session {} shutdown: {error}",
                    agent.session_id()
                );
            }
        })
    }

    fn leave(&self) -> Boxed<'static, ()> {
        let (agent, control) = (self.0.clone(), self.1.clone());
        Box::pin(async move {
            if let Some(control) = control {
                control.cancel_all(agent.session_id()).await;
            }
            if let Err(error) = agent.disconnect().await {
                eprintln!(
                    "nanocloud: session {} disconnect: {error}",
                    agent.session_id()
                );
            }
        })
    }
}

struct Shell {
    routes: Routes,
    budget: usize,
}

impl FunctionHandler for Shell {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        input: Value,
        context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<Value, String>> {
        let session = context.session_id().to_owned();
        Box::pin(async move {
            let script = input
                .get("script")
                .and_then(Value::as_str)
                .ok_or("sandbox_shell needs a script string")?;
            let route = self
                .routes
                .read(|routes| routes.get(&session).cloned())
                .ok_or("this session no longer holds its sandbox")?;
            let (exit, output) = route
                .host
                .run(&route.scope, route.lease, script, self.budget)
                .await?;
            Ok(json!({ "exit": exit, "output": output }))
        })
    }
}

pub(crate) fn cell(row: &[Option<String>], index: usize) -> Result<&str, StoreError> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or_else(|| StoreError::Backend(format!("row lacks column {index}")))
}

pub(crate) fn number(row: &[Option<String>], index: usize) -> Result<u64, StoreError> {
    cell(row, index)?
        .parse()
        .map_err(|_| StoreError::Backend(format!("column {index} is not a number")))
}

pub(crate) async fn one(
    sql: &dyn Sql,
    name: &'static str,
    statement: &'static str,
    params: &[&str],
) -> Result<Vec<Vec<Option<String>>>, StoreError> {
    let mut answers = sql
        .transaction(
            name,
            &[SqlStatement {
                sql: statement,
                params: params.to_vec(),
            }],
        )
        .await?;
    Ok(answers.pop().unwrap_or_default())
}

pub(crate) struct Credentials {
    sql: Arc<PgSql>,
    http: nanocode_http::Client,
}

impl Credentials {
    pub(crate) async fn load(&self, key: &str) -> Result<(u64, Option<String>), StoreError> {
        let rows = one(&*self.sql, "nanocloud_credential", CREDENTIAL, &[key]).await?;
        match rows.first() {
            Some(row) => Ok((number(row, 0)?, Some(cell(row, 1)?.to_owned()))),
            None => Ok((0, None)),
        }
    }

    pub(crate) async fn swap(
        &self,
        key: &str,
        expected: u64,
        payload: &str,
    ) -> Result<Result<u64, u64>, StoreError> {
        let rows = if expected == 0 {
            one(
                &*self.sql,
                "nanocloud_credential_first",
                CREDENTIAL_FIRST,
                &[key, payload],
            )
            .await?
        } else {
            let expected = expected.to_string();
            one(
                &*self.sql,
                "nanocloud_credential_next",
                CREDENTIAL_NEXT,
                &[key, &expected, payload],
            )
            .await?
        };
        match rows.first() {
            Some(row) => Ok(Ok(number(row, 0)?)),
            None => Ok(Err(self.load(key).await?.0)),
        }
    }
}

impl ClaudeSubscriptionHost for Credentials {
    fn load<'a>(
        &'a self,
        key: &'a str,
    ) -> ClaudeAuthFuture<'a, Result<ClaudeSubscriptionStoreValue, ClaudeSubscriptionHostError>>
    {
        Box::pin(async move {
            let (revision, payload) = Credentials::load(self, key)
                .await
                .map_err(|_| ClaudeSubscriptionHostError)?;
            Ok(ClaudeSubscriptionStoreValue { revision, payload })
        })
    }

    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        expected_revision: u64,
        payload: &'a str,
    ) -> ClaudeAuthFuture<'a, Result<ClaudeSubscriptionCommit, ClaudeSubscriptionHostError>> {
        Box::pin(async move {
            match self.swap(key, expected_revision, payload).await {
                Ok(Ok(revision)) => Ok(ClaudeSubscriptionCommit::Committed(revision)),
                Ok(Err(revision)) => Ok(ClaudeSubscriptionCommit::Conflict(revision)),
                Err(_) => Err(ClaudeSubscriptionHostError),
            }
        })
    }

    fn request(
        &self,
        request: ClaudeSubscriptionHttpRequest,
    ) -> ClaudeAuthFuture<'_, Result<ClaudeSubscriptionHttpResponse, ClaudeSubscriptionHostError>>
    {
        Box::pin(async move {
            request
                .send(&self.http)
                .await
                .map_err(|_| ClaudeSubscriptionHostError)
        })
    }
}

struct CodexCredentials(Arc<Credentials>);

impl ChatGptSubscriptionHost for CodexCredentials {
    fn load<'a>(
        &'a self,
        key: &'a str,
    ) -> SubscriptionFuture<'a, Result<SubscriptionStoreValue, SubscriptionHostError>> {
        Box::pin(async move {
            let (revision, payload) = self
                .0
                .load(key)
                .await
                .map_err(|error| SubscriptionHostError::new(error.to_string()))?;
            Ok(SubscriptionStoreValue { revision, payload })
        })
    }

    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        expected_revision: u64,
        payload: &'a str,
    ) -> SubscriptionFuture<'a, Result<SubscriptionCommit, SubscriptionHostError>> {
        Box::pin(async move {
            match self.0.swap(key, expected_revision, payload).await {
                Ok(Ok(revision)) => Ok(SubscriptionCommit::Committed(revision)),
                Ok(Err(revision)) => Ok(SubscriptionCommit::Conflict(revision)),
                Err(error) => Err(SubscriptionHostError::new(error.to_string())),
            }
        })
    }

    fn request<'a>(
        &'a self,
        request: SubscriptionHttpRequest,
    ) -> SubscriptionFuture<'a, Result<SubscriptionHttpResponse, SubscriptionHostError>> {
        Box::pin(async move {
            request
                .send(&self.0.http, AUTH_TIMEOUT)
                .await
                .map_err(|error| SubscriptionHostError::new(error.to_string()))
        })
    }
}

pub(crate) fn read_json(dir: Option<&PathBuf>, name: &str) -> Result<Option<Value>, String> {
    let Some(dir) = dir else {
        return Ok(None);
    };
    let path = dir.join(name);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| format!("{}: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}

fn claude_envelope(credentials: &Value) -> Result<String, String> {
    let oauth = credentials
        .get("claudeAiOauth")
        .ok_or("claude.json lacks claudeAiOauth")?;
    let field = |name: &str| {
        oauth
            .get(name)
            .cloned()
            .ok_or_else(|| format!("claude.json lacks claudeAiOauth.{name}"))
    };
    let config = serde_json::to_vec(&ClaudeSubscriptionConfig::default())
        .map_err(|error| format!("claude config: {error}"))?;
    let binding = nanocode_sys::base64::URL_SAFE_NO_PAD
        .encode(nanocode_digest::Sha256::digest(&config).as_ref());
    let envelope = json!({
        "version": ENVELOPE_VERSION,
        "binding": binding,
        "state": {
            "kind": "Validating",
            "token": {
                "access": field("accessToken")?,
                "refresh": field("refreshToken")?,
                "expires_at": field("expiresAt")?,
                "scopes": field("scopes")?,
                "refresh_expires_at": null,
                "expected_account": null,
                "expected_organization": null,
            },
            "prior": null,
        },
    });
    serde_json::to_string(&envelope).map_err(|error| format!("claude envelope: {error}"))
}

fn codex_seed(auth: &Value) -> Result<ChatGptCredentialSeed, String> {
    let tokens = auth.get("tokens").ok_or("codex.json lacks tokens")?;
    let field = |name: &str| {
        tokens
            .get(name)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("codex.json lacks tokens.{name}"))
    };
    Ok(ChatGptCredentialSeed::new(
        field("access_token")?,
        field("refresh_token")?,
        field("account_id")?,
        false,
    ))
}

async fn codex_client(
    credentials: Arc<Credentials>,
    seed: Option<ChatGptCredentialSeed>,
) -> Result<OpenAi, String> {
    let codex = ChatGptSubscription::open(CodexCredentials(credentials), CODEX_KEY, seed)
        .await
        .map_err(|error| format!("Codex login unusable: {error}"))?;
    let auth = codex
        .authorization()
        .await
        .map_err(|error| format!("Codex login unusable: {error}"))?;
    OpenAi::builder(auth)
        .build()
        .map_err(|error| format!("openai client: {error}"))
}

const fn permanent(error: &NanocodeError) -> bool {
    matches!(
        error,
        NanocodeError::InvalidRequest(_)
            | NanocodeError::InvalidCheckpoint(_)
            | NanocodeError::CheckpointFamilyMismatch { .. }
            | NanocodeError::CheckpointLineageMismatch
            | NanocodeError::ReplayedCheckpointUnavailable
            | NanocodeError::UnsupportedCapability { .. }
    )
}

fn reopens(error: &NanocodeError) -> bool {
    match error {
        NanocodeError::AgentStopped
        | NanocodeError::TurnStopped
        | NanocodeError::ExecutionPolicyOwnerStopped => true,
        NanocodeError::Backend { source, .. } => {
            source.downcast_ref::<StoreError>().is_some_and(|store| {
                !matches!(
                    store,
                    StoreError::UnsupportedFormat { .. }
                        | StoreError::SchemaBehind { .. }
                        | StoreError::Compacted { .. }
                )
            })
        }
        _ => error
            .execution_policy_disposition()
            .is_some_and(|disposition| disposition != ExecutionPolicyDisposition::Fatal),
    }
}

impl Engine {
    pub async fn open(
        settings: Settings,
        sql: Arc<PgSql>,
        me: String,
        output_bytes: usize,
    ) -> Result<Arc<Self>, String> {
        let gates = nanocode_gatelog::SqlGates::log(Arc::clone(&sql))
            .await
            .map_err(|error| format!("gate log: {error}"))?;
        let (store, logs) = nanocode_agent_host::gate_sessions(
            Arc::new(gates),
            Arc::new(ClaudeExtract::new(Vec::new())),
        );
        let store = nanocode_agent::session_store::<Defaults, _>(store)
            .map_err(|error| format!("session store: {error}"))?;
        let credentials = Arc::new(Credentials {
            sql: Arc::clone(&sql),
            http: nanocode_http::client(),
        });
        if let Some(claude) = read_json(settings.credentials.as_ref(), "claude.json")? {
            let (revision, payload) = credentials
                .load(CLAUDE_KEY)
                .await
                .map_err(|error| format!("credentials: {error}"))?;
            if revision == 0 && payload.is_none() {
                let envelope = claude_envelope(&claude)?;
                let seeded = credentials
                    .swap(CLAUDE_KEY, 0, &envelope)
                    .await
                    .map_err(|error| format!("credentials: {error}"))?;
                eprintln!("nanocloud: claude credentials seeded={}", seeded.is_ok());
            }
        }
        let claude_stored = credentials
            .load(CLAUDE_KEY)
            .await
            .map_err(|error| format!("credentials: {error}"))?
            .1
            .is_some();
        let claude_api = backends::claude_api(&credentials, settings.credentials.as_ref()).await?;
        let claude = if let Some(client) = claude_api {
            Ok(client)
        } else if claude_stored {
            let subscription = ClaudeSubscription::new(
                Arc::clone(&credentials) as Arc<dyn ClaudeSubscriptionHost>,
                CLAUDE_KEY,
                ClaudeSubscriptionConfig::default(),
            )
            .map_err(|error| format!("claude subscription: {error}"))?;
            Ok(ClaudeClient::subscription(
                ClaudeClient::http_client(),
                Arc::new(subscription),
            ))
        } else {
            Err("no Claude login: put Claude Code's .credentials.json at claude.json, or {\"ANTHROPIC_API_KEY\": ...} at claude_api.json, in the credentials directory".to_owned())
        };
        let seed = read_json(settings.credentials.as_ref(), "codex.json")?
            .map(|auth| codex_seed(&auth))
            .transpose()?;
        let codex_stored = credentials
            .load(CODEX_KEY)
            .await
            .map_err(|error| format!("credentials: {error}"))?
            .1
            .is_some();
        let openai = if seed.is_some() || codex_stored {
            codex_client(Arc::clone(&credentials), seed).await
        } else {
            Err(
                "no Codex login: put Codex's auth.json at codex.json in the credentials directory"
                    .to_owned(),
            )
        };
        let backends::Opened {
            antigravity,
            pi,
            pi_providers,
        } = backends::open(&credentials, settings.credentials.as_ref()).await?;
        let mut logins = Logins::new();
        logins.insert(
            CLAUDE_KEY,
            claude.as_ref().map(|_| ()).map_err(Clone::clone),
        );
        logins.insert(CODEX_KEY, openai.as_ref().map(|_| ()).map_err(Clone::clone));
        logins.insert(
            backends::ANTIGRAVITY,
            antigravity.as_ref().map(|_| ()).map_err(Clone::clone),
        );
        logins.insert(backends::PI, pi.as_ref().map(|_| ()).map_err(Clone::clone));
        for (name, login) in &logins {
            match login {
                Ok(()) => eprintln!("nanocloud: {name} login ready"),
                Err(error) => eprintln!("nanocloud: {name} sessions will fail: {error}"),
            }
        }
        let routes: Routes = Arc::new(Atom::new(BTreeMap::new()));
        let shell = FunctionTool::new(
            SHELL_TOOL,
            "Run a shell script in this session's sandbox. The working directory /work persists across calls and across the sessions of the same scope. Returns the exit code and the combined output, cut to the output budget.",
            json!({
                "type": "object",
                "properties": { "script": { "type": "string", "description": "The shell script to run." } },
                "required": ["script"],
                "additionalProperties": false,
            }),
            Arc::new(Shell {
                routes: Arc::clone(&routes),
                budget: settings.tool_bytes.min(output_bytes),
            }),
        );
        let tools = Tools::builder()
            .workspace(false)
            .web_search(false)
            .tool(shell)
            .build()
            .map_err(|error| format!("tools: {error}"))?;
        let runtime = match (claude, openai, antigravity, pi) {
            (Err(_), Err(_), Err(_), Err(_)) => None,
            (claude, openai, antigravity, pi) => {
                let mut builder = Nanocode::builder();
                if let Ok(claude) = claude {
                    builder = builder.claude(
                        ClaudeHarness::new(claude)
                            .direct_tools_for(|_| true)
                            .direct_subagents(true),
                    );
                }
                if let Ok(openai) = openai {
                    builder = builder.openai(CodexHarness::new(openai));
                }
                if let Ok(antigravity) = antigravity {
                    builder = builder.harness(antigravity);
                }
                if let Ok(pi) = pi {
                    builder = builder.harness(pi);
                }
                Some(
                    builder
                        .tools(tools)
                        .without_cua()
                        .runner_management(false)
                        .without_subagent_continuation()
                        .thinking(Thinking::Low)
                        .durability(store.clone())
                        .gate_turns(Arc::clone(logs.facts()))
                        .build_async()
                        .await
                        .map_err(|error| format!("runtime: {error}"))?,
                )
            }
        };
        Ok(Arc::new(Self {
            settings,
            sql,
            runtime,
            logins,
            pi_providers,
            logs,
            routes,
            me,
        }))
    }

    async fn subagents_running(&self, id: &str) -> bool {
        match self.runtime.as_ref().and_then(Nanocode::subagents) {
            Some(control) => control.running(id).await.is_some(),
            None => false,
        }
    }

    pub(crate) fn live_subagents(&self, id: &str) -> Option<&SubagentControl> {
        if !self.routes.read(|routes| routes.contains_key(id)) {
            return None;
        }
        self.runtime.as_ref().and_then(Nanocode::subagents)
    }

    async fn emit(
        &self,
        claimed: &Claimed,
        turn: u64,
        kind: &str,
        data: &Value,
    ) -> Result<bool, String> {
        let mut text = data.to_string();
        if text.len() > self.settings.event_bytes {
            text = json!({ "omitted_bytes": text.len() }).to_string();
        }
        sessions::event(&*self.sql, claimed, turn, kind, &text)
            .await
            .map(|seq| seq.is_some())
            .map_err(|error| error.to_string())
    }

    async fn save_summary(&self, claimed: &Claimed) -> Result<bool, String> {
        let summary = GateStateStore::new(Arc::clone(self.logs.facts()))
            .read_summary(&claimed.id)
            .await
            .map_err(|error| format!("read summary: {error}"))?
            .ok_or("the opened session has no summary")?;
        let summary = serde_json::to_string(&summary).map_err(|error| error.to_string())?;
        let epoch = claimed.epoch.to_string();
        one(
            &*self.sql,
            "nanocloud_session_summary",
            SUMMARY,
            &[&claimed.id, &epoch, &summary],
        )
        .await
        .map(|rows| !rows.is_empty())
        .map_err(|error| error.to_string())
    }

    async fn settle(
        &self,
        claimed: &Claimed,
        turn: u64,
        state: &str,
        error: &str,
        message: &str,
        usage: &str,
    ) -> Result<bool, String> {
        let (epoch, turn) = (claimed.epoch.to_string(), turn.to_string());
        one(
            &*self.sql,
            "nanocloud_input_settle",
            SETTLE,
            &[&claimed.id, &epoch, &turn, state, error, message, usage],
        )
        .await
        .map(|rows| !rows.is_empty())
        .map_err(|error| error.to_string())
    }

    async fn cancelled(&self, id: &str, turn: u64) -> Result<bool, String> {
        let turn = turn.to_string();
        let rows = one(
            &*self.sql,
            "nanocloud_input_cancelled",
            CANCELLED,
            &[id, &turn],
        )
        .await
        .map_err(|error| error.to_string())?;
        Ok(rows
            .first()
            .and_then(|row| row.first())
            .and_then(Option::as_deref)
            == Some("1"))
    }

    async fn fail(&self, claimed: &Claimed, error: String) -> Result<(), String> {
        eprintln!("nanocloud: session {} cannot open: {error}", claimed.id);
        if !self
            .emit(claimed, 0, "session.failed", &json!({ "error": error }))
            .await?
        {
            return Ok(());
        }
        let epoch = claimed.epoch.to_string();
        let turns = one(
            &*self.sql,
            "nanocloud_input_fail",
            FAIL_OPEN,
            &[&claimed.id, &epoch, &error],
        )
        .await
        .map_err(|error| error.to_string())?;
        for row in &turns {
            let turn = number(row, 0).map_err(|error| error.to_string())?;
            if !self
                .emit(claimed, turn, "turn.failed", &json!({ "error": error }))
                .await?
            {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn driving(self: Arc<Self>, host: Arc<dyn Host>, claimed: Claimed) -> Result<(), String> {
        let epoch = claimed.epoch.to_string();
        let rows = one(
            &*self.sql,
            "nanocloud_session_load",
            LOADED,
            &[&claimed.id, &epoch],
        )
        .await
        .map_err(|error| error.to_string())?;
        let Some(row) = rows.first() else {
            return Ok(());
        };
        let harness = cell(row, 0).map_err(|error| error.to_string())?.to_owned();
        let model = cell(row, 1).map_err(|error| error.to_string())?.to_owned();
        let summary = row.get(2).cloned().flatten();
        let thinking = cell(row, 3).map_err(|error| error.to_string())?.to_owned();
        let instructions = cell(row, 4).map_err(|error| error.to_string())?.to_owned();
        let family = HarnessFamily::new(harness.as_str());
        let login = self
            .logins
            .get(harness.as_str())
            .cloned()
            .unwrap_or_else(|| {
                Err(format!(
                    "this server runs {} sessions, not {harness}",
                    backends::NAMES.join(", ")
                ))
            });
        if let Err(error) = login {
            return self.fail(&claimed, error).await;
        }
        let Some(runtime) = self.runtime.as_ref() else {
            return self
                .fail(&claimed, "this server has no agent runtime".to_owned())
                .await;
        };
        self.routes.update(|routes| {
            routes.insert(
                claimed.id.clone(),
                Route {
                    scope: claimed.scope.clone(),
                    lease: claimed.lease,
                    host: Arc::clone(&host),
                },
            )
        });
        let _routed = Routed {
            routes: Arc::clone(&self.routes),
            id: claimed.id.clone(),
        };
        let resumed = self
            .logs
            .holds(&claimed.id)
            .await
            .map_err(|error| format!("gate log: {error}"))?;
        let opened = if resumed {
            let Some(summary) = summary else {
                return self
                    .fail(
                        &claimed,
                        "the gate log holds this session but no summary was saved".to_owned(),
                    )
                    .await;
            };
            let summary: StateSummary = match serde_json::from_str(&summary) {
                Ok(summary) => summary,
                Err(error) => return self.fail(&claimed, format!("saved summary: {error}")).await,
            };
            GateStateStore::new(Arc::clone(self.logs.facts()))
                .remember_summaries(vec![KnownSummary {
                    state_id: claimed.id.clone(),
                    revision: 0,
                    summary: Some(summary),
                }])
                .await
                .map_err(|error| format!("remember summary: {error}"))?;
            runtime.open_session(&claimed.id).await
        } else {
            let mut spawn = runtime
                .spawn()
                .session_id(claimed.id.clone())
                .harness_model(ModelSelection::new(family, model));
            if let Ok(thinking) = Thinking::from_str(&thinking) {
                spawn = spawn.thinking(thinking);
            }
            if !instructions.is_empty() {
                spawn = spawn.instructions(instructions);
            }
            spawn.build().await
        };
        let (agent, _events) = match opened {
            Ok(opened) => opened,
            Err(error) if permanent(&error) => {
                return self.fail(&claimed, format!("open session: {error}")).await;
            }
            Err(error) => return Err(format!("open session: {error}")),
        };
        let held = sessions::Held::new(Live(agent.clone(), runtime.subagents().cloned()));
        let served = self.serve(&claimed, &agent, resumed).await;
        held.leave(matches!(served, Ok(true))).await;
        served.map(drop)
    }

    async fn serve(&self, claimed: &Claimed, agent: &Agent, resumed: bool) -> Result<bool, String> {
        let claimed = claimed.clone();
        if !self.save_summary(&claimed).await? {
            return Ok(false);
        }
        let opened = json!({ "epoch": claimed.epoch, "part": claimed.part, "lease": claimed.lease, "node": self.me, "resumed": resumed });
        if !self.emit(&claimed, 0, "session.opened", &opened).await? {
            return Ok(false);
        }
        let mut idle = Instant::now();
        loop {
            let rows = one(
                &*self.sql,
                "nanocloud_input_next",
                NEXT_INPUT,
                &[&claimed.id],
            )
            .await
            .map_err(|error| error.to_string())?;
            let Some(row) = rows.first() else {
                let delegating = self.subagents_running(&claimed.id).await;
                claimed.turning.store(delegating, Ordering::Release);
                if idle.elapsed() >= Duration::from_millis(self.settings.idle_ms) && !delegating {
                    agent
                        .flush()
                        .await
                        .map_err(|error| format!("flush: {error}"))?;
                    let closed = json!({ "epoch": claimed.epoch });
                    return self.emit(&claimed, 0, "session.idle", &closed).await;
                }
                sessions::wait(self.settings.tick_ms).await;
                continue;
            };
            claimed.turning.store(true, Ordering::Release);
            let turn = number(row, 0).map_err(|error| error.to_string())?;
            let prompt = cell(row, 1).map_err(|error| error.to_string())?.to_owned();
            let started = cell(row, 2).map_err(|error| error.to_string())? == "started";
            let cancel = cell(row, 3).map_err(|error| error.to_string())? == "1";
            let origin = cell(row, 4).map_err(|error| error.to_string())?.to_owned();
            if cancel && !started {
                if !self
                    .emit(&claimed, turn, "turn.cancelled", &json!({}))
                    .await?
                    || !self.settle(&claimed, turn, "cancelled", "", "", "").await?
                {
                    return Ok(false);
                }
                continue;
            }
            let kind = if started {
                "turn.resumed"
            } else {
                "turn.started"
            };
            if !self
                .emit(
                    &claimed,
                    turn,
                    kind,
                    &json!({ "epoch": claimed.epoch, "prompt": prompt, "origin": origin }),
                )
                .await?
                || !self.settle(&claimed, turn, "started", "", "", "").await?
            {
                return Ok(false);
            }
            let request = PromptRequest::new(prompt).request_id(format!("{}-{turn}", claimed.id));
            let ended = match agent.prompt(request).await {
                Ok(running) => self.follow(&claimed, turn, running).await?,
                Err(error) => Err(error),
            };
            let ended = match ended {
                Ok(None) => return Ok(false),
                Ok(Some(finished)) => Ok(finished),
                Err(error) if reopens(&error) => {
                    return Err(format!("turn {turn} reopens the session: {error}"));
                }
                Err(error) => Err(error.to_string()),
            };
            let (kind, state, data, error, message, usage) = match ended {
                Ok((message, usage)) => (
                    "turn.done",
                    "done",
                    json!({ "final_message": message, "usage": usage }),
                    String::new(),
                    message,
                    usage.map(|usage| usage.to_string()).unwrap_or_default(),
                ),
                Err(error) => (
                    "turn.failed",
                    "failed",
                    json!({ "error": error }),
                    error,
                    String::new(),
                    String::new(),
                ),
            };
            if !self.emit(&claimed, turn, kind, &data).await?
                || !self
                    .settle(&claimed, turn, state, &error, &message, &usage)
                    .await?
                || !self.save_summary(&claimed).await?
            {
                return Ok(false);
            }
            idle = Instant::now();
        }
    }

    async fn follow(
        &self,
        claimed: &Claimed,
        turn: u64,
        running: Turn,
    ) -> Result<Result<Option<(String, Option<Value>)>, NanocodeError>, String> {
        let Turn {
            mut events,
            mut result,
            control,
            ..
        } = running;
        let tick = Duration::from_millis(DELTA_MS);
        let mut delta = String::new();
        let mut reasoning = String::new();
        let mut cancelling = false;
        let mut checked = Instant::now();
        let ended = loop {
            let polled = nanocode_executor::timeout(tick, &mut result).await;
            let mut forward = Vec::new();
            while let Some(event) = events.try_recv() {
                let payload: Value =
                    serde_json::from_str(event.payload.get()).unwrap_or(Value::Null);
                let text = payload
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match event.kind {
                    AgentEventKind::AssistantDelta => delta.push_str(text),
                    AgentEventKind::ReasoningSummaryDelta => reasoning.push_str(text),
                    AgentEventKind::ToolCall
                    | AgentEventKind::ToolResult
                    | AgentEventKind::RunError
                    | AgentEventKind::ModelCallCompleted
                    | AgentEventKind::AssistantMessage => {
                        let kind = serde_json::to_value(event.kind)
                            .ok()
                            .and_then(|kind| kind.as_str().map(str::to_owned))
                            .unwrap_or_default();
                        forward.push((kind, payload));
                    }
                    _ => {}
                }
            }
            for (buffer, kind) in [
                (&mut reasoning, "reasoning.delta"),
                (&mut delta, "assistant.delta"),
            ] {
                if !buffer.is_empty() {
                    let data = json!({ "text": std::mem::take(buffer) });
                    if !self.emit(claimed, turn, kind, &data).await? {
                        return Ok(Ok(None));
                    }
                }
            }
            for (kind, payload) in forward {
                if !self.emit(claimed, turn, &kind, &payload).await? {
                    return Ok(Ok(None));
                }
            }
            if let Ok(ended) = polled {
                break ended;
            }
            if !cancelling && checked.elapsed() >= Duration::from_millis(self.settings.tick_ms) {
                checked = Instant::now();
                if self.cancelled(&claimed.id, turn).await? {
                    cancelling = true;
                    control
                        .cancel()
                        .await
                        .map_err(|error| format!("cancel: {error}"))?;
                }
            }
        };
        Ok(ended.map(|result| {
            let usage = result.usage().map(|usage| {
                json!({
                    "input_tokens": usage.input_tokens(),
                    "cached_input_tokens": usage.cached_input_tokens(),
                    "cache_write_input_tokens": usage.cache_write_input_tokens(),
                    "output_tokens": usage.output_tokens(),
                    "reasoning_output_tokens": usage.reasoning_output_tokens(),
                    "total_tokens": usage.total_tokens(),
                    "cost_nano_usd": usage.estimated_cost().map(|cost| cost.amount().nano_usd()),
                })
            });
            Some((result.final_message().to_owned(), usage))
        }))
    }

    async fn api(
        &self,
        host: &dyn Host,
        request: &Request<'_>,
        out: &mut Out,
        sink: &mut Sink<'_>,
    ) -> Option<Result<u16, Fault>> {
        let (path, query) = request.path.split_once('?').unwrap_or((request.path, ""));
        let rest = path.trim_start_matches('/').strip_prefix("v1/")?;
        let segments: Vec<&str> = rest.split('/').collect();
        let answer = match (request.method, segments.as_slice()) {
            (Method::Get, ["models"]) => self.models(out),
            (Method::Post, ["chat", "completions"]) => {
                self.chat(host, request, query, out, sink).await
            }
            (Method::Get, ["backends"]) => self.backends(out),
            (Method::Get, ["scopes", scope, "files"]) => self.files(host, scope, query, out).await,
            (Method::Delete, ["scopes", scope, "files"]) => {
                self.remove_file(host, scope, query, out).await
            }
            (Method::Get, ["scopes", scope, "files", "content"]) => {
                self.read_file(host, scope, query, out).await
            }
            (Method::Post, ["scopes", scope, "files", "content"]) => {
                self.write_file(host, scope, request, query, out).await
            }
            (Method::Get, ["me"]) => self.me(out),
            (Method::Get, ["usage"]) => self.usage(query, out).await,
            (Method::Post, ["sessions"]) => self.open_session(host, request, out, sink).await,
            (Method::Get, ["sessions"]) => self.page(query, out).await,
            (Method::Get, ["sessions", id]) => self.show(id, out).await,
            (Method::Post, ["sessions", id]) => self.update(id, request, out).await,
            (Method::Delete, ["sessions", id]) | (Method::Post, ["sessions", id, "delete"]) => {
                self.remove(id, out).await
            }
            (Method::Post, ["sessions", id, "prompt" | "turns"]) => {
                self.turn(id, request, out, sink).await
            }
            (Method::Get, ["sessions", id, "turns"]) => self.turns(id, query, out).await,
            (Method::Get, ["sessions", id, "turns", turn]) => self.one_turn(id, turn, out).await,
            (Method::Post, ["sessions", id, "turns", turn, "cancel"]) => {
                self.cancel_turn(id, turn, out).await
            }
            (Method::Get, ["sessions", id, "usage"]) => self.session_usage(id, out).await,
            (Method::Get, ["sessions", id, "subagents"]) => {
                self.subagents(host, id, query, out).await
            }
            (Method::Get, ["sessions", id, "subagents", agent]) => {
                self.subagent(host, id, agent, out).await
            }
            (Method::Post, ["sessions", id, "subagents", agent, action]) => {
                self.steer_subagent(host, id, agent, action, request, out)
                    .await
            }
            (Method::Post, ["sessions", id, "cancel"]) => self.cancel(id, out).await,
            (Method::Get, ["sessions", id, "events"]) => {
                self.events_or_stream(id, query, request, out, sink).await
            }
            (Method::Post, ["automations"]) => self.automate(host, request, out).await,
            (Method::Get, ["automations"]) => self.automations(query, out).await,
            (Method::Post, ["automations", id, "delete"])
            | (Method::Delete, ["automations", id]) => self.delete(id, out).await,
            (Method::Post, ["automations", id, "pause"]) => self.pause(id, out).await,
            (Method::Post, ["automations", id, "resume"]) => self.resume(id, out).await,
            (Method::Get, ["automations", id, "runs"]) => self.runs(id, out).await,
            (Method::Post, ["automations", id, "run"]) => {
                self.fire(RUN_BY_ID, id, request, "manual", out).await
            }
            (Method::Post, ["hooks", hook]) => {
                self.fire(RUN_BY_HOOK, hook, request, "hook", out).await
            }
            _ => return None,
        };
        Some(answer)
    }

    pub(crate) async fn show(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let rows = self.query("nanocloud_session", SESSION_ONE, &[id]).await?;
        let row = rows.first().ok_or(Fault::Missing)?;
        reply(out, &session(row)?)
    }

    pub(crate) async fn cancel(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let rows = self
            .query("nanocloud_session_cancel", CANCEL, &[id])
            .await?;
        let turns = rows
            .iter()
            .map(|row| number(row, 0))
            .collect::<Result<Vec<_>, _>>()?;
        reply(out, &json!({ "id": id, "cancelled": turns }))
    }

    pub(crate) async fn events(&self, id: &str, query: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let after: u64 = parameter(query, "after")
            .map(|after| after.parse().map_err(|_| Fault::Bad("after")))
            .transpose()?
            .unwrap_or(0);
        let wait_ms: u64 = parameter(query, "wait_ms")
            .map(|wait| wait.parse().map_err(|_| Fault::Bad("wait_ms")))
            .transpose()?
            .unwrap_or(0);
        if wait_ms > self.settings.wait_ms_max {
            return Err(Fault::Bad("wait_ms"));
        }
        let (after_text, limit) = (after.to_string(), self.settings.page_rows.to_string());
        let started = Instant::now();
        let rows = loop {
            let rows = self
                .query(
                    "nanocloud_session_events",
                    EVENTS,
                    &[id, &after_text, &limit],
                )
                .await?;
            if !rows.is_empty() || started.elapsed() >= Duration::from_millis(wait_ms) {
                break rows;
            }
            sessions::wait(self.settings.tick_ms.min(wait_ms)).await;
        };
        out.clear();
        let room = out.capacity();
        let mut used = PAGE_SYNTAX_BYTES;
        let mut next = after;
        let mut page = String::from("{\"events\":[");
        for row in &rows {
            let (seq, at, turn, kind, data) = (
                number(row, 0)?,
                number(row, 1)?,
                number(row, 2)?,
                cell(row, 3)?,
                cell(row, 4)?,
            );
            let fits = used + EVENT_SYNTAX_BYTES + kind.len() + data.len() <= room;
            if !fits && next != after {
                break;
            }
            let omitted = format!("{{\"omitted_bytes\":{}}}", data.len());
            let data = if fits { data } else { omitted.as_str() };
            if next != after {
                page.push(',');
            }
            let entry = format!(
                "{{\"seq\":{seq},\"at_ms\":{at},\"turn\":{turn},\"kind\":{},\"data\":{data}}}",
                Value::from(kind)
            );
            used += entry.len() + 1;
            page.push_str(&entry);
            next = seq;
        }
        page.push_str("],\"next\":");
        page.push_str(&next.to_string());
        page.push('}');
        out.text(&page).map_err(|_| Fault::Large)?;
        Ok(200)
    }

    async fn automate(
        &self,
        host: &dyn Host,
        request: &Request<'_>,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        let parsed = parsed(request.body)?;
        let (scope, harness, model) = selection(host, &parsed, &self.pi_providers, &self.settings)?;
        let prompt = parsed
            .get("prompt")
            .and_then(Value::as_str)
            .filter(|prompt| !prompt.is_empty())
            .ok_or(Fault::Bad("prompt"))?;
        let cron = parsed
            .get("cron")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let next = if cron.is_empty() {
            String::new()
        } else {
            let schedule = Cron::parse(cron).ok_or(Fault::Bad("cron"))?;
            schedule
                .after(now_ms())
                .ok_or(Fault::Bad("cron"))?
                .to_string()
        };
        let part = host.partition(&scope).to_string();
        let rows = self
            .query(
                "nanocloud_automation_new",
                AUTOMATION_NEW,
                &[&scope, &part, &harness, &model, prompt, cron, &next],
            )
            .await?;
        let row = rows.first().ok_or(Fault::Store)?;
        reply(
            out,
            &json!({
                "id": cell(row, 0)?,
                "session": cell(row, 1)?,
                "hook": cell(row, 2)?,
                "cron": cron,
                "next_ms": next.parse::<u64>().ok(),
            }),
        )
    }

    async fn automations(&self, query: &str, out: &mut Out) -> Result<u16, Fault> {
        let scope = parameter(query, "scope").ok_or(Fault::Bad("scope"))?;
        let limit = self.settings.page_rows.to_string();
        let rows = self
            .query("nanocloud_automations", AUTOMATIONS, &[&scope, &limit])
            .await?;
        let listed = rows
            .iter()
            .map(|row| {
                let paused = cell(row, 6)? == "1";
                let last_run = match cell(row, 7)?.parse::<u64>() {
                    Ok(fired_at_ms) => json!({
                        "fired_at_ms": fired_at_ms,
                        "turn": number(row, 8)?,
                        "outcome": outcome(cell(row, 9)?, cell(row, 10)? == "1"),
                    }),
                    Err(_) => Value::Null,
                };
                Ok(json!({
                    "id": cell(row, 0)?,
                    "session": cell(row, 1)?,
                    "prompt": cell(row, 2)?,
                    "cron": cell(row, 3)?,
                    "next_ms": if paused { None } else { cell(row, 4)?.parse::<u64>().ok() },
                    "hook": cell(row, 5)?,
                    "paused": paused,
                    "last_run": last_run,
                }))
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        reply(out, &json!({ "automations": listed }))
    }

    async fn pause(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let rows = self
            .query("nanocloud_automation_pause", AUTOMATION_PAUSE, &[id])
            .await?;
        if rows.is_empty() {
            return Err(Fault::Missing);
        }
        reply(out, &json!({ "id": id, "paused": true, "next_ms": null }))
    }

    async fn resume(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let rows = self
            .query("nanocloud_automation_cron", AUTOMATION_CRON, &[id])
            .await?;
        let cron = rows
            .first()
            .map(|row| cell(row, 0))
            .transpose()?
            .ok_or(Fault::Missing)?;
        let next = if cron.is_empty() {
            String::new()
        } else {
            Cron::parse(cron)
                .and_then(|cron| cron.after(now_ms()))
                .ok_or(Fault::Bad("cron"))?
                .to_string()
        };
        let rows = self
            .query(
                "nanocloud_automation_resume",
                AUTOMATION_RESUME,
                &[id, &next],
            )
            .await?;
        if rows.is_empty() {
            return Err(Fault::Missing);
        }
        reply(
            out,
            &json!({ "id": id, "paused": false, "next_ms": next.parse::<u64>().ok() }),
        )
    }

    async fn runs(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let limit = self.settings.page_rows.to_string();
        let rows = self
            .query("nanocloud_automation_runs", AUTOMATION_RUNS, &[id, &limit])
            .await?;
        let runs = rows
            .iter()
            .map(|row| {
                let mut run = json!({
                    "fired_at_ms": number(row, 0)?,
                    "session": cell(row, 1)?,
                    "turn": number(row, 2)?,
                    "origin": cell(row, 3)?,
                    "outcome": outcome(cell(row, 4)?, cell(row, 5)? == "1"),
                });
                let error = cell(row, 6)?;
                if !error.is_empty() {
                    run["error"] = Value::from(error);
                }
                Ok(run)
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        reply(out, &json!({ "id": id, "runs": runs }))
    }

    async fn delete(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let rows = self
            .query("nanocloud_automation_delete", AUTOMATION_DELETE, &[id])
            .await?;
        if rows.is_empty() {
            return Err(Fault::Missing);
        }
        reply(out, &json!({ "id": id, "deleted": true }))
    }

    async fn fire(
        &self,
        statement: &'static str,
        key: &str,
        request: &Request<'_>,
        origin: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        identifier(key)?;
        let extra = if request.body.is_empty() {
            String::new()
        } else {
            let text = std::str::from_utf8(request.body).map_err(|_| Fault::Bad("body"))?;
            format!("\n\n{text}")
        };
        let rows = self
            .query(
                "nanocloud_automation_run",
                statement,
                &[key, &extra, origin],
            )
            .await?;
        let Some(row) = rows.first() else {
            if statement == RUN_BY_HOOK
                && !self
                    .query("nanocloud_hook_paused", HOOK_PAUSED, &[key])
                    .await?
                    .is_empty()
            {
                return Err(Fault::Conflict("paused"));
            }
            return Err(Fault::Missing);
        };
        reply(
            out,
            &json!({ "session": cell(row, 0)?, "turn": number(row, 1)? }),
        )
    }

    pub(crate) async fn query(
        &self,
        name: &'static str,
        statement: &'static str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, Fault> {
        one(&*self.sql, name, statement, params)
            .await
            .map_err(|error| {
                eprintln!("nanocloud: platform {name}: {error}");
                Fault::Store
            })
    }

    async fn due(&self, holding: &[(u32, u64)]) -> Result<(), StoreError> {
        if holding.is_empty() {
            return Ok(());
        }
        let parts = holding
            .iter()
            .map(|(part, _)| part.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let limit = self.settings.fires_max.to_string();
        let rows = one(
            &*self.sql,
            "nanocloud_automation_due",
            DUE,
            &[&parts, &limit],
        )
        .await?;
        for row in rows {
            let (id, cron, due, now) = (
                cell(&row, 0)?,
                cell(&row, 1)?,
                cell(&row, 2)?,
                number(&row, 3)?,
            );
            let Some(next) = Cron::parse(cron).and_then(|cron| cron.after(now)) else {
                eprintln!("nanocloud: automation {id} has an unusable cron {cron:?}");
                continue;
            };
            let next = next.to_string();
            let fired = one(
                &*self.sql,
                "nanocloud_automation_fire",
                FIRE,
                &[id, due, &next],
            )
            .await?;
            if let Some(row) = fired.first() {
                eprintln!(
                    "nanocloud: automation {id} fired turn {} of session {}, next at {next}",
                    cell(row, 1)?,
                    cell(row, 0)?
                );
            }
        }
        Ok(())
    }
}

pub(crate) enum Fault {
    Bad(&'static str),
    Conflict(&'static str),
    Missing,
    Store,
    Large,
    Unavailable,
    Hand,
    Moved,
    Subagent(String),
}

impl From<StoreError> for Fault {
    fn from(_: StoreError) -> Self {
        Self::Store
    }
}

pub(crate) fn answer(fault: Fault, out: &mut Out) -> u16 {
    out.clear();
    let (status, kind) = match fault {
        Fault::Bad(field) => (400, field),
        Fault::Conflict(kind) => (409, kind),
        Fault::Missing => (404, "not_found"),
        Fault::Store => (503, "store"),
        Fault::Large => (507, "response_bytes"),
        Fault::Unavailable => (503, "backend_unavailable"),
        Fault::Hand => (503, "hand"),
        Fault::Moved => (503, "not_owner"),
        Fault::Subagent(message) => {
            let refused = json!({ "error": "subagent", "message": message });
            if out.text(&refused.to_string()).is_ok() {
                return 409;
            }
            out.clear();
            (507, "response_bytes")
        }
    };
    if body::error(kind, out).is_err() {
        panic!("an error answer fits every output buffer");
    }
    status
}

pub(crate) fn reply(out: &mut Out, value: &Value) -> Result<u16, Fault> {
    out.clear();
    out.text(&value.to_string()).map_err(|_| Fault::Large)?;
    Ok(200)
}

pub(crate) fn parsed(bytes: &[u8]) -> Result<Value, Fault> {
    serde_json::from_slice(bytes).map_err(|_| Fault::Bad("body"))
}

pub(crate) fn selection(
    host: &dyn Host,
    parsed: &Value,
    pi_providers: &[&str],
    settings: &Settings,
) -> Result<(String, String, String), Fault> {
    let scope = parsed
        .get("scope")
        .and_then(Value::as_str)
        .filter(|scope| host.scope_valid(scope))
        .ok_or(Fault::Bad("scope"))?;
    let harness = parsed
        .get("harness")
        .and_then(Value::as_str)
        .unwrap_or(&settings.harness);
    if !backends::NAMES.contains(&harness) {
        return Err(Fault::Bad("harness"));
    }
    let model = match parsed.get("model").and_then(Value::as_str) {
        Some(model) => model.to_owned(),
        None => match settings.models.iter().find(|(named, _)| named == harness) {
            Some((_, model)) => model.clone(),
            None => backends::default_model(harness, pi_providers).ok_or(Fault::Bad("model"))?,
        },
    };
    if model.is_empty() || model.len() > ID_BYTES_MAX {
        return Err(Fault::Bad("model"));
    }
    if backends::strict(harness) {
        ModelSelection::new(HarnessFamily::new(harness), model.clone())
            .validate()
            .map_err(|_| Fault::Bad("model"))?;
    }
    Ok((scope.to_owned(), harness.to_owned(), model))
}

pub(crate) fn identifier(id: &str) -> Result<(), Fault> {
    if id.is_empty()
        || id.len() > ID_BYTES_MAX
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err(Fault::Bad("id"));
    }
    Ok(())
}

pub(crate) fn parameter(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then(|| decode(value))
    })
}

fn decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let byte = bytes[at];
        let hex = bytes
            .get(at + 1..at + 3)
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 16).ok());
        match (byte, hex) {
            (b'%', Some(value)) => {
                decoded.push(value);
                at += 3;
            }
            (b'+', _) => {
                decoded.push(b' ');
                at += 1;
            }
            _ => {
                decoded.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

pub(crate) fn outcome(state: &str, cancel: bool) -> &str {
    match (state, cancel) {
        ("started", false) => "running",
        ("queued" | "started", true) => "cancelling",
        ("", _) => "unknown",
        (other, _) => other,
    }
}

pub(crate) fn session(row: &[Option<String>]) -> Result<Value, Fault> {
    let state = match cell(row, 9)? {
        "started" => "running",
        other => other,
    };
    let error = cell(row, 10)?;
    let mut session = json!({
        "id": cell(row, 0)?,
        "scope": cell(row, 1)?,
        "harness": cell(row, 2)?,
        "model": cell(row, 3)?,
        "created_ms": number(row, 4)?,
        "epoch": number(row, 5)?,
        "node": cell(row, 6)?,
        "turns": number(row, 7)?,
        "events": number(row, 8)?,
        "state": state,
    });
    if state == "failed" && !error.is_empty() {
        session["error"] = Value::from(error);
    }
    let title = cell(row, 11)?;
    session["title"] = if title.is_empty() {
        Value::Null
    } else {
        Value::from(title)
    };
    let thinking = cell(row, 12)?;
    session["thinking"] = if thinking.is_empty() {
        Value::Null
    } else {
        Value::from(thinking)
    };
    session["deleted_ms"] = cell(row, 13)?.parse::<u64>().ok().into();
    session["usage"] = json!({
        "turns": number(row, 14)?,
        "input_tokens": number(row, 15)?,
        "cached_input_tokens": number(row, 16)?,
        "output_tokens": number(row, 17)?,
        "reasoning_output_tokens": number(row, 18)?,
        "cost_nano_usd": cell(row, 19)?.parse::<u64>().ok(),
    });
    Ok(session)
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

struct Cron {
    minutes: u64,
    hours: u64,
    days: u64,
    months: u64,
    weekdays: u64,
    days_any: bool,
    weekdays_any: bool,
}

fn field(text: &str, low: u64, high: u64) -> Option<(u64, bool)> {
    let mut set = 0u64;
    for item in text.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((range, step)) => (range, step.parse::<u64>().ok().filter(|step| *step > 0)?),
            None => (item, 1),
        };
        let (start, end) = if range == "*" {
            (low, high)
        } else if let Some((start, end)) = range.split_once('-') {
            (start.parse().ok()?, end.parse().ok()?)
        } else {
            let single = range.parse().ok()?;
            (single, if item.contains('/') { high } else { single })
        };
        if start < low || end > high || start > end {
            return None;
        }
        let mut value = start;
        while value <= end {
            set |= 1 << value;
            value += step;
        }
    }
    Some((set, text == "*"))
}

const fn civil(days: u64) -> (u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (month, day)
}

impl Cron {
    fn parse(text: &str) -> Option<Self> {
        let fields: Vec<&str> = text.split_whitespace().collect();
        let [minutes, hours, days, months, weekdays] = fields.as_slice() else {
            return None;
        };
        let (weekdays, weekdays_any) = field(weekdays, 0, 7)?;
        let weekdays = if weekdays & (1 << 7) == 0 {
            weekdays
        } else {
            (weekdays | 1) & 0x7f
        };
        let (days, days_any) = field(days, 1, 31)?;
        Some(Self {
            minutes: field(minutes, 0, 59)?.0,
            hours: field(hours, 0, 23)?.0,
            days,
            months: field(months, 1, 12)?.0,
            weekdays,
            days_any,
            weekdays_any,
        })
    }

    const fn day(&self, days: u64) -> bool {
        let (month, day) = civil(days);
        let weekday = (days + 4) % 7;
        let by_day = self.days & (1 << day) != 0;
        let by_weekday = self.weekdays & (1 << weekday) != 0;
        let matched = if !self.days_any && !self.weekdays_any {
            by_day || by_weekday
        } else {
            by_day && by_weekday
        };
        self.months & (1 << month) != 0 && matched
    }

    fn after(&self, now_ms: u64) -> Option<u64> {
        let first = now_ms / MINUTE_MS + 1;
        let today = first / DAY_MINUTES;
        let mut minute = first % DAY_MINUTES;
        for days in today..today + CRON_DAYS_MAX {
            if self.day(days) {
                while minute < DAY_MINUTES {
                    if self.hours & (1 << (minute / 60)) != 0
                        && self.minutes & (1 << (minute % 60)) != 0
                    {
                        return Some((days * DAY_MINUTES + minute) * MINUTE_MS);
                    }
                    minute += 1;
                }
            }
            minute = 0;
        }
        None
    }
}

impl sessions::Platform for Engine {
    fn sql(&self) -> &dyn Sql {
        &*self.sql
    }

    fn tick_ms(&self) -> u64 {
        self.settings.tick_ms
    }

    fn rest_ms(&self) -> u64 {
        self.settings.rest_ms
    }

    fn drivers_max(&self) -> usize {
        self.settings.drivers_max
    }

    fn route<'a>(
        &'a self,
        host: &'a dyn Host,
        request: &'a Request<'a>,
        out: &'a mut Out,
        sink: &'a mut Sink<'_>,
    ) -> Boxed<'a, Option<u16>> {
        Box::pin(async move {
            match self.api(host, request, out, sink).await? {
                Ok(status) => Some(status),
                Err(fault) => Some(answer(fault, out)),
            }
        })
    }

    fn drive(
        self: Arc<Self>,
        host: Arc<dyn Host>,
        claimed: Claimed,
    ) -> Boxed<'static, Result<(), String>> {
        Box::pin(self.driving(host, claimed))
    }

    fn automate<'a>(&'a self, holding: &'a [(u32, u64)]) -> Boxed<'a, Result<(), StoreError>> {
        Box::pin(self.due(holding))
    }
}
