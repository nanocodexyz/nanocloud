use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nanocode_http::{Client, Method};
use serde_json::{Value, json};

use crate::model::Hand;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
pub const WAIT_MS: u64 = 20_000;
const ERROR_BODY_SHOWN: usize = 200;

#[derive(Clone, Debug)]
pub enum ApiError {
    SignedOut,
    Status(u16, String),
    Transport(String),
    Decode(String),
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SignedOut => write!(f, "signed out: the server wants an API key"),
            Self::Status(code, message) => write!(f, "{code}: {message}"),
            Self::Transport(message) => write!(f, "{message}"),
            Self::Decode(message) => write!(f, "bad answer: {message}"),
        }
    }
}

pub type Answer<T> = Result<T, ApiError>;

#[derive(Clone)]
pub struct Api {
    client: Client,
    base: String,
    scope: String,
    token: Option<String>,
    sent: Arc<AtomicU64>,
}

#[derive(Clone, Debug, Default)]
pub struct Session {
    pub id: String,
    pub title: String,
    pub backend: String,
    pub model: String,
    pub state: String,
    pub turns: u64,
    pub events: u64,
    pub created_ms: i64,
    pub hand: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Event {
    pub seq: u64,
    pub turn: u64,
    pub kind: String,
    pub data: Value,
}

#[derive(Clone, Debug)]
pub struct Page {
    pub events: Vec<Event>,
    pub next: u64,
}

#[derive(Clone, Debug)]
pub struct Automation {
    pub id: String,
    pub prompt: String,
    pub cron: String,
    pub next_ms: Option<i64>,
    pub session: String,
    pub paused: bool,
    pub last_run: Option<Run>,
}

#[derive(Clone, Debug)]
pub struct Run {
    pub fired_at_ms: i64,
    pub turn: u64,
    pub origin: String,
    pub outcome: String,
    pub error: String,
}

pub fn text(value: &Value, keys: &[&str]) -> String {
    keys.iter()
        .find_map(|key| match value.get(*key) {
            Some(Value::String(text)) => Some(text.clone()),
            Some(Value::Number(number)) => Some(number.to_string()),
            Some(Value::Bool(flag)) => Some(flag.to_string()),
            _ => None,
        })
        .unwrap_or_default()
}

pub fn number(value: &Value, keys: &[&str]) -> Option<i64> {
    keys.iter().find_map(|key| match value.get(*key) {
        Some(Value::Number(number)) => number.as_i64(),
        Some(Value::String(text)) => text.parse().ok(),
        _ => None,
    })
}

fn list<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value
        .get(key)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn count(value: &Value, key: &str) -> u64 {
    number(value, &[key])
        .and_then(|count| u64::try_from(count).ok())
        .unwrap_or_default()
}

fn session(value: &Value) -> Session {
    Session {
        id: text(value, &["id"]),
        title: String::new(),
        backend: text(value, &["harness"]),
        model: text(value, &["model"]),
        state: text(value, &["state"]),
        turns: count(value, "turns"),
        events: count(value, "events"),
        created_ms: number(value, &["created_ms"]).unwrap_or_default(),
        hand: value.get("hand").and_then(Value::as_str).map(str::to_owned),
    }
}

fn hand(value: &Value) -> Hand {
    Hand {
        id: text(value, &["id"]),
        name: text(value, &["name"]),
        kind: text(value, &["kind"]),
        os: text(value, &["os"]),
        directory: text(value, &["directory"]),
        online: value.get("online").and_then(Value::as_bool) == Some(true),
        seen_ms: number(value, &["seen_ms"]).unwrap_or_default(),
    }
}

fn event(value: &Value) -> Option<Event> {
    let kind = text(value, &["kind"]);
    let seq = number(value, &["seq"]).and_then(|seq| u64::try_from(seq).ok())?;
    if kind.is_empty() {
        return None;
    }
    Some(Event {
        seq,
        turn: count(value, "turn"),
        kind,
        data: value.get("data").cloned().unwrap_or(Value::Null),
    })
}

fn automation(value: &Value) -> Automation {
    Automation {
        id: text(value, &["id"]),
        prompt: text(value, &["prompt"]),
        cron: text(value, &["cron"]),
        next_ms: number(value, &["next_ms"]),
        session: text(value, &["session"]),
        paused: value.get("paused").and_then(Value::as_bool) == Some(true),
        last_run: value.get("last_run").filter(|run| run.is_object()).map(run),
    }
}

fn run(value: &Value) -> Run {
    Run {
        fired_at_ms: number(value, &["fired_at_ms"]).unwrap_or_default(),
        turn: count(value, "turn"),
        origin: text(value, &["origin"]),
        outcome: text(value, &["outcome"]),
        error: text(value, &["error"]),
    }
}

fn message(body: &str) -> String {
    let parsed: Option<Value> = serde_json::from_str(body).ok();
    let found = parsed.as_ref().and_then(|value| match value.get("error") {
        Some(Value::String(text)) => Some(text.clone()),
        Some(error) => error
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned),
        None => value
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned),
    });
    found.unwrap_or_else(|| body.trim().chars().take(ERROR_BODY_SHOWN).collect())
}

fn escape(part: &str) -> String {
    part.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

impl Api {
    pub fn new(base: &str, scope: &str, token: Option<String>) -> Result<Self, String> {
        if scope.is_empty() {
            return Err("no scope given".to_owned());
        }
        let client = Client::builder()
            .user_agent(concat!("nanocloud-tui/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| error.to_string())?;
        Ok(Self {
            client,
            base: base.trim_end_matches('/').to_owned(),
            scope: scope.to_owned(),
            token,
            sent: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn scope(&self) -> &str {
        &self.scope
    }

    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    pub fn with_token(&self, token: Option<String>) -> Self {
        Self {
            token,
            ..self.clone()
        }
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        wait: Duration,
    ) -> Answer<Value> {
        let url = format!("{}/v1{path}", self.base);
        let mut request = self
            .client
            .request(method, url)
            .timeout(REQUEST_TIMEOUT + wait);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        self.sent.fetch_add(1, Ordering::Relaxed);
        let response = request
            .send()
            .await
            .map_err(|error| ApiError::Transport(nanocode_http::error_detail(&error)))?;
        let status = response.status().as_u16();
        let body = response
            .text()
            .await
            .map_err(|error| ApiError::Transport(nanocode_http::error_detail(&error)))?;
        if status == 401 {
            return Err(ApiError::SignedOut);
        }
        if !(200..300).contains(&status) {
            return Err(ApiError::Status(status, message(&body)));
        }
        if body.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&body).map_err(|error| ApiError::Decode(error.to_string()))
    }

    async fn get(&self, path: &str) -> Answer<Value> {
        self.call(Method::GET, path, None, Duration::ZERO).await
    }

    async fn post(&self, path: &str, body: Value) -> Answer<Value> {
        self.call(Method::POST, path, Some(body), Duration::ZERO)
            .await
    }

    fn scoped(&self, path: &str) -> String {
        format!("{path}?scope={}", escape(&self.scope))
    }

    pub async fn sessions(&self) -> Answer<Vec<Session>> {
        let value = self.get(&self.scoped("/sessions")).await?;
        Ok(list(&value, "sessions").iter().map(session).collect())
    }

    pub async fn events(&self, id: &str, after: u64, wait_ms: u64) -> Answer<Page> {
        let path = format!(
            "/sessions/{}/events?after={after}&wait_ms={wait_ms}",
            escape(id)
        );
        let value = self
            .call(Method::GET, &path, None, Duration::from_millis(wait_ms))
            .await?;
        let events: Vec<Event> = list(&value, "events").iter().filter_map(event).collect();
        let last = events.last().map_or(after, |event| event.seq);
        let next = number(&value, &["next"])
            .and_then(|next| u64::try_from(next).ok())
            .unwrap_or(last)
            .max(last);
        Ok(Page { events, next })
    }

    pub async fn hands(&self) -> Answer<Vec<Hand>> {
        let value = self.get("/hands").await?;
        Ok(list(&value, "hands").iter().map(hand).collect())
    }

    pub async fn create(&self, harness: &str, hand: Option<&str>) -> Answer<Session> {
        let mut body = json!({ "scope": self.scope, "harness": harness });
        if let Some(hand) = hand {
            body["hand"] = json!(hand);
        }
        let value = self.post("/sessions", body).await?;
        let mut created = session(&value);
        if created.backend.is_empty() {
            harness.clone_into(&mut created.backend);
        }
        if created.id.is_empty() {
            return Err(ApiError::Decode("no session id".to_owned()));
        }
        Ok(created)
    }

    pub async fn send(&self, id: &str, prompt: &str) -> Answer<u64> {
        let path = format!("/sessions/{}/prompt", escape(id));
        let value = self.post(&path, json!({ "prompt": prompt })).await?;
        Ok(count(&value, "turn"))
    }

    pub async fn cancel(&self, id: &str) -> Answer<bool> {
        let path = format!("/sessions/{}/cancel", escape(id));
        let value = self.call(Method::POST, &path, None, Duration::ZERO).await?;
        Ok(!list(&value, "cancelled").is_empty())
    }

    pub async fn me(&self) -> Answer<Value> {
        self.get("/me").await
    }

    pub async fn keys(&self) -> Answer<Value> {
        self.get("/keys").await
    }

    pub async fn create_key(&self, name: &str, admin: bool) -> Answer<Value> {
        self.post("/keys", json!({ "name": name, "admin": admin }))
            .await
    }

    pub async fn revoke_key(&self, id: &str) -> Answer<Value> {
        let path = format!("/keys/{}/revoke", escape(id));
        self.call(Method::POST, &path, None, Duration::ZERO).await
    }

    pub async fn automations(&self) -> Answer<Vec<Automation>> {
        let value = self.get(&self.scoped("/automations")).await?;
        Ok(list(&value, "automations").iter().map(automation).collect())
    }

    pub async fn run(&self, id: &str) -> Answer<(String, u64)> {
        let path = format!("/automations/{}/run", escape(id));
        let value = self.call(Method::POST, &path, None, Duration::ZERO).await?;
        Ok((text(&value, &["session"]), count(&value, "turn")))
    }

    pub async fn pause(&self, id: &str, paused: bool) -> Answer<bool> {
        let verb = if paused { "pause" } else { "resume" };
        let path = format!("/automations/{}/{verb}", escape(id));
        let value = self.call(Method::POST, &path, None, Duration::ZERO).await?;
        Ok(value.get("paused").and_then(Value::as_bool) == Some(true))
    }

    pub async fn runs(&self, id: &str) -> Answer<Vec<Run>> {
        let path = format!("/automations/{}/runs", escape(id));
        let value = self.get(&path).await?;
        Ok(list(&value, "runs").iter().map(run).collect())
    }
}
