use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nanocode_http::{Client, Method};
use serde_json::{Value, json};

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
            Self::SignedOut => write!(f, "signed out"),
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
    pub updated_ms: i64,
}

#[derive(Clone, Debug)]
pub struct Event {
    pub seq: u64,
    pub kind: String,
    pub data: Value,
}

#[derive(Clone, Debug)]
pub struct Page {
    pub events: Vec<Event>,
    pub next: u64,
    pub status: String,
}

#[derive(Clone, Debug)]
pub struct Automation {
    pub id: String,
    pub name: String,
    pub schedule: String,
    pub paused: bool,
    pub next_ms: Option<i64>,
    pub last: String,
    pub last_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct Run {
    pub at_ms: i64,
    pub trigger: String,
    pub status: String,
    pub session: Option<String>,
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

fn session(value: &Value) -> Session {
    Session {
        id: text(value, &["session", "id"]),
        title: String::new(),
        backend: text(value, &["harness"]),
        model: text(value, &["model"]),
        state: text(value, &["status"]),
        turns: number(value, &["turns"])
            .and_then(|turns| u64::try_from(turns).ok())
            .unwrap_or_default(),
        updated_ms: number(value, &["updated_ms", "created_ms"]).unwrap_or_default(),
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
        kind,
        data: value.get("data").cloned().unwrap_or(Value::Null),
    })
}

fn run_time(run: &Value) -> Option<i64> {
    number(run, &["at_ms", "tick_ms"])
}

fn automation(value: &Value) -> Automation {
    let last = value.get("last").filter(|last| last.is_object());
    let cron = text(value, &["cron"]);
    let tz = text(value, &["tz"]);
    let schedule = match (cron.is_empty(), tz.as_str()) {
        (true, _) => "webhook".to_owned(),
        (false, "" | "UTC") => cron,
        (false, tz) => format!("{cron} {tz}"),
    };
    Automation {
        id: text(value, &["automation", "id"]),
        name: text(value, &["name"]),
        schedule,
        paused: value.get("paused").and_then(Value::as_bool) == Some(true),
        next_ms: number(value, &["next_ms"]),
        last: last.map(|run| text(run, &["status"])).unwrap_or_default(),
        last_ms: last.and_then(run_time),
    }
}

fn run(value: &Value) -> Run {
    let session = text(value, &["session"]);
    Run {
        at_ms: run_time(value).unwrap_or_default(),
        trigger: text(value, &["trigger"]),
        status: text(value, &["status"]),
        session: (!session.is_empty()).then_some(session),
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
        let url = format!("{}/scope/{}{path}", self.base, escape(&self.scope));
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
        if status == 401 || status == 403 {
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

    pub async fn sessions(&self) -> Answer<Vec<Session>> {
        let value = self.get("/sessions").await?;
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
        Ok(Page {
            events,
            next,
            status: text(&value, &["status"]),
        })
    }

    pub async fn create(&self, harness: &str, prompt: &str) -> Answer<Session> {
        let value = self
            .post("/sessions", json!({ "harness": harness, "prompt": prompt }))
            .await?;
        let mut created = session(&value);
        if created.backend.is_empty() {
            harness.clone_into(&mut created.backend);
        }
        created.state = "running".to_owned();
        Ok(created)
    }

    pub async fn send(&self, id: &str, prompt: &str) -> Answer<()> {
        let path = format!("/sessions/{}/messages", escape(id));
        self.post(&path, json!({ "prompt": prompt }))
            .await
            .map(drop)
    }

    pub async fn cancel(&self, id: &str) -> Answer<bool> {
        let path = format!("/sessions/{}/cancel", escape(id));
        let value = self.post(&path, json!({})).await?;
        Ok(value.get("cancelled").and_then(Value::as_bool) == Some(true))
    }

    pub async fn automations(&self) -> Answer<Vec<Automation>> {
        let value = self.get("/automations").await?;
        Ok(list(&value, "automations").iter().map(automation).collect())
    }

    pub async fn runs(&self, id: &str) -> Answer<Vec<Run>> {
        let value = self
            .get(&format!("/automations/{}/runs", escape(id)))
            .await?;
        Ok(list(&value, "runs").iter().map(run).collect())
    }

    pub async fn automation_action(&self, id: &str, action: &str) -> Answer<Option<String>> {
        let path = format!("/automations/{}/{action}", escape(id));
        let value = self.post(&path, json!({})).await?;
        let session = text(&value, &["session"]);
        Ok((!session.is_empty()).then_some(session))
    }
}
