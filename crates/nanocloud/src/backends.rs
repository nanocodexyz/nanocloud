use std::{path::PathBuf, sync::Arc};

use nanocode_agent::{
    BackendId, HarnessFamily, ModelInfo, ModelSelection, configuration::BuiltinFormats,
    durability::CheckpointFormat,
};
use nanocode_backend_antigravity::{AntigravityHarness, Endpoint};
use nanocode_backend_claude::ClaudeClient;
use nanocode_backend_pi::{
    AnthropicEndpoint, DEFAULT_ANTHROPIC_BASE_URL, DEFAULT_GOOGLE_BASE_URL,
    DEFAULT_OPENAI_BASE_URL, GoogleEndpoint, OpenAiEndpoint, PiHarness,
};
use serde_json::{Value, json};

use crate::platform::{Credentials, read_json};

pub const ANTIGRAVITY: &str = "antigravity";
pub const PI: &str = "pi";
const CLAUDE_API: &str = "claude_api";
pub const NAMES: [&str; 4] = ["claude", "codex", ANTIGRAVITY, PI];
const APP_DATA: &str = "nanocloud-antigravity";

#[derive(Clone, Default)]
pub struct Formats;

impl BuiltinFormats for Formats {
    fn builtin_formats() -> Vec<Arc<dyn CheckpointFormat>> {
        let mut formats = <AntigravityHarness as BuiltinFormats>::builtin_formats();
        formats.extend(<PiHarness as BuiltinFormats>::builtin_formats());
        formats
    }

    fn gate_extracts() -> Vec<(BackendId, Arc<dyn nanocode_gates::Extract>)> {
        let mut extracts = <AntigravityHarness as BuiltinFormats>::gate_extracts();
        extracts.extend(<PiHarness as BuiltinFormats>::gate_extracts());
        extracts
    }
}

pub struct Opened {
    pub antigravity: Result<AntigravityHarness, String>,
    pub pi: Result<PiHarness, String>,
    pub pi_providers: Vec<&'static str>,
}

async fn settings(
    credentials: &Credentials,
    dir: Option<&PathBuf>,
    name: &str,
) -> Result<Option<Value>, String> {
    if let Some(seed) = read_json(dir, &format!("{name}.json"))? {
        let (revision, payload) = credentials
            .load(name)
            .await
            .map_err(|error| format!("credentials: {error}"))?;
        if revision == 0 && payload.is_none() {
            let seeded = credentials
                .swap(name, 0, &seed.to_string())
                .await
                .map_err(|error| format!("credentials: {error}"))?;
            eprintln!("nanocloud: {name} credentials seeded={}", seeded.is_ok());
        }
    }
    let (_, payload) = credentials
        .load(name)
        .await
        .map_err(|error| format!("credentials: {error}"))?;
    payload
        .map(|payload| {
            serde_json::from_str::<Value>(&payload)
                .map_err(|error| format!("{name} credentials: {error}"))
        })
        .transpose()
}

fn lookup(values: &Value, name: &str) -> Option<String> {
    values
        .get(name)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

pub async fn claude_api(
    credentials: &Credentials,
    dir: Option<&PathBuf>,
) -> Result<Option<ClaudeClient>, String> {
    let Some(values) = settings(credentials, dir, CLAUDE_API).await? else {
        return Ok(None);
    };
    let key =
        lookup(&values, "ANTHROPIC_API_KEY").ok_or("claude_api.json has no ANTHROPIC_API_KEY")?;
    let base = lookup(&values, "ANTHROPIC_BASE_URL")
        .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE_URL.to_owned());
    Ok(Some(ClaudeClient::new(
        ClaudeClient::http_client(),
        format!("{}/v1/messages", base.trim_end_matches('/')),
        key,
    )))
}

pub async fn open(credentials: &Credentials, dir: Option<&PathBuf>) -> Result<Opened, String> {
    let google = settings(credentials, dir, ANTIGRAVITY).await?;
    let antigravity = match google {
        Some(values) => Endpoint::from_env(|name| lookup(&values, name))
            .map(|endpoint| {
                AntigravityHarness::new()
                    .endpoint(endpoint)
                    .app_data(std::env::temp_dir().join(APP_DATA))
                    .direct_tools_for(|_| true)
            })
            .ok_or_else(|| "antigravity.json has neither GEMINI_API_KEY nor AGY_LLM_GATEWAY_URL".to_owned()),
        None => Err("no Antigravity login: put {\"GEMINI_API_KEY\": ...} at antigravity.json in the credentials directory".to_owned()),
    };
    let keys = settings(credentials, dir, PI).await?;
    let mut pi_providers = Vec::new();
    let pi = match keys {
        Some(values) => {
            let mut harness = PiHarness::new().headless(true);
            if let Some(key) = lookup(&values, "ANTHROPIC_API_KEY") {
                harness = harness.anthropic(AnthropicEndpoint {
                    base_url: lookup(&values, "ANTHROPIC_BASE_URL")
                        .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE_URL.to_owned()),
                    api_key: Some(key),
                    subscription: false,
                });
                pi_providers.push("anthropic");
            }
            if let Some(key) = lookup(&values, "OPENAI_API_KEY") {
                harness = harness.openai(OpenAiEndpoint {
                    base_url: lookup(&values, "OPENAI_BASE_URL")
                        .unwrap_or_else(|| DEFAULT_OPENAI_BASE_URL.to_owned()),
                    api_key: Some(key),
                    subscription: false,
                    model_prefix: None,
                });
                pi_providers.push("openai");
            }
            if let Some(key) =
                lookup(&values, "GEMINI_API_KEY").or_else(|| lookup(&values, "GOOGLE_API_KEY"))
            {
                harness = harness.google(GoogleEndpoint {
                    base_url: lookup(&values, "GEMINI_BASE_URL")
                        .unwrap_or_else(|| DEFAULT_GOOGLE_BASE_URL.to_owned()),
                    api_key: Some(key),
                });
                pi_providers.push("google");
            }
            if pi_providers.is_empty() {
                Err("pi.json has none of ANTHROPIC_API_KEY, OPENAI_API_KEY, GEMINI_API_KEY".to_owned())
            } else {
                Ok(harness)
            }
        }
        None => Err("no Pi login: put {\"ANTHROPIC_API_KEY\"|\"OPENAI_API_KEY\"|\"GEMINI_API_KEY\": ...} at pi.json in the credentials directory".to_owned()),
    };
    Ok(Opened {
        antigravity,
        pi,
        pi_providers,
    })
}

fn described(model: &ModelSelection, harness: &str) -> Value {
    let info = ModelInfo::of(model);
    json!({
        "id": info.id,
        "harness": harness,
        "name": info.name,
        "efforts": info.efforts.iter().map(|effort| effort.as_str()).collect::<Vec<_>>(),
        "effort": info.effort.as_str(),
    })
}

fn named(id: &str, harness: &str) -> Value {
    json!({ "id": id, "harness": harness, "name": id, "efforts": [], "effort": null })
}

pub fn catalog(harness: &str, pi_providers: &[&str]) -> Vec<Value> {
    match harness {
        "claude" => HarnessFamily::Claude
            .models()
            .map(|model| described(&model, harness))
            .collect(),
        "codex" => HarnessFamily::Codex
            .models()
            .map(|model| described(&model, harness))
            .collect(),
        ANTIGRAVITY => vec![named(nanocode_backend_antigravity::DEFAULT_MODEL, harness)],
        PI => {
            let mut models = Vec::new();
            for provider in pi_providers {
                match *provider {
                    "anthropic" => models.extend(
                        HarnessFamily::Claude
                            .models()
                            .map(|model| named(&model.model, harness)),
                    ),
                    "openai" => models.extend(
                        HarnessFamily::Codex
                            .models()
                            .map(|model| named(&model.model, harness)),
                    ),
                    _ => models.push(named(nanocode_backend_antigravity::DEFAULT_MODEL, harness)),
                }
            }
            models
        }
        _ => Vec::new(),
    }
}

pub fn default_model(harness: &str, pi_providers: &[&str]) -> Option<String> {
    if strict(harness) {
        return Some(ModelInfo::of(&HarnessFamily::new(harness).default_model()).id);
    }
    catalog(harness, pi_providers)
        .first()
        .and_then(|model| model.get("id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

pub fn strict(harness: &str) -> bool {
    matches!(harness, "claude" | "codex")
}
