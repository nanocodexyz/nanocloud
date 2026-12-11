mod api;
mod app;
mod config;
mod diff;
mod model;
mod view;

use std::future::Future;
use std::io::{BufRead, Write};
use std::process::ExitCode;

use serde_json::Value;

const USAGE: &str = "nanocloud-tui [--url URL] [--scope SCOPE] [--key KEY] [COMMAND]

  (no command)               open the terminal client on the scope's agent sessions and automations
  login                      check the server and scope, save them, and save the API key given
                             with --key or typed at the prompt (0600)
  logout                     delete the saved API key
  whoami                     show which API key the server sees
  keys                       list API keys (admin keys only)
  keys create NAME [--admin] mint an API key and print it once (admin keys only)
  keys revoke ID             revoke an API key (admin keys only)

The server comes from --url, then NANOCLOUD_URL, then the address saved by login, then
http://127.0.0.1:8080. The scope comes from --scope, then NANOCLOUD_SCOPE, then the saved
scope, then default. The API key (nc_…, or the server's admin token) comes from --key, then
NANOCLOUD_API_KEY, then NANOCLOUD_TOKEN, then the saved key
($XDG_CONFIG_HOME/nanocloud/token or ~/.config/nanocloud/token).";

fn read_hidden() -> std::io::Result<String> {
    let raw = nanocode_tui::terminal::enable_raw_mode().is_ok();
    let mut line = String::new();
    let result = std::io::stdin().lock().read_line(&mut line);
    if raw {
        let _ = nanocode_tui::terminal::disable_raw_mode();
    }
    result.map(|_| line.trim().to_owned())
}

fn block<T>(work: impl Future<Output = T>) -> Result<T, String> {
    let runtime = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    Ok(runtime.block_on(work))
}

fn caller(me: &Value) -> String {
    if me.get("auth").and_then(Value::as_bool) == Some(false) {
        return "auth is off on this server".to_owned();
    }
    let id = me.get("id").and_then(Value::as_str).unwrap_or("?");
    if me.get("admin").and_then(Value::as_bool) == Some(true) {
        format!("{id} (admin)")
    } else {
        id.to_owned()
    }
}

fn login(config: config::Config, given: Option<String>) -> Result<String, String> {
    let (url, scope) = (config.url, config.scope);
    let typed = match given {
        Some(given) => given,
        None => {
            eprint!("API key for {url} (enter to keep the current one): ");
            let _ = std::io::stderr().flush();
            let typed = read_hidden().map_err(|error| error.to_string())?;
            eprintln!();
            typed
        }
    };
    let token = if typed.is_empty() {
        config.token
    } else {
        Some(typed.clone())
    };
    let api = api::Api::new(&url, &scope, token)?;
    let (sessions, me) = block(async { (api.sessions().await, api.me().await) })?;
    let sessions = sessions.map_err(|error| format!("{url} scope {scope}: {error}"))?;
    let me = me.map_err(|error| format!("{url}: {error}"))?;
    config::save_place(&url, &scope)?;
    let mut said = format!(
        "{url} scope {scope} as {}: {} sessions; saved",
        caller(&me),
        sessions.len()
    );
    if !typed.is_empty() {
        let path = config::save_token(&typed)?;
        said.push_str(&format!(", key in {path}"));
    }
    Ok(said)
}

fn keys(config: config::Config, args: &[String]) -> Result<String, String> {
    let api = api::Api::new(&config.url, &config.scope, config.token)?;
    let answer = match args {
        [] => block(api.keys())?.map(|listed| {
            let keys = listed
                .get("keys")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let lines: Vec<String> = keys
                .iter()
                .map(|key| {
                    let field = |name: &str| {
                        key.get(name).map_or_else(String::new, |value| match value {
                            Value::String(text) => text.clone(),
                            Value::Null => "-".to_owned(),
                            other => other.to_string(),
                        })
                    };
                    format!(
                        "{}  {}  {}  admin={}  used_ms={}  revoked_ms={}",
                        field("id"),
                        field("prefix"),
                        field("name"),
                        field("admin"),
                        field("used_ms"),
                        field("revoked_ms")
                    )
                })
                .collect();
            if lines.is_empty() {
                "no API keys".to_owned()
            } else {
                lines.join("\n")
            }
        }),
        [verb, name, rest @ ..] if verb == "create" => {
            let admin = match rest {
                [] => false,
                [flag] if flag == "--admin" => true,
                _ => return Err(format!("keys create NAME [--admin]\n\n{USAGE}")),
            };
            block(api.create_key(name, admin))?.map(|created| {
                let field = |name: &str| {
                    created
                        .get(name)
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned()
                };
                format!(
                    "{}\n{} {}: shown once, store it now",
                    field("key"),
                    field("id"),
                    field("name")
                )
            })
        }
        [verb, id] if verb == "revoke" => {
            block(api.revoke_key(id))?.map(|_| format!("revoked {id}"))
        }
        _ => return Err(format!("unknown keys command\n\n{USAGE}")),
    };
    answer.map_err(|error| format!("{}: {error}", config.url))
}

fn main() -> ExitCode {
    let mut url = None;
    let mut scope = None;
    let mut key = None;
    let mut words = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--url" => url = args.next(),
            "--scope" => scope = args.next(),
            "--key" => key = args.next(),
            "-h" | "--help" => words.insert(0, "help".to_owned()),
            _ => {
                if let Some(value) = arg.strip_prefix("--url=") {
                    url = Some(value.to_owned());
                } else if let Some(value) = arg.strip_prefix("--scope=") {
                    scope = Some(value.to_owned());
                } else if let Some(value) = arg.strip_prefix("--key=") {
                    key = Some(value.to_owned());
                } else {
                    words.push(arg);
                }
            }
        }
    }
    let given = key.clone().filter(|key| !key.is_empty());
    let config = config::load(url, scope, key);
    let outcome = match words.split_first() {
        None => api::Api::new(&config.url, &config.scope, config.token)
            .and_then(|api| app::run(api).map_err(|error| error.to_string()))
            .map(|()| String::new()),
        Some((command, rest)) => match (command.as_str(), rest) {
            ("login", []) => login(config, given),
            ("logout", []) => config::forget().map(|path| match path {
                Some(path) => format!("deleted {path}"),
                None => "no saved key".to_owned(),
            }),
            ("whoami", []) => api::Api::new(&config.url, &config.scope, config.token)
                .and_then(|api| block(api.me()))
                .and_then(|me| me.map_err(|error| error.to_string()))
                .map(|me| format!("{}: {}", config.url, caller(&me))),
            ("keys", rest) => keys(config, rest),
            ("help", _) => Ok(USAGE.to_owned()),
            (other, _) => Err(format!("unknown command {other}\n\n{USAGE}")),
        },
    };
    match outcome {
        Ok(text) => {
            if !text.is_empty() {
                println!("{text}");
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("nanocloud-tui: {error}");
            ExitCode::FAILURE
        }
    }
}
