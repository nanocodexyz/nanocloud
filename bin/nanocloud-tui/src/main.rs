mod api;
mod app;
mod config;
mod diff;
mod model;
mod view;

use std::io::{BufRead, Write};
use std::process::ExitCode;

const USAGE: &str = "nanocloud-tui [--url URL] [--scope SCOPE] [login | logout | help]

  (no command)  open the terminal client on the scope's agent sessions and automations
  login         check the server and scope, save them, and save a bearer token if one is
                given (for a server behind an auth proxy; 0600)
  logout        delete the saved token

The server comes from --url, then NANOCLOUD_URL, then the address saved by login, then
http://127.0.0.1:8080. The scope comes from --scope, then NANOCLOUD_SCOPE, then the saved
scope, then default. The token comes from NANOCLOUD_TOKEN, then the saved token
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

fn login(config: config::Config) -> Result<String, String> {
    let (url, scope) = (config.url, config.scope);
    eprint!("bearer token for {url} (enter for none): ");
    let _ = std::io::stderr().flush();
    let typed = read_hidden().map_err(|error| error.to_string())?;
    eprintln!();
    let token = if typed.is_empty() {
        config.token
    } else {
        Some(typed.clone())
    };
    let api = api::Api::new(&url, &scope, token)?;
    let runtime = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let sessions = runtime
        .block_on(api.sessions())
        .map_err(|error| format!("{url} scope {scope}: {error}"))?;
    config::save_place(&url, &scope)?;
    let mut said = format!("{url} scope {scope}: {} sessions; saved", sessions.len());
    if !typed.is_empty() {
        let path = config::save_token(&typed)?;
        said.push_str(&format!(", token in {path}"));
    }
    Ok(said)
}

fn main() -> ExitCode {
    let mut url = None;
    let mut scope = None;
    let mut command = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--url" => url = args.next(),
            "--scope" => scope = args.next(),
            "-h" | "--help" => command = Some("help".to_owned()),
            _ => {
                if let Some(value) = arg.strip_prefix("--url=") {
                    url = Some(value.to_owned());
                } else if let Some(value) = arg.strip_prefix("--scope=") {
                    scope = Some(value.to_owned());
                } else {
                    command = Some(arg);
                }
            }
        }
    }
    let config = config::load(url, scope);
    let outcome = match command.as_deref() {
        None => api::Api::new(&config.url, &config.scope, config.token)
            .and_then(|api| app::run(api).map_err(|error| error.to_string()))
            .map(|()| String::new()),
        Some("login") => login(config),
        Some("logout") => config::forget().map(|path| match path {
            Some(path) => format!("deleted {path}"),
            None => "no saved token".to_owned(),
        }),
        Some("help") => Ok(USAGE.to_owned()),
        Some(other) => Err(format!("unknown command {other}\n\n{USAGE}")),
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
