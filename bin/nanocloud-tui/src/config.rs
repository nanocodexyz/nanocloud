use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;

const DEFAULT_URL: &str = "http://127.0.0.1:8080";
const DEFAULT_SCOPE: &str = "default";
const TOKEN_MODE: u32 = 0o600;
const DIRECTORY_MODE: u32 = 0o700;

pub struct Config {
    pub url: String,
    pub scope: String,
    pub token: Option<String>,
}

fn directory() -> Option<PathBuf> {
    if let Some(base) = std::env::var_os("XDG_CONFIG_HOME").filter(|base| !base.is_empty()) {
        return Some(PathBuf::from(base).join("nanocloud"));
    }
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join(".config").join("nanocloud"))
}

pub fn token_path() -> Option<PathBuf> {
    directory().map(|directory| directory.join("token"))
}

fn url_path() -> Option<PathBuf> {
    directory().map(|directory| directory.join("url"))
}

fn scope_path() -> Option<PathBuf> {
    directory().map(|directory| directory.join("scope"))
}

fn read(path: Option<PathBuf>) -> Option<String> {
    let text = fs::read_to_string(path?).ok()?;
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_owned())
}

fn write_private(path: &PathBuf, text: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|error| format!("{}: {error}", parent.display()))?;
        fs::set_permissions(parent, fs::Permissions::from_mode(DIRECTORY_MODE))
            .map_err(|error| format!("{}: {error}", parent.display()))?;
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(TOKEN_MODE)
        .open(path)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(TOKEN_MODE))
        .map_err(|error| format!("{}: {error}", path.display()))?;
    writeln!(file, "{text}").map_err(|error| format!("{}: {error}", path.display()))
}

pub fn save_token(token: &str) -> Result<String, String> {
    let path = token_path().ok_or("no HOME or XDG_CONFIG_HOME to save the token under")?;
    write_private(&path, token)?;
    Ok(path.display().to_string())
}

pub fn save_place(url: &str, scope: &str) -> Result<(), String> {
    let path = url_path().ok_or("no HOME or XDG_CONFIG_HOME to save the address under")?;
    write_private(&path, url)?;
    let path = scope_path().ok_or("no HOME or XDG_CONFIG_HOME to save the scope under")?;
    write_private(&path, scope)
}

pub fn forget() -> Result<Option<String>, String> {
    let Some(path) = token_path() else {
        return Ok(None);
    };
    match fs::remove_file(&path) {
        Ok(()) => Ok(Some(path.display().to_string())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}

fn setting(given: Option<String>, variable: &str, saved: Option<PathBuf>, default: &str) -> String {
    given
        .or_else(|| {
            std::env::var(variable)
                .ok()
                .filter(|value| !value.is_empty())
        })
        .or_else(|| read(saved))
        .unwrap_or_else(|| default.to_owned())
}

pub fn load(url: Option<String>, scope: Option<String>, key: Option<String>) -> Config {
    let url = setting(url, "NANOCLOUD_URL", url_path(), DEFAULT_URL);
    let scope = setting(scope, "NANOCLOUD_SCOPE", scope_path(), DEFAULT_SCOPE);
    let token = key
        .filter(|key| !key.is_empty())
        .or_else(|| {
            ["NANOCLOUD_API_KEY", "NANOCLOUD_TOKEN"]
                .iter()
                .find_map(|variable| std::env::var(variable).ok().filter(|key| !key.is_empty()))
        })
        .or_else(|| read(token_path()));
    Config { url, scope, token }
}
