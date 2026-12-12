use nanocode_sys::base64::STANDARD;
use serde_json::{Value, json};

use crate::{
    api::text_field,
    http::{Out, Request},
    platform::{Engine, Fault, parameter, parsed, reply},
    sessions::Host,
};

pub(crate) const DONE: &str = "\n.done\n";
pub(crate) const EXIT_NOT_FILE: i64 = 20;
pub(crate) const EXIT_MISSING: i64 = 21;

const LIST: &str = r#"cd -- "$P" 2>/dev/null || { [ -e "$P" ] && exit 20; exit 21; }
for f in * .[!.]* ..?*; do
  if [ -L "$f" ]; then t=link; s=0
  elif [ -d "$f" ]; then t=dir; s=0
  elif [ -e "$f" ]; then t=file; s=$(wc -c < "$f" 2>/dev/null | tr -d ' '); [ -n "$s" ] || s=0
  else continue; fi
  printf '%s %s %s\n' "$t" "$s" "$(printf '%s' "$f" | base64 | tr -d '\n')"
done
printf '\n.done\n'"#;

pub(crate) const READ: &str = r#"[ -f "$P" ] || { [ -e "$P" ] && exit 20; exit 21; }
base64 < "$P" | tr -d '\n'
printf '\n.done\n'"#;

pub(crate) const WRITE: &str = r#"[ -d "$P" ] && exit 20
mkdir -p -- "$(dirname -- "$P")" 2>/dev/null || exit 20
printf '%s' "$C" | base64 -d > "$P" 2>/dev/null || exit 20
wc -c < "$P"
printf '\n.done\n'"#;

pub(crate) const REMOVE: &str = r#"[ -e "$P" ] || [ -L "$P" ] || exit 21
rm -rf -- "$P" 2>/dev/null || exit 20
printf '\n.done\n'"#;

pub(crate) fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', r#"'\''"#))
}

fn path(query: &str, listing: bool) -> Result<String, Fault> {
    let path = match parameter(query, "path") {
        Some(path) if !path.is_empty() => path,
        _ if listing => ".".to_owned(),
        _ => return Err(Fault::Bad("path")),
    };
    if path.starts_with('/')
        || path.contains('\0')
        || path.split('/').any(|segment| segment == "..")
    {
        return Err(Fault::Bad("path"));
    }
    Ok(path)
}

fn decoded(text: &str) -> Result<Vec<u8>, Fault> {
    STANDARD.decode(text).map_err(|_| Fault::Hand)
}

impl Engine {
    async fn in_hand(
        &self,
        host: &dyn Host,
        scope: &str,
        script: &str,
        variables: &[(&str, &str)],
    ) -> Result<String, Fault> {
        let lease = host.leased(host.partition(scope)).ok_or(Fault::Moved)?;
        let mut full = String::new();
        for (name, value) in variables {
            full.push_str(&format!("{name}={}\n", quoted(value)));
        }
        full.push_str(script);
        let (exit, output) = host
            .run(scope, lease, &full, usize::MAX)
            .await
            .map_err(|_| Fault::Hand)?;
        match exit {
            0 => output
                .strip_suffix(DONE)
                .map(str::to_owned)
                .ok_or(Fault::Large),
            EXIT_NOT_FILE => Err(Fault::Conflict("not_a_file")),
            EXIT_MISSING => Err(Fault::Missing),
            _ => Err(Fault::Hand),
        }
    }

    pub(crate) async fn files(
        &self,
        host: &dyn Host,
        scope: &str,
        query: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        if !host.scope_valid(scope) {
            return Err(Fault::Bad("scope"));
        }
        let at = path(query, true)?;
        let listed = self.in_hand(host, scope, LIST, &[("P", &at)]).await?;
        let entries = listed
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| {
                let mut words = line.splitn(3, ' ');
                let (Some(kind), Some(bytes), Some(name)) =
                    (words.next(), words.next(), words.next())
                else {
                    return Err(Fault::Hand);
                };
                let bytes: u64 = bytes.parse().map_err(|_| Fault::Hand)?;
                let name = String::from_utf8(decoded(name)?).map_err(|_| Fault::Hand)?;
                Ok(json!({ "name": name, "type": kind, "bytes": bytes }))
            })
            .collect::<Result<Vec<_>, _>>()?;
        reply(
            out,
            &json!({ "scope": scope, "path": at, "entries": entries }),
        )
    }

    pub(crate) async fn read_file(
        &self,
        host: &dyn Host,
        scope: &str,
        query: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        if !host.scope_valid(scope) {
            return Err(Fault::Bad("scope"));
        }
        let at = path(query, false)?;
        let encoded = self.in_hand(host, scope, READ, &[("P", &at)]).await?;
        let bytes = decoded(&encoded)?;
        let mut answer =
            json!({ "scope": scope, "path": at, "bytes": bytes.len(), "content_base64": encoded });
        if let Ok(text) = String::from_utf8(bytes) {
            answer["content"] = Value::from(text);
        }
        reply(out, &answer)
    }

    pub(crate) async fn write_file(
        &self,
        host: &dyn Host,
        scope: &str,
        request: &Request<'_>,
        query: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        if !host.scope_valid(scope) {
            return Err(Fault::Bad("scope"));
        }
        let at = path(query, false)?;
        let body = parsed(request.body)?;
        let content = match (body.get("content"), text_field(&body, "content_base64")?) {
            (Some(Value::String(text)), "") => STANDARD.encode(text),
            (None | Some(Value::Null), encoded) if !encoded.is_empty() => {
                STANDARD
                    .decode(encoded)
                    .map_err(|_| Fault::Bad("content_base64"))?;
                encoded.to_owned()
            }
            _ => return Err(Fault::Bad("content")),
        };
        let written = self
            .in_hand(host, scope, WRITE, &[("P", &at), ("C", &content)])
            .await?;
        let bytes: u64 = written.trim().parse().map_err(|_| Fault::Hand)?;
        reply(out, &json!({ "scope": scope, "path": at, "bytes": bytes }))
    }

    pub(crate) async fn remove_file(
        &self,
        host: &dyn Host,
        scope: &str,
        query: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        if !host.scope_valid(scope) {
            return Err(Fault::Bad("scope"));
        }
        let at = path(query, false)?;
        self.in_hand(host, scope, REMOVE, &[("P", &at)]).await?;
        reply(out, &json!({ "scope": scope, "path": at, "deleted": true }))
    }
}
