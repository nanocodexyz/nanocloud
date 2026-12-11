use std::{collections::BTreeMap, sync::Arc, time::Duration};

use nanocode_durability_core::{Sql, SqlStatement, StoreError};
use nanocode_store_sql::PgSql;
use nanocode_sync::Atom;
use serde_json::{Value, json};

use crate::{
    clock::Instant,
    http::{Method, Out, Request},
    sessions::{Access, Boxed, Denied, Guard},
};

pub const TABLES: [&str; 1] = [
    "CREATE TABLE IF NOT EXISTS nanocloud_api_key (id TEXT PRIMARY KEY, name TEXT NOT NULL, hash TEXT NOT NULL UNIQUE, prefix TEXT NOT NULL, admin BOOLEAN NOT NULL DEFAULT FALSE, created_ms BIGINT NOT NULL, expires_ms BIGINT, revoked_ms BIGINT, used_ms BIGINT)",
];
pub const CHECK: &str = "SELECT CAST(count(used_ms) AS TEXT) FROM nanocloud_api_key WHERE false";

const BEARER: &str = "Bearer ";
const KEY_PREFIX: &str = "nc_";
const SECRET_BYTES: usize = 32;
const ID_BYTES: usize = 8;
const SHOWN_HEX: usize = 8;
const NAME_BYTES_MAX: usize = 128;
const ADMIN_ID: &str = "admin";

const KEY_USE: &str = "UPDATE nanocloud_api_key SET used_ms = CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) WHERE hash = $1::text AND revoked_ms IS NULL AND (expires_ms IS NULL OR expires_ms > CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)) RETURNING id, CASE WHEN admin THEN '1' ELSE '0' END";
const KEY_NEW: &str = "INSERT INTO nanocloud_api_key (id, name, hash, prefix, admin, created_ms, expires_ms) VALUES ($1::text, $2::text, $3::text, $4::text, $5::text = '1', CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), CAST(NULLIF($6::text, '') AS BIGINT)) RETURNING CAST(created_ms AS TEXT)";
const KEY_LIST: &str = "SELECT id, name, prefix, CASE WHEN admin THEN '1' ELSE '0' END, CAST(created_ms AS TEXT), coalesce(CAST(expires_ms AS TEXT), ''), coalesce(CAST(revoked_ms AS TEXT), ''), coalesce(CAST(used_ms AS TEXT), '') FROM nanocloud_api_key WHERE ($1::text = '1' OR revoked_ms IS NULL) AND ($2::text = '' OR (created_ms, id) < (SELECT created_ms, id FROM nanocloud_api_key WHERE id = $2::text)) ORDER BY created_ms DESC, id DESC LIMIT CAST($3::text AS BIGINT)";
const KEY_REVOKE: &str = "UPDATE nanocloud_api_key SET revoked_ms = coalesce(revoked_ms, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)) WHERE id = $1::text RETURNING CAST(revoked_ms AS TEXT)";

#[derive(Clone)]
struct Cached {
    at: Instant,
    id: String,
    admin: bool,
}

pub struct Keys {
    sql: Arc<PgSql>,
    admin: [u8; 32],
    cache: Atom<BTreeMap<String, Cached>>,
    cache_ms: u64,
    page_rows: usize,
}

fn digest(text: &str) -> [u8; 32] {
    let digest = nanocode_digest::Sha256::digest(text.as_bytes());
    let mut bytes = [0; 32];
    bytes.copy_from_slice(digest.as_ref());
    bytes
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0xf)]));
    }
    text
}

fn same(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0u8, |differ, (left, right)| differ | (left ^ right))
        == 0
}

fn random(bytes: usize) -> Result<String, String> {
    let mut buffer = vec![0; bytes];
    nanocode_sys::fill_random(&mut buffer).map_err(|error| format!("random: {error}"))?;
    Ok(hex(&buffer))
}

impl Keys {
    pub fn new(sql: Arc<PgSql>, admin_token: &str, cache_ms: u64, page_rows: usize) -> Arc<Self> {
        Arc::new(Self {
            sql,
            admin: digest(admin_token),
            cache: Atom::new(BTreeMap::new()),
            cache_ms,
            page_rows,
        })
    }

    pub async fn checked(&self) -> Result<(), StoreError> {
        self.query("nanocloud_api_key_check", CHECK, &[])
            .await
            .map(drop)
    }

    async fn query(
        &self,
        name: &'static str,
        statement: &'static str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, StoreError> {
        let mut answers = self
            .sql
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

    async fn verify(&self, authorization: &str) -> Result<Access, Denied> {
        let token = authorization
            .strip_prefix(BEARER)
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .ok_or(Denied::Missing)?;
        let hashed = digest(token);
        if same(&hashed, &self.admin) {
            return Ok(Access {
                admin: true,
                id: ADMIN_ID.to_owned(),
            });
        }
        let hashed = hex(&hashed);
        let window = Duration::from_millis(self.cache_ms);
        if let Some(cached) = self
            .cache
            .read(|cache| cache.get(&hashed).cloned())
            .filter(|cached| cached.at.elapsed() < window)
        {
            return Ok(Access {
                admin: cached.admin,
                id: cached.id,
            });
        }
        let rows = self
            .query("nanocloud_api_key_use", KEY_USE, &[&hashed])
            .await
            .map_err(|error| {
                eprintln!("nanocloud: api key lookup: {error}");
                Denied::Store
            })?;
        let row = rows.first().ok_or(Denied::Invalid)?;
        let column = |index: usize| {
            row.get(index)
                .and_then(Option::as_deref)
                .ok_or(Denied::Store)
        };
        let cached = Cached {
            at: Instant::now(),
            id: column(0)?.to_owned(),
            admin: column(1)? == "1",
        };
        let access = Access {
            admin: cached.admin,
            id: cached.id.clone(),
        };
        self.cache.update(|cache| {
            cache.retain(|_, entry| entry.at.elapsed() < window);
            cache.insert(hashed.clone(), cached.clone());
        });
        Ok(access)
    }

    async fn create(
        &self,
        request: &Request<'_>,
        out: &mut Out,
    ) -> Result<u16, (u16, &'static str)> {
        let parsed: Value = if request.body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(request.body).map_err(|_| (400, "body"))?
        };
        let name = parsed.get("name").and_then(Value::as_str).unwrap_or("");
        if name.len() > NAME_BYTES_MAX {
            return Err((400, "name"));
        }
        let admin = match parsed.get("admin") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(admin)) => *admin,
            Some(_) => return Err((400, "admin")),
        };
        let expires = match parsed.get("expires_ms") {
            None | Some(Value::Null) => String::new(),
            Some(value) => value.as_u64().ok_or((400, "expires_ms"))?.to_string(),
        };
        let secret = random(SECRET_BYTES).map_err(|_| (503, "random"))?;
        let key = format!("{KEY_PREFIX}{secret}");
        let id = format!("key_{}", random(ID_BYTES).map_err(|_| (503, "random"))?);
        let prefix = format!("{KEY_PREFIX}{}", &secret[..SHOWN_HEX]);
        let hashed = hex(&digest(&key));
        let flag = if admin { "1" } else { "0" };
        let rows = self
            .query(
                "nanocloud_api_key_new",
                KEY_NEW,
                &[&id, name, &hashed, &prefix, flag, &expires],
            )
            .await
            .map_err(|_| (503, "store"))?;
        let created: u64 = rows
            .first()
            .and_then(|row| row.first())
            .and_then(Option::as_deref)
            .and_then(|created| created.parse().ok())
            .ok_or((503, "store"))?;
        let answer = json!({
            "id": id,
            "name": name,
            "key": key,
            "prefix": prefix,
            "admin": admin,
            "created_ms": created,
            "expires_ms": expires.parse::<u64>().ok(),
        });
        reply(out, &answer, 201)
    }

    async fn list(&self, query: &str, out: &mut Out) -> Result<u16, (u16, &'static str)> {
        let revoked = if parameter(query, "revoked") == Some("1") {
            "1"
        } else {
            "0"
        };
        let before = parameter(query, "before").unwrap_or("");
        let limit = self.page_rows.to_string();
        let rows = self
            .query("nanocloud_api_keys", KEY_LIST, &[revoked, before, &limit])
            .await
            .map_err(|_| (503, "store"))?;
        let mut keys = Vec::with_capacity(rows.len());
        for row in &rows {
            let cell = |index: usize| row.get(index).and_then(Option::as_deref).unwrap_or("");
            let number = |index: usize| cell(index).parse::<u64>().ok();
            keys.push(json!({
                "id": cell(0),
                "name": cell(1),
                "prefix": cell(2),
                "admin": cell(3) == "1",
                "created_ms": number(4),
                "expires_ms": number(5),
                "revoked_ms": number(6),
                "used_ms": number(7),
            }));
        }
        let next = if rows.len() == self.page_rows {
            keys.last().and_then(|key| key.get("id")).cloned()
        } else {
            None
        };
        reply(out, &json!({ "keys": keys, "next": next }), 200)
    }

    async fn revoke(&self, id: &str, out: &mut Out) -> Result<u16, (u16, &'static str)> {
        let rows = self
            .query("nanocloud_api_key_revoke", KEY_REVOKE, &[id])
            .await
            .map_err(|_| (503, "store"))?;
        let revoked: u64 = rows
            .first()
            .and_then(|row| row.first())
            .and_then(Option::as_deref)
            .and_then(|revoked| revoked.parse().ok())
            .ok_or((404, "not_found"))?;
        reply(
            out,
            &json!({ "id": id, "revoked": true, "revoked_ms": revoked }),
            200,
        )
    }

    async fn answer(&self, access: &Access, request: &Request<'_>, out: &mut Out) -> Option<u16> {
        let (path, query) = request.path.split_once('?').unwrap_or((request.path, ""));
        let rest = path.trim_start_matches('/').strip_prefix("v1/")?;
        let segments: Vec<&str> = rest.split('/').collect();
        let answered = match (request.method, segments.as_slice()) {
            (Method::Get, ["me"]) => reply(
                out,
                &json!({ "id": access.id, "admin": access.admin, "auth": true }),
                200,
            ),
            (_, ["keys", ..]) if !access.admin => Err((403, "admin_only")),
            (Method::Post, ["keys"]) => self.create(request, out).await,
            (Method::Get, ["keys"]) => self.list(query, out).await,
            (Method::Delete, ["keys", id]) | (Method::Post, ["keys", id, "revoke"]) => {
                self.revoke(id, out).await
            }
            _ => return None,
        };
        Some(answered.unwrap_or_else(|(status, kind)| refuse(status, kind, out)))
    }
}

fn parameter<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then_some(value)
    })
}

fn reply(out: &mut Out, value: &Value, status: u16) -> Result<u16, (u16, &'static str)> {
    out.clear();
    out.text(&value.to_string())
        .map_err(|_| (507, "response_bytes"))?;
    Ok(status)
}

fn refuse(status: u16, kind: &str, out: &mut Out) -> u16 {
    if crate::body::error(kind, out).is_err() {
        panic!("an error answer fits every output buffer");
    }
    status
}

impl Guard for Keys {
    fn check<'a>(&'a self, authorization: &'a str) -> Boxed<'a, Result<Access, Denied>> {
        Box::pin(self.verify(authorization))
    }

    fn route<'a>(
        &'a self,
        access: &'a Access,
        request: &'a Request<'a>,
        out: &'a mut Out,
    ) -> Boxed<'a, Option<u16>> {
        Box::pin(self.answer(access, request, out))
    }
}
