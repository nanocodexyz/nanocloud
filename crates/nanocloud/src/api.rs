use std::{str::FromStr, time::Duration};

use nanocode_agent::Thinking;
use serde_json::{Value, json};

use crate::{
    backends,
    clock::Instant,
    http::{self, Out, Request, Sink},
    platform::{
        EVENTS, Engine, Fault, ID_BYTES_MAX, SESSION_ONE, cell, identifier, number, outcome,
        parameter, parsed, reply, selection, session, session_columns,
    },
    sessions::{self, Host},
};

const TERMINAL: [&str; 3] = ["turn.done", "turn.failed", "turn.cancelled"];
const EVENT_STREAM: &str = "text/event-stream";

const SESSION_OPEN: &str = "INSERT INTO nanocloud_session (id, scope, part, harness, model, created_ms, title, thinking, instructions, idempotency, hand) VALUES (uuidv7()::text, $1::text, CAST($2::text AS INTEGER), $3::text, $4::text, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), NULLIF($5::text, ''), NULLIF($6::text, ''), NULLIF($7::text, ''), NULLIF($8::text, ''), NULLIF($9::text, '')) ON CONFLICT (scope, idempotency) WHERE idempotency IS NOT NULL DO NOTHING RETURNING id";
const SESSION_BY_KEY: &str =
    "SELECT id FROM nanocloud_session WHERE scope = $1::text AND idempotency = $2::text";
const SESSION_LIVE: &str = "SELECT CASE WHEN deleted_ms IS NULL THEN '1' ELSE '0' END FROM nanocloud_session WHERE id = $1::text";
const SESSION_TITLE: &str = "UPDATE nanocloud_session SET title = NULLIF($2::text, '') WHERE id = $1::text AND deleted_ms IS NULL RETURNING id";
const SESSION_DELETE: &str = "WITH d AS (UPDATE nanocloud_session SET deleted_ms = coalesce(deleted_ms, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)) WHERE id = $1::text RETURNING id, deleted_ms), c AS (UPDATE nanocloud_session_input SET cancel = TRUE WHERE session = (SELECT id FROM d) AND state IN ('queued', 'started') RETURNING turn) SELECT CAST(d.deleted_ms AS TEXT), CAST((SELECT count(*) FROM c) AS TEXT) FROM d";
const SESSION_PAGE: &str = concat!(
    session_columns!(),
    " WHERE s.scope = $1::text AND ($2::text = '1' OR s.deleted_ms IS NULL) AND ($3::text = '' OR (s.created_ms, s.id) < (SELECT c.created_ms, c.id FROM nanocloud_session c WHERE c.id = $3::text)) ORDER BY s.created_ms DESC, s.id DESC LIMIT CAST($4::text AS BIGINT)"
);
const TURN_NEW: &str = "WITH e AS (SELECT turn FROM nanocloud_session_input WHERE session = $1::text AND request_id = NULLIF($4::text, '')), t AS (UPDATE nanocloud_session SET turns = turns + 1 WHERE id = $1::text AND deleted_ms IS NULL AND NOT EXISTS (SELECT 1 FROM e) RETURNING id, turns, events), i AS (INSERT INTO nanocloud_session_input (session, turn, prompt, created_ms, state, origin, request_id) SELECT t.id, t.turns, $2::text, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), 'queued', $3::text, NULLIF($4::text, '') FROM t ON CONFLICT (session, request_id) WHERE request_id IS NOT NULL DO NOTHING RETURNING turn) SELECT CAST(i.turn AS TEXT), '1', CAST((SELECT events FROM t) AS TEXT) FROM i UNION ALL SELECT CAST(e.turn AS TEXT), '0', CAST((SELECT coalesce(min(v.seq) - 1, (SELECT s.events FROM nanocloud_session s WHERE s.id = $1::text)) FROM nanocloud_session_event v WHERE v.session = $1::text AND v.turn = e.turn) AS TEXT) FROM e";
macro_rules! turn_columns {
    () => {
        "SELECT CAST(turn AS TEXT), coalesce(request_id, ''), origin, state, CASE WHEN cancel THEN '1' ELSE '0' END, prompt, CAST(created_ms AS TEXT), coalesce(CAST(started_ms AS TEXT), ''), coalesce(CAST(ended_ms AS TEXT), ''), coalesce(final_message, ''), coalesce(error, ''), coalesce(usage, '') FROM nanocloud_session_input"
    };
}
const SESSION_HAND: &str = "SELECT scope, coalesce(hand, '') FROM nanocloud_session WHERE id = $1::text AND deleted_ms IS NULL";
const HAND_SWITCH: &str = "UPDATE nanocloud_session SET hand = NULLIF($2::text, ''), part = CAST($3::text AS INTEGER), epoch = epoch + 1 WHERE id = $1::text AND deleted_ms IS NULL AND coalesce(hand, '') = $4::text AND NOT EXISTS (SELECT 1 FROM nanocloud_session_input i WHERE i.session = $1::text AND i.state IN ('queued', 'started')) RETURNING id";
const TURNS: &str = concat!(
    turn_columns!(),
    " WHERE session = $1::text AND turn > CAST($2::text AS BIGINT) ORDER BY nanocloud_session_input.turn LIMIT CAST($3::text AS BIGINT)"
);
const TURN_ONE: &str = concat!(
    turn_columns!(),
    " WHERE session = $1::text AND turn = CAST($2::text AS BIGINT)"
);
const TURN_CANCEL: &str = "UPDATE nanocloud_session_input SET cancel = TRUE WHERE session = $1::text AND turn = CAST($2::text AS BIGINT) AND state IN ('queued', 'started') RETURNING CAST(turn AS TEXT)";
const USAGE: &str = "SELECT s.harness, s.model, CAST(count(i.usage) AS TEXT), CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'input_tokens' AS BIGINT)), 0) AS TEXT), CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'cached_input_tokens' AS BIGINT)), 0) AS TEXT), CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'output_tokens' AS BIGINT)), 0) AS TEXT), CAST(coalesce(sum(CAST(i.usage::jsonb ->> 'reasoning_output_tokens' AS BIGINT)), 0) AS TEXT), coalesce(CAST(sum(CAST(i.usage::jsonb ->> 'cost_nano_usd' AS BIGINT)) AS TEXT), '') FROM nanocloud_session s JOIN nanocloud_session_input i ON i.session = s.id WHERE ($1::text = '' OR s.scope = $1::text) AND i.usage IS NOT NULL AND i.ended_ms >= CAST($2::text AS BIGINT) AND i.ended_ms < CAST($3::text AS BIGINT) GROUP BY s.harness, s.model ORDER BY s.harness, s.model";

pub(crate) fn request_id(text: &str) -> Result<&str, Fault> {
    if text.len() > ID_BYTES_MAX
        || !text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return Err(Fault::Bad("idempotency_key"));
    }
    Ok(text)
}

pub(crate) fn text_field<'a>(body: &'a Value, name: &'static str) -> Result<&'a str, Fault> {
    match body.get(name) {
        None | Some(Value::Null) => Ok(""),
        Some(Value::String(text)) => Ok(text),
        Some(_) => Err(Fault::Bad(name)),
    }
}

pub(crate) fn streams(request: &Request<'_>, query: &str) -> bool {
    request.accept.contains(EVENT_STREAM) || parameter(query, "stream").as_deref() == Some("1")
}

pub(crate) fn counted(query: &str, name: &'static str, default: u64) -> Result<u64, Fault> {
    parameter(query, name)
        .map(|value| value.parse().map_err(|_| Fault::Bad(name)))
        .transpose()
        .map(|value| value.unwrap_or(default))
}

fn turn_json(id: &str, row: &[Option<String>]) -> Result<Value, Fault> {
    let optional = |index: usize| -> Result<Value, Fault> {
        let text = cell(row, index)?;
        Ok(if text.is_empty() {
            Value::Null
        } else {
            Value::from(text)
        })
    };
    let moment =
        |index: usize| -> Result<Value, Fault> { Ok(cell(row, index)?.parse::<u64>().ok().into()) };
    let usage = cell(row, 11)?;
    Ok(json!({
        "session": id,
        "turn": number(row, 0)?,
        "request_id": optional(1)?,
        "origin": cell(row, 2)?,
        "state": outcome(cell(row, 3)?, cell(row, 4)? == "1"),
        "prompt": cell(row, 5)?,
        "created_ms": number(row, 6)?,
        "started_ms": moment(7)?,
        "ended_ms": moment(8)?,
        "final_message": optional(9)?,
        "error": optional(10)?,
        "usage": serde_json::from_str::<Value>(usage).unwrap_or(Value::Null),
    }))
}

fn totals(row: &[Option<String>], first: usize) -> Result<Value, Fault> {
    Ok(json!({
        "turns": number(row, first)?,
        "input_tokens": number(row, first + 1)?,
        "cached_input_tokens": number(row, first + 2)?,
        "output_tokens": number(row, first + 3)?,
        "reasoning_output_tokens": number(row, first + 4)?,
        "cost_nano_usd": cell(row, first + 5)?.parse::<u64>().ok(),
    }))
}

impl Engine {
    pub(crate) fn available(&self, harness: &str) -> bool {
        matches!(self.logins.get(harness), Some(Ok(())))
    }

    pub(crate) fn models(&self, out: &mut Out) -> Result<u16, Fault> {
        let mut data = Vec::new();
        for harness in backends::NAMES {
            let available = self.available(harness);
            for mut model in backends::catalog(harness, &self.pi_providers) {
                model["object"] = Value::from("model");
                model["owned_by"] = Value::from(harness);
                model["available"] = Value::from(available);
                data.push(model);
            }
        }
        reply(out, &json!({ "object": "list", "data": data }))
    }

    pub(crate) fn backends(&self, out: &mut Out) -> Result<u16, Fault> {
        let listed = backends::NAMES
            .iter()
            .map(|harness| {
                let models: Vec<Value> = backends::catalog(harness, &self.pi_providers)
                    .into_iter()
                    .filter_map(|model| model.get("id").cloned())
                    .collect();
                let mut entry = json!({
                    "id": harness,
                    "available": self.available(harness),
                    "default_model": self
                        .settings
                        .models
                        .iter()
                        .find(|(named, _)| named == harness)
                        .map(|(_, model)| model.clone())
                        .or_else(|| backends::default_model(harness, &self.pi_providers)),
                    "models": models,
                    "any_model": !backends::strict(harness),
                });
                if let Some(Err(error)) = self.logins.get(*harness) {
                    entry["error"] = Value::from(error.as_str());
                }
                if *harness == backends::PI {
                    entry["providers"] = json!(self.pi_providers);
                }
                entry
            })
            .collect::<Vec<_>>();
        reply(out, &json!({ "backends": listed }))
    }

    pub(crate) fn me(&self, out: &mut Out) -> Result<u16, Fault> {
        reply(out, &json!({ "id": null, "admin": true, "auth": false }))
    }

    async fn session_json(&self, id: &str) -> Result<Value, Fault> {
        let rows = self.query("nanocloud_session", SESSION_ONE, &[id]).await?;
        session(rows.first().ok_or(Fault::Missing)?)
    }

    async fn live(&self, id: &str) -> Result<bool, Fault> {
        let rows = self
            .query("nanocloud_session_live", SESSION_LIVE, &[id])
            .await?;
        let row = rows.first().ok_or(Fault::Missing)?;
        Ok(cell(row, 0)? == "1")
    }

    pub(crate) async fn create_turn(
        &self,
        id: &str,
        prompt: &str,
        key: &str,
    ) -> Result<(u64, bool, u64), Fault> {
        let rows = self
            .query("nanocloud_turn_new", TURN_NEW, &[id, prompt, "api", key])
            .await?;
        if let Some(row) = rows.first() {
            return Ok((number(row, 0)?, cell(row, 1)? == "1", number(row, 2)?));
        }
        if self.live(id).await? {
            return Err(Fault::Conflict("request_in_flight"));
        }
        Err(Fault::Conflict("deleted"))
    }

    pub(crate) async fn open_session(
        &self,
        host: &dyn Host,
        request: &Request<'_>,
        out: &mut Out,
        sink: &mut Sink<'_>,
    ) -> Result<u16, Fault> {
        let body = parsed(request.body)?;
        let (scope, harness, model) = selection(host, &body, &self.pi_providers, &self.settings)?;
        if !self.available(&harness) {
            return Err(Fault::Unavailable);
        }
        let thinking = text_field(&body, "thinking")?;
        if !thinking.is_empty() {
            Thinking::from_str(thinking).map_err(|_| Fault::Bad("thinking"))?;
        }
        let title = text_field(&body, "title")?;
        let instructions = text_field(&body, "instructions")?;
        let prompt = text_field(&body, "prompt")?;
        let key = request_id(request.idempotency)?;
        let hand = match text_field(&body, "hand")? {
            "" | crate::handlink::HOSTED => String::new(),
            named => self.hand_named(request.authorization, named).await?,
        };
        let (id, created) = self
            .insert_session(
                host,
                [
                    &scope,
                    &harness,
                    &model,
                    title,
                    thinking,
                    instructions,
                    key,
                    &hand,
                ],
            )
            .await?;
        let turn = if prompt.is_empty() {
            None
        } else {
            Some(self.create_turn(&id, prompt, key).await?)
        };
        if let Some((turn, _, after)) = turn
            && streams(request, "")
        {
            return self.stream(&id, after, Some(turn), out, sink).await;
        }
        let mut answer = self.session_json(&id).await?;
        answer["turn"] = turn.map(|(turn, _, _)| turn).into();
        reply(out, &answer)?;
        Ok(if created { 201 } else { 200 })
    }

    pub(crate) async fn insert_session(
        &self,
        host: &dyn Host,
        [
            scope,
            harness,
            model,
            title,
            thinking,
            instructions,
            key,
            hand,
        ]: [&str; 8],
    ) -> Result<(String, bool), Fault> {
        let part = if hand.is_empty() {
            host.partition(scope)
        } else {
            host.partition(&crate::handlink::native_scope(hand))
        }
        .to_string();
        let rows = self
            .query(
                "nanocloud_session_open",
                SESSION_OPEN,
                &[
                    scope,
                    &part,
                    harness,
                    model,
                    title,
                    thinking,
                    instructions,
                    key,
                    hand,
                ],
            )
            .await?;
        if let Some(row) = rows.first() {
            return Ok((cell(row, 0)?.to_owned(), true));
        }
        let rows = self
            .query("nanocloud_session_by_key", SESSION_BY_KEY, &[scope, key])
            .await?;
        let row = rows.first().ok_or(Fault::Store)?;
        Ok((cell(row, 0)?.to_owned(), false))
    }

    pub(crate) async fn page(&self, query: &str, out: &mut Out) -> Result<u16, Fault> {
        let scope = parameter(query, "scope").ok_or(Fault::Bad("scope"))?;
        let limit = counted(query, "limit", self.settings.page_rows as u64)?;
        if limit == 0 || limit > self.settings.page_rows as u64 {
            return Err(Fault::Bad("limit"));
        }
        let before = parameter(query, "before").unwrap_or_default();
        if !before.is_empty() {
            identifier(&before)?;
        }
        let deleted = if parameter(query, "deleted").as_deref() == Some("1") {
            "1"
        } else {
            "0"
        };
        let limit_text = limit.to_string();
        let rows = self
            .query(
                "nanocloud_sessions",
                SESSION_PAGE,
                &[&scope, deleted, &before, &limit_text],
            )
            .await?;
        let sessions = rows
            .iter()
            .map(|row| session(row))
            .collect::<Result<Vec<_>, _>>()?;
        let next = if rows.len() as u64 == limit {
            sessions.last().and_then(|last| last.get("id")).cloned()
        } else {
            None
        };
        reply(out, &json!({ "sessions": sessions, "next": next }))
    }

    pub(crate) async fn update(
        &self,
        id: &str,
        request: &Request<'_>,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        identifier(id)?;
        let body = parsed(request.body)?;
        if body.get("title").is_some() {
            let title = text_field(&body, "title")?;
            let rows = self
                .query("nanocloud_session_title", SESSION_TITLE, &[id, title])
                .await?;
            if rows.is_empty() {
                return Err(Fault::Missing);
            }
        }
        reply(out, &self.session_json(id).await?)
    }

    pub(crate) async fn remove(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let rows = self
            .query("nanocloud_session_delete", SESSION_DELETE, &[id])
            .await?;
        let row = rows.first().ok_or(Fault::Missing)?;
        reply(
            out,
            &json!({
                "id": id,
                "deleted": true,
                "deleted_ms": number(row, 0)?,
                "cancelled": number(row, 1)?,
            }),
        )
    }

    async fn hand_named(&self, authorization: &str, named: &str) -> Result<String, Fault> {
        self.links()
            .resolve(authorization, named)
            .await
            .map_err(|_| Fault::Store)?
            .ok_or(Fault::Bad("hand"))
    }

    async fn switch_hand(
        &self,
        host: &dyn Host,
        id: &str,
        hand: &str,
        prompt: &str,
    ) -> Result<String, Fault> {
        let rows = self
            .query("nanocloud_session_hand", SESSION_HAND, &[id])
            .await?;
        let row = rows.first().ok_or(Fault::Missing)?;
        let (scope, current) = (cell(row, 0)?, cell(row, 1)?);
        if current == hand {
            return Ok(prompt.to_owned());
        }
        let part = if hand.is_empty() {
            host.partition(scope)
        } else {
            host.partition(&crate::handlink::native_scope(hand))
        }
        .to_string();
        let switched = self
            .query(
                "nanocloud_session_hand_switch",
                HAND_SWITCH,
                &[id, hand, &part, current],
            )
            .await?;
        if switched.is_empty() {
            return Err(Fault::Conflict("session_busy"));
        }
        let note = self.links().note(hand).await.map_err(|_| Fault::Store)?;
        Ok(format!(
            "This session now runs on another hand. {note}

{prompt}"
        ))
    }

    pub(crate) async fn turn(
        &self,
        host: &dyn Host,
        id: &str,
        request: &Request<'_>,
        out: &mut Out,
        sink: &mut Sink<'_>,
    ) -> Result<u16, Fault> {
        identifier(id)?;
        let body = parsed(request.body)?;
        let prompt = text_field(&body, "prompt")?;
        if prompt.is_empty() {
            return Err(Fault::Bad("prompt"));
        }
        let key = match text_field(&body, "request_id")? {
            "" => request_id(request.idempotency)?,
            key => request_id(key)?,
        };
        let prompt = match text_field(&body, "hand")? {
            "" => prompt.to_owned(),
            crate::handlink::HOSTED => self.switch_hand(host, id, "", prompt).await?,
            named => {
                let hand = self.hand_named(request.authorization, named).await?;
                self.switch_hand(host, id, &hand, prompt).await?
            }
        };
        let (turn, created, after) = self.create_turn(id, &prompt, key).await?;
        let (path, query) = request.path.split_once('?').unwrap_or((request.path, ""));
        if streams(request, query) {
            return self.stream(id, after, Some(turn), out, sink).await;
        }
        let key = if key.is_empty() {
            Value::Null
        } else {
            Value::from(key)
        };
        reply(
            out,
            &json!({ "id": id, "session": id, "turn": turn, "request_id": key, "created": created }),
        )?;
        Ok(if created && path.ends_with("/turns") {
            201
        } else {
            200
        })
    }

    pub(crate) async fn turns(&self, id: &str, query: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let after = counted(query, "after", 0)?;
        let limit = counted(query, "limit", self.settings.page_rows as u64)?;
        if limit == 0 || limit > self.settings.page_rows as u64 {
            return Err(Fault::Bad("limit"));
        }
        let (after_text, limit_text) = (after.to_string(), limit.to_string());
        let rows = self
            .query("nanocloud_turns", TURNS, &[id, &after_text, &limit_text])
            .await?;
        if rows.is_empty() {
            self.live(id).await?;
        }
        let turns = rows
            .iter()
            .map(|row| turn_json(id, row))
            .collect::<Result<Vec<_>, _>>()?;
        let next = if rows.len() as u64 == limit {
            turns.last().and_then(|last| last.get("turn")).cloned()
        } else {
            None
        };
        reply(out, &json!({ "id": id, "turns": turns, "next": next }))
    }

    pub(crate) async fn one_turn(&self, id: &str, turn: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        turn.parse::<u64>().map_err(|_| Fault::Bad("turn"))?;
        let rows = self.query("nanocloud_turn", TURN_ONE, &[id, turn]).await?;
        reply(out, &turn_json(id, rows.first().ok_or(Fault::Missing)?)?)
    }

    pub(crate) async fn cancel_turn(
        &self,
        id: &str,
        turn: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        identifier(id)?;
        let number_of = turn.parse::<u64>().map_err(|_| Fault::Bad("turn"))?;
        let rows = self
            .query("nanocloud_turn_cancel", TURN_CANCEL, &[id, turn])
            .await?;
        if rows.is_empty() {
            let rows = self.query("nanocloud_turn", TURN_ONE, &[id, turn]).await?;
            if rows.is_empty() {
                return Err(Fault::Missing);
            }
            return Err(Fault::Conflict("turn_ended"));
        }
        reply(
            out,
            &json!({ "id": id, "turn": number_of, "cancelling": true }),
        )
    }

    pub(crate) async fn session_usage(&self, id: &str, out: &mut Out) -> Result<u16, Fault> {
        identifier(id)?;
        let session = self.session_json(id).await?;
        reply(
            out,
            &json!({
                "id": id,
                "harness": session["harness"],
                "model": session["model"],
                "usage": session["usage"],
            }),
        )
    }

    pub(crate) async fn usage(&self, query: &str, out: &mut Out) -> Result<u16, Fault> {
        let scope = parameter(query, "scope").unwrap_or_default();
        let since = counted(query, "since", 0)?;
        let until = counted(query, "until", i64::MAX as u64)?;
        if since >= until || until > i64::MAX as u64 {
            return Err(Fault::Bad("until"));
        }
        let (since_text, until_text) = (since.to_string(), until.to_string());
        let rows = self
            .query(
                "nanocloud_usage",
                USAGE,
                &[&scope, &since_text, &until_text],
            )
            .await?;
        let mut sum = [0u64; 5];
        let mut cost: Option<u64> = None;
        let mut models = Vec::with_capacity(rows.len());
        for row in &rows {
            let entry = totals(row, 2)?;
            for (index, field) in [
                "turns",
                "input_tokens",
                "cached_input_tokens",
                "output_tokens",
                "reasoning_output_tokens",
            ]
            .iter()
            .enumerate()
            {
                sum[index] += entry[*field].as_u64().unwrap_or(0);
            }
            if let Some(priced) = entry["cost_nano_usd"].as_u64() {
                cost = Some(cost.unwrap_or(0) + priced);
            }
            let mut entry = entry;
            entry["harness"] = Value::from(cell(row, 0)?);
            entry["model"] = Value::from(cell(row, 1)?);
            models.push(entry);
        }
        reply(
            out,
            &json!({
                "scope": if scope.is_empty() { Value::Null } else { Value::from(scope) },
                "since_ms": since,
                "until_ms": until,
                "models": models,
                "total": {
                    "turns": sum[0],
                    "input_tokens": sum[1],
                    "cached_input_tokens": sum[2],
                    "output_tokens": sum[3],
                    "reasoning_output_tokens": sum[4],
                    "cost_nano_usd": cost,
                },
            }),
        )
    }

    pub(crate) async fn events_or_stream(
        &self,
        id: &str,
        query: &str,
        request: &Request<'_>,
        out: &mut Out,
        sink: &mut Sink<'_>,
    ) -> Result<u16, Fault> {
        if !streams(request, query) {
            return self.events(id, query, out).await;
        }
        identifier(id)?;
        self.live(id).await?;
        let after = match request.last_event.parse::<u64>() {
            Ok(after) => after,
            Err(_) => counted(query, "after", 0)?,
        };
        let turn = parameter(query, "turn")
            .map(|turn| turn.parse::<u64>().map_err(|_| Fault::Bad("turn")))
            .transpose()?;
        self.stream(id, after, turn, out, sink).await
    }

    async fn stream(
        &self,
        id: &str,
        after: u64,
        turn: Option<u64>,
        out: &mut Out,
        sink: &mut Sink<'_>,
    ) -> Result<u16, Fault> {
        if sink.send(http::SSE_HEAD).await.is_err() {
            return Ok(http::STREAMED);
        }
        let retry = format!("retry: {}\n\n", self.settings.tick_ms);
        if sink.send(retry.as_bytes()).await.is_err() {
            return Ok(http::STREAMED);
        }
        let limit = self.settings.page_rows.to_string();
        let lasting = Duration::from_millis(self.settings.stream_ms_max);
        let keepalive = Duration::from_millis(self.settings.keepalive_ms);
        let started = Instant::now();
        let mut quiet = Instant::now();
        let mut after = after;
        loop {
            let after_text = after.to_string();
            let Ok(rows) = self
                .query(
                    "nanocloud_session_events",
                    EVENTS,
                    &[id, &after_text, &limit],
                )
                .await
            else {
                return Ok(http::STREAMED);
            };
            let mut ended = false;
            for row in &rows {
                let (seq, at, turn_of, kind, data) = (
                    number(row, 0)?,
                    number(row, 1)?,
                    number(row, 2)?,
                    cell(row, 3)?,
                    cell(row, 4)?,
                );
                let frame = format!(
                    "id: {seq}\nevent: {kind}\ndata: {{\"seq\":{seq},\"at_ms\":{at},\"turn\":{turn_of},\"kind\":{},\"data\":{data}}}\n\n",
                    Value::from(kind)
                );
                out.clear();
                let written = if frame.len() <= out.capacity() {
                    out.text(&frame)
                } else {
                    out.text(&format!(
                        "id: {seq}\nevent: {kind}\ndata: {{\"seq\":{seq},\"at_ms\":{at},\"turn\":{turn_of},\"kind\":{},\"data\":{{\"omitted_bytes\":{}}}}}\n\n",
                        Value::from(kind),
                        data.len()
                    ))
                };
                if written.is_err() || sink.send(out.body()).await.is_err() {
                    return Ok(http::STREAMED);
                }
                after = seq;
                quiet = Instant::now();
                if turn == Some(turn_of) && TERMINAL.contains(&kind) {
                    ended = true;
                    break;
                }
            }
            if ended || started.elapsed() >= lasting {
                return Ok(http::STREAMED);
            }
            if rows.is_empty() {
                if quiet.elapsed() >= keepalive {
                    if sink.send(b": keepalive\n\n").await.is_err() {
                        return Ok(http::STREAMED);
                    }
                    quiet = Instant::now();
                }
                sessions::wait(self.settings.tick_ms).await;
            }
        }
    }
}
