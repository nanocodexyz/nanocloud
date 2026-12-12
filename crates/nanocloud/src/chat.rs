use std::{str::FromStr, time::Duration};

use nanocode_agent::Thinking;
use serde_json::{Value, json};

use crate::{
    api::{request_id, streams, text_field},
    backends,
    clock::Instant,
    http::{self, Out, Request, Sink},
    platform::{
        EVENTS, Engine, Fault, SESSION_ONE, cell, identifier, number, parameter, parsed, reply,
        selection,
    },
    sessions::{self, Host},
};

const DEFAULT_SCOPE: &str = "default";

struct Ask {
    harness: String,
    model: String,
    instructions: String,
    prompt: String,
    thinking: String,
}

enum Ending {
    Done(Value),
    Failed(String),
    Cancelled,
    Lasted,
    Gone,
}

struct Chat<'a, 'b> {
    id: String,
    model: String,
    created: u64,
    usage: bool,
    sink: Option<&'a mut Sink<'b>>,
    opened: bool,
}

fn content(message: &Value) -> Result<String, Fault> {
    match message.get("content") {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(Value::Array(parts)) => parts
            .iter()
            .map(|part| match part.get("type").and_then(Value::as_str) {
                Some("text") => part
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or(Fault::Bad("messages")),
                _ => Err(Fault::Bad("messages")),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|texts| texts.join("\n")),
        Some(_) => Err(Fault::Bad("messages")),
    }
}

fn conversation(body: &Value, continuing: bool) -> Result<(String, String), Fault> {
    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .filter(|messages| !messages.is_empty())
        .ok_or(Fault::Bad("messages"))?;
    let mut instructions = Vec::new();
    let mut said = Vec::new();
    for message in messages {
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .ok_or(Fault::Bad("messages"))?;
        let text = content(message)?;
        match role {
            "system" | "developer" => instructions.push(text),
            "user" | "assistant" | "tool" => said.push((role, text)),
            _ => return Err(Fault::Bad("messages")),
        }
    }
    let Some(((role, last), earlier)) = said.split_last() else {
        return Err(Fault::Bad("messages"));
    };
    if *role != "user" || last.is_empty() {
        return Err(Fault::Bad("messages"));
    }
    if continuing || earlier.is_empty() {
        return Ok((instructions.join("\n\n"), last.clone()));
    }
    let mut prompt = String::from("The conversation so far:\n\n");
    for (role, text) in earlier {
        prompt.push_str(&format!("[{role}]\n{text}\n\n"));
    }
    prompt.push_str(&format!("Answer the user's latest message:\n\n{last}"));
    Ok((instructions.join("\n\n"), prompt))
}

fn usage(reported: &Value) -> Value {
    let count = |name: &str| reported.get(name).and_then(Value::as_u64).unwrap_or(0);
    json!({
        "prompt_tokens": count("input_tokens"),
        "completion_tokens": count("output_tokens"),
        "total_tokens": count("total_tokens"),
        "prompt_tokens_details": { "cached_tokens": count("cached_input_tokens") },
        "completion_tokens_details": { "reasoning_tokens": count("reasoning_output_tokens") },
    })
}

impl Chat<'_, '_> {
    fn frame(&self, choices: Value, usage: Option<Value>) -> String {
        let mut chunk = json!({
            "id": self.id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": choices,
        });
        if let Some(usage) = usage {
            chunk["usage"] = usage;
        }
        format!("data: {chunk}\n\n")
    }

    async fn send(&mut self, frame: &str) -> bool {
        match &mut self.sink {
            Some(sink) => sink.send(frame.as_bytes()).await.is_ok(),
            None => true,
        }
    }

    async fn delta(&mut self, field: &str, text: &str) -> bool {
        if !self.opened {
            self.opened = true;
            let open = self.frame(
                json!([{ "index": 0, "delta": { "role": "assistant", "content": "" }, "finish_reason": null }]),
                None,
            );
            if !self.send(&open).await {
                return false;
            }
        }
        if text.is_empty() {
            return true;
        }
        let mut delta = json!({});
        delta[field] = Value::from(text);
        let frame = self.frame(
            json!([{ "index": 0, "delta": delta, "finish_reason": null }]),
            None,
        );
        self.send(&frame).await
    }

    async fn finish(&mut self, reason: &str, reported: Option<&Value>) -> bool {
        if !self.delta("content", "").await {
            return false;
        }
        let last = self.frame(
            json!([{ "index": 0, "delta": {}, "finish_reason": reason }]),
            None,
        );
        if !self.send(&last).await {
            return false;
        }
        if self.usage {
            let counted = self.frame(json!([]), Some(usage(reported.unwrap_or(&Value::Null))));
            if !self.send(&counted).await {
                return false;
            }
        }
        self.send("data: [DONE]\n\n").await
    }

    async fn fail(&mut self, kind: &str, message: &str) -> bool {
        let error = json!({ "error": { "message": message, "type": kind, "code": kind } });
        self.send(&format!("data: {error}\n\n")).await && self.send("data: [DONE]\n\n").await
    }
}

impl Engine {
    fn resolve(
        &self,
        host: &dyn Host,
        scope: &str,
        model: &str,
    ) -> Result<(String, String), Fault> {
        let (harness, model) = match model.split_once('/') {
            Some((harness, model)) if backends::NAMES.contains(&harness) => {
                (harness.to_owned(), model.to_owned())
            }
            _ if backends::NAMES.contains(&model) => (model.to_owned(), String::new()),
            _ => {
                let listing = |harness: &&&str| {
                    backends::catalog(harness, &self.pi_providers)
                        .iter()
                        .any(|entry| entry.get("id").and_then(Value::as_str) == Some(model))
                };
                let harness = backends::NAMES
                    .iter()
                    .filter(listing)
                    .find(|harness| self.available(harness))
                    .or_else(|| backends::NAMES.iter().find(listing))
                    .ok_or(Fault::Bad("model"))?;
                ((*harness).to_owned(), model.to_owned())
            }
        };
        let mut chosen = json!({ "scope": scope, "harness": harness });
        if !model.is_empty() {
            chosen["model"] = Value::from(model);
        }
        let (_, harness, model) = selection(host, &chosen, &self.pi_providers, &self.settings)?;
        Ok((harness, model))
    }

    fn ask(&self, host: &dyn Host, scope: &str, body: &Value) -> Result<Ask, Fault> {
        let model = text_field(body, "model")?;
        if model.is_empty() {
            return Err(Fault::Bad("model"));
        }
        let (harness, model) = self.resolve(host, scope, model)?;
        let thinking = text_field(body, "reasoning_effort")?;
        if !thinking.is_empty() {
            Thinking::from_str(thinking).map_err(|_| Fault::Bad("reasoning_effort"))?;
        }
        let (instructions, prompt) = conversation(body, false)?;
        Ok(Ask {
            harness,
            model,
            instructions,
            prompt,
            thinking: thinking.to_owned(),
        })
    }

    pub(crate) async fn chat(
        &self,
        host: &dyn Host,
        request: &Request<'_>,
        query: &str,
        out: &mut Out,
        sink: &mut Sink<'_>,
    ) -> Result<u16, Fault> {
        let body = parsed(request.body)?;
        if body
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| !tools.is_empty())
        {
            return Err(Fault::Bad("tools"));
        }
        if body
            .get("n")
            .and_then(Value::as_u64)
            .is_some_and(|n| n != 1)
        {
            return Err(Fault::Bad("n"));
        }
        let streaming = match body.get("stream") {
            None | Some(Value::Null) => streams(request, query),
            Some(Value::Bool(streaming)) => *streaming,
            Some(_) => return Err(Fault::Bad("stream")),
        };
        let key = request_id(request.idempotency)?;
        let session = text_field(&body, "session")?;
        let (id, harness, model, prompt) = if session.is_empty() {
            let scope = match text_field(&body, "scope")? {
                "" => parameter(query, "scope").unwrap_or_else(|| DEFAULT_SCOPE.to_owned()),
                scope => scope.to_owned(),
            };
            let ask = self.ask(host, &scope, &body)?;
            if !self.available(&ask.harness) {
                return Err(Fault::Unavailable);
            }
            let (id, _) = self
                .insert_session(
                    host,
                    [
                        &scope,
                        &ask.harness,
                        &ask.model,
                        "",
                        &ask.thinking,
                        &ask.instructions,
                        key,
                        "",
                    ],
                )
                .await?;
            (id, ask.harness, ask.model, ask.prompt)
        } else {
            identifier(session)?;
            let rows = self
                .query("nanocloud_session", SESSION_ONE, &[session])
                .await?;
            let row = rows.first().ok_or(Fault::Missing)?;
            let (harness, model) = (cell(row, 2)?.to_owned(), cell(row, 3)?.to_owned());
            let (_, prompt) = conversation(&body, true)?;
            (session.to_owned(), harness, model, prompt)
        };
        let (turn, _, after) = self.create_turn(&id, &prompt, key).await?;
        let usage_wanted = body
            .get("stream_options")
            .and_then(|options| options.get("include_usage"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if streaming && sink.send(http::SSE_HEAD).await.is_err() {
            return Ok(http::STREAMED);
        }
        let mut chat = Chat {
            id: format!("chatcmpl-{id}-{turn}"),
            model: format!("{harness}/{model}"),
            created: 0,
            usage: usage_wanted,
            sink: if streaming { Some(sink) } else { None },
            opened: false,
        };
        let mut said = String::new();
        let mut thought = String::new();
        let ending = self
            .follow_chat(&id, after, turn, &mut chat, &mut said, &mut thought)
            .await?;
        if streaming {
            match &ending {
                Ending::Done(data) => {
                    let last = data
                        .get("final_message")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if (!said.is_empty() || chat.delta("content", last).await)
                        && chat.finish("stop", data.get("usage")).await
                    {}
                }
                Ending::Cancelled => {
                    chat.finish("cancelled", None).await;
                }
                Ending::Failed(error) => {
                    chat.fail("turn_failed", error).await;
                }
                Ending::Lasted => {
                    chat.fail(
                        "timeout",
                        "the turn is still running; follow its session's events",
                    )
                    .await;
                }
                Ending::Gone => {}
            }
            return Ok(http::STREAMED);
        }
        let (message, reported, reason) = match ending {
            Ending::Done(data) => {
                let last = data
                    .get("final_message")
                    .and_then(Value::as_str)
                    .filter(|last| !last.is_empty())
                    .map_or(said, str::to_owned);
                (last, data.get("usage").cloned(), "stop")
            }
            Ending::Cancelled => (said, None, "cancelled"),
            Ending::Failed(error) => {
                reply(
                    out,
                    &json!({ "error": "turn_failed", "message": error, "id": chat.id, "session": id, "turn": turn }),
                )?;
                return Ok(502);
            }
            Ending::Lasted | Ending::Gone => {
                reply(
                    out,
                    &json!({ "error": "timeout", "id": chat.id, "session": id, "turn": turn }),
                )?;
                return Ok(504);
            }
        };
        let mut message = json!({ "role": "assistant", "content": message });
        if !thought.is_empty() {
            message["reasoning_content"] = Value::from(thought);
        }
        reply(
            out,
            &json!({
                "id": chat.id,
                "object": "chat.completion",
                "created": chat.created,
                "model": chat.model,
                "choices": [{ "index": 0, "message": message, "finish_reason": reason }],
                "usage": usage(reported.as_ref().unwrap_or(&Value::Null)),
                "session": id,
                "turn": turn,
            }),
        )
    }

    async fn follow_chat(
        &self,
        id: &str,
        after: u64,
        turn: u64,
        chat: &mut Chat<'_, '_>,
        said: &mut String,
        thought: &mut String,
    ) -> Result<Ending, Fault> {
        let limit = self.settings.page_rows.to_string();
        let lasting = Duration::from_millis(self.settings.stream_ms_max);
        let keepalive = Duration::from_millis(self.settings.keepalive_ms);
        let started = Instant::now();
        let mut quiet = Instant::now();
        let mut after = after;
        loop {
            let after_text = after.to_string();
            let rows = self
                .query(
                    "nanocloud_session_events",
                    EVENTS,
                    &[id, &after_text, &limit],
                )
                .await?;
            for row in &rows {
                let (seq, at, turn_of, kind) = (
                    number(row, 0)?,
                    number(row, 1)?,
                    number(row, 2)?,
                    cell(row, 3)?,
                );
                after = seq;
                if turn_of != turn {
                    continue;
                }
                if chat.created == 0 {
                    chat.created = at / 1000;
                }
                quiet = Instant::now();
                let data: Value = serde_json::from_str(cell(row, 4)?).unwrap_or(Value::Null);
                let text = data.get("text").and_then(Value::as_str).unwrap_or_default();
                let sent = match kind {
                    "assistant.delta" => {
                        said.push_str(text);
                        chat.delta("content", text).await
                    }
                    "reasoning.delta" => {
                        thought.push_str(text);
                        chat.delta("reasoning_content", text).await
                    }
                    "turn.done" => return Ok(Ending::Done(data)),
                    "turn.cancelled" => return Ok(Ending::Cancelled),
                    "turn.failed" => {
                        let error = data.get("error").and_then(Value::as_str).unwrap_or(kind);
                        return Ok(Ending::Failed(error.to_owned()));
                    }
                    _ => true,
                };
                if !sent {
                    return Ok(Ending::Gone);
                }
            }
            if started.elapsed() >= lasting {
                return Ok(Ending::Lasted);
            }
            if rows.is_empty() {
                if quiet.elapsed() >= keepalive {
                    if !chat.send(": keepalive\n\n").await {
                        return Ok(Ending::Gone);
                    }
                    quiet = Instant::now();
                }
                sessions::wait(self.settings.tick_ms).await;
            }
        }
    }
}
