use std::collections::VecDeque;
use std::time::{Duration, Instant};

use nanocode_tui::transcript::{
    CellKind, NoticeLevel, ToolCell, ToolStatus, Transcript, TranscriptPolicy,
};
use serde_json::Value;

use crate::api::{Event, number, text};
use crate::diff::Change;

const TOOL_PREVIEW_LINES: usize = 6;
const DIFF_PREVIEW_LINES: usize = 40;
const TITLE_CHARS: usize = 80;
const PATCH_START: &str = "*** Begin Patch";
const PATCH_END: &str = "*** End Patch";

#[derive(Clone, Debug)]
pub struct Hand {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub os: String,
    pub directory: String,
    pub online: bool,
    pub seen_ms: i64,
}

pub fn transcript() -> Transcript {
    Transcript::new(TranscriptPolicy {
        collapsed_preview_lines: TOOL_PREVIEW_LINES,
        collapsed_diff_lines: DIFF_PREVIEW_LINES,
    })
}

pub fn running(state: &str) -> bool {
    matches!(state, "running" | "started" | "queued")
}

pub fn needs_you(state: &str) -> bool {
    state == "failed"
}

pub fn title_of(words: &str) -> String {
    words
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .chars()
        .take(TITLE_CHARS)
        .collect()
}

pub struct Log {
    pub transcript: Transcript,
    pub cursor: u64,
    pub turn_started: Option<Instant>,
    assistant: Option<usize>,
    reasoning: Option<usize>,
    answered: bool,
    warned: Option<String>,
    echoes: VecDeque<String>,
    pub state: Option<String>,
    pub title: Option<String>,
    pub changes: Vec<Change>,
    pending: Vec<(String, Vec<Change>)>,
}

fn body(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

fn arguments_of(data: &Value) -> Value {
    match data.get("arguments") {
        Some(Value::String(raw)) => match serde_json::from_str::<Value>(raw) {
            Ok(parsed) if parsed.is_object() => parsed,
            _ => Value::String(raw.clone()),
        },
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

fn shown_input(arguments: &Value) -> String {
    match arguments.get("script").or_else(|| arguments.get("command")) {
        Some(Value::String(script)) => script.clone(),
        _ => body(arguments),
    }
}

fn output_of(data: &Value) -> Option<String> {
    if let Some(output) = data
        .get("structured_result")
        .and_then(|structured| structured.get("output"))
    {
        return Some(body(output));
    }
    let result = data.get("result")?;
    if let Some(text) = result.get("text").and_then(Value::as_str) {
        return Some(text.to_owned());
    }
    if let Some(blocks) = result.get("content_blocks").and_then(Value::as_array) {
        let joined: Vec<&str> = blocks
            .iter()
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .collect();
        return Some(joined.join("\n"));
    }
    Some(body(result))
}

fn string(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn patches(script: &str) -> Vec<Change> {
    let mut found = Vec::new();
    let mut rest = script;
    while let Some(start) = rest.find(PATCH_START) {
        let tail = &rest[start..];
        let end = tail
            .find(PATCH_END)
            .map_or(tail.len(), |end| end + PATCH_END.len());
        found.push(Change::Patch(tail[..end].to_owned()));
        rest = &tail[end..];
    }
    found
}

fn edits(name: &str, input: &Value) -> Vec<Change> {
    let path = string(input, "file_path").or_else(|| string(input, "path"));
    match (name, path) {
        ("Edit" | "edit", Some(path)) => vec![Change::Snippet {
            path,
            before: string(input, "old_string").unwrap_or_default(),
            after: string(input, "new_string").unwrap_or_default(),
        }],
        ("MultiEdit", Some(path)) => input
            .get("edits")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .map(|edit| Change::Snippet {
                path: path.clone(),
                before: string(edit, "old_string").unwrap_or_default(),
                after: string(edit, "new_string").unwrap_or_default(),
            })
            .collect(),
        ("Write" | "write", Some(path)) => vec![Change::Snippet {
            path,
            before: String::new(),
            after: string(input, "content").unwrap_or_default(),
        }],
        _ => match input {
            Value::String(raw) => patches(raw),
            other => ["script", "input", "patch", "command"]
                .iter()
                .find_map(|key| string(other, key))
                .map(|raw| patches(&raw))
                .unwrap_or_default(),
        },
    }
}

impl Default for Log {
    fn default() -> Self {
        Self {
            transcript: transcript(),
            cursor: 0,
            turn_started: None,
            assistant: None,
            reasoning: None,
            answered: false,
            warned: None,
            echoes: VecDeque::new(),
            state: None,
            title: None,
            changes: Vec::new(),
            pending: Vec::new(),
        }
    }
}

impl Log {
    pub fn said(&mut self, words: &str) {
        self.transcript.push(CellKind::User(words.to_owned()));
        self.echoes.push_back(words.to_owned());
        self.title.get_or_insert_with(|| title_of(words));
        self.assistant = None;
        self.reasoning = None;
    }

    pub fn notice(&mut self, level: NoticeLevel, words: String) {
        self.transcript.push(CellKind::Notice(level, words));
    }

    pub fn status(&mut self, status: &str) -> bool {
        if status.is_empty() || self.state.as_deref() == Some(status) {
            return false;
        }
        if running(status) {
            self.turn_started.get_or_insert_with(Instant::now);
        } else {
            self.turn_started = None;
        }
        self.state = Some(status.to_owned());
        true
    }

    pub fn apply(&mut self, event: &Event) -> bool {
        if event.seq <= self.cursor {
            return false;
        }
        self.cursor = event.seq;
        let data = &event.data;
        if let Some(omitted) = number(data, &["omitted_bytes"]) {
            self.notice(
                NoticeLevel::Info,
                format!("{} not shown: {omitted} bytes", event.kind),
            );
            return true;
        }
        match event.kind.as_str() {
            "turn.started" => self.start_turn(event.turn, data),
            "turn.resumed" => {
                self.state = Some("running".to_owned());
                self.turn_started.get_or_insert_with(Instant::now);
            }
            "session.opened" => {
                if data.get("resumed").and_then(Value::as_bool) != Some(true) {
                    return false;
                }
                let node = text(data, &["node"]);
                self.notice(NoticeLevel::Info, format!("resumed on {node}"));
            }
            "assistant.delta" => self.stream(&text(data, &["text"])),
            "assistant.message" => self.message(text(data, &["text"])),
            "reasoning.delta" => {
                let said = text(data, &["text"]);
                match self.reasoning {
                    Some(index) => {
                        self.transcript.append(index, &said);
                    }
                    None => self.reasoning = Some(self.transcript.push(CellKind::Reasoning(said))),
                }
            }
            "tool.call" => self.tool_started(data),
            "tool.result" => self.tool_finished(data),
            "run.error" => {
                let detail = text(data, &["message", "error"]);
                let detail = if detail.is_empty() {
                    body(data)
                } else {
                    detail
                };
                self.notice(NoticeLevel::Warning, detail.clone());
                self.warned = Some(detail);
            }
            "turn.done" => {
                let last = text(data, &["final_message"]);
                if !self.answered && !last.is_empty() {
                    self.transcript.push(CellKind::Assistant(last));
                }
                self.finish_turn(ToolStatus::Failed, None, "idle");
            }
            "turn.failed" => {
                let error = text(data, &["error"]);
                let error = if error.is_empty() { body(data) } else { error };
                let error = if error.is_empty() {
                    "turn failed".to_owned()
                } else {
                    error
                };
                let notice = (self.warned.take().as_ref() != Some(&error))
                    .then_some((NoticeLevel::Error, error));
                self.finish_turn(ToolStatus::Failed, notice, "failed");
            }
            "turn.cancelled" => self.finish_turn(
                ToolStatus::Cancelled,
                Some((NoticeLevel::Warning, "stopped".to_owned())),
                "idle",
            ),
            "session.failed" => {
                let error = text(data, &["error"]);
                self.notice(NoticeLevel::Error, format!("session failed: {error}"));
                self.state = Some("failed".to_owned());
                self.turn_started = None;
            }
            "session.idle" => {
                if self.state.as_deref().is_some_and(running) {
                    self.state = Some("idle".to_owned());
                    self.turn_started = None;
                }
            }
            _ => return false,
        }
        true
    }

    fn start_turn(&mut self, turn: u64, data: &Value) {
        self.turn_started.get_or_insert_with(Instant::now);
        self.state = Some("running".to_owned());
        self.assistant = None;
        self.reasoning = None;
        self.answered = false;
        self.warned = None;
        let prompt = text(data, &["prompt"]);
        if prompt.is_empty() {
            if self.echoes.pop_front().is_none() {
                self.notice(NoticeLevel::Info, format!("turn {turn}"));
            }
            return;
        }
        self.title.get_or_insert_with(|| title_of(&prompt));
        if self.echoes.front() == Some(&prompt) {
            self.echoes.pop_front();
        } else {
            self.transcript.push(CellKind::User(prompt));
        }
    }

    fn stream(&mut self, delta: &str) {
        self.turn_started.get_or_insert_with(Instant::now);
        self.reasoning = None;
        self.answered = true;
        match self.assistant {
            Some(index) => {
                self.transcript.append(index, delta);
            }
            None => {
                self.assistant = Some(self.transcript.push(CellKind::Assistant(delta.to_owned())))
            }
        }
    }

    fn message(&mut self, said: String) {
        self.reasoning = None;
        if said.is_empty() {
            self.assistant = None;
            return;
        }
        self.answered = true;
        match self.assistant.take() {
            Some(index) => {
                self.transcript
                    .update(index, |cell| *cell = CellKind::Assistant(said));
            }
            None => {
                self.transcript.push(CellKind::Assistant(said));
            }
        }
    }

    fn tool_started(&mut self, data: &Value) {
        self.assistant = None;
        self.reasoning = None;
        let id = text(data, &["call_id", "id"]);
        let name = text(data, &["tool", "name"]);
        let arguments = arguments_of(data);
        let changes = edits(&name, &arguments);
        if !changes.is_empty() {
            self.pending.push((id.clone(), changes));
        }
        let mut tool = ToolCell::new(id, name);
        tool.input = shown_input(&arguments);
        self.transcript.push(CellKind::Tool(tool));
    }

    fn tool_finished(&mut self, data: &Value) {
        let id = text(data, &["call_id", "id"]);
        let status = text(data, &["status"]);
        let exit = data
            .get("structured_result")
            .and_then(|structured| number(structured, &["exit"]));
        let cancelled = status == "cancelled";
        let failed =
            (!status.is_empty() && status != "completed") || exit.is_some_and(|exit| exit != 0);
        if let Some(position) = self.pending.iter().position(|(pending, _)| *pending == id) {
            let (_, changes) = self.pending.remove(position);
            if !failed {
                self.changes.extend(changes);
            }
        }
        let output = output_of(data);
        let took = number(data, &["duration_ns"])
            .and_then(|ns| u64::try_from(ns).ok())
            .map(Duration::from_nanos);
        let Some(index) = self.transcript.find_tool(&id) else {
            return;
        };
        self.transcript.update(index, |cell| {
            if let CellKind::Tool(tool) = cell
                && let Some(tool) = tool.find_mut(&id)
            {
                tool.status = if cancelled {
                    ToolStatus::Cancelled
                } else if failed {
                    ToolStatus::Failed
                } else {
                    ToolStatus::Completed
                };
                tool.duration = Some(took.unwrap_or_else(|| tool.started_at.elapsed()));
                tool.exit_code = exit;
                if let Some(output) = output {
                    tool.output.clone_from(&output);
                    tool.raw_output = output;
                }
            }
        });
    }

    fn finish_turn(
        &mut self,
        unfinished: ToolStatus,
        notice: Option<(NoticeLevel, String)>,
        state: &str,
    ) {
        self.turn_started = None;
        self.assistant = None;
        self.reasoning = None;
        self.pending.clear();
        self.transcript.finish_running_tools(unfinished);
        if let Some((level, words)) = notice {
            self.notice(level, words);
        }
        self.state = Some(state.to_owned());
    }
}
