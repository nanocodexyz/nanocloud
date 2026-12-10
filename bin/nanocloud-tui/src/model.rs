use std::collections::VecDeque;
use std::time::Instant;

use nanocode_tui::transcript::{
    CellKind, NoticeLevel, ToolCell, ToolStatus, Transcript, TranscriptPolicy,
};
use serde_json::Value;

use crate::api::{Event, number, text};
use crate::diff::Change;

const TOOL_PREVIEW_LINES: usize = 6;
const DIFF_PREVIEW_LINES: usize = 40;
const TITLE_CHARS: usize = 80;

pub fn transcript() -> Transcript {
    Transcript::new(TranscriptPolicy {
        collapsed_preview_lines: TOOL_PREVIEW_LINES,
        collapsed_diff_lines: DIFF_PREVIEW_LINES,
    })
}

pub fn running(state: &str) -> bool {
    state == "running"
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

fn words(data: &Value) -> String {
    match data {
        Value::String(text) => text.clone(),
        _ => text(data, &["text"]),
    }
}

fn input_of(data: &Value) -> Value {
    match data.get("input") {
        Some(Value::String(raw)) => match serde_json::from_str::<Value>(raw) {
            Ok(parsed) if parsed.is_object() => parsed,
            _ => Value::String(raw.clone()),
        },
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

fn string(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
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
        ("apply_patch", _) => {
            let patch = match input {
                Value::String(patch) => Some(patch.clone()),
                other => string(other, "input").or_else(|| string(other, "patch")),
            };
            patch
                .filter(|patch| patch.contains("*** Begin Patch"))
                .map(Change::Patch)
                .into_iter()
                .collect()
        }
        _ => Vec::new(),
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
        match event.kind.as_str() {
            "user" => {
                let said = words(data);
                self.title.get_or_insert_with(|| title_of(&said));
                if self.echoes.front() == Some(&said) {
                    self.echoes.pop_front();
                } else {
                    self.transcript.push(CellKind::User(said));
                }
                if !self.state.as_deref().is_some_and(running) {
                    self.assistant = None;
                    self.reasoning = None;
                }
            }
            "turn_started" => {
                self.turn_started.get_or_insert_with(Instant::now);
                self.state = Some("running".to_owned());
                self.assistant = None;
                self.reasoning = None;
            }
            "delta" => self.stream(&words(data)),
            "message" => {
                let said = words(data);
                self.reasoning = None;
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
            "reasoning" => {
                let said = words(data);
                match self.reasoning {
                    Some(index) => {
                        self.transcript.append(index, &said);
                    }
                    None => self.reasoning = Some(self.transcript.push(CellKind::Reasoning(said))),
                }
            }
            "tool_call" => self.tool_started(data),
            "tool_result" => self.tool_finished(data),
            "turn_ended" => self.finish_turn(data),
            "resumed" => {
                let node = text(data, &["node"]);
                self.notice(NoticeLevel::Info, format!("resumed on {node}"));
            }
            "uncertain" => {
                let detail = text(data, &["detail"]);
                self.notice(
                    NoticeLevel::Warning,
                    format!("outcome unknown, not run again: {detail}"),
                );
            }
            _ => return false,
        }
        true
    }

    fn stream(&mut self, delta: &str) {
        self.turn_started.get_or_insert_with(Instant::now);
        self.reasoning = None;
        match self.assistant {
            Some(index) => {
                self.transcript.append(index, delta);
            }
            None => {
                self.assistant = Some(self.transcript.push(CellKind::Assistant(delta.to_owned())))
            }
        }
    }

    fn tool_started(&mut self, data: &Value) {
        self.assistant = None;
        self.reasoning = None;
        let id = text(data, &["id"]);
        let name = text(data, &["name"]);
        let input = input_of(data);
        let changes = edits(&name, &input);
        if !changes.is_empty() {
            self.pending.push((id.clone(), changes));
        }
        let mut tool = ToolCell::new(id, name);
        tool.input = body(&input);
        self.transcript.push(CellKind::Tool(tool));
    }

    fn tool_finished(&mut self, data: &Value) {
        let id = text(data, &["id"]);
        let exit = number(data, &["exit"]);
        let failed = exit.is_some_and(|exit| exit != 0)
            || data.get("is_error").and_then(Value::as_bool) == Some(true);
        if let Some(position) = self.pending.iter().position(|(pending, _)| *pending == id) {
            let (_, changes) = self.pending.remove(position);
            if !failed {
                self.changes.extend(changes);
            }
        }
        let output = data.get("output").map(body);
        let Some(index) = self.transcript.find_tool(&id) else {
            return;
        };
        self.transcript.update(index, |cell| {
            if let CellKind::Tool(tool) = cell
                && let Some(tool) = tool.find_mut(&id)
            {
                tool.status = if failed {
                    ToolStatus::Failed
                } else {
                    ToolStatus::Completed
                };
                tool.duration = Some(tool.started_at.elapsed());
                tool.exit_code = exit;
                if let Some(output) = output {
                    tool.output.clone_from(&output);
                    tool.raw_output = output;
                }
            }
        });
    }

    fn finish_turn(&mut self, data: &Value) {
        self.turn_started = None;
        self.assistant = None;
        self.reasoning = None;
        self.pending.clear();
        let stop = text(data, &["stop"]);
        let cancelled = stop == "cancelled";
        self.transcript.finish_running_tools(if cancelled {
            ToolStatus::Cancelled
        } else {
            ToolStatus::Failed
        });
        let error = data
            .get("error")
            .map(body)
            .filter(|error| !error.is_empty());
        if let Some(error) = error {
            self.notice(NoticeLevel::Error, error);
        } else if stop == "failed" {
            self.notice(NoticeLevel::Error, "turn failed".to_owned());
        } else if cancelled {
            self.notice(NoticeLevel::Warning, "stopped".to_owned());
        }
        self.state = Some(if stop == "failed" { "failed" } else { "idle" }.to_owned());
    }
}
