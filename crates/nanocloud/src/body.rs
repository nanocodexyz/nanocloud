use std::collections::BTreeMap;

use crate::http::{Out, Overflow};

const FOLD_SYNTAX_BYTES: usize = 64;
const FOLD_ENTRY_SYNTAX_BYTES: usize = 6;
const APPEND_SYNTAX_BYTES: usize = 64;
const LOG_SYNTAX_BYTES: usize = 64;
const LOG_ROW_SYNTAX_BYTES: usize = 24;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub scope_bytes_max: usize,
    pub key_bytes_max: usize,
    pub value_bytes_max: usize,
    pub scope_keys_max: usize,
    pub scope_rows_max: u64,
    pub log_page_rows: usize,
}

impl Limits {
    pub const fn body_bytes_max(&self) -> usize {
        self.key_bytes_max + self.value_bytes_max + APPEND_SYNTAX_BYTES
    }

    pub const fn fold_bytes_max(&self) -> usize {
        FOLD_SYNTAX_BYTES
            + self.scope_keys_max
                * (self.key_bytes_max + self.value_bytes_max + FOLD_ENTRY_SYNTAX_BYTES)
    }

    pub const fn log_bytes_max(&self) -> usize {
        LOG_SYNTAX_BYTES + self.log_page_rows * (self.body_bytes_max() + LOG_ROW_SYNTAX_BYTES)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyError {
    Syntax,
    Escape,
    Utf8,
    Members,
    KeyBytes,
    ValueBytes,
    BodyBytes,
}

impl BodyError {
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Syntax => "body_syntax",
            Self::Escape => "body_escape",
            Self::Utf8 => "body_utf8",
            Self::Members => "body_members",
            Self::KeyBytes => "key_bytes",
            Self::ValueBytes => "value_bytes",
            Self::BodyBytes => "body_bytes",
        }
    }
}

pub struct Append<'a> {
    pub key: &'a str,
    pub value: &'a str,
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn space(&mut self) {
        while self.at < self.bytes.len()
            && matches!(self.bytes[self.at], b' ' | b'\t' | b'\n' | b'\r')
        {
            self.at += 1;
        }
    }

    fn expect(&mut self, byte: u8) -> Result<(), BodyError> {
        self.space();
        if self.bytes.get(self.at) != Some(&byte) {
            return Err(BodyError::Syntax);
        }
        self.at += 1;
        Ok(())
    }

    fn string(&mut self) -> Result<&'a [u8], BodyError> {
        self.expect(b'"')?;
        let start = self.at;
        loop {
            let Some(&byte) = self.bytes.get(self.at) else {
                return Err(BodyError::Syntax);
            };
            match byte {
                b'"' => break,
                b'\\' => {
                    let escape = self
                        .bytes
                        .get(self.at + 1)
                        .copied()
                        .ok_or(BodyError::Syntax)?;
                    match escape {
                        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.at += 2,
                        b'u' => {
                            let hex = self
                                .bytes
                                .get(self.at + 2..self.at + 6)
                                .ok_or(BodyError::Escape)?;
                            if !hex.iter().all(u8::is_ascii_hexdigit) {
                                return Err(BodyError::Escape);
                            }
                            self.at += 6;
                        }
                        _ => return Err(BodyError::Escape),
                    }
                }
                0x00..=0x1f => return Err(BodyError::Escape),
                _ => self.at += 1,
            }
        }
        let raw = &self.bytes[start..self.at];
        self.at += 1;
        Ok(raw)
    }
}

pub fn append<'a>(bytes: &'a [u8], limits: &Limits) -> Result<Append<'a>, BodyError> {
    if bytes.len() > limits.body_bytes_max() {
        return Err(BodyError::BodyBytes);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| BodyError::Utf8)?;
    let mut cursor = Cursor { bytes, at: 0 };
    let (mut key, mut value) = (None, None);
    cursor.expect(b'{')?;
    for index in 0..2 {
        if index == 1 {
            cursor.expect(b',')?;
        }
        let name = cursor.string()?;
        cursor.expect(b':')?;
        let raw = cursor.string()?;
        let slot = match name {
            b"k" => &mut key,
            b"v" => &mut value,
            _ => return Err(BodyError::Members),
        };
        if slot.replace(raw).is_some() {
            return Err(BodyError::Members);
        }
    }
    cursor.expect(b'}')?;
    cursor.space();
    if cursor.at != bytes.len() {
        return Err(BodyError::Syntax);
    }
    let (Some(key), Some(value)) = (key, value) else {
        return Err(BodyError::Members);
    };
    if key.contains(&b'\\') {
        return Err(BodyError::Escape);
    }
    if key.len() > limits.key_bytes_max {
        return Err(BodyError::KeyBytes);
    }
    if value.len() > limits.value_bytes_max {
        return Err(BodyError::ValueBytes);
    }
    let base = text.as_ptr() as usize;
    let slice = |raw: &[u8]| {
        let start = raw.as_ptr() as usize - base;
        &text[start..start + raw.len()]
    };
    Ok(Append {
        key: slice(key),
        value: slice(value),
    })
}

pub fn scope_valid(scope: &str, limits: &Limits) -> bool {
    !scope.is_empty()
        && scope.len() <= limits.scope_bytes_max
        && scope
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~'))
}

#[derive(Clone, Debug, Default)]
pub struct Fold {
    pub head: u64,
    pub run_seq: u64,
    pub values: BTreeMap<Box<str>, Box<str>>,
}

#[derive(Clone, Copy, Debug)]
pub enum FoldError {
    Gap,
    Body(BodyError),
}

impl Fold {
    pub fn apply(&mut self, seq: u64, body: &str, limits: &Limits) -> Result<(), FoldError> {
        if seq != self.head + 1 {
            return Err(FoldError::Gap);
        }
        let parsed = append(body.as_bytes(), limits).map_err(FoldError::Body)?;
        match self.values.get_mut(parsed.key) {
            Some(value) if **value == *parsed.value => {}
            Some(value) => *value = parsed.value.into(),
            None => {
                self.values.insert(parsed.key.into(), parsed.value.into());
            }
        }
        if parsed.key == RUN_KEY {
            self.run_seq = seq;
        }
        self.head = seq;
        Ok(())
    }

    pub fn encode(&self, out: &mut Out) -> Result<(), Overflow> {
        out.text("{\"head\":")?;
        out.number(self.head)?;
        out.text(",\"values\":{")?;
        for (index, (key, value)) in self.values.iter().enumerate() {
            if index > 0 {
                out.text(",")?;
            }
            out.text("\"")?;
            out.text(key)?;
            out.text("\":\"")?;
            out.text(value)?;
            out.text("\"")?;
        }
        out.text("}}")
    }
}

pub fn log(rows: &[(u64, String)], next: Option<u64>, out: &mut Out) -> Result<(), Overflow> {
    out.text("{\"rows\":[")?;
    for (index, (seq, body)) in rows.iter().enumerate() {
        if index > 0 {
            out.text(",")?;
        }
        out.text("[")?;
        out.number(*seq)?;
        out.text(",")?;
        out.text(body)?;
        out.text("]")?;
    }
    out.text("],\"next\":")?;
    match next {
        Some(next) => out.number(next)?,
        None => out.text("null")?,
    }
    out.text("}")
}

pub fn error(kind: &str, out: &mut Out) -> Result<(), Overflow> {
    out.clear();
    out.text("{\"error\":")?;
    out.string(kind)?;
    out.text("}")
}

pub const RUN_KEY: &str = "~run";
pub const RUN_ID_BYTES_MAX: usize = 64;
pub const RUN_RECORD_SYNTAX_BYTES: usize = 24;

pub fn run_id_valid(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= RUN_ID_BYTES_MAX
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn hex(byte: u8) -> Result<u32, BodyError> {
    match byte {
        b'0'..=b'9' => Ok(u32::from(byte - b'0')),
        b'a'..=b'f' => Ok(u32::from(byte - b'a' + 10)),
        b'A'..=b'F' => Ok(u32::from(byte - b'A' + 10)),
        _ => Err(BodyError::Escape),
    }
}

fn unit(raw: &[u8], at: usize) -> Result<u32, BodyError> {
    let digits = raw.get(at..at + 4).ok_or(BodyError::Escape)?;
    digits
        .iter()
        .try_fold(0, |unit, &digit| Ok(unit * 16 + hex(digit)?))
}

pub fn unescape(raw: &str) -> Result<String, BodyError> {
    let raw = raw.as_bytes();
    let mut text = Vec::with_capacity(raw.len());
    let mut at = 0;
    while at < raw.len() {
        let byte = raw[at];
        if byte != b'\\' {
            text.push(byte);
            at += 1;
            continue;
        }
        let escape = *raw.get(at + 1).ok_or(BodyError::Escape)?;
        at += 2;
        let decoded = match escape {
            b'"' => '"',
            b'\\' => '\\',
            b'/' => '/',
            b'b' => '\u{8}',
            b'f' => '\u{c}',
            b'n' => '\n',
            b'r' => '\r',
            b't' => '\t',
            b'u' => {
                let high = unit(raw, at)?;
                at += 4;
                let point = if (0xd800..0xdc00).contains(&high) {
                    if raw.get(at..at + 2) != Some(b"\\u") {
                        return Err(BodyError::Escape);
                    }
                    let low = unit(raw, at + 2)?;
                    if !(0xdc00..0xe000).contains(&low) {
                        return Err(BodyError::Escape);
                    }
                    at += 6;
                    0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00)
                } else {
                    high
                };
                char::from_u32(point).ok_or(BodyError::Escape)?
            }
            _ => return Err(BodyError::Escape),
        };
        let mut encoded = [0; 4];
        text.extend_from_slice(decoded.encode_utf8(&mut encoded).as_bytes());
    }
    String::from_utf8(text).map_err(|_| BodyError::Utf8)
}

pub fn escape(bytes: &[u8], budget: usize, into: &mut String) -> bool {
    let text = String::from_utf8_lossy(bytes);
    let start = into.len();
    for character in text.chars() {
        let mut encoded = [0; 4];
        let piece: &str = match character {
            '"' => "\\\"",
            '\\' => "\\\\",
            '\n' => "\\n",
            '\r' => "\\r",
            '\t' => "\\t",
            control if (control as u32) < 0x20 => {
                let wide = format!("\\u{:04x}", control as u32);
                if into.len() - start + wide.len() > budget {
                    return false;
                }
                into.push_str(&wide);
                continue;
            }
            other => other.encode_utf8(&mut encoded),
        };
        if into.len() - start + piece.len() > budget {
            return false;
        }
        into.push_str(piece);
    }
    true
}

pub struct RunRecord<'a> {
    pub id: &'a str,
    pub exit: i64,
    pub output: &'a str,
}

pub fn run_record(value: &str) -> Option<RunRecord<'_>> {
    let (id, rest) = value.split_once(' ')?;
    let (exit, output) = rest.split_once(' ')?;
    Some(RunRecord {
        id,
        exit: exit.parse().ok()?,
        output,
    })
}

pub fn run_answer(
    record: &RunRecord<'_>,
    seq: u64,
    replayed: bool,
    out: &mut Out,
) -> Result<(), Overflow> {
    out.text("{\"run\":\"")?;
    out.text(record.id)?;
    out.text("\",\"exit\":")?;
    if record.exit < 0 {
        out.text("-")?;
    }
    out.number(record.exit.unsigned_abs())?;
    out.text(",\"output\":\"")?;
    out.text(record.output)?;
    out.text("\",\"seq\":")?;
    out.number(seq)?;
    out.text(",\"replayed\":")?;
    out.text(if replayed { "true" } else { "false" })?;
    out.text("}")
}
