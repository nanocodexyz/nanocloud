use std::{
    io,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use nanocode_executor::TcpStream;
use nanocode_io::{AsyncReadExt, AsyncWriteExt};
use nanocode_sync::Slot;

pub const HEAD_BYTES_MAX: usize = 8 * 1024;
pub const RESPONSE_HEAD_BYTES_MAX: usize = 160;
const FORWARDED: &str = "x-forwarded";
const HEAD_END: &[u8] = b"\r\n\r\n";
const DIGITS_U64: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}

impl Method {
    const fn text(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Frame {
    method: Method,
    forwarded: bool,
    close: bool,
    path: Range<usize>,
    body: Range<usize>,
}

pub struct Request<'a> {
    pub method: Method,
    pub forwarded: bool,
    pub path: &'a str,
    pub body: &'a [u8],
}

pub struct Response<'a> {
    pub status: u16,
    pub body: &'a [u8],
}

struct Buffers {
    input: Box<[u8]>,
    output: Box<[u8]>,
}

pub struct Pool {
    slots: Box<[Slot<Buffers>]>,
    cursor: AtomicUsize,
    input_bytes: usize,
    output_bytes: usize,
}

impl Pool {
    pub fn new(count: usize, input_bytes: usize, output_bytes: usize) -> Arc<Self> {
        assert!(count > 0, "a pool holds at least one buffer pair");
        assert!(
            input_bytes > HEAD_BYTES_MAX,
            "an input fits a head and a body"
        );
        assert!(
            output_bytes > RESPONSE_HEAD_BYTES_MAX,
            "an output fits a head and a body"
        );
        let slots = (0..count)
            .map(|_| {
                Slot::new(Some(Buffers {
                    input: vec![0; input_bytes].into_boxed_slice(),
                    output: vec![0; output_bytes].into_boxed_slice(),
                }))
            })
            .collect();
        Arc::new(Self {
            slots,
            cursor: AtomicUsize::new(0),
            input_bytes,
            output_bytes,
        })
    }

    pub const fn bytes(&self) -> usize {
        self.slots.len() * (self.input_bytes + self.output_bytes)
    }

    pub fn free(&self) -> usize {
        self.slots.iter().filter(|slot| !slot.is_empty()).count()
    }

    fn take(&self) -> Option<Buffers> {
        let count = self.slots.len();
        let start = self.cursor.fetch_add(1, Ordering::Relaxed);
        (0..count).find_map(|offset| self.slots[(start + offset) % count].take())
    }

    fn put(&self, buffers: Buffers) {
        assert_eq!(
            buffers.input.len(),
            self.input_bytes,
            "a pooled input keeps its size"
        );
        assert_eq!(
            buffers.output.len(),
            self.output_bytes,
            "a pooled output keeps its size"
        );
        let mut buffers = buffers;
        for slot in &self.slots {
            if slot.is_empty() {
                match slot.put(buffers) {
                    Some(displaced) => buffers = displaced,
                    None => return,
                }
            }
        }
        panic!("a pool takes back only the buffers it lent");
    }
}

#[derive(Debug)]
pub struct Overflow;

pub struct Out {
    bytes: Box<[u8]>,
    length: usize,
}

fn digits(number: u64, into: &mut [u8; DIGITS_U64]) -> &[u8] {
    let mut at = into.len();
    let mut rest = number;
    loop {
        at -= 1;
        into[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    &into[at..]
}

impl Out {
    const fn new(bytes: Box<[u8]>) -> Self {
        Self {
            bytes,
            length: RESPONSE_HEAD_BYTES_MAX,
        }
    }

    pub const fn clear(&mut self) {
        self.length = RESPONSE_HEAD_BYTES_MAX;
    }

    pub fn body(&self) -> &[u8] {
        &self.bytes[RESPONSE_HEAD_BYTES_MAX..self.length]
    }

    pub const fn capacity(&self) -> usize {
        self.bytes.len() - RESPONSE_HEAD_BYTES_MAX
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), Overflow> {
        let end = self.length + bytes.len();
        if end > self.bytes.len() {
            return Err(Overflow);
        }
        self.bytes[self.length..end].copy_from_slice(bytes);
        self.length = end;
        Ok(())
    }

    pub fn text(&mut self, text: &str) -> Result<(), Overflow> {
        self.push(text.as_bytes())
    }

    pub fn number(&mut self, number: u64) -> Result<(), Overflow> {
        let mut into = [0; DIGITS_U64];
        self.push(digits(number, &mut into))
    }

    pub fn string(&mut self, text: &str) -> Result<(), Overflow> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        self.push(b"\"")?;
        for byte in text.bytes() {
            match byte {
                b'"' => self.push(b"\\\"")?,
                b'\\' => self.push(b"\\\\")?,
                0x00..=0x1f => self.push(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[usize::from(byte >> 4)],
                    HEX[usize::from(byte & 0xf)],
                ])?,
                _ => self.push(&[byte])?,
            }
        }
        self.push(b"\"")
    }

    fn framed(&mut self, parts: &[&[u8]]) -> Range<usize> {
        let length: usize = parts.iter().map(|part| part.len()).sum();
        assert!(length <= RESPONSE_HEAD_BYTES_MAX, "a head fits its reserve");
        let start = RESPONSE_HEAD_BYTES_MAX - length;
        let mut at = start;
        for part in parts {
            self.bytes[at..at + part.len()].copy_from_slice(part);
            at += part.len();
        }
        assert_eq!(
            at, RESPONSE_HEAD_BYTES_MAX,
            "a head ends where its body starts"
        );
        start..self.length
    }
}

pub struct Conn {
    stream: TcpStream,
    pool: Arc<Pool>,
    input: Box<[u8]>,
    output: Out,
    filled: usize,
    consumed: usize,
}

impl Drop for Conn {
    fn drop(&mut self) {
        let input = std::mem::take(&mut self.input);
        let output = std::mem::take(&mut self.output.bytes);
        self.pool.put(Buffers { input, output });
    }
}

fn invalid(what: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

fn exhausted(what: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::OutOfMemory, what)
}

fn head_end(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(HEAD_END.len())
        .position(|window| window == HEAD_END)
}

const fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        413 => "Content Too Large",
        429 => "Too Many Requests",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    }
}

impl Frame {
    pub const fn close(&self) -> bool {
        self.close
    }
}

impl Conn {
    pub fn new(stream: TcpStream, pool: &Arc<Pool>) -> io::Result<Self> {
        let buffers = pool.take().ok_or_else(|| exhausted("connection buffers"))?;
        let conn = Self {
            stream,
            pool: Arc::clone(pool),
            input: buffers.input,
            output: Out::new(buffers.output),
            filled: 0,
            consumed: 0,
        };
        conn.stream.set_nodelay(true)?;
        Ok(conn)
    }

    pub async fn connect(address: &str, pool: &Arc<Pool>) -> io::Result<Self> {
        if pool.free() == 0 {
            return Err(exhausted("connection buffers"));
        }
        Self::new(TcpStream::connect(address).await?, pool)
    }

    pub fn reusable(&self) -> bool {
        let probe = self.stream.try_read(&mut [0; 1]);
        matches!(probe, Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    }

    pub async fn refuse(stream: TcpStream) {
        let mut stream = stream;
        let body = b"{\"error\":\"connections_full\"}";
        let mut length = [0; DIGITS_U64];
        let length = digits(body.len() as u64, &mut length);
        let mut head = [0u8; RESPONSE_HEAD_BYTES_MAX];
        let parts: [&[u8]; 4] = [b"HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: ", length, HEAD_END, body];
        let mut at = 0;
        for part in parts {
            if at + part.len() > head.len() {
                return;
            }
            head[at..at + part.len()].copy_from_slice(part);
            at += part.len();
        }
        drop(stream.write_all(&head[..at]).await);
    }

    fn compact(&mut self) {
        if self.consumed == 0 {
            return;
        }
        self.input.copy_within(self.consumed..self.filled, 0);
        self.filled -= self.consumed;
        self.consumed = 0;
    }

    async fn fill(&mut self) -> io::Result<usize> {
        if self.filled == self.input.len() {
            return Err(exhausted("message over the input buffer"));
        }
        let read = self.stream.read(&mut self.input[self.filled..]).await?;
        self.filled += read;
        Ok(read)
    }

    async fn message(&mut self) -> io::Result<Option<(Range<usize>, bool, bool, Range<usize>)>> {
        self.compact();
        let end = loop {
            if let Some(end) = head_end(&self.input[..self.filled]) {
                break end;
            }
            if self.filled > HEAD_BYTES_MAX {
                return Err(invalid("head over HEAD_BYTES_MAX"));
            }
            if self.fill().await? == 0 {
                if self.filled == 0 {
                    return Ok(None);
                }
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        };
        let head =
            std::str::from_utf8(&self.input[..end]).map_err(|_| invalid("head is not UTF-8"))?;
        let line_end = head.find("\r\n").unwrap_or(head.len());
        let (mut length, mut forwarded, mut close) = (0usize, false, false);
        for line in head[line_end..]
            .split("\r\n")
            .filter(|line| !line.is_empty())
        {
            let Some((name, value)) = line.split_once(':') else {
                return Err(invalid("header without a colon"));
            };
            let (name, value) = (name.trim(), value.trim());
            if name.eq_ignore_ascii_case("content-length") {
                length = value.parse().map_err(|_| invalid("bad content-length"))?;
            } else if name.eq_ignore_ascii_case(FORWARDED) {
                forwarded = value == "1";
            } else if name.eq_ignore_ascii_case("connection") {
                close = value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("close"));
            }
        }
        let body = end + HEAD_END.len();
        let total = body
            .checked_add(length)
            .ok_or_else(|| invalid("content-length overflows"))?;
        if total > self.input.len() {
            return Err(exhausted("body over the input buffer"));
        }
        while self.filled < total {
            if self.fill().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        self.consumed = total;
        Ok(Some((0..line_end, forwarded, close, body..total)))
    }

    pub async fn frame(&mut self) -> io::Result<Option<Frame>> {
        let Some((line, forwarded, close, body)) = self.message().await? else {
            return Ok(None);
        };
        let text =
            std::str::from_utf8(&self.input[line]).map_err(|_| invalid("bad request line"))?;
        let (method, rest) = text
            .split_once(' ')
            .ok_or_else(|| invalid("bad request line"))?;
        let path_length = rest.find(' ').unwrap_or(rest.len());
        let method = match method {
            "GET" => Method::Get,
            "POST" => Method::Post,
            _ => return Err(invalid("method is not GET or POST")),
        };
        let path_start = method.text().len() + 1;
        Ok(Some(Frame {
            method,
            forwarded,
            close,
            path: path_start..path_start + path_length,
            body,
        }))
    }

    pub fn split(&mut self, frame: &Frame) -> (Request<'_>, &mut Out) {
        let path = std::str::from_utf8(&self.input[frame.path.clone()]);
        let Ok(path) = path else {
            panic!("a framed request line is UTF-8");
        };
        self.output.clear();
        let request = Request {
            method: frame.method,
            forwarded: frame.forwarded,
            path,
            body: &self.input[frame.body.clone()],
        };
        (request, &mut self.output)
    }

    pub async fn respond(&mut self, status: u16, close: bool) -> io::Result<()> {
        let mut status_digits = [0; DIGITS_U64];
        let mut length = [0; DIGITS_U64];
        let length = digits(self.output.body().len() as u64, &mut length);
        let range = self.output.framed(&[
            b"HTTP/1.1 ",
            digits(u64::from(status), &mut status_digits),
            b" ",
            reason(status).as_bytes(),
            if close { b"\r\nconnection: close" } else { b"" },
            b"\r\ncontent-type: application/json\r\ncontent-length: ",
            length,
            HEAD_END,
        ]);
        self.stream.write_all(&self.output.bytes[range]).await
    }

    pub async fn call(
        &mut self,
        method: Method,
        path: &str,
        forwarded: bool,
        body: &[u8],
    ) -> io::Result<Response<'_>> {
        self.output.clear();
        let mut length = [0; DIGITS_U64];
        let length = digits(body.len() as u64, &mut length);
        let flag: &[u8] = if forwarded { b"1" } else { b"0" };
        let parts: [&[u8]; 9] = [
            method.text().as_bytes(),
            b" ",
            path.as_bytes(),
            b" HTTP/1.1\r\nhost: nanocloud\r\nx-forwarded: ",
            flag,
            b"\r\ncontent-length: ",
            length,
            HEAD_END,
            body,
        ];
        for part in parts {
            self.output
                .push(part)
                .map_err(|_| exhausted("request over the output buffer"))?;
        }
        let range = RESPONSE_HEAD_BYTES_MAX..self.output.length;
        self.stream.write_all(&self.output.bytes[range]).await?;
        let Some((line, _, _, body)) = self.message().await? else {
            return Err(io::ErrorKind::UnexpectedEof.into());
        };
        if self.filled != self.consumed {
            return Err(invalid("bytes after a response"));
        }
        let text =
            std::str::from_utf8(&self.input[line]).map_err(|_| invalid("bad status line"))?;
        let status = text
            .split(' ')
            .nth(1)
            .and_then(|status| status.parse().ok())
            .ok_or_else(|| invalid("bad status line"))?;
        Ok(Response {
            status,
            body: &self.input[body],
        })
    }
}
