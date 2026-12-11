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
pub const STREAMED: u16 = 0;
pub const SSE_HEAD: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-store\r\nconnection: close\r\n\r\n";
const NAMED: [&str; 4] = [
    "authorization",
    "accept",
    "idempotency-key",
    "last-event-id",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
    Delete,
}

impl Method {
    const fn text(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Delete => "DELETE",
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
    named: [Range<usize>; NAMED.len()],
}

pub struct Request<'a> {
    pub method: Method,
    pub forwarded: bool,
    pub path: &'a str,
    pub body: &'a [u8],
    pub authorization: &'a str,
    pub accept: &'a str,
    pub idempotency: &'a str,
    pub last_event: &'a str,
}

pub struct Sink<'a> {
    stream: &'a mut TcpStream,
}

impl Sink<'_> {
    pub async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.stream.write_all(bytes).await
    }
}

struct Message {
    line: Range<usize>,
    forwarded: bool,
    close: bool,
    body: Range<usize>,
    named: [Range<usize>; NAMED.len()],
}

pub struct Response<'a> {
    pub status: u16,
    pub body: &'a [u8],
}

struct Buffers {
    input: Box<[u8]>,
    output: Box<[u8]>,
}

pub struct Shelf<T> {
    slots: Box<[Slot<T>]>,
    capacity: usize,
    high: AtomicUsize,
    held: AtomicUsize,
}

impl<T> Shelf<T> {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "a shelf holds at least one value");
        Self {
            slots: (0..capacity).map(|_| Slot::default()).collect(),
            capacity,
            high: AtomicUsize::new(0),
            held: AtomicUsize::new(0),
        }
    }

    fn slot(&self, index: usize) -> &Slot<T> {
        &self.slots[index]
    }

    pub fn take(&self) -> Option<T> {
        if self.held.load(Ordering::Acquire) == 0 {
            return None;
        }
        let high = self.high.load(Ordering::Acquire);
        let value = (0..high).find_map(|index| self.slot(index).take())?;
        self.held.fetch_sub(1, Ordering::AcqRel);
        Some(value)
    }

    pub fn put(&self, value: T) -> Result<(), T> {
        let mut value = value;
        for index in 0..self.capacity {
            let slot = self.slot(index);
            if !slot.is_empty() {
                continue;
            }
            match slot.put(value) {
                Some(displaced) => value = displaced,
                None => {
                    self.held.fetch_add(1, Ordering::AcqRel);
                    self.high.fetch_max(index + 1, Ordering::AcqRel);
                    return Ok(());
                }
            }
        }
        Err(value)
    }
}

pub struct Store {
    shelf: Shelf<Buffers>,
    made: AtomicUsize,
    input_bytes: usize,
    output_bytes: usize,
}

impl Store {
    pub fn new(count: usize, input_bytes: usize, output_bytes: usize) -> Arc<Self> {
        assert!(count > 0, "a store lends at least one buffer pair");
        assert!(
            input_bytes > HEAD_BYTES_MAX,
            "an input fits a head and a body"
        );
        assert!(
            output_bytes > RESPONSE_HEAD_BYTES_MAX,
            "an output fits a head and a body"
        );
        Arc::new(Self {
            shelf: Shelf::new(count),
            made: AtomicUsize::new(0),
            input_bytes,
            output_bytes,
        })
    }

    pub fn bytes(&self) -> usize {
        self.made.load(Ordering::Relaxed) * (self.input_bytes + self.output_bytes)
    }

    fn lend(&self) -> Option<Buffers> {
        if let Some(buffers) = self.shelf.take() {
            return Some(buffers);
        }
        let capacity = self.shelf.capacity;
        let made = self
            .made
            .try_update(Ordering::AcqRel, Ordering::Acquire, |made| {
                (made < capacity).then_some(made + 1)
            });
        match made {
            Ok(_) => Some(Buffers {
                input: vec![0; self.input_bytes].into_boxed_slice(),
                output: vec![0; self.output_bytes].into_boxed_slice(),
            }),
            Err(_) => self.shelf.take(),
        }
    }

    fn put(&self, buffers: Buffers) {
        assert_eq!(
            buffers.input.len(),
            self.input_bytes,
            "a lent input keeps its size"
        );
        assert_eq!(
            buffers.output.len(),
            self.output_bytes,
            "a lent output keeps its size"
        );
        if self.shelf.put(buffers).is_err() {
            panic!("a store takes back only the buffers it lent");
        }
    }
}

pub struct Pool {
    store: Arc<Store>,
    max: usize,
    live: AtomicUsize,
}

impl Pool {
    pub fn new(count: usize, input_bytes: usize, output_bytes: usize) -> Arc<Self> {
        Self::sharing(count, &Store::new(count, input_bytes, output_bytes))
    }

    pub fn sharing(max: usize, store: &Arc<Store>) -> Arc<Self> {
        assert!(max > 0, "a pool admits at least one connection");
        Arc::new(Self {
            store: Arc::clone(store),
            max,
            live: AtomicUsize::new(0),
        })
    }

    pub fn bytes(&self) -> usize {
        self.store.bytes()
    }

    pub fn free(&self) -> usize {
        self.max - self.live.load(Ordering::Relaxed).min(self.max)
    }

    fn enter(&self) -> bool {
        self.live
            .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                (live < self.max).then_some(live + 1)
            })
            .is_ok()
    }

    fn leave(&self) {
        self.live.fetch_sub(1, Ordering::AcqRel);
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
        self.give_back();
        self.pool.leave();
    }
}

async fn unavailable(stream: &mut TcpStream, body: &[u8]) {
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
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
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
        if !pool.enter() {
            return Err(exhausted("connections"));
        }
        let conn = Self {
            stream,
            pool: Arc::clone(pool),
            input: Box::default(),
            output: Out::new(Box::default()),
            filled: 0,
            consumed: 0,
        };
        conn.stream.set_nodelay(true)?;
        Ok(conn)
    }

    pub async fn connect(address: &str, pool: &Arc<Pool>) -> io::Result<Self> {
        if pool.free() == 0 {
            return Err(exhausted("connections"));
        }
        Self::new(TcpStream::connect(address).await?, pool)
    }

    pub fn lend(&mut self) -> io::Result<()> {
        if !self.input.is_empty() {
            return Ok(());
        }
        let buffers = self
            .pool
            .store
            .lend()
            .ok_or_else(|| io::Error::new(io::ErrorKind::ResourceBusy, "connection buffers"))?;
        self.input = buffers.input;
        self.output = Out::new(buffers.output);
        Ok(())
    }

    fn give_back(&mut self) {
        if self.input.is_empty() {
            return;
        }
        let input = std::mem::take(&mut self.input);
        let output = std::mem::take(&mut self.output.bytes);
        self.pool.store.put(Buffers { input, output });
    }

    pub fn release(&mut self) {
        if self.filled == self.consumed {
            self.filled = 0;
            self.consumed = 0;
            self.give_back();
        }
    }

    async fn arrive(&mut self) -> io::Result<usize> {
        loop {
            self.stream.readable().await?;
            self.lend()?;
            match self.stream.try_read(&mut self.input) {
                Ok(read) => {
                    self.filled = read;
                    return Ok(read);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => self.give_back(),
                Err(error) => return Err(error),
            }
        }
    }

    pub fn reusable(&self) -> bool {
        let probe = self.stream.try_read(&mut [0; 1]);
        matches!(probe, Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    }

    pub async fn refuse(stream: TcpStream) {
        let mut stream = stream;
        unavailable(&mut stream, b"{\"error\":\"connections_full\"}").await;
    }

    pub async fn shed(mut self) {
        unavailable(&mut self.stream, b"{\"error\":\"buffers_full\"}").await;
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

    async fn message(&mut self, waiting: bool) -> io::Result<Option<Message>> {
        self.compact();
        if self.filled == 0 {
            let read = if waiting {
                self.give_back();
                self.arrive().await?
            } else {
                self.fill().await?
            };
            if read == 0 {
                return Ok(None);
            }
        }
        let end = loop {
            if let Some(end) = head_end(&self.input[..self.filled]) {
                break end;
            }
            if self.filled > HEAD_BYTES_MAX {
                return Err(invalid("head over HEAD_BYTES_MAX"));
            }
            if self.fill().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        };
        let head =
            std::str::from_utf8(&self.input[..end]).map_err(|_| invalid("head is not UTF-8"))?;
        let line_end = head.find("\r\n").unwrap_or(head.len());
        let (mut length, mut forwarded, mut close) = (0usize, false, false);
        let mut named: [Range<usize>; NAMED.len()] = Default::default();
        for line in head[line_end..]
            .split("\r\n")
            .filter(|line| !line.is_empty())
        {
            let Some((name, value)) = line.split_once(':') else {
                return Err(invalid("header without a colon"));
            };
            let (name, value) = (name.trim(), value.trim());
            let start = value.as_ptr() as usize - head.as_ptr() as usize;
            if let Some(index) = NAMED
                .iter()
                .position(|known| name.eq_ignore_ascii_case(known))
            {
                named[index] = start..start + value.len();
            } else if name.eq_ignore_ascii_case("content-length") {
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
        Ok(Some(Message {
            line: 0..line_end,
            forwarded,
            close,
            body: body..total,
            named,
        }))
    }

    pub async fn frame(&mut self) -> io::Result<Option<Frame>> {
        let Some(message) = self.message(true).await? else {
            return Ok(None);
        };
        let text = std::str::from_utf8(&self.input[message.line.clone()])
            .map_err(|_| invalid("bad request line"))?;
        let (method, rest) = text
            .split_once(' ')
            .ok_or_else(|| invalid("bad request line"))?;
        let path_length = rest.find(' ').unwrap_or(rest.len());
        let method = match method {
            "GET" => Method::Get,
            "POST" => Method::Post,
            "DELETE" => Method::Delete,
            _ => return Err(invalid("method is not GET, POST or DELETE")),
        };
        let path_start = method.text().len() + 1;
        Ok(Some(Frame {
            method,
            forwarded: message.forwarded,
            close: message.close,
            path: path_start..path_start + path_length,
            body: message.body,
            named: message.named,
        }))
    }

    pub fn split(&mut self, frame: &Frame) -> (Request<'_>, &mut Out, Sink<'_>) {
        let input = &self.input;
        let text = |range: &Range<usize>| {
            let Ok(text) = std::str::from_utf8(&input[range.clone()]) else {
                panic!("a framed head is UTF-8");
            };
            text
        };
        self.output.clear();
        let request = Request {
            method: frame.method,
            forwarded: frame.forwarded,
            path: text(&frame.path),
            body: &input[frame.body.clone()],
            authorization: text(&frame.named[0]),
            accept: text(&frame.named[1]),
            idempotency: text(&frame.named[2]),
            last_event: text(&frame.named[3]),
        };
        (
            request,
            &mut self.output,
            Sink {
                stream: &mut self.stream,
            },
        )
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
            if status == 401 {
                b"\r\nwww-authenticate: Bearer"
            } else {
                b""
            },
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
        authorization: &str,
        body: &[u8],
    ) -> io::Result<Response<'_>> {
        self.lend()?;
        self.output.clear();
        let mut length = [0; DIGITS_U64];
        let length = digits(body.len() as u64, &mut length);
        let flag: &[u8] = if forwarded { b"1" } else { b"0" };
        let named: &[u8] = if authorization.is_empty() {
            b""
        } else {
            b"\r\nauthorization: "
        };
        let parts: [&[u8]; 11] = [
            method.text().as_bytes(),
            b" ",
            path.as_bytes(),
            b" HTTP/1.1\r\nhost: nanocloud\r\nx-forwarded: ",
            flag,
            named,
            authorization.as_bytes(),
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
        let Some(Message { line, body, .. }) = self.message(false).await? else {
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
