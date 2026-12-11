use std::{
    ffi::c_int,
    io::{ErrorKind, Read},
    net::Shutdown,
    os::{
        fd::OwnedFd,
        unix::{
            net::UnixStream,
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::PathBuf,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use nanocode_executor::{TcpListener, spawn, spawn_blocking, timeout};

use crate::{
    body,
    http::{Conn, HEAD_BYTES_MAX, Method, Out, Pool, RESPONSE_HEAD_BYTES_MAX, Request},
};

const READ_CHUNK_BYTES: usize = 64 * 1024;
const KILL_AFTER_MS: u64 = 1_000;
const SHELL: &str = "/bin/sh";
const EXIT_SPAWN: i64 = 127;
const EXIT_TIMEOUT: i64 = 124;
const IDLE_MS: u64 = 60_000;
const SIGTERM: c_int = 15;
const SIGKILL: c_int = 9;
const STATUS_FENCED: u16 = 409;

unsafe extern "C" {
    fn kill(pid: i32, sig: c_int) -> c_int;
}

pub struct Settings {
    pub listen: String,
    pub root: PathBuf,
    pub run_ms: u64,
    pub script_bytes: usize,
    pub output_bytes: usize,
    pub connections_max: usize,
}

struct Hand {
    settings: Settings,
    epoch: AtomicU64,
}

pub async fn serve(settings: Settings) -> Result<(), String> {
    assert!(
        settings.output_bytes > 0,
        "a run answer has room for output"
    );
    assert!(settings.run_ms > 0, "run_ms is positive");
    std::fs::create_dir_all(&settings.root)
        .map_err(|error| format!("root {}: {error}", settings.root.display()))?;
    let listener = TcpListener::bind(settings.listen.as_str())
        .await
        .map_err(|error| format!("bind {}: {error}", settings.listen))?;
    let pool = Pool::new(
        settings.connections_max,
        HEAD_BYTES_MAX + settings.script_bytes,
        RESPONSE_HEAD_BYTES_MAX
            + HEAD_BYTES_MAX
            + settings.output_bytes
            + body::RUN_RECORD_SYNTAX_BYTES,
    );
    eprintln!(
        "nanocloud hand serving on {} root={} buffer_bytes={}",
        settings.listen,
        settings.root.display(),
        pool.bytes()
    );
    let hand = Arc::new(Hand {
        settings,
        epoch: AtomicU64::new(0),
    });
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .map_err(|error| format!("accept: {error}"))?;
        if pool.free() == 0 {
            spawn(Conn::refuse(stream));
            continue;
        }
        let Ok(conn) = Conn::new(stream, &pool) else {
            continue;
        };
        spawn(connection(Arc::clone(&hand), conn));
    }
}

async fn connection(hand: Arc<Hand>, mut conn: Conn) {
    let idle = Duration::from_millis(IDLE_MS);
    while let Ok(Ok(Some(frame))) = timeout(idle, conn.frame()).await {
        let (request, out, _) = conn.split(&frame);
        let status = route(&hand, &request, out).await;
        if conn.respond(status, frame.close()).await.is_err() || frame.close() {
            return;
        }
    }
}

fn refused(kind: &str, status: u16, out: &mut Out) -> u16 {
    if body::error(kind, out).is_err() {
        panic!("an error answer fits every output buffer");
    }
    status
}

async fn route(hand: &Hand, request: &Request<'_>, out: &mut Out) -> u16 {
    let (path, query) = request.path.split_once('?').unwrap_or((request.path, ""));
    match (request.method, path) {
        (Method::Get, "/healthz") => match out.text("{\"ok\":true}") {
            Ok(()) => 200,
            Err(_) => refused("response_bytes", 500, out),
        },
        (Method::Post, "/run") => run(hand, request.body, query, out).await,
        _ => refused("no_route", 404, out),
    }
}

async fn run(hand: &Hand, script: &[u8], query: &str, out: &mut Out) -> u16 {
    let settings = &hand.settings;
    let (mut budget, mut epoch) = (None, None);
    for pair in query.split('&') {
        match pair.split_once('=') {
            Some(("budget", value)) => budget = value.parse::<usize>().ok(),
            Some(("epoch", value)) => match value.parse::<u64>() {
                Ok(value) => epoch = Some(value),
                Err(_) => return refused("epoch", 400, out),
            },
            _ => {}
        }
    }
    let Some(budget) = budget.filter(|budget| *budget > 0) else {
        return refused("budget", 400, out);
    };
    if let Some(epoch) = epoch
        && hand.epoch.fetch_max(epoch, Ordering::AcqRel) > epoch
    {
        return refused("hand_fenced", STATUS_FENCED, out);
    }
    let budget = budget.min(settings.output_bytes);
    if script.len() > settings.script_bytes {
        return refused("script_bytes", 400, out);
    }
    let Ok(script) = std::str::from_utf8(script) else {
        return refused("body_utf8", 400, out);
    };
    let script = script.to_owned();
    let root = settings.root.clone();
    let run_ms = settings.run_ms;
    let Ok((exit, captured)) =
        spawn_blocking(move || execute(&root, &script, run_ms, budget)).await
    else {
        return refused("hand_panicked", 500, out);
    };
    let mut output = String::with_capacity(budget);
    body::escape(&captured, budget, &mut output);
    let written = (|| {
        if exit < 0 {
            out.text("-")?;
        }
        out.number(exit.unsigned_abs())?;
        out.text(" ")?;
        out.text(&output)
    })();
    match written {
        Ok(()) => 200,
        Err(_) => refused("response_bytes", 500, out),
    }
}

enum Deadline {
    Running(Instant),
    Terminated(Instant),
    Killed,
}

impl Deadline {
    fn left(&self) -> Option<Duration> {
        match self {
            Self::Running(at) | Self::Terminated(at) => {
                Some(at.saturating_duration_since(Instant::now()))
            }
            Self::Killed => None,
        }
    }

    fn escalate(&mut self, group: i32) {
        *self = match self {
            Self::Running(_) => {
                unsafe { kill(group, SIGTERM) };
                Self::Terminated(Instant::now() + Duration::from_millis(KILL_AFTER_MS))
            }
            Self::Terminated(_) | Self::Killed => {
                unsafe { kill(group, SIGKILL) };
                Self::Killed
            }
        };
    }

    fn exit(&self, exit: i64) -> i64 {
        match self {
            Self::Running(_) => exit,
            Self::Terminated(_) => EXIT_TIMEOUT,
            Self::Killed => -i64::from(SIGKILL),
        }
    }
}

fn execute(root: &PathBuf, script: &str, run_ms: u64, capture: usize) -> (i64, Vec<u8>) {
    let Ok((mut reader, writer)) = UnixStream::pair() else {
        return (EXIT_SPAWN, b"socketpair failed".to_vec());
    };
    let (Ok(errors), Ok(closer)) = (writer.try_clone(), reader.try_clone()) else {
        return (EXIT_SPAWN, b"socketpair failed".to_vec());
    };
    let mut deadline = Deadline::Running(Instant::now() + Duration::from_millis(run_ms));
    let spawned = Command::new(SHELL)
        .args(["-c", script])
        .current_dir(root)
        .env("HOME", root)
        .env("PWD", root)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(OwnedFd::from(writer))
        .stderr(OwnedFd::from(errors))
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) => return (EXIT_SPAWN, error.to_string().into_bytes()),
    };
    let group = -i32::try_from(child.id()).expect("a pid fits pid_t");
    let (exited, waited) = mpsc::sync_channel(1);
    let waiter = std::thread::spawn(move || {
        let status = child.wait();
        unsafe { kill(group, SIGKILL) };
        drop(closer.shutdown(Shutdown::Read));
        let _ = exited.send(());
        status
    });
    let mut captured = Vec::with_capacity(capture);
    let mut chunk = vec![0; READ_CHUNK_BYTES];
    loop {
        let left = deadline.left().filter(|left| !left.is_zero());
        if deadline.left().is_some() && left.is_none() {
            deadline.escalate(group);
            continue;
        }
        if reader.set_read_timeout(left).is_err() {
            break;
        }
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => {
                let room = capture - captured.len();
                captured.extend_from_slice(&chunk[..read.min(room)]);
            }
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                deadline.escalate(group);
            }
            Err(_) => break,
        }
    }
    assert!(
        captured.len() <= capture,
        "captured output stays within its budget"
    );
    while let Some(left) = deadline.left() {
        match waited.recv_timeout(left) {
            Err(mpsc::RecvTimeoutError::Timeout) => deadline.escalate(group),
            Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let exit = match waiter.join().expect("the run waiter does not panic") {
        Ok(status) => deadline.exit(
            status
                .code()
                .map_or_else(|| -i64::from(status.signal().unwrap_or(0)), i64::from),
        ),
        Err(_) => EXIT_SPAWN,
    };
    (exit, captured)
}
