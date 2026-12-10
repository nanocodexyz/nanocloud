use std::{
    ffi::c_int,
    io::Read,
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
    sync::Arc,
    time::Duration,
};

use nanocode_executor::{TcpListener, spawn, spawn_blocking, timeout};

use crate::{
    body,
    http::{Conn, HEAD_BYTES_MAX, Method, Out, Pool, RESPONSE_HEAD_BYTES_MAX, Request},
};

const READ_CHUNK_BYTES: usize = 64 * 1024;
const KILL_AFTER_S: &str = "1";
const SHELL: &str = "/bin/sh";
const TIMEOUT: &str = "timeout";
const EXIT_SPAWN: i64 = 127;
const IDLE_MS: u64 = 60_000;
const SIGKILL: c_int = 9;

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
    let settings = Arc::new(settings);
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
        spawn(connection(Arc::clone(&settings), conn));
    }
}

async fn connection(settings: Arc<Settings>, mut conn: Conn) {
    let idle = Duration::from_millis(IDLE_MS);
    while let Ok(Ok(Some(frame))) = timeout(idle, conn.frame()).await {
        let (request, out) = conn.split(&frame);
        let status = route(&settings, &request, out).await;
        if conn.respond(status).await.is_err() {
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

async fn route(settings: &Settings, request: &Request<'_>, out: &mut Out) -> u16 {
    let (path, query) = request.path.split_once('?').unwrap_or((request.path, ""));
    match (request.method, path) {
        (Method::Get, "/healthz") => match out.text("{\"ok\":true}") {
            Ok(()) => 200,
            Err(_) => refused("response_bytes", 500, out),
        },
        (Method::Post, "/run") => run(settings, request.body, query, out).await,
        _ => refused("no_route", 404, out),
    }
}

async fn run(settings: &Settings, script: &[u8], query: &str, out: &mut Out) -> u16 {
    let Some(budget) = query
        .strip_prefix("budget=")
        .and_then(|budget| budget.parse::<usize>().ok())
        .filter(|budget| *budget > 0)
    else {
        return refused("budget", 400, out);
    };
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

fn seconds(ms: u64) -> String {
    format!("{}.{:03}", ms / 1_000, ms % 1_000)
}

fn execute(root: &PathBuf, script: &str, run_ms: u64, capture: usize) -> (i64, Vec<u8>) {
    let Ok((mut reader, writer)) = UnixStream::pair() else {
        return (EXIT_SPAWN, b"socketpair failed".to_vec());
    };
    let (Ok(errors), Ok(closer)) = (writer.try_clone(), reader.try_clone()) else {
        return (EXIT_SPAWN, b"socketpair failed".to_vec());
    };
    let spawned = Command::new(TIMEOUT)
        .args(["-k", KILL_AFTER_S, &seconds(run_ms), SHELL, "-c", script])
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
    let waiter = std::thread::spawn(move || {
        let waited = child.wait();
        unsafe { kill(group, SIGKILL) };
        drop(closer.shutdown(Shutdown::Read));
        waited
    });
    let mut captured = Vec::with_capacity(capture);
    let mut chunk = vec![0; READ_CHUNK_BYTES];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                let room = capture - captured.len();
                captured.extend_from_slice(&chunk[..read.min(room)]);
            }
        }
    }
    assert!(
        captured.len() <= capture,
        "captured output stays within its budget"
    );
    let exit = match waiter.join().expect("the run waiter does not panic") {
        Ok(status) => status
            .code()
            .map_or_else(|| -i64::from(status.signal().unwrap_or(0)), i64::from),
        Err(_) => EXIT_SPAWN,
    };
    (exit, captured)
}
