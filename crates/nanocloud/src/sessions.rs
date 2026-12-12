use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{Sql, SqlStatement, StoreError};
use nanocode_executor::{TcpStream, spawn};
use nanocode_sync::future::{AbortHandle, abortable};

use crate::{
    clock::Instant,
    http::{Out, Request, Sink},
};

pub type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub const WANTED: &str = "SELECT s.id, s.scope, CAST(s.part AS TEXT) FROM nanocloud_session s JOIN (SELECT session, min(created_ms) AS since FROM nanocloud_session_input WHERE state IN ('queued', 'started') GROUP BY session) i ON i.session = s.id WHERE CAST(s.part AS TEXT) = ANY(string_to_array($1::text, ',')) ORDER BY i.since, s.id LIMIT CAST($2::text AS BIGINT)";
pub const CLAIM: &str = "UPDATE nanocloud_session SET epoch = epoch + 1, node = $2::text WHERE id = $1::text AND EXISTS (SELECT 1 FROM nanocode_log_fence f WHERE f.part = CAST($3::text AS INTEGER) AND f.holder = $2::text AND f.epoch = CAST($4::text AS BIGINT)) RETURNING CAST(epoch AS TEXT)";
pub const EVENT: &str = "WITH s AS (UPDATE nanocloud_session SET events = events + 1 WHERE id = $1::text AND epoch = CAST($2::text AS BIGINT) RETURNING events) INSERT INTO nanocloud_session_event (session, seq, at_ms, turn, kind, data) SELECT $1::text, s.events, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT), CAST($3::text AS BIGINT), $4::text, $5::text FROM s RETURNING CAST(seq AS TEXT)";

const RUNNING: u8 = 0;
const FINISHED: u8 = 1;
const FAILED: u8 = 2;

#[derive(Clone, Debug)]
pub struct Claimed {
    pub id: String,
    pub scope: String,
    pub part: u32,
    pub lease: u64,
    pub epoch: u64,
    pub turning: Arc<AtomicBool>,
}

pub trait Host: Send + Sync + 'static {
    fn partition(&self, scope: &str) -> u32;

    fn leased(&self, part: u32) -> Option<u64>;

    fn scope_valid(&self, scope: &str) -> bool;

    fn holder(&self, part: u32) -> Boxed<'_, Option<String>>;

    fn run<'a>(
        &'a self,
        scope: &'a str,
        lease: u64,
        script: &'a str,
        budget: usize,
    ) -> Boxed<'a, Result<(i64, String), RunError>>;
}

#[derive(Debug)]
pub enum RunError {
    NotRun(String),
    Unknown(String),
}

impl std::fmt::Display for RunError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotRun(reason) => write!(formatter, "{reason}; the script was not run"),
            Self::Unknown(reason) => write!(formatter, "{reason}; its outcome is unknown"),
        }
    }
}

pub trait Stop: Send + Sync + 'static {
    fn stop(&self) -> Boxed<'static, ()>;

    fn leave(&self) -> Boxed<'static, ()>;
}

pub struct Held<A: Stop>(Option<A>);

impl<A: Stop> Held<A> {
    pub const fn new(agent: A) -> Self {
        Self(Some(agent))
    }

    pub async fn leave(mut self, idle: bool) {
        if let Some(agent) = self.0.take() {
            if idle {
                agent.leave().await;
            } else {
                agent.stop().await;
            }
        }
    }
}

impl<A: Stop> Drop for Held<A> {
    fn drop(&mut self) {
        if let Some(agent) = self.0.take() {
            spawn(agent.stop());
        }
    }
}

pub trait Platform: Send + Sync + 'static {
    fn sql(&self) -> &dyn Sql;

    fn tick_ms(&self) -> u64;

    fn rest_ms(&self) -> u64;

    fn drivers_max(&self) -> usize;

    fn route<'a>(
        &'a self,
        host: &'a dyn Host,
        request: &'a Request<'a>,
        out: &'a mut Out,
        sink: &'a mut Sink<'_>,
    ) -> Boxed<'a, Option<u16>>;

    fn drive(
        self: Arc<Self>,
        host: Arc<dyn Host>,
        claimed: Claimed,
    ) -> Boxed<'static, Result<(), String>>;

    fn automate<'a>(&'a self, holding: &'a [(u32, u64)]) -> Boxed<'a, Result<(), StoreError>>;

    fn socket(
        self: Arc<Self>,
        _host: Arc<dyn Host>,
        stream: TcpStream,
    ) -> Boxed<'static, Option<TcpStream>> {
        Box::pin(async move { Some(stream) })
    }
}

pub enum Denied {
    Missing,
    Invalid,
    Store,
}

pub struct Access {
    pub admin: bool,
    pub id: String,
}

pub trait Guard: Send + Sync + 'static {
    fn check<'a>(&'a self, authorization: &'a str) -> Boxed<'a, Result<Access, Denied>>;

    fn route<'a>(
        &'a self,
        access: &'a Access,
        request: &'a Request<'a>,
        out: &'a mut Out,
    ) -> Boxed<'a, Option<u16>>;
}

enum Driver {
    Running {
        part: u32,
        lease: u64,
        abort: AbortHandle,
        state: Arc<AtomicU8>,
        turning: Arc<AtomicBool>,
    },
    Resting {
        until: Instant,
        rest: Duration,
    },
}

#[derive(Default)]
pub struct Drivers(BTreeMap<String, Driver>);

fn text(row: &[Option<String>], index: usize) -> Result<&str, StoreError> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or_else(|| StoreError::Backend(format!("session row lacks column {index}")))
}

impl Drivers {
    pub fn running(&self) -> usize {
        self.0
            .values()
            .filter(|driver| matches!(driver, Driver::Running { .. }))
            .count()
    }

    pub fn parts(&self) -> BTreeSet<u32> {
        self.0
            .values()
            .filter_map(|driver| match driver {
                Driver::Running { part, turning, .. } if turning.load(Ordering::Acquire) => {
                    Some(*part)
                }
                Driver::Running { .. } | Driver::Resting { .. } => None,
            })
            .collect()
    }

    fn settle(&mut self, holding: &[(u32, u64)], rest_ms: u64) {
        let now = Instant::now();
        self.0.retain(|id, driver| match driver {
            Driver::Running {
                part,
                lease,
                abort,
                state,
                ..
            } => {
                let held = holding.contains(&(*part, *lease));
                match state.load(Ordering::Acquire) {
                    RUNNING if held => true,
                    RUNNING => {
                        eprintln!("nanocloud: session {id} stops, part {part} epoch {lease} no longer held");
                        abort.abort();
                        false
                    }
                    FAILED => {
                        let rest = Duration::from_millis(rest_ms);
                        *driver = Driver::Resting { until: now, rest };
                        true
                    }
                    _ => false,
                }
            }
            Driver::Resting { until, rest } => until.elapsed() < *rest,
        });
    }

    pub async fn tick(
        &mut self,
        platform: &Arc<dyn Platform>,
        host: &Arc<dyn Host>,
        me: &str,
        holding: &[(u32, u64)],
        leaving: &BTreeSet<u32>,
    ) -> Result<(), StoreError> {
        self.settle(holding, platform.rest_ms());
        let room = platform.drivers_max().saturating_sub(self.running());
        let holding: Vec<(u32, u64)> = holding
            .iter()
            .filter(|(part, _)| !leaving.contains(part))
            .copied()
            .collect();
        if holding.is_empty() || room == 0 {
            return Ok(());
        }
        let parts = holding
            .iter()
            .map(|(part, _)| part.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let limit = (room + self.0.len()).to_string();
        let wanted = platform
            .sql()
            .transaction(
                "nanocloud_sessions_wanted",
                &[SqlStatement {
                    sql: WANTED,
                    params: vec![&parts, &limit],
                }],
            )
            .await?;
        let mut started = 0;
        for row in wanted.into_iter().flatten() {
            if started == room {
                break;
            }
            let id = text(&row, 0)?;
            if self.0.contains_key(id) {
                continue;
            }
            let part: u32 = text(&row, 2)?
                .parse()
                .map_err(|_| StoreError::Backend("session part is not a number".to_owned()))?;
            let Some((_, lease)) = holding.iter().find(|(held, _)| *held == part) else {
                continue;
            };
            let (part_text, lease_text) = (part.to_string(), lease.to_string());
            let claimed = platform
                .sql()
                .transaction(
                    "nanocloud_session_claim",
                    &[SqlStatement {
                        sql: CLAIM,
                        params: vec![id, me, &part_text, &lease_text],
                    }],
                )
                .await?;
            let Some(epoch) = claimed
                .first()
                .and_then(|rows| rows.first())
                .map(|row| text(row, 0).map(str::to_owned))
                .transpose()?
            else {
                continue;
            };
            let epoch: u64 = epoch
                .parse()
                .map_err(|_| StoreError::Backend("session epoch is not a number".to_owned()))?;
            let claimed = Claimed {
                id: id.to_owned(),
                scope: text(&row, 1)?.to_owned(),
                part,
                lease: *lease,
                epoch,
                turning: Arc::new(AtomicBool::new(false)),
            };
            eprintln!(
                "nanocloud: session {} claimed at epoch {epoch} under part {part} epoch {lease}",
                claimed.id
            );
            let state = Arc::new(AtomicU8::new(RUNNING));
            let (driving, abort) =
                abortable(Arc::clone(platform).drive(Arc::clone(host), claimed.clone()));
            let settled = Arc::clone(&state);
            let id = claimed.id;
            let named = id.clone();
            spawn(async move {
                let outcome = match driving.await {
                    Ok(Ok(())) => FINISHED,
                    Ok(Err(error)) => {
                        eprintln!("nanocloud: session {named} driver failed: {error}");
                        FAILED
                    }
                    Err(_) => FINISHED,
                };
                settled.store(outcome, Ordering::Release);
            });
            self.0.insert(
                id,
                Driver::Running {
                    part,
                    lease: *lease,
                    abort,
                    state,
                    turning: claimed.turning,
                },
            );
            started += 1;
        }
        Ok(())
    }
}

pub async fn event(
    sql: &dyn Sql,
    claimed: &Claimed,
    turn: u64,
    kind: &str,
    data: &str,
) -> Result<Option<u64>, StoreError> {
    let (epoch, turn) = (claimed.epoch.to_string(), turn.to_string());
    let rows = sql
        .transaction(
            "nanocloud_session_event",
            &[SqlStatement {
                sql: EVENT,
                params: vec![&claimed.id, &epoch, &turn, kind, data],
            }],
        )
        .await?;
    rows.first()
        .and_then(|rows| rows.first())
        .map(|row| {
            text(row, 0)?
                .parse()
                .map_err(|_| StoreError::Backend("event seq is not a number".to_owned()))
        })
        .transpose()
}

pub fn wait(ms: u64) -> impl Future<Output = ()> {
    nanocode_executor::sleep(Duration::from_millis(ms))
}
