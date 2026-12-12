mod api;
mod auth;
mod backends;
mod body;
mod chat;
mod clock;
mod drive;
mod files;
mod hand;
mod handlink;
mod hands;
mod http;
mod platform;
mod replica;
mod sessions;
mod shards;
mod subagents;

use std::{collections::BTreeMap, num::NonZeroU32, process::ExitCode, sync::Arc, time::Duration};

use nanocode_durability_core::{Sql, SqlStatement};
use nanocode_partitions::Partition;
use nanocode_store_sql::{PgBounds, PgLimits, PgOptions, PgPool, PgSql};
use nanocode_turnlog::parted::{PartStore, PartedLog, SqlParts};
use nanocode_workspace_fs::{Caps, SqlStore};

const USAGE: &str = "nanocloud migrate [URL] [shard1=URL ... parts=N role_timeouts=1] | serve [URL] [shard1=URL shard2=URL ... listen=HOST:PORT advertise=HOST:PORT linger_ms= chaos=0|1 parts= pool= lease_pool= threads= lease_ms= member_ms= grace_ms= tick_ms= renew_ms= renew_deadline_ms= batch= queue= folds_bytes= connections_max= forwards_max= buffers= forward_idle= hands=sandboxless|kata hands_max= hands_running= hands_memory= hands_memory_percent= hand_bytes= run_bytes= hand_nice= hands_pool= run_ms= hand_idle_ms= hands_namespace= hand_image= runtime_class= hand_cpu= hand_memory= hand_storage= hand_storage_class= hand_privileged=1 hand_start_ms= admin_token= auth_cache_ms= auth_pool= platform=0|1 platform_pool= harness= models=HARNESS:MODEL,... credentials=DIR session_tick_ms= session_rest_ms= session_idle_ms= drivers_max= platform_bytes= tool_bytes= event_bytes= events_wait_ms_max= events_page= stream_ms_max= stream_keepalive_ms= fires_max=] | hand [listen=HOST:PORT root=DIR run_ms= script_bytes= output_bytes= connections_max=] | connect URL key=API_KEY [name=HAND dir=DIR threads=] | drive ADMIN_URL replicas=A,B [parts= concurrency= scopes= scope_first= seconds= writes= threads= retry_ms= pause_ms= sample_ms= ready_s= route=any|owner route_ms= adversarial= adversarial_seed= adversarial_kinds=busy,... adversarial_ms= unreadable_max= kill=PID|http@S signal=KILL|TERM victim=ADDR | handoff=ADDR@S]";
const MEMBERS_CREATE: &str =
    "CREATE TABLE IF NOT EXISTS nanocloud_member (node TEXT PRIMARY KEY, seen_ms BIGINT NOT NULL)";
const MEMBERS_PRESENCE: &str =
    "ALTER TABLE nanocloud_member ADD COLUMN IF NOT EXISTS presence TEXT";
const MEMBERS_CHECK: &str = "SELECT CAST(count(presence) AS TEXT) FROM nanocloud_member";
const LAYOUT_CREATE: &str = "CREATE TABLE IF NOT EXISTS nanocloud_shard (one BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one), shard INTEGER NOT NULL, shards INTEGER NOT NULL)";
const LAYOUT_CLAIM: &str = "INSERT INTO nanocloud_shard (shard, shards) VALUES (CAST($1::text AS INTEGER), CAST($2::text AS INTEGER)) ON CONFLICT (one) DO NOTHING";
const LAYOUT_CHECK: &str =
    "SELECT CAST(shard AS TEXT) || '/' || CAST(shards AS TEXT) FROM nanocloud_shard";
const GENERIC_PLANS: [(&str, &str); 1] = [("plan_cache_mode", "force_generic_plan")];
const PARTS_DEFAULT: u64 = 32;
const LEASE_MS_DEFAULT: u64 = 4_000;
const PART_ROWS_MAX: u64 = 512;
const LISTEN_DEFAULT: &str = "0.0.0.0:8080";
const ENV_PREFIX: &str = "NANOCLOUD_";
const HAND_LISTEN_DEFAULT: &str = "0.0.0.0:8090";
const RUN_MS_DEFAULT: u64 = 30_000;
const FILE_SHARES: u64 = 3;
const BUFFERS_MEMORY_HALVES: u64 = 2;
const FORWARD_PAIRS: usize = 2;
#[cfg(target_os = "macos")]
const RLIMIT_NOFILE: i32 = 8;
#[cfg(not(target_os = "macos"))]
const RLIMIT_NOFILE: i32 = 7;
const HAND_NICE_DEFAULT: u64 = 10;
const SHELL_STEPS_PER_SECOND: u64 = 100_000_000;
const FILE_LOOP_OPERATIONS_PER_SECOND: u64 = 1_045;
const MILLIS_PER_SECOND: u64 = 1_000;
const HANDS_MEMORY_HALVES: u64 = 2;
const PERCENT: u64 = 100;
const PATH_BYTES: usize = 4_096;
const CHANGE_OPS: usize = 1 << 16;
const ROLE_TIMEOUTS: [&str; 3] = [
    "ALTER ROLE CURRENT_USER SET statement_timeout = '15s'",
    "ALTER ROLE CURRENT_USER SET lock_timeout = '5s'",
    "ALTER ROLE CURRENT_USER SET idle_in_transaction_session_timeout = '15s'",
];

pub struct Options(BTreeMap<String, String>);

impl Options {
    pub fn number(&self, key: &str, default: u64) -> Result<u64, String> {
        self.0.get(key).map_or(Ok(default), |value| {
            value
                .parse()
                .map_err(|_| format!("{key}={value} is not a number"))
        })
    }

    pub fn text(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    pub fn parts(&self) -> Result<NonZeroU32, String> {
        let parts = self.number("parts", PARTS_DEFAULT)?;
        u32::try_from(parts)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| format!("parts={parts} is not a partition count"))
    }
}

pub fn pg(url: &str, connections: usize) -> Result<Arc<PgSql>, String> {
    pg_limited(url, connections, PgLimits::default(), &[])
}

fn pg_within(url: &str, connections: usize, deadline: Duration) -> Result<Arc<PgSql>, String> {
    let bounds = PgBounds {
        statement: deadline,
        lock: deadline,
        idle_in_transaction: deadline,
    };
    let limits = PgLimits {
        acquire: deadline / 2,
        read: bounds,
        write: bounds,
        ..PgLimits::default()
    };
    pg_limited(url, connections, limits, &GENERIC_PLANS)
}

fn pg_limited(
    url: &str,
    connections: usize,
    limits: PgLimits,
    settings: &[(&str, &str)],
) -> Result<Arc<PgSql>, String> {
    let mut options = PgOptions::parse(url).map_err(|error| format!("bad url: {error}"))?;
    for (name, value) in settings {
        if !options.settings.iter().any(|(set, _)| set == name) {
            options
                .settings
                .push(((*name).to_owned(), (*value).to_owned()));
        }
    }
    let pool = PgPool::limited(options, connections, limits);
    Ok(Arc::new(PgSql::reading(pool.clone(), pool)))
}

pub fn cpus() -> Result<u64, String> {
    std::thread::available_parallelism()
        .map(|cpus| cpus.get() as u64)
        .map_err(|error| format!("the CPUs this process may use: {error}"))
}

fn memory() -> Result<u64, String> {
    if let Ok(limit) = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        && let Ok(bytes) = limit.trim().parse::<u64>()
    {
        return Ok(bytes);
    }
    let info = std::fs::read_to_string("/proc/meminfo")
        .map_err(|error| format!("the machine's memory: {error}"))?;
    info.lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .and_then(|total| total.trim().strip_suffix(" kB"))
        .and_then(|kib| kib.trim().parse::<u64>().ok())
        .map(|kib| kib * 1024)
        .ok_or_else(|| "the machine's memory: /proc/meminfo has no MemTotal".to_owned())
}

fn files() -> Result<u64, String> {
    unsafe extern "C" {
        fn getrlimit(resource: i32, limit: *mut [u64; 2]) -> i32;
        fn setrlimit(resource: i32, limit: *const [u64; 2]) -> i32;
    }
    let mut limit = [0u64; 2];
    if unsafe { getrlimit(RLIMIT_NOFILE, &raw mut limit) } != 0 {
        return Err(format!(
            "open file limit: {}",
            std::io::Error::last_os_error()
        ));
    }
    let raised = [limit[1], limit[1]];
    if limit[0] < limit[1] && unsafe { setrlimit(RLIMIT_NOFILE, &raw const raised) } == 0 {
        return Ok(limit[1]);
    }
    Ok(limit[0])
}

pub fn runtime(threads: u64) -> Result<nanocode_executor::Runtime, String> {
    let threads = usize::try_from(threads).map_err(|_| "threads does not fit".to_owned())?;
    nanocode_executor::Builder::new_multi_thread()
        .worker_threads(threads)
        .build()
        .map_err(|error| format!("runtime: {error}"))
}

fn store(sql: &Arc<PgSql>) -> Arc<SqlParts<PgSql>> {
    Arc::new(SqlParts::new(Arc::clone(sql)).with_notify(false))
}

fn shard_urls(url: &str, options: &Options) -> Vec<String> {
    let mut urls = vec![url.to_owned()];
    while let Some(next) = options.text(&format!("shard{}", urls.len())) {
        urls.push(next.to_owned());
    }
    urls
}

fn sharded(pools: &[Arc<PgSql>], parts: NonZeroU32) -> Result<Arc<replica::Parts>, String> {
    Ok(Arc::new(shards::Shards::new(
        pools.iter().map(store).collect(),
        parts,
    )?))
}

async fn layout(pools: &[Arc<PgSql>], claim: bool) -> Result<(), String> {
    let shards = pools.len().to_string();
    for (shard, pool) in pools.iter().enumerate() {
        let index = shard.to_string();
        let want = format!("{index}/{shards}");
        let mut statements = Vec::with_capacity(3);
        if claim {
            statements.push(SqlStatement {
                sql: LAYOUT_CREATE,
                params: Vec::new(),
            });
            statements.push(SqlStatement {
                sql: LAYOUT_CLAIM,
                params: vec![index.as_str(), shards.as_str()],
            });
        }
        statements.push(SqlStatement {
            sql: LAYOUT_CHECK,
            params: Vec::new(),
        });
        let answers = pool
            .transaction("nanocloud_layout", &statements)
            .await
            .map_err(|error| format!("shard {shard} layout (run migrate): {error}"))?;
        let have = answers
            .last()
            .and_then(|rows| rows.first())
            .and_then(|cells| cells.first())
            .and_then(Option::as_deref);
        if have != Some(want.as_str()) {
            return Err(format!(
                "shard {shard} holds layout {} but this replica runs it as {want}: partitions map to shards by count, so the shard list must not change",
                have.unwrap_or("none (run migrate)")
            ));
        }
    }
    Ok(())
}

fn migrate(url: &str, options: &Options) -> Result<(), String> {
    let parts = options.parts()?;
    let sql = pg(url, 1)?;
    let pools = shard_urls(url, options)
        .iter()
        .map(|url| pg(url, 1))
        .collect::<Result<Vec<_>, _>>()?;
    let log = sharded(&pools, parts)?;
    runtime(1)?.block_on(async {
        layout(&pools, true).await?;
        PartedLog::new(log, parts)
            .migrate()
            .await
            .map_err(|error| format!("migrate log: {error}"))?;
        let mut statements = vec![
            SqlStatement {
                sql: MEMBERS_CREATE,
                params: Vec::new(),
            },
            SqlStatement {
                sql: MEMBERS_PRESENCE,
                params: Vec::new(),
            },
            SqlStatement {
                sql: replica::HAND_FENCE_CREATE,
                params: Vec::new(),
            },
        ];
        if options.number("role_timeouts", 1)? != 0 {
            statements.extend(ROLE_TIMEOUTS.iter().map(|sql| SqlStatement {
                sql,
                params: Vec::new(),
            }));
        }
        sql.transaction("nanocloud_migrate", &statements)
            .await
            .map_err(|error| format!("migrate members: {error}"))?;
        SqlStore::migrate(&*sql)
            .await
            .map_err(|error| format!("migrate workspaces: {error}"))?;
        let tables: Vec<SqlStatement<'_>> = platform::TABLES
            .iter()
            .chain(auth::TABLES.iter())
            .chain(handlink::TABLES.iter())
            .map(|sql| SqlStatement {
                sql,
                params: Vec::new(),
            })
            .collect();
        sql.transaction("nanocloud_migrate_platform", &tables)
            .await
            .map_err(|error| format!("migrate platform: {error}"))?;
        nanocode_gatelog::SqlGates::log(Arc::clone(&sql))
            .await
            .map_err(|error| format!("migrate gate log: {error}"))?;
        handlink::migrate(&*sql)
            .await
            .map_err(|error| format!("migrate hand requests: {error}"))?;
        println!("migrated parts={parts} shards={}", pools.len());
        Ok(())
    })
}

fn serve(url: &str, options: &Options) -> Result<(), String> {
    let parts = options.parts()?;
    let listen = options.text("listen").unwrap_or(LISTEN_DEFAULT).to_owned();
    let advertise = match options.text("advertise") {
        Some(advertise) => advertise.to_owned(),
        None if listen.starts_with("0.0.0.0:") || listen.starts_with("[::]:") => {
            return Err("serve on a wildcard listen needs advertise=HOST:PORT, the address peers forward to".to_owned());
        }
        None => listen.clone(),
    };
    let lease_ms = options.number("lease_ms", LEASE_MS_DEFAULT)?;
    let size = |key: &str, default: u64| -> Result<usize, String> {
        let value = options.number(key, default)?;
        let value = usize::try_from(value).map_err(|_| format!("{key} does not fit"))?;
        if value == 0 {
            return Err(format!("{key} must be positive"));
        }
        Ok(value)
    };
    let limits = body::Limits {
        scope_bytes_max: size("scope_bytes_max", 128)?,
        key_bytes_max: size("key_bytes_max", 128)?,
        value_bytes_max: size("value_bytes_max", 512)?,
        scope_keys_max: size("scope_keys_max", 64)?,
        scope_rows_max: options.number("scope_rows_max", 65_536)?,
        log_page_rows: size("log_page_rows", 64)?,
    };
    let settings = replica::Settings {
        listen: listen.clone(),
        advertise: advertise.clone(),
        linger_ms: options.number("linger_ms", 2_000)?,
        idle_ms: options.number("idle_ms", 30_000)?,
        chaos: options.number("chaos", 0)? != 0,
        parts,
        lease_ms,
        member_ms: options.number("member_ms", 2_000)?,
        grace_ms: options.number("grace_ms", 0)?,
        tick_ms: options.number("tick_ms", 100)?,
        renew_ms: options.number("renew_ms", lease_ms / 10)?,
        renew_deadline_ms: options.number("renew_deadline_ms", lease_ms / 10)?,
        batch: size("batch", PART_ROWS_MAX)?,
        queue: size("queue", 4_096)?,
        folds_bytes: 0,
        connections_max: 1,
        forwards_max: 1,
        buffers: 1,
        forward_idle: 1,
        members_max: size("members_max", 64)?,
        platform_bytes: if options.number("platform", 0)? == 0 {
            0
        } else {
            size("platform_bytes", 65_536)?
        },
        limits,
    };
    let pair = (settings.input_bytes() + settings.output_bytes()) as u64;
    let hands_memory = hands_share(options, options.number("hands_memory", 0)?)?;
    let memory = memory()?;
    let served = memory.checked_sub(hands_memory).ok_or_else(|| {
        format!(
            "the hands' share {hands_memory} of hands_memory exceeds the machine's memory {memory}"
        )
    })?;
    let connections_max = size("connections_max", files()? / FILE_SHARES)?;
    let forwards_max = size("forwards_max", connections_max as u64)?;
    let connections = (connections_max + forwards_max) as u64;
    let buffers = size(
        "buffers",
        connections.min(served / BUFFERS_MEMORY_HALVES / pair),
    )?;
    if buffers < FORWARD_PAIRS {
        return Err(format!(
            "buffers={buffers}: a forwarded request holds an inbound and an outbound buffer pair at once, so buffers must be at least {FORWARD_PAIRS}"
        ));
    }
    if buffers as u64 > connections {
        return Err(format!(
            "buffers={buffers} exceeds connections_max + forwards_max = {connections}, the most buffer pairs ever lent at once"
        ));
    }
    let buffers_bytes = buffers as u64 * pair;
    if options.text("folds_bytes").is_none() && buffers_bytes >= served {
        return Err(format!(
            "folds_bytes: the machine's memory {memory} holds no folds beside buffers={buffers} of {pair} bytes and the hands' share {hands_memory} of hands_memory"
        ));
    }
    let settings = replica::Settings {
        folds_bytes: size("folds_bytes", served.saturating_sub(buffers_bytes))?,
        connections_max,
        forwards_max,
        buffers,
        forward_idle: size("forward_idle", forwards_max.min(buffers) as u64)?,
        ..settings
    };
    if settings.renew_ms + 2 * settings.renew_deadline_ms >= lease_ms {
        return Err("renew_ms + 2 * renew_deadline_ms must stay under lease_ms".to_owned());
    }
    if settings.forward_idle > settings.forwards_max {
        return Err("forward_idle must not exceed forwards_max".to_owned());
    }
    if settings.limits.scope_rows_max == 0 || settings.idle_ms == 0 {
        return Err("scope_rows_max and idle_ms must be positive".to_owned());
    }
    eprintln!(
        "nanocloud buffers={} of input_bytes={} output_bytes={} lent while a request is read, routed and answered, connections_max={} forwards_max={} folds_bytes={}",
        settings.buffers,
        settings.input_bytes(),
        settings.output_bytes(),
        settings.connections_max,
        settings.forwards_max,
        settings.folds_bytes,
    );
    let threads = options.number("threads", cpus()?)?;
    let hands = hands_settings(options, &settings, &size)?;
    let urls = shard_urls(url, options);
    let data = urls
        .iter()
        .map(|url| pg_limited(url, size("pool", 8)?, PgLimits::default(), &GENERIC_PLANS))
        .collect::<Result<Vec<_>, _>>()?;
    let hands_sql = match hands.mode {
        hands::Mode::Sandboxless(_) => Some(pg(url, size("hands_pool", 8)?)?),
        hands::Mode::Kata(_) => None,
    };
    let deadline = Duration::from_millis(settings.renew_deadline_ms.max(2));
    let leases = urls
        .iter()
        .map(|url| pg_within(url, size("lease_pool", 2)?, deadline))
        .collect::<Result<Vec<_>, _>>()?;
    let members = pg_within(url, 1, deadline)?;
    let log = Arc::new(PartedLog::fenced(
        sharded(&leases, parts)?,
        parts,
        &advertise,
    ));
    let shards = log.store().len();
    let engine = match options.number("platform", 0)? {
        0 => None,
        _ => Some((
            platform::Settings {
                credentials: options.text("credentials").map(std::path::PathBuf::from),
                stream_ms_max: options.number("stream_ms_max", 300_000)?,
                keepalive_ms: options.number("stream_keepalive_ms", 15_000)?,
                tick_ms: options.number("session_tick_ms", 500)?,
                rest_ms: options.number("session_rest_ms", 5_000)?,
                idle_ms: options.number("session_idle_ms", 300_000)?,
                drivers_max: size("drivers_max", 16)?,
                tool_bytes: size("tool_bytes", 16_384)?,
                event_bytes: size("event_bytes", 16_384)?,
                wait_ms_max: options.number("events_wait_ms_max", 20_000)?,
                page_rows: size("events_page", 64)?,
                fires_max: size("fires_max", 16)?,
                harness: options.text("harness").unwrap_or("claude").to_owned(),
                models: options
                    .text("models")
                    .unwrap_or("")
                    .split(',')
                    .filter(|pair| !pair.is_empty())
                    .map(|pair| {
                        pair.split_once(':')
                            .map(|(harness, model)| (harness.to_owned(), model.to_owned()))
                            .ok_or_else(|| format!("models: {pair} is not harness:model"))
                    })
                    .collect::<Result<_, _>>()?,
            },
            pg(url, size("platform_pool", 4)?)?,
        )),
    };
    let guard = match options.text("admin_token") {
        Some(token) if !token.is_empty() => Some(auth::Keys::new(
            pg(url, size("auth_pool", 2)?)?,
            token,
            options.number("auth_cache_ms", 1_000)?,
            size("events_page", 64)?,
        )),
        _ => None,
    };
    runtime(threads)?.block_on(async {
        layout(&leases, false).await?;
        match &guard {
            Some(keys) => {
                keys.checked()
                    .await
                    .map_err(|error| format!("schema behind (run migrate): {error}"))?;
                eprintln!("nanocloud: bearer auth on: every route but /healthz, /readyz, /metrics and /v1/hooks needs an API key");
            }
            None => eprintln!("nanocloud: no admin_token, so the API is open to anyone who reaches it"),
        }
        for shard in 0..shards {
            let last = Partition(log.store().span(shard).end - 1);
            log.store().fence(last).await.map_err(|error| {
                format!("schema behind on shard {shard} (run migrate parts={parts}): {error}")
            })?;
        }
        members
            .transaction(
                "nanocloud_check",
                &[SqlStatement {
                    sql: MEMBERS_CHECK,
                    params: Vec::new(),
                }],
            )
            .await
            .map_err(|error| format!("schema behind (run migrate): {error}"))?;
        let workspaces = match hands_sql {
            Some(sql) => {
                let migrated = SqlStore::migrate(&*sql)
                    .await
                    .map_err(|error| format!("schema behind (run migrate): {error}"))?;
                sql.transaction(
                    "nanocloud_hand_fence_create",
                    &[SqlStatement {
                        sql: replica::HAND_FENCE_CREATE,
                        params: Vec::new(),
                    }],
                )
                .await
                .map_err(|error| format!("hand fence table: {error}"))?;
                let host: Arc<dyn Sql> = sql;
                Some((host, migrated))
            }
            None => None,
        };
        let hands = hands::Hands::new(hands, workspaces)?;
        eprintln!(
            "nanocloud serving on {listen} as {advertise} parts={parts} shards={shards} hands={} hands_max={} hands_running={}",
            hands.mode(),
            hands.settings().hands_max,
            hands.running_max()
        );
        let platform: Option<Arc<dyn sessions::Platform>> = match engine {
            Some((settings, sql)) => {
                let checked = sql
                    .transaction(
                        "nanocloud_check_platform",
                        &[SqlStatement {
                            sql: platform::CHECK,
                            params: Vec::new(),
                        }],
                    )
                    .await;
                checked.map_err(|error| format!("schema behind (run migrate): {error}"))?;
                let output_bytes = hands.settings().output_bytes;
                {
                    let port = listen
                        .rsplit_once(':')
                        .and_then(|(_, port)| port.parse().ok())
                        .ok_or_else(|| format!("listen={listen} names no port"))?;
                    let keys = guard
                        .clone()
                        .map(|keys| keys as Arc<dyn sessions::Guard>);
                    Some(
                        platform::Engine::open(
                            settings,
                            sql,
                            advertise.clone(),
                            output_bytes,
                            keys,
                            port,
                        )
                        .await?,
                    )
                }
            }
            None => None,
        };
        let stores = replica::Stores {
            data: sharded(&data, parts)?,
            members,
            expiring: leases[1..].iter().cloned().collect(),
            log,
            platform,
            guard: guard.map(|keys| keys as Arc<dyn sessions::Guard>),
        };
        replica::serve(stores, settings, hands).await
    })
}

fn hands_share(options: &Options, memory: u64) -> Result<u64, String> {
    let percent = options.number("hands_memory_percent", PERCENT)?;
    if percent == 0 || percent > PERCENT {
        return Err(format!(
            "hands_memory_percent={percent} is not a share of hands_memory between 1 and {PERCENT}"
        ));
    }
    Ok(memory / PERCENT * percent + memory % PERCENT * percent / PERCENT)
}

fn sandboxless(
    options: &Options,
    hands_max: usize,
    run_ms: u64,
    size: &dyn Fn(&str, u64) -> Result<usize, String>,
) -> Result<hands::Sandboxless, String> {
    let cpus = cpus()?;
    let running = size("hands_running", cpus)?;
    let memory = options.text("hands_memory").ok_or(
        "hands=sandboxless needs hands_memory=BYTES, of which hands_memory_percent (default 100) is the memory all of a replica's hands may hold",
    )?;
    let memory: u64 = memory
        .parse()
        .map_err(|_| format!("hands_memory={memory} is not a number"))?;
    let memory = hands_share(options, memory)?;
    let half = memory / HANDS_MEMORY_HALVES;
    let hand_bytes = options.number("hand_bytes", half / hands_max as u64)?;
    let run_bytes = options.number("run_bytes", half / running as u64)?;
    let needed = hand_bytes
        .saturating_mul(hands_max as u64)
        .saturating_add(run_bytes.saturating_mul(running as u64));
    if needed > memory {
        return Err(format!(
            "hands_max={hands_max} open hands of hand_bytes={hand_bytes} and hands_running={running} runs of run_bytes={run_bytes} need {needed} bytes, over hands_memory={memory}"
        ));
    }
    let paths = usize::try_from(hand_bytes / PATH_BYTES as u64)
        .map_err(|_| "hand_bytes does not fit".to_owned())?;
    if paths == 0 {
        return Err(format!(
            "hand_bytes={hand_bytes} (half of hands_memory={memory} over hands_max={hands_max}) holds no {PATH_BYTES}-byte path"
        ));
    }
    let budget = |rate: u64, what: &str| {
        rate.checked_mul(run_ms)
            .map(|total| total / MILLIS_PER_SECOND)
            .filter(|total| *total > 0)
            .ok_or_else(|| format!("run_ms={run_ms} gives no {what} budget"))
    };
    let nice = i32::try_from(options.number("hand_nice", HAND_NICE_DEFAULT)?)
        .ok()
        .filter(|nice| *nice <= hands::NICE_MAX)
        .ok_or_else(|| {
            format!(
                "hand_nice must be a nice increment from 0 to {}",
                hands::NICE_MAX
            )
        })?;
    if nice != 0 && !cfg!(target_os = "linux") {
        return Err(
            "hand_nice lowers one thread's priority, which needs Linux: set hand_nice=0".to_owned(),
        );
    }
    let caps = Caps {
        file_bytes: hand_bytes,
        workspace_bytes: hand_bytes,
        paths,
        ops: CHANGE_OPS,
        path_bytes: PATH_BYTES,
    };
    let limits = nanocode_shell::Limits {
        fuel: budget(SHELL_STEPS_PER_SECOND, "fuel")?,
        output: run_bytes,
        file: hand_bytes,
        operations: budget(FILE_LOOP_OPERATIONS_PER_SECOND, "operations")?,
        depth: nanocode_shell::DEFAULT_DEPTH,
        memory: run_bytes,
    };
    eprintln!(
        "nanocloud sandboxless hands_running={running} of cpus={cpus} hands_memory={memory} hand_bytes={hand_bytes} run_bytes={run_bytes} fuel={} operations={} hand_nice={nice}",
        limits.fuel, limits.operations
    );
    Ok(hands::Sandboxless {
        running,
        nice,
        caps,
        limits,
    })
}

fn hands_settings(
    options: &Options,
    settings: &replica::Settings,
    size: &dyn Fn(&str, u64) -> Result<usize, String>,
) -> Result<hands::Settings, String> {
    let text = |key: &str, default: &str| options.text(key).unwrap_or(default).to_owned();
    let hands_max = size("hands_max", 64)?;
    let run_ms = options.number("run_ms", RUN_MS_DEFAULT)?;
    let idle_ms = options.number("hand_idle_ms", 300_000)?;
    if run_ms == 0 || idle_ms == 0 {
        return Err("run_ms and hand_idle_ms must be positive".to_owned());
    }
    let mode = match options.text("hands").unwrap_or("sandboxless") {
        "sandboxless" => hands::Mode::Sandboxless(sandboxless(options, hands_max, run_ms, size)?),
        "kata" => {
            let port =
                u16::try_from(options.number("hand_port", u64::from(hands::HAND_PORT_DEFAULT))?)
                    .map_err(|_| "hand_port does not fit a port".to_owned())?;
            let image = options
                .text("hand_image")
                .ok_or("hands=kata needs hand_image=")?
                .to_owned();
            hands::Mode::Kata(hands::Kata {
                namespace: text("hands_namespace", "nanocloud-hands"),
                runtime_class: text("runtime_class", "kata"),
                image,
                port,
                cpu: text("hand_cpu", "1"),
                memory: text("hand_memory", "1Gi"),
                storage: text("hand_storage", "1Gi"),
                storage_class: options
                    .text("hand_storage_class")
                    .filter(|class| !class.is_empty())
                    .map(str::to_owned),
                privileged: options.number("hand_privileged", 1)? != 0,
                start_ms: options.number("hand_start_ms", 180_000)?,
            })
        }
        other => return Err(format!("hands={other} is neither sandboxless nor kata")),
    };
    let output_bytes = settings
        .limits
        .value_bytes_max
        .checked_sub(body::RUN_RECORD_SYNTAX_BYTES + 1)
        .filter(|bytes| *bytes > 0)
        .ok_or("value_bytes_max leaves no room for run output")?;
    Ok(hands::Settings {
        mode,
        hands_max,
        run_ms,
        idle_ms,
        script_bytes: settings.limits.value_bytes_max,
        output_bytes,
    })
}

fn hand(options: &Options) -> Result<(), String> {
    let size = |key: &str, default: u64| -> Result<usize, String> {
        let value = usize::try_from(options.number(key, default)?)
            .map_err(|_| format!("{key} does not fit"))?;
        if value == 0 {
            return Err(format!("{key} must be positive"));
        }
        Ok(value)
    };
    let settings = hand::Settings {
        listen: options
            .text("listen")
            .unwrap_or(HAND_LISTEN_DEFAULT)
            .to_owned(),
        root: options.text("root").unwrap_or(hands::WORK).into(),
        run_ms: options.number("run_ms", RUN_MS_DEFAULT)?,
        script_bytes: size("script_bytes", 512)?,
        output_bytes: size("output_bytes", 487)?,
        connections_max: size("connections_max", 4)?,
    };
    if settings.run_ms == 0 {
        return Err("run_ms must be positive".to_owned());
    }
    runtime(1)?.block_on(hand::serve(settings))
}

fn connect(url: &str, options: &Options) -> Result<(), String> {
    let key = options
        .text("key")
        .filter(|key| !key.is_empty())
        .ok_or("connect needs key=API_KEY or NANOCLOUD_KEY")?
        .to_owned();
    let name = match options.text("name") {
        Some(name) => name.to_owned(),
        None => nanocode_tool_runtime::remote::Hand::machine_name()
            .map_err(|error| error.to_string())?,
    };
    let directory = match options.text("dir") {
        Some(directory) => std::path::PathBuf::from(directory),
        None => std::env::current_dir().map_err(|error| format!("dir: {error}"))?,
    };
    let shell = nanocode_psh::shell().map_err(|error| format!("psh: {error}"))?;
    nanocode_home::shell::choose(shell).map_err(|_| "psh: a shell was already chosen")?;
    nanocode_psh_embedded::embed().map_err(|_| "psh: an embedded shell was already set")?;
    runtime(options.number("threads", 2)?)?.block_on(handlink::connect(url, &key, &name, directory))
}

fn main() -> ExitCode {
    if let Some(code) = nanocode_psh::serve_if_requested(|arguments| psh::run_with(arguments, &[]))
    {
        return code;
    }
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    let mut url = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.is_empty());
    let mut values = BTreeMap::new();
    for (key, value) in std::env::vars() {
        if let Some(key) = key.strip_prefix(ENV_PREFIX) {
            values.insert(key.to_ascii_lowercase(), value);
        }
    }
    for arg in args {
        match arg.split_once('=') {
            Some((key, value)) if !arg.starts_with("postgres") && !arg.starts_with("http") => {
                values.insert(key.to_owned(), value.to_owned());
            }
            _ => url = Some(arg),
        }
    }
    let options = Options(values);
    let result = match (command.as_str(), url) {
        ("migrate", Some(url)) => migrate(&url, &options),
        ("serve", Some(url)) => serve(&url, &options),
        ("drive", Some(url)) => drive::run(&url, &options),
        ("hand", _) => hand(&options),
        ("connect", Some(url)) => connect(&url, &options),
        _ => Err(USAGE.to_owned()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("nanocloud: {error}");
            ExitCode::FAILURE
        }
    }
}
