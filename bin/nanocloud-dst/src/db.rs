use std::{
    future::Future, marker::PhantomData, num::NonZeroU32, ops::Range, sync::Arc, time::Duration,
};

use nanocode_durability_core::{Sql, SqlRow, SqlStatement, StoreError, StoreFuture};
use nanocode_partitions::{Partition, Row};
use turnlog::{
    Compaction, Extension,
    parted::{Append, Entry, ModelParts, PartStore, Rows, Verdict},
};

use crate::{
    rt::{self, Node, PG},
    sessions,
    world::{self, Committed, Member, Session},
};

fn backend(text: &str) -> StoreError {
    StoreError::Backend(text.to_owned())
}

async fn leg(node: Node, deadline: u64) -> Result<(), StoreError> {
    rt::sleep(Duration::from_micros(rt::range(100, 1_500))).await;
    loop {
        if !world::state(|state| state.pg_up) {
            return Err(backend("connection refused"));
        }
        if !rt::cut(node, PG) {
            return Ok(());
        }
        let left = deadline.saturating_sub(rt::now_us());
        if left == 0
            || rt::timeout(Duration::from_micros(left), rt::healed(node, PG))
                .await
                .is_err()
        {
            return Err(backend("statement timeout"));
        }
    }
}

async fn call<T>(
    node: Node,
    bound_ms: u64,
    effect: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    let deadline = rt::now_us() + bound_ms * 1000;
    let generation = world::state(|state| state.pg_generation);
    leg(node, deadline).await?;
    if world::state(|state| state.pg_generation != generation) {
        return Err(backend("connection lost to a restarted server"));
    }
    if rt::chance(world::faults().pg_before) {
        return Err(backend(
            "could not serialize access due to concurrent update",
        ));
    }
    let answer = effect.await;
    if leg(node, deadline).await.is_err() || world::state(|state| state.pg_generation != generation)
    {
        return Err(backend("connection lost after the statement was sent"));
    }
    if answer.is_ok() && rt::chance(world::faults().pg_after) {
        return Err(backend("connection reset after commit was sent"));
    }
    answer
}

pub struct PgSql {
    node: Node,
    bound_ms: u64,
    model: Arc<ModelParts>,
    parts: Range<u32>,
}

impl PgSql {
    pub const fn new(node: Node, bound_ms: u64, model: Arc<ModelParts>, parts: Range<u32>) -> Self {
        Self {
            node,
            bound_ms,
            model,
            parts,
        }
    }

    async fn expire(&self, gone: &[String]) -> Result<Vec<SqlRow>, StoreError> {
        let mut rows = Vec::new();
        for part in self.parts.clone().map(Partition) {
            let Some(Row::Held { holder, epoch, .. }) = self.model.fence_row(part) else {
                continue;
            };
            if gone.contains(&holder) {
                rt::note(format!(
                    "n{} reaps {holder} and expires part {} epoch {epoch}",
                    self.node, part.0
                ));
                self.model.release_lease(part, &holder, epoch).await?;
                rows.push(vec![Some(part.0.to_string())]);
            }
        }
        Ok(rows)
    }
}

impl PgSql {
    fn session(&self, statement: &SqlStatement<'_>) -> Option<Vec<SqlRow>> {
        let (sql, params, node) = (statement.sql, &statement.params, self.node);
        if sql == sessions::WANTED {
            let parts: Vec<&str> = params[0].split(',').collect();
            let limit: usize = params[1].parse().expect("a numeric limit");
            return Some(world::state(|state| {
                let mut wanted: Vec<(u64, &String, u32)> = state
                    .driven
                    .iter()
                    .filter(|(_, driven)| parts.contains(&driven.part.to_string().as_str()))
                    .map(|(id, driven)| (driven.since_ms, id, driven.part))
                    .collect();
                wanted.sort();
                wanted
                    .into_iter()
                    .take(limit)
                    .map(|(_, id, part)| {
                        vec![Some(id.clone()), Some(id.clone()), Some(part.to_string())]
                    })
                    .collect()
            }));
        }
        if sql == sessions::CLAIM {
            let (id, me) = (params[0], params[1]);
            let part: u32 = params[2].parse().expect("a numeric part");
            let lease: u64 = params[3].parse().expect("a numeric lease");
            let held = matches!(
                self.model.fence_row(Partition(part)),
                Some(Row::Held { holder, epoch, .. }) if holder == me && epoch == lease
            );
            if sql.contains("nanocode_log_fence") && !held {
                return Some(Vec::new());
            }
            let epoch = world::state(|state| {
                let driven = state.driven.get_mut(id).expect("a modelled session");
                driven.epoch += 1;
                driven.holder = Some(node);
                driven.epoch
            });
            rt::note(format!(
                "n{node} claims session {id} epoch {epoch} under part {part} epoch {lease}"
            ));
            if !held {
                world::violation(format!(
                    "n{node} claimed session {id} at epoch {epoch} under part {part} epoch {lease}, which it does not hold"
                ));
            }
            return Some(vec![vec![Some(epoch.to_string())]]);
        }
        if sql == sessions::EVENT {
            let id = params[0];
            let epoch: u64 = params[1].parse().expect("a numeric epoch");
            let fenced = sql.contains("AND epoch =");
            let written = world::state(|state| {
                let driven = state.driven.get_mut(id).expect("a modelled session");
                if fenced && driven.epoch != epoch {
                    return None;
                }
                driven.events += 1;
                if params[3] == "idle" {
                    driven.since_ms = rt::now_ms();
                }
                Some((driven.events, driven.epoch))
            });
            let Some((seq, latest)) = written else {
                return Some(Vec::new());
            };
            if latest != epoch {
                world::violation(format!(
                    "n{node} wrote event {seq} of session {id} at epoch {epoch} after epoch {latest} claimed it"
                ));
            }
            return Some(vec![vec![Some(seq.to_string())]]);
        }
        None
    }
}

fn instanced(sql: &str, name: &str, generation: u64) -> String {
    if sql.contains("pg_postmaster_start_time()") {
        format!("{name}@{generation}")
    } else {
        name.to_owned()
    }
}

enum Effect {
    Rows(Vec<SqlRow>),
    Reap(Vec<String>),
    Expire(Vec<String>),
}

fn statement(node: Node, statement: &SqlStatement<'_>) -> Effect {
    let now = rt::now_ms();
    let sql = statement.sql;
    let incarnation = rt::world(|world| world.nodes[node].incarnation);
    world::state(|state| {
        if sql.starts_with("SELECT set_config('application_name'") {
            let name = format!("nanocloud {}", statement.params[0]);
            state.sessions.insert(
                node,
                Session {
                    name: name.clone(),
                    incarnation,
                    generation: state.pg_generation,
                    linger_until_ms: None,
                },
            );
            Effect::Rows(vec![vec![Some(name)]])
        } else if sql.starts_with("INSERT INTO nanocloud_member") {
            let presence = state
                .sessions
                .get(&node)
                .map(|session| instanced(sql, &session.name, state.pg_generation));
            let inserted = state
                .members
                .insert(
                    statement.params[0].to_owned(),
                    Member {
                        seen_ms: now,
                        presence,
                    },
                )
                .is_none();
            Effect::Rows(vec![vec![Some(inserted.to_string())]])
        } else if sql.starts_with("WITH gone AS (DELETE FROM nanocloud_member") {
            let me = statement.params[0];
            if !world::session_alive(state, node, now) {
                return Effect::Reap(Vec::new());
            }
            let live: Vec<String> = state
                .sessions
                .iter()
                .filter(|(owner, _)| world::session_alive(state, **owner, now))
                .map(|(_, session)| instanced(sql, &session.name, state.pg_generation))
                .collect();
            let here = instanced(sql, "", state.pg_generation);
            let gone: Vec<String> = state
                .members
                .iter()
                .filter(|(member, row)| {
                    member.as_str() != me
                        && row.presence.as_ref().is_some_and(|presence| {
                            presence.ends_with(&here) && !live.contains(presence)
                        })
                })
                .map(|(member, _)| member.clone())
                .collect();
            for member in &gone {
                state.members.remove(member);
            }
            Effect::Reap(gone)
        } else if sql.starts_with("SELECT node") {
            Effect::Rows(
                state
                    .members
                    .iter()
                    .map(|(member, row)| {
                        vec![
                            Some(member.clone()),
                            Some(row.seen_ms.to_string()),
                            Some(now.to_string()),
                        ]
                    })
                    .collect(),
            )
        } else if sql.starts_with("UPDATE nanocode_log_fence SET expires_ms = 0 WHERE holder") {
            Effect::Expire(vec![statement.params[0].to_owned()])
        } else if sql.starts_with("DELETE FROM nanocloud_member") {
            state.members.remove(statement.params[0]);
            Effect::Rows(Vec::new())
        } else {
            panic!("the simulator models no statement {sql}")
        }
    })
}

impl Sql for PgSql {
    fn transaction<'a>(
        &'a self,
        _operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(call(self.node, self.bound_ms, async move {
            let mut answers = Vec::with_capacity(statements.len());
            for each in statements {
                if let Some(rows) = self.session(each) {
                    answers.push(rows);
                    continue;
                }
                match statement(self.node, each) {
                    Effect::Rows(rows) => answers.push(rows),
                    Effect::Reap(gone) => {
                        self.expire(&gone).await?;
                        answers.push(gone.into_iter().map(|node| vec![Some(node)]).collect());
                    }
                    Effect::Expire(gone) => answers.push(self.expire(&gone).await?),
                }
            }
            Ok(answers)
        }))
    }

    fn call_bound(&self) -> Option<Duration> {
        Some(Duration::from_millis(self.bound_ms))
    }
}

pub struct SqlParts<S> {
    node: Node,
    bound_ms: u64,
    model: Arc<ModelParts>,
    kind: PhantomData<fn() -> S>,
}

impl<S> SqlParts<S> {
    pub const fn new(node: Node, bound_ms: u64, model: Arc<ModelParts>) -> Self {
        Self {
            node,
            bound_ms,
            model,
            kind: PhantomData,
        }
    }
}

impl<S> PartStore for SqlParts<S> {
    fn migrate(&self, count: NonZeroU32) -> StoreFuture<'_, Result<(), StoreError>> {
        Box::pin(call(self.node, self.bound_ms, self.model.migrate(count)))
    }

    fn prepare(&self, count: NonZeroU32) -> StoreFuture<'_, Result<(), StoreError>> {
        Box::pin(call(self.node, self.bound_ms, self.model.prepare(count)))
    }

    fn commit<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        batch: &'a [Append],
    ) -> StoreFuture<'a, Result<Vec<Verdict>, StoreError>> {
        let node = self.node;
        Box::pin(call(node, self.bound_ms, async move {
            let verdicts = self.model.commit(part, epoch, batch).await?;
            let at_us = rt::now_us();
            for (append, verdict) in batch.iter().zip(&verdicts) {
                if *verdict != Verdict::Committed {
                    continue;
                }
                for (seq, _) in &append.rows {
                    rt::note(format!(
                        "n{node} commits {}#{seq} part {} epoch {epoch:?}",
                        append.scope, part.0
                    ));
                    world::state(|state| {
                        state.commits.push(Committed {
                            scope: append.scope.to_string(),
                            seq: *seq,
                            at_us,
                        });
                    });
                }
            }
            let claimer = epoch.and_then(|epoch| {
                world::state(|state| state.claims.get(&(part.0, epoch)).copied())
            });
            if claimer != Some(node) && verdicts.contains(&Verdict::Committed) {
                world::violation(format!(
                    "n{node} wrote part {} at epoch {epoch:?} claimed by {claimer:?}",
                    part.0
                ));
            }
            Ok(verdicts)
        }))
    }

    fn scan<'a>(
        &'a self,
        part: Partition,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Rows, StoreError>> {
        Box::pin(call(
            self.node,
            self.bound_ms,
            self.model.scan(part, scope, from, to),
        ))
    }

    fn load<'a>(
        &'a self,
        part: Partition,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Rows, StoreError>> {
        Box::pin(call(self.node, self.bound_ms, self.model.load(part, scope)))
    }

    fn compact<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        scope: &'a str,
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(call(
            self.node,
            self.bound_ms,
            self.model.compact(part, epoch, scope, compaction),
        ))
    }

    fn extend<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        scope: &'a str,
        extension: Extension<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(call(
            self.node,
            self.bound_ms,
            self.model.extend(part, epoch, scope, extension),
        ))
    }

    fn follow(
        &self,
        part: Partition,
        after: u64,
        limit: usize,
    ) -> StoreFuture<'_, Result<Vec<Entry>, StoreError>> {
        Box::pin(call(
            self.node,
            self.bound_ms,
            self.model.follow(part, after, limit),
        ))
    }

    fn fence(&self, part: Partition) -> StoreFuture<'_, Result<Row<String>, StoreError>> {
        Box::pin(call(self.node, self.bound_ms, self.model.fence(part)))
    }

    fn claim_lease<'a>(
        &'a self,
        part: Partition,
        node: &'a str,
        ttl_ms: u64,
        grace_ms: u64,
    ) -> StoreFuture<'a, Result<Option<(u64, u64)>, StoreError>> {
        let me = self.node;
        Box::pin(async move {
            let claimed = call(me, self.bound_ms, async move {
                let claimed = self.model.claim_lease(part, node, ttl_ms, grace_ms).await?;
                if let Some((epoch, _)) = claimed {
                    rt::note(format!("n{me} claims part {} epoch {epoch}", part.0));
                    let now = rt::now_us();
                    let before = world::state(|state| {
                        state.claimed_us.insert((part.0, epoch), now);
                        state.claims.insert((part.0, epoch), me)
                    });
                    if before.is_some_and(|before| before != me) {
                        world::violation(format!(
                            "part {} epoch {epoch} claimed by n{me} and {before:?}",
                            part.0
                        ));
                    }
                }
                Ok(claimed)
            })
            .await?;
            if let Some((epoch, _)) = claimed {
                world::held(me, part.0, epoch);
            }
            Ok(claimed)
        })
    }

    fn renew_lease<'a>(
        &'a self,
        part: Partition,
        node: &'a str,
        epoch: u64,
        ttl_ms: u64,
    ) -> StoreFuture<'a, Result<bool, StoreError>> {
        let me = self.node;
        Box::pin(async move {
            let renewed = call(
                me,
                self.bound_ms,
                self.model.renew_lease(part, node, epoch, ttl_ms),
            )
            .await?;
            if renewed {
                world::held(me, part.0, epoch);
            } else {
                world::unheld(me, part.0);
            }
            Ok(renewed)
        })
    }

    fn renew_leases<'a>(
        &'a self,
        node: &'a str,
        held: &'a [(Partition, u64)],
        ttl_ms: u64,
    ) -> StoreFuture<'a, Result<Vec<Partition>, StoreError>> {
        let me = self.node;
        Box::pin(async move {
            let lost = call(
                me,
                self.bound_ms,
                self.model.renew_leases(node, held, ttl_ms),
            )
            .await?;
            for (part, epoch) in held {
                if lost.contains(part) {
                    world::unheld(me, part.0);
                } else {
                    world::held(me, part.0, *epoch);
                }
            }
            Ok(lost)
        })
    }

    fn release_lease<'a>(
        &'a self,
        part: Partition,
        node: &'a str,
        epoch: u64,
    ) -> StoreFuture<'a, Result<Option<u64>, StoreError>> {
        let me = self.node;
        Box::pin(async move {
            let released = call(me, self.bound_ms, async move {
                let released = self.model.release_lease(part, node, epoch).await?;
                rt::note(format!(
                    "n{me} releases part {} epoch {epoch}: {released:?}",
                    part.0
                ));
                Ok(released)
            })
            .await?;
            world::unheld(me, part.0);
            Ok(released)
        })
    }

    fn cursor<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
        pos: u64,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(call(
            self.node,
            self.bound_ms,
            self.model.cursor(part, reader, pos),
        ))
    }

    fn prune<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        scope: &'a str,
        before: u64,
    ) -> StoreFuture<'a, Result<u64, StoreError>> {
        Box::pin(call(
            self.node,
            self.bound_ms,
            self.model.prune(part, epoch, scope, before),
        ))
    }
}
