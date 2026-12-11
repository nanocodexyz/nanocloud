use std::{collections::BTreeSet, num::NonZeroU32, sync::Arc};

use nanocode_sync::{Atom, oneshot};

use crate::{parted::place, rt, world};

pub const CALL_SLACK_MS: u64 = 5_000;
const FENCE_MS: (u64, u64) = (1, 40);
const RUN_MS: (u64, u64) = (1, 400);
const LONG_RUN_MS: (u64, u64) = (1_000, 8_000);
const LONG_RUNS_PER_MILLE: u64 = 300;
const LAND_MS: (u64, u64) = (1, 60);
const LATE_LAND_MS: (u64, u64) = (500, 4_000);
const LATE_LANDS_PER_MILLE: u64 = 200;

pub struct Settings {
    pub run_ms: u64,
    pub idle_ms: u64,
    pub script_bytes: usize,
    pub output_bytes: usize,
    pub parts: NonZeroU32,
}

impl Settings {
    pub const fn start_ms(&self) -> u64 {
        0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandError {
    Busy,
    Call,
    Fenced,
}

impl HandError {
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Busy => "hand_busy",
            Self::Call => "hand_call",
            Self::Fenced => "hand_fenced",
        }
    }
}

pub struct Hands {
    settings: Settings,
    node: rt::Node,
    busy: Atom<BTreeSet<Arc<str>>>,
}

pub struct Claim<'a> {
    hands: &'a Hands,
    scope: Arc<str>,
    epoch: u64,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.hands.busy.update(|busy| busy.remove(&self.scope));
    }
}

pub struct Retired {
    pub scope: Arc<str>,
}

pub struct Ran {
    pub exit: i64,
    pub output: String,
}

struct Running {
    node: rt::Node,
    incarnation: u64,
    part: u32,
    scope: Arc<str>,
    epoch: u64,
    finished: bool,
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let (alive, draining) = rt::world(|world| {
            let node = &world.nodes[self.node];
            (
                node.up && node.incarnation == self.incarnation,
                node.terminating,
            )
        });
        if alive && !draining {
            world::interrupted(self.node, self.part, &self.scope, self.epoch);
        }
    }
}

impl Hands {
    pub fn new(settings: Settings, node: rt::Node) -> Self {
        Self {
            settings,
            node,
            busy: Atom::default(),
        }
    }

    pub const fn settings(&self) -> &Settings {
        &self.settings
    }

    pub fn running(&self) -> usize {
        self.busy.read(BTreeSet::len)
    }

    pub fn opened(&self) -> usize {
        self.running()
    }

    pub fn claim(
        &self,
        scope: &str,
        epoch: u64,
    ) -> Result<(Claim<'_>, Option<Retired>), HandError> {
        let scope: Arc<str> = Arc::from(scope);
        if !self.busy.update(|busy| busy.insert(Arc::clone(&scope))) {
            return Err(HandError::Busy);
        }
        Ok((
            Claim {
                hands: self,
                scope,
                epoch,
            },
            None,
        ))
    }

    pub async fn retire(&self, _retired: Retired, _owner_epoch: Option<u64>) {}

    pub fn expired(&self, _owned: impl Fn(&str) -> Option<u64>) -> Vec<Retired> {
        Vec::new()
    }

    pub async fn sweep(&self, _owned: impl Fn(&str) -> bool) -> u64 {
        0
    }

    pub async fn fence(&self, scope: &str, epoch: u64) -> Result<(), HandError> {
        rt::sleep_ms(rt::range(FENCE_MS.0, FENCE_MS.1)).await;
        if world::fence(scope, epoch) {
            Ok(())
        } else {
            Err(HandError::Fenced)
        }
    }

    pub async fn run(
        &self,
        claim: &mut Claim<'_>,
        script: &str,
        budget: usize,
    ) -> Result<Ran, HandError> {
        assert!(
            budget > 0 && budget <= self.settings.output_bytes,
            "a run answer fits its budget"
        );
        assert!(
            script.len() <= self.settings.script_bytes,
            "a script fits script_bytes"
        );
        let mut running = Running {
            node: self.node,
            incarnation: rt::world(|world| world.nodes[self.node].incarnation),
            part: place(&claim.scope, self.settings.parts).0,
            scope: Arc::clone(&claim.scope),
            epoch: claim.epoch,
            finished: false,
        };
        world::executed(self.node, &claim.scope, script, claim.epoch);
        let ms = if rt::chance(LONG_RUNS_PER_MILLE) {
            rt::range(LONG_RUN_MS.0, LONG_RUN_MS.1)
        } else {
            rt::range(RUN_MS.0, RUN_MS.1)
        };
        rt::sleep_ms(ms).await;
        let land_ms = if rt::chance(LATE_LANDS_PER_MILLE) {
            rt::range(LATE_LAND_MS.0, LATE_LAND_MS.1)
        } else {
            rt::range(LAND_MS.0, LAND_MS.1)
        };
        let write = world::write(self.node, &claim.scope, script, claim.epoch);
        let (landed, answer) = oneshot::channel();
        rt::spawn_on(rt::CLIENT, async move {
            rt::sleep_ms(land_ms).await;
            let _ = landed.send(world::land(write));
        });
        let landed = answer.await.unwrap_or(false);
        running.finished = true;
        if !landed {
            return Err(HandError::Fenced);
        }
        if rt::chance(world::faults().hand_errors) {
            return Err(HandError::Call);
        }
        let mut output = format!("out-{script}");
        output.truncate(budget);
        Ok(Ran { exit: 0, output })
    }
}
