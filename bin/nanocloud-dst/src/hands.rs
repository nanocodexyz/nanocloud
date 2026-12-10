use std::{collections::BTreeSet, sync::Arc};

use nanocode_sync::Atom;

use crate::{rt, world};

pub const CALL_SLACK_MS: u64 = 5_000;

pub struct Settings {
    pub run_ms: u64,
    pub idle_ms: u64,
    pub script_bytes: usize,
    pub output_bytes: usize,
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
}

impl HandError {
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Busy => "hand_busy",
            Self::Call => "hand_call",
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
        _epoch: u64,
    ) -> Result<(Claim<'_>, Option<Retired>), HandError> {
        let scope: Arc<str> = Arc::from(scope);
        if !self.busy.update(|busy| busy.insert(Arc::clone(&scope))) {
            return Err(HandError::Busy);
        }
        Ok((Claim { hands: self, scope }, None))
    }

    pub async fn retire(&self, _retired: Retired, _owner_epoch: Option<u64>) {}

    pub fn expired(&self, _owned: impl Fn(&str) -> Option<u64>) -> Vec<Retired> {
        Vec::new()
    }

    pub async fn sweep(&self, _owned: impl Fn(&str) -> bool) -> u64 {
        0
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
        world::executed(self.node, &claim.scope, script);
        rt::sleep_ms(rt::range(1, 400)).await;
        if rt::chance(world::faults().hand_errors) {
            return Err(HandError::Call);
        }
        let mut output = format!("out-{script}");
        output.truncate(budget);
        Ok(Ran { exit: 0, output })
    }
}
