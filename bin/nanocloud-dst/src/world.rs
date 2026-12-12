use std::{cell::RefCell, collections::BTreeMap};

use crate::rt::{self, Node};

#[derive(Clone, Copy, Debug, Default)]
pub struct Faults {
    pub pg_before: u64,
    pub pg_after: u64,
    pub hand_errors: u64,
}

#[derive(Clone, Debug)]
pub struct Execution {
    pub node: Node,
    pub scope: String,
    pub script: String,
    pub epoch: u64,
    pub at_us: u64,
}

#[derive(Clone, Debug)]
pub struct Write {
    pub node: Node,
    pub scope: String,
    pub script: String,
    pub epoch: u64,
    pub sent_us: u64,
    pub landed_us: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct HandCall {
    pub node: Node,
    pub scope: String,
    pub script: String,
    pub not_run: bool,
    pub at_us: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Lease {
    pub node: Node,
    pub epoch: u64,
    pub acked_us: u64,
}

#[derive(Clone, Debug)]
pub struct Committed {
    pub scope: String,
    pub seq: u64,
    pub at_us: u64,
}

#[derive(Clone, Debug)]
pub struct Session {
    pub name: String,
    pub incarnation: u64,
    pub generation: u64,
    pub linger_until_ms: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Member {
    pub seen_ms: u64,
    pub presence: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Driven {
    pub part: u32,
    pub epoch: u64,
    pub holder: Option<Node>,
    pub events: u64,
    pub since_ms: u64,
    pub gate: u64,
    pub fenced: Option<(Node, u64)>,
}

#[derive(Default)]
pub struct State {
    pub faults: Faults,
    pub pg_up: bool,
    pub pg_generation: u64,
    pub members: BTreeMap<String, Member>,
    pub sessions: BTreeMap<Node, Session>,
    pub executions: Vec<Execution>,
    pub commits: Vec<Committed>,
    pub claims: BTreeMap<(u32, u64), Node>,
    pub claimed_us: BTreeMap<(u32, u64), u64>,
    pub leases: BTreeMap<u32, Lease>,
    pub lease_ms: u64,
    pub fences: BTreeMap<String, u64>,
    pub writes: Vec<Write>,
    pub hand_calls: Vec<HandCall>,
    pub calls_issued: u64,
    pub driven: BTreeMap<String, Driven>,
    pub violations: Vec<String>,
}

thread_local! {
    static STATE: RefCell<State> = RefCell::default();
}

pub fn state<T>(effect: impl FnOnce(&mut State) -> T) -> T {
    STATE.with(|state| effect(&mut state.borrow_mut()))
}

pub fn reset(faults: Faults, lease_ms: u64) {
    state(|state| {
        *state = State {
            faults,
            lease_ms,
            pg_up: true,
            ..State::default()
        };
    });
}

pub fn clear() {
    let old = state(std::mem::take);
    drop(old);
}

pub fn faults() -> Faults {
    state(|state| state.faults)
}

pub fn executed(node: Node, scope: &str, script: &str, epoch: u64) {
    let at_us = rt::now_us();
    rt::note(format!("n{node} runs {scope} {script} at epoch {epoch}"));
    state(|state| {
        state.executions.push(Execution {
            node,
            scope: scope.to_owned(),
            script: script.to_owned(),
            epoch,
            at_us,
        });
    });
}

fn raise(fences: &mut BTreeMap<String, u64>, scope: &str, epoch: u64) -> bool {
    let fence = fences.entry(scope.to_owned()).or_default();
    if *fence > epoch {
        return false;
    }
    *fence = epoch;
    true
}

pub fn fence(scope: &str, epoch: u64) -> bool {
    let raised = state(|state| raise(&mut state.fences, scope, epoch));
    rt::note(format!(
        "workspace {scope} fence at epoch {epoch}: {raised}"
    ));
    raised
}

pub fn write(node: Node, scope: &str, script: &str, epoch: u64) -> usize {
    let sent_us = rt::now_us();
    state(|state| {
        state.writes.push(Write {
            node,
            scope: scope.to_owned(),
            script: script.to_owned(),
            epoch,
            sent_us,
            landed_us: None,
        });
        state.writes.len() - 1
    })
}

pub fn land(index: usize) -> bool {
    let now = rt::now_us();
    let (landed, write) = state(|state| {
        let write = state.writes[index].clone();
        let landed = raise(&mut state.fences, &write.scope, write.epoch);
        if landed {
            state.writes[index].landed_us = Some(now);
        }
        (landed, write)
    });
    rt::note(format!(
        "workspace {} write {} from n{} epoch {}: landed {landed}",
        write.scope, write.script, write.node, write.epoch
    ));
    landed
}

pub fn call_script() -> String {
    let count = state(|state| {
        state.calls_issued += 1;
        state.calls_issued
    });
    format!("call-{count}")
}

pub fn answered(node: Node, scope: &str, script: &str, not_run: bool) {
    let at_us = rt::now_us();
    rt::note(format!(
        "n{node} hand call {scope} {script} answered not_run={not_run}"
    ));
    state(|state| {
        state.hand_calls.push(HandCall {
            node,
            scope: scope.to_owned(),
            script: script.to_owned(),
            not_run,
            at_us,
        });
    });
}

pub fn held(node: Node, part: u32, epoch: u64) {
    let acked_us = rt::now_us();
    state(|state| {
        state.leases.insert(
            part,
            Lease {
                node,
                epoch,
                acked_us,
            },
        );
    });
}

pub fn unheld(node: Node, part: u32) {
    state(|state| {
        if state
            .leases
            .get(&part)
            .is_some_and(|lease| lease.node == node)
        {
            state.leases.remove(&part);
        }
    });
}

pub fn interrupted(node: Node, part: u32, scope: &str, epoch: u64) {
    let now = rt::now_us();
    rt::note(format!(
        "n{node} run on {scope} at epoch {epoch} interrupted"
    ));
    let fresh = state(|state| {
        state.leases.get(&part).is_some_and(|lease| {
            lease.node == node
                && lease.epoch == epoch
                && now.saturating_sub(lease.acked_us) < state.lease_ms * 1000 / 2
        })
    });
    if fresh {
        violation(format!(
            "I10 move while running: n{node} gave up part {part} epoch {epoch} with its lease renewed under half a lease ago, interrupting a run on {scope}"
        ));
    }
}

pub fn session_alive(state: &State, node: Node, now_ms: u64) -> bool {
    let Some(session) = state.sessions.get(&node) else {
        return false;
    };
    if session.generation != state.pg_generation {
        return false;
    }
    match session.linger_until_ms {
        Some(until) => now_ms < until,
        None => rt::world(|world| {
            world.nodes[node].up && world.nodes[node].incarnation == session.incarnation
        }),
    }
}

pub fn linger(node: Node, until_ms: u64) {
    state(|state| {
        if let Some(session) = state.sessions.get_mut(&node) {
            session.linger_until_ms.get_or_insert(until_ms);
        }
    });
}

pub fn drop_session(node: Node, incarnation: u64) {
    state(|state| {
        if state
            .sessions
            .get(&node)
            .is_some_and(|session| session.incarnation == incarnation)
        {
            rt::note(format!("postgres drops the session of n{node}"));
            state.sessions.remove(&node);
        }
    });
}

pub fn violation(text: String) {
    rt::note(format!("VIOLATION {text}"));
    state(|state| state.violations.push(text));
}
