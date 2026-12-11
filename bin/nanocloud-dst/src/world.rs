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
    pub at_us: u64,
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
    pub driven: BTreeMap<String, Driven>,
    pub violations: Vec<String>,
}

thread_local! {
    static STATE: RefCell<State> = RefCell::default();
}

pub fn state<T>(effect: impl FnOnce(&mut State) -> T) -> T {
    STATE.with(|state| effect(&mut state.borrow_mut()))
}

pub fn reset(faults: Faults) {
    state(|state| {
        *state = State {
            faults,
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

pub fn executed(node: Node, scope: &str, script: &str) {
    let at_us = rt::now_us();
    rt::note(format!("n{node} runs {scope} {script}"));
    state(|state| {
        state.executions.push(Execution {
            node,
            scope: scope.to_owned(),
            script: script.to_owned(),
            at_us,
        });
    });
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
