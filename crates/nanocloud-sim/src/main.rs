use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::BTreeMap,
    process::ExitCode,
    sync::atomic::{AtomicUsize, Ordering},
};

static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

struct CountingAlloc;

#[global_allocator]
static A: CountingAlloc = CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

const SEEDS: u64 = 2000;
const SIM_KEYS_MAX: usize = 8;
const SIM_ROWS_MAX: u64 = 64;
const SIM_KEY_BYTES: usize = 8;
const SIM_VALUE_BYTES: usize = 8;
const SIM_SCOPE_BYTES: usize = 32;
const SIM_BODY_BYTES: usize = 20;
const SEED_MIX: u64 = 0x9e3779b97f4a7c15;
const LANE_MIX: u64 = 0xbf58476d1ce4e5b9;
const STEPS_PER_SEED: u64 = 128;
const SCOPES_PER_SEED: u64 = 4;
const CANARY_NAMES: [&str; 4] = [
    "gap_accepted",
    "rows_counted",
    "body_oversized",
    "alloc_hot",
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Canary {
    GapAccepted,
    RowsCounted,
    BodyOversized,
    AllocHot,
}

impl Canary {
    fn from_str(s: &str) -> Option<Self> {
        match s {
            "gap_accepted" => Some(Self::GapAccepted),
            "rows_counted" => Some(Self::RowsCounted),
            "body_oversized" => Some(Self::BodyOversized),
            "alloc_hot" => Some(Self::AllocHot),
            _ => None,
        }
    }
}

struct Rng(u64);

impl Rng {
    fn seed(s: u64) -> Self {
        let mut r = Self(SEED_MIX ^ s.wrapping_add(1).wrapping_mul(LANE_MIX));
        r.next();
        r
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            return 0;
        }
        self.next() % bound
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ParseError {
    Syntax,
    KeyBytes,
    ValueBytes,
    BodyBytes,
    Utf8,
}

#[derive(Debug)]
struct Parsed<'a> {
    key: &'a [u8],
    value: &'a [u8],
}

fn skip_ws(bytes: &[u8], at: usize) -> usize {
    let mut i = at;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    i
}

fn find_string(bytes: &[u8], start: usize) -> Option<(usize, usize)> {
    let s = skip_ws(bytes, start);
    if bytes.get(s) != Some(&b'"') {
        return None;
    }
    let content = s + 1;
    let mut i = content;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => return Some((content, i)),
            b'\\' => i += 2,
            _ => i += 1,
        }
    }
    None
}

fn parse_body<'a>(bytes: &'a [u8], canary: Option<Canary>) -> Result<Parsed<'a>, ParseError> {
    if !matches!(canary, Some(Canary::BodyOversized)) && bytes.len() > SIM_BODY_BYTES {
        return Err(ParseError::BodyBytes);
    }
    if std::str::from_utf8(bytes).is_err() {
        return Err(ParseError::Utf8);
    }
    let mut at = skip_ws(bytes, 0);
    if bytes.get(at) != Some(&b'{') {
        return Err(ParseError::Syntax);
    }
    at += 1;
    let mut key: Option<&'a [u8]> = None;
    let mut val: Option<&'a [u8]> = None;
    for index in 0..2usize {
        if index == 1 {
            at = skip_ws(bytes, at);
            if bytes.get(at) != Some(&b',') {
                return Err(ParseError::Syntax);
            }
            at += 1;
        }
        let (ns, ne) = find_string(bytes, at).ok_or(ParseError::Syntax)?;
        at = ne + 1;
        at = skip_ws(bytes, at);
        if bytes.get(at) != Some(&b':') {
            return Err(ParseError::Syntax);
        }
        at += 1;
        let (vs, ve) = find_string(bytes, at).ok_or(ParseError::Syntax)?;
        at = ve + 1;
        let name = &bytes[ns..ne];
        let raw = &bytes[vs..ve];
        match name {
            b"k" => {
                if raw.len() > SIM_KEY_BYTES {
                    return Err(ParseError::KeyBytes);
                }
                key = Some(raw);
            }
            b"v" => {
                if raw.len() > SIM_VALUE_BYTES {
                    return Err(ParseError::ValueBytes);
                }
                val = Some(raw);
            }
            _ => return Err(ParseError::Syntax),
        }
    }
    at = skip_ws(bytes, at);
    if bytes.get(at) != Some(&b'}') {
        return Err(ParseError::Syntax);
    }
    at += 1;
    at = skip_ws(bytes, at);
    if at != bytes.len() {
        return Err(ParseError::Syntax);
    }
    match (key, val) {
        (Some(k), Some(v)) => Ok(Parsed { key: k, value: v }),
        _ => Err(ParseError::Syntax),
    }
}

#[derive(Clone, Copy, Default)]
struct Entry {
    key: [u8; SIM_KEY_BYTES],
    key_len: u8,
    value: [u8; SIM_VALUE_BYTES],
    value_len: u8,
}

impl Entry {
    fn key_slice(&self) -> &[u8] {
        &self.key[..self.key_len as usize]
    }

    fn set_value(&mut self, v: &[u8]) {
        let len = v.len().min(SIM_VALUE_BYTES);
        self.value[..len].copy_from_slice(&v[..len]);
        self.value_len = len as u8;
    }
}

#[derive(Clone, Copy, Default)]
struct FoldMachine {
    head: u64,
    entries: [Entry; SIM_KEYS_MAX],
    entry_count: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ApplyError {
    Gap,
    KeysFull,
    RowsFull,
}

fn apply(
    machine: &mut FoldMachine,
    seq: u64,
    key: &[u8],
    value: &[u8],
    canary: Option<Canary>,
) -> Result<(), ApplyError> {
    if matches!(canary, Some(Canary::AllocHot)) {
        let _ = vec![0u8; 8];
    }
    if !matches!(canary, Some(Canary::GapAccepted)) && seq != machine.head + 1 {
        return Err(ApplyError::Gap);
    }
    if !matches!(canary, Some(Canary::RowsCounted)) && machine.head + 1 > SIM_ROWS_MAX {
        return Err(ApplyError::RowsFull);
    }
    for i in 0..machine.entry_count as usize {
        if machine.entries[i].key_slice() == key {
            machine.entries[i].set_value(value);
            if !matches!(canary, Some(Canary::RowsCounted)) {
                machine.head = seq;
            }
            return Ok(());
        }
    }
    if machine.entry_count as usize >= SIM_KEYS_MAX {
        return Err(ApplyError::KeysFull);
    }
    let idx = machine.entry_count as usize;
    let klen = key.len().min(SIM_KEY_BYTES);
    machine.entries[idx].key[..klen].copy_from_slice(&key[..klen]);
    machine.entries[idx].key_len = klen as u8;
    machine.entries[idx].set_value(value);
    machine.entry_count += 1;
    if !matches!(canary, Some(Canary::RowsCounted)) {
        machine.head = seq;
    }
    Ok(())
}

fn check_invariants(machine: &FoldMachine, expected_head: u64, seed: u64, step: u64) {
    assert!(
        machine.head == expected_head,
        "fold head={} expected={} seed={} step={}",
        machine.head,
        expected_head,
        seed,
        step
    );
    assert!(
        machine.entry_count as usize <= SIM_KEYS_MAX,
        "fold entry_count={} > SIM_KEYS_MAX={} seed={} step={}",
        machine.entry_count,
        SIM_KEYS_MAX,
        seed,
        step
    );
    assert!(
        machine.head <= SIM_ROWS_MAX,
        "fold head={} > SIM_ROWS_MAX={} seed={} step={}",
        machine.head,
        SIM_ROWS_MAX,
        seed,
        step
    );
}

fn scope_valid(scope: &[u8]) -> bool {
    !scope.is_empty()
        && scope.len() <= SIM_SCOPE_BYTES
        && scope
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
}

const VAL_BUF_BYTES: usize = 4;

fn decimal(n: u64, buf: &mut [u8; VAL_BUF_BYTES]) -> &[u8] {
    if n == 0 {
        buf[0] = b'0';
        return &buf[..1];
    }
    let mut v = n;
    let mut i = VAL_BUF_BYTES;
    while v > 0 && i > 0 {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    &buf[i..]
}

#[derive(Clone, Default, PartialEq)]
struct SeedResult {
    steps: u64,
    appends: u64,
    errors: BTreeMap<&'static str, u64>,
}

fn run_seed(seed: u64, canary: Option<Canary>) -> SeedResult {
    let mut rng = Rng::seed(seed);
    let mut machines = [FoldMachine::default(); SCOPES_PER_SEED as usize];
    let mut expected_heads = [0u64; SCOPES_PER_SEED as usize];
    let mut result = SeedResult {
        errors: {
            let mut m = BTreeMap::new();
            m.insert("rows_full", 0u64);
            m.insert("keys_full", 0u64);
            m.insert("gap", 0u64);
            m
        },
        ..SeedResult::default()
    };

    let hot_alloc_before = ALLOC_COUNT.load(Ordering::Relaxed);

    for step in 0..STEPS_PER_SEED {
        let scope_idx = rng.below(SCOPES_PER_SEED) as usize;
        let key_idx = rng.below(SIM_KEYS_MAX as u64) as usize;
        let key: [u8; 1] = [b'a' + (key_idx as u8 % 26)];
        let val_n = rng.below(100);
        let mut val_buf = [0u8; VAL_BUF_BYTES];
        let val_b = decimal(val_n, &mut val_buf);

        let machine = &mut machines[scope_idx];
        let expected = &mut expected_heads[scope_idx];
        let next_seq = *expected + 1;

        match apply(machine, next_seq, &key, val_b, canary) {
            Ok(()) => {
                if !matches!(canary, Some(Canary::RowsCounted)) {
                    *expected = next_seq;
                }
                result.appends += 1;
            }
            Err(ApplyError::RowsFull) => {
                if let Some(c) = result.errors.get_mut("rows_full") {
                    *c += 1;
                }
            }
            Err(ApplyError::KeysFull) => {
                if let Some(c) = result.errors.get_mut("keys_full") {
                    *c += 1;
                }
            }
            Err(ApplyError::Gap) => {
                if let Some(c) = result.errors.get_mut("gap") {
                    *c += 1;
                }
            }
        }

        check_invariants(machine, *expected, seed, step);
        result.steps += 1;
    }

    if !matches!(canary, Some(Canary::AllocHot)) {
        let hot_alloc_after = ALLOC_COUNT.load(Ordering::Relaxed);
        assert!(
            hot_alloc_after == hot_alloc_before,
            "alloc_hot: hot path allocated {} extra times without AllocHot canary",
            hot_alloc_after - hot_alloc_before
        );
    } else {
        let hot_alloc_after = ALLOC_COUNT.load(Ordering::Relaxed);
        assert!(
            hot_alloc_after > hot_alloc_before,
            "alloc_hot canary: expected extra allocations but got none"
        );
        panic!(
            "alloc_hot canary: hot path made {} extra allocations; invariant violated",
            hot_alloc_after - hot_alloc_before
        );
    }

    result
}

fn canary_body_oversized() {
    let oversized: Vec<u8> = {
        let mut b = Vec::with_capacity(SIM_BODY_BYTES + 10);
        b.extend_from_slice(b"{\"k\":\"KKKK\",\"v\":\"VVVV\"}");
        while b.len() <= SIM_BODY_BYTES {
            b.push(b' ');
        }
        b
    };
    assert!(
        oversized.len() > SIM_BODY_BYTES,
        "test setup: oversized body is {} bytes, need > {}",
        oversized.len(),
        SIM_BODY_BYTES
    );
    match parse_body(&oversized, Some(Canary::BodyOversized)) {
        Err(ParseError::BodyBytes) => {
            panic!("body_oversized canary: BodyBytes check still active despite canary")
        }
        Err(e) => panic!("body_oversized canary: unexpected parse error {:?}", e),
        Ok(p) => panic!(
            "body_oversized canary: oversized body of {} bytes parsed (key_len={} value_len={}); invariant violated",
            oversized.len(),
            p.key.len(),
            p.value.len()
        ),
    }
}

fn check_body_valid_cases() {
    let cases: &[(&[u8], bool)] = &[
        (b"{\"k\":\"hi\",\"v\":\"ok\"}", true),
        (b"{\"k\":\"\",\"v\":\"\"|}", false),
        (b"not json", false),
        (b"{\"k\":\"x\"}", false),
    ];
    for (body, expect_ok) in cases {
        let r = parse_body(body, None);
        match (r, *expect_ok) {
            (Ok(p), true) => {
                assert!(
                    p.key.len() <= SIM_KEY_BYTES && p.value.len() <= SIM_VALUE_BYTES,
                    "parsed key_len={} value_len={} within bounds",
                    p.key.len(),
                    p.value.len()
                );
            }
            (Ok(_), false) => panic!(
                "parse_body expected failure for {:?}",
                std::str::from_utf8(body).unwrap_or("?")
            ),
            (Err(_), false) => {}
            (Err(e), true) => panic!(
                "parse_body expected success for {:?} but got {:?}",
                std::str::from_utf8(body).unwrap_or("?"),
                e
            ),
        }
    }
    assert!(scope_valid(b"valid-scope_1.test~"), "valid scope");
    assert!(!scope_valid(b""), "empty scope");
    assert!(!scope_valid(b"bad scope"), "space in scope");
    assert!(!scope_valid(b"bad@scope"), "at in scope");
}

fn check_gap_invariant() {
    let mut machine = FoldMachine::default();
    assert!(
        apply(&mut machine, 1, b"k", b"v1", None).is_ok(),
        "first apply"
    );
    let r = apply(&mut machine, 3, b"k", b"v2", None);
    assert!(
        matches!(r, Err(ApplyError::Gap)),
        "gap at seq=3 from head=1 must be rejected: {:?}",
        r
    );
    assert!(
        machine.head == 1,
        "head must stay 1 after gap rejection: {}",
        machine.head
    );
}

fn check_rows_max() {
    let mut machine = FoldMachine::default();
    for seq in 1..=SIM_ROWS_MAX {
        let key: [u8; 1] = [b'a' + ((seq as u8 - 1) % (SIM_KEYS_MAX as u8))];
        match apply(&mut machine, seq, &key, b"v", None) {
            Ok(()) => {}
            Err(e) => panic!("unexpected error at seq={seq}: {e:?}"),
        }
    }
    assert!(
        machine.head == SIM_ROWS_MAX,
        "head after full fill: {}",
        machine.head
    );
    let seq = SIM_ROWS_MAX + 1;
    let key = *b"a";
    let r = apply(&mut machine, seq, &key, b"v", None);
    assert!(
        matches!(r, Err(ApplyError::RowsFull)),
        "append past SIM_ROWS_MAX must fail: {r:?}"
    );
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();

    if args.iter().any(|a| a == "--list-canaries") {
        for name in CANARY_NAMES {
            println!("{name}");
        }
        return ExitCode::SUCCESS;
    }

    let canary = {
        let mut c = None;
        let mut i = 0;
        while i < args.len() {
            if args[i] == "--canary"
                && let Some(name) = args.get(i + 1).map(String::as_str)
            {
                c = Canary::from_str(name);
                if c.is_none() {
                    eprintln!(
                        "nanocloud-sim: unknown canary '{}'; known: {}",
                        name,
                        CANARY_NAMES.join(", ")
                    );
                    return ExitCode::FAILURE;
                }
                i += 2;
                continue;
            }
            i += 1;
        }
        c
    };

    if matches!(canary, Some(Canary::BodyOversized)) {
        canary_body_oversized();
        return ExitCode::SUCCESS;
    }

    if matches!(canary, Some(Canary::GapAccepted)) {
        let mut machine = FoldMachine::default();
        assert!(
            apply(&mut machine, 1, b"k", b"v1", canary).is_ok(),
            "first apply with canary"
        );
        let r2 = apply(&mut machine, 3, b"k", b"v2", canary);
        assert!(
            r2.is_ok(),
            "GapAccepted canary: gap apply must succeed: {r2:?}"
        );
        assert!(
            machine.head == 3,
            "GapAccepted canary: head must advance to 3 after gap apply: {}",
            machine.head
        );
        panic!(
            "gap_accepted canary: apply(seq=3, head=1) succeeded and head={}; invariant violated",
            machine.head
        );
    }

    if matches!(canary, Some(Canary::RowsCounted)) {
        let mut machine = FoldMachine::default();
        for seq in 1..=SIM_ROWS_MAX {
            let key: [u8; 1] = [b'a' + ((seq as u8 - 1) % (SIM_KEYS_MAX as u8))];
            match apply(&mut machine, seq, &key, b"v", canary) {
                Ok(()) => {}
                Err(e) => panic!("RowsCounted canary: unexpected error at seq={seq}: {e:?}"),
            }
        }
        assert!(
            machine.head != SIM_ROWS_MAX,
            "RowsCounted canary: head={} should NOT equal {} since RowsCounted skips head increment",
            machine.head,
            SIM_ROWS_MAX
        );
        panic!(
            "rows_counted canary: head={} after {} applies (expected 0); invariant violated",
            machine.head, SIM_ROWS_MAX
        );
    }

    check_body_valid_cases();
    check_gap_invariant();
    check_rows_max();

    let mut first_results: Vec<SeedResult> = Vec::with_capacity(SEEDS as usize);
    for seed in 0..SEEDS {
        let r = run_seed(seed, canary);
        first_results.push(r);
    }
    for seed in 0..SEEDS {
        let r2 = run_seed(seed, canary);
        assert!(
            first_results[seed as usize] == r2,
            "seed={seed} non-deterministic: second run differs"
        );
    }

    let total_appends: u64 = first_results.iter().map(|r| r.appends).sum();
    let total_steps: u64 = first_results.iter().map(|r| r.steps).sum();
    println!(
        "nanocloud-sim: {} seeds x {} steps = {} steps {} appends canary={:?}",
        SEEDS, STEPS_PER_SEED, total_steps, total_appends, canary
    );
    ExitCode::SUCCESS
}
