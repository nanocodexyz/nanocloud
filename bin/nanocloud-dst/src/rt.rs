use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use nanocode_io::{AsyncRead, AsyncWrite, ReadBuf};

pub type Node = usize;

pub const PG: Node = 0;
pub const CLIENT: Node = 1;

const SYN_GIVE_UP_US: u64 = 127_000_000;

type Boxed = Pin<Box<dyn Future<Output = ()>>>;

struct Task {
    node: Node,
    incarnation: u64,
    future: Option<Boxed>,
}

#[derive(Default)]
struct Ready {
    queue: Vec<u64>,
    queued: BTreeSet<u64>,
}

thread_local! {
    static TASKS: RefCell<BTreeMap<u64, Task>> = RefCell::default();
    static READY: RefCell<Ready> = RefCell::default();
    static CURRENT: Cell<Option<(u64, Node)>> = const { Cell::new(None) };
    static WORLD: RefCell<World> = RefCell::new(World::default());
}

pub struct Rng(u64);

impl Rng {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub const fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub const fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 { 0 } else { self.next() % bound }
    }

    pub const fn range(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    pub fn chance(&mut self, per_mille: u64) -> bool {
        self.below(1000) < per_mille
    }
}

enum Timer {
    Wake(Waker),
    Exit(Node, u64),
}

#[derive(Default)]
pub struct NodeState {
    pub incarnation: u64,
    pub up: bool,
    pub exited: u64,
    terminator: Option<u64>,
    term: bool,
    term_waker: Option<Waker>,
}

struct Pipe {
    chunks: VecDeque<(u64, Vec<u8>)>,
    fin: Option<u64>,
    reset: Option<u64>,
    last: u64,
    waker: Option<Waker>,
}

impl Pipe {
    const fn new() -> Self {
        Self {
            chunks: VecDeque::new(),
            fin: None,
            reset: None,
            last: 0,
            waker: None,
        }
    }
}

struct Link {
    ends: [Node; 2],
    incarnations: [u64; 2],
    open: [bool; 2],
    pipes: [Pipe; 2],
}

struct Listening {
    node: Node,
    incarnation: u64,
    backlog: VecDeque<u64>,
    waker: Option<Waker>,
}

pub struct World {
    pub now_us: u64,
    pub rng: Rng,
    next_task: u64,
    next_timer: u64,
    next_link: u64,
    timers: BTreeMap<(u64, u64), Timer>,
    pub nodes: Vec<NodeState>,
    addresses: BTreeMap<String, Node>,
    listeners: BTreeMap<String, Listening>,
    links: BTreeMap<u64, Link>,
    cuts: BTreeMap<(Node, Node), u64>,
    heal_waiters: Vec<Waker>,
    pub latency_us: (u64, u64),
    pub trace: Vec<String>,
    pub tracing: bool,
}

impl Default for World {
    fn default() -> Self {
        Self {
            now_us: 0,
            rng: Rng::new(0),
            next_task: 0,
            next_timer: 0,
            next_link: 0,
            timers: BTreeMap::new(),
            nodes: Vec::new(),
            addresses: BTreeMap::new(),
            listeners: BTreeMap::new(),
            links: BTreeMap::new(),
            cuts: BTreeMap::new(),
            heal_waiters: Vec::new(),
            latency_us: (50, 2_000),
            trace: Vec::new(),
            tracing: false,
        }
    }
}

impl World {
    fn latency(&mut self) -> u64 {
        let (low, high) = self.latency_us;
        self.rng.range(low, high)
    }

    fn timer(&mut self, at: u64, timer: Timer) -> (u64, u64) {
        self.next_timer += 1;
        let key = (at, self.next_timer);
        self.timers.insert(key, timer);
        key
    }

    fn cut(&self, a: Node, b: Node) -> bool {
        self.cuts.contains_key(&(a.min(b), a.max(b)))
    }

    fn alive(&self, node: Node, incarnation: u64) -> bool {
        self.nodes
            .get(node)
            .is_some_and(|state| state.up && state.incarnation == incarnation)
    }
}

pub fn world<T>(effect: impl FnOnce(&mut World) -> T) -> T {
    WORLD.with(|world| effect(&mut world.borrow_mut()))
}

pub fn reset(seed: u64, nodes: usize) {
    world(|world| {
        *world = World::default();
        world.rng = Rng::new(seed);
        world.nodes = (0..nodes).map(|_| NodeState::default()).collect();
        world.nodes[PG].up = true;
        world.nodes[CLIENT].up = true;
    });
}

pub fn now_us() -> u64 {
    world(|world| world.now_us)
}

pub fn now_ms() -> u64 {
    now_us() / 1000
}

pub fn random(bound: u64) -> u64 {
    world(|world| world.rng.below(bound))
}

pub fn range(low: u64, high: u64) -> u64 {
    world(|world| world.rng.range(low, high))
}

pub fn chance(per_mille: u64) -> bool {
    world(|world| world.rng.chance(per_mille))
}

pub fn note(line: String) {
    world(|world| {
        if world.tracing {
            let now = world.now_us;
            world
                .trace
                .push(format!("{:>10.3} {line}", now as f64 / 1000.0));
        }
    });
}

pub fn current_node() -> Node {
    CURRENT.with(Cell::get).map_or(CLIENT, |(_, node)| node)
}

pub fn address(node: Node, address: &str) {
    world(|world| world.addresses.insert(address.to_owned(), node));
}

struct TaskWaker(u64);

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        READY.with(|ready| {
            let mut ready = ready.borrow_mut();
            if ready.queued.insert(self.0) {
                ready.queue.push(self.0);
            }
        });
    }
}

pub fn spawn<F: Future + 'static>(future: F) {
    spawn_on(current_node(), future);
}

#[derive(Clone, Copy)]
pub struct Handle;

impl Handle {
    pub fn spawn<F: Future + 'static>(self, future: F) {
        spawn(future);
    }
}

pub fn spawn_on<F: Future + 'static>(node: Node, future: F) {
    let (id, incarnation) = world(|world| {
        world.next_task += 1;
        (world.next_task, world.nodes[node].incarnation)
    });
    TASKS.with(|tasks| {
        tasks.borrow_mut().insert(
            id,
            Task {
                node,
                incarnation,
                future: Some(Box::pin(async move {
                    let _ = future.await;
                })),
            },
        )
    });
    Arc::new(TaskWaker(id)).wake();
}

fn pick() -> Option<u64> {
    let len = READY.with(|ready| ready.borrow().queue.len());
    if len == 0 {
        return None;
    }
    let index = random(len as u64) as usize;
    READY.with(|ready| {
        let mut ready = ready.borrow_mut();
        let id = ready.queue.swap_remove(index);
        ready.queued.remove(&id);
        Some(id)
    })
}

fn poll(id: u64) {
    let taken = TASKS.with(|tasks| {
        let mut tasks = tasks.borrow_mut();
        let task = tasks.get_mut(&id)?;
        Some((task.node, task.incarnation, task.future.take()?))
    });
    let Some((node, incarnation, mut future)) = taken else {
        return;
    };
    if !world(|world| world.alive(node, incarnation)) {
        let removed = TASKS.with(|tasks| tasks.borrow_mut().remove(&id));
        drop(removed);
        drop(future);
        return;
    }
    let waker = Waker::from(Arc::new(TaskWaker(id)));
    CURRENT.with(|current| current.set(Some((id, node))));
    let polled = future.as_mut().poll(&mut Context::from_waker(&waker));
    CURRENT.with(|current| current.set(None));
    let keep = polled.is_pending() && world(|world| world.alive(node, incarnation));
    if keep {
        TASKS.with(|tasks| {
            if let Some(task) = tasks.borrow_mut().get_mut(&id) {
                task.future = Some(future);
            }
        });
    } else {
        let removed = TASKS.with(|tasks| tasks.borrow_mut().remove(&id));
        drop(removed);
        drop(future);
    }
}

fn advance() -> bool {
    let fired = world(|world| {
        let (&(at, _), _) = world.timers.iter().next()?;
        world.now_us = world.now_us.max(at);
        let mut fired = Vec::new();
        while let Some(entry) = world.timers.first_entry() {
            if entry.key().0 > at {
                break;
            }
            fired.push(entry.remove());
        }
        Some(fired)
    });
    let Some(fired) = fired else {
        return false;
    };
    for timer in fired {
        match timer {
            Timer::Wake(waker) => waker.wake(),
            Timer::Exit(node, incarnation) => {
                if world(|world| world.alive(node, incarnation)) {
                    note(format!("n{node} exits"));
                    kill(node, true);
                    world(|world| world.nodes[node].exited += 1);
                }
            }
        }
    }
    true
}

pub fn run(done: &dyn Fn() -> bool, limit_us: u64) -> Result<(), String> {
    loop {
        if done() {
            return Ok(());
        }
        if let Some(id) = pick() {
            poll(id);
            continue;
        }
        if now_us() > limit_us {
            return Err(format!("time limit {} ms passed", limit_us / 1000));
        }
        if !advance() {
            return Err("deadlock: nothing ready and no timers".to_owned());
        }
    }
}

pub fn clear() {
    let tasks = TASKS.with(|tasks| std::mem::take(&mut *tasks.borrow_mut()));
    drop(tasks);
    READY.with(|ready| *ready.borrow_mut() = Ready::default());
    let world = world(std::mem::take);
    drop(world);
}

pub fn start(node: Node) -> u64 {
    world(|world| {
        let state = &mut world.nodes[node];
        assert!(!state.up, "a node starts only when down");
        state.incarnation += 1;
        state.up = true;
        state.terminator = None;
        state.term = false;
        state.term_waker = None;
        state.incarnation
    })
}

pub fn kill(node: Node, loud: bool) {
    let (listeners, wakers) = world(|world| {
        let state = &mut world.nodes[node];
        if !state.up {
            return (Vec::new(), Vec::new());
        }
        state.up = false;
        state.terminator = None;
        state.term_waker = None;
        let gone: Vec<String> = world
            .listeners
            .iter()
            .filter(|(_, listening)| listening.node == node)
            .map(|(address, _)| address.clone())
            .collect();
        let listeners: Vec<Listening> = gone
            .iter()
            .filter_map(|address| world.listeners.remove(address))
            .collect();
        let mut wakers = Vec::new();
        let ids: Vec<u64> = world.links.keys().copied().collect();
        for id in ids {
            let latency = world.latency();
            let now = world.now_us;
            let Some(link) = world.links.get_mut(&id) else {
                continue;
            };
            for side in 0..2 {
                if link.ends[side] == node && link.open[side] {
                    link.open[side] = false;
                    if loud {
                        let peer = &mut link.pipes[1 - side];
                        peer.reset = Some(now + latency);
                        if let Some(waker) = peer.waker.take() {
                            wakers.push((now + latency, waker));
                        }
                    }
                }
            }
        }
        for (at, waker) in wakers.drain(..) {
            world.timer(at, Timer::Wake(waker));
        }
        (listeners, wakers)
    });
    drop(listeners);
    drop(wakers);
    let doomed: Vec<Task> = TASKS.with(|tasks| {
        let mut tasks = tasks.borrow_mut();
        let ids: Vec<u64> = tasks
            .iter()
            .filter(|(_, task)| task.node == node)
            .map(|(id, _)| *id)
            .collect();
        ids.iter().filter_map(|id| tasks.remove(id)).collect()
    });
    drop(doomed);
}

pub fn sigterm(node: Node) {
    let waker = world(|world| {
        let state = &mut world.nodes[node];
        if !state.up {
            return None;
        }
        state.term = true;
        state.term_waker.take()
    });
    if let Some(waker) = waker {
        waker.wake();
    }
}

pub fn exit_current() {
    let Some((_, node)) = CURRENT.with(Cell::get) else {
        return;
    };
    world(|world| {
        let incarnation = world.nodes[node].incarnation;
        let now = world.now_us;
        world.timer(now, Timer::Exit(node, incarnation));
    });
}

pub fn set_cut(a: Node, b: Node, cut: bool) {
    let wakers = world(|world| {
        let key = (a.min(b), a.max(b));
        if cut {
            let now_us = world.now_us;
            world.cuts.entry(key).or_insert(now_us);
            Vec::new()
        } else {
            world.cuts.remove(&key);
            std::mem::take(&mut world.heal_waiters)
        }
    });
    for waker in wakers {
        waker.wake();
    }
}

pub fn cut(a: Node, b: Node) -> bool {
    world(|world| world.cut(a, b))
}

pub fn cut_for_ms(a: Node, b: Node) -> Option<u64> {
    world(|world| {
        world
            .cuts
            .get(&(a.min(b), a.max(b)))
            .map(|since_us| (world.now_us - since_us) / 1_000)
    })
}

pub fn heal_all() {
    let wakers = world(|world| {
        world.cuts.clear();
        std::mem::take(&mut world.heal_waiters)
    });
    for waker in wakers {
        waker.wake();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(u64);

impl Instant {
    pub fn now() -> Self {
        Self(now_us())
    }

    pub fn elapsed(&self) -> Duration {
        Duration::from_micros(now_us().saturating_sub(self.0))
    }
}

pub struct Sleep {
    deadline: u64,
    key: Option<(u64, u64)>,
    exit: Option<(Node, u64)>,
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX / 4)
}

pub fn sleep(duration: Duration) -> Sleep {
    let current = CURRENT.with(Cell::get);
    world(|world| {
        let exit = current.and_then(|(id, node)| {
            let state = &world.nodes[node];
            (state.terminator == Some(id)).then_some((node, state.incarnation))
        });
        Sleep {
            deadline: world.now_us.saturating_add(micros(duration)),
            key: None,
            exit,
        }
    })
}

pub fn sleep_ms(ms: u64) -> Sleep {
    sleep(Duration::from_millis(ms))
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        world(|world| {
            if let Some((node, incarnation)) = this.exit {
                if this.key.is_none() {
                    this.key = Some(world.timer(this.deadline, Timer::Exit(node, incarnation)));
                }
                return Poll::Pending;
            }
            if world.now_us >= this.deadline {
                if let Some(key) = this.key.take() {
                    world.timers.remove(&key);
                }
                return Poll::Ready(());
            }
            match this.key.and_then(|key| world.timers.get_mut(&key)) {
                Some(Timer::Wake(waker)) => waker.clone_from(context.waker()),
                _ => {
                    this.key =
                        Some(world.timer(this.deadline, Timer::Wake(context.waker().clone())));
                }
            }
            Poll::Pending
        })
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            let removed = world(|world| world.timers.remove(&key));
            drop(removed);
        }
    }
}

#[derive(Debug)]
pub struct Elapsed;

impl std::fmt::Display for Elapsed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("deadline has elapsed")
    }
}

pub struct Timeout<F> {
    future: Pin<Box<F>>,
    sleep: Sleep,
}

pub fn timeout<F: Future>(duration: Duration, future: F) -> Timeout<F> {
    Timeout {
        future: Box::pin(future),
        sleep: sleep(duration),
    }
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(value) = self.future.as_mut().poll(context) {
            return Poll::Ready(Ok(value));
        }
        match Pin::new(&mut self.sleep).poll(context) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed)),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub struct Heal {
    a: Node,
    b: Node,
}

pub const fn healed(a: Node, b: Node) -> Heal {
    Heal { a, b }
}

impl Future for Heal {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        world(|world| {
            if world.cut(self.a, self.b) {
                world.heal_waiters.push(context.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SignalKind;

impl SignalKind {
    pub const fn terminate() -> Self {
        Self
    }
}

pub struct Signal {
    node: Node,
    incarnation: u64,
}

pub fn signal(_kind: SignalKind) -> io::Result<Signal> {
    let Some((id, node)) = CURRENT.with(Cell::get) else {
        return Err(io::Error::other("no task"));
    };
    world(|world| {
        let state = &mut world.nodes[node];
        state.terminator = Some(id);
        Ok(Signal {
            node,
            incarnation: state.incarnation,
        })
    })
}

impl Signal {
    pub fn recv(&mut self) -> impl Future<Output = Option<()>> + '_ {
        std::future::poll_fn(move |context| {
            world(|world| {
                let state = &mut world.nodes[self.node];
                if state.incarnation != self.incarnation {
                    return Poll::Ready(None);
                }
                if state.term {
                    state.term = false;
                    return Poll::Ready(Some(()));
                }
                state.term_waker = Some(context.waker().clone());
                Poll::Pending
            })
        })
    }
}

pub struct TcpListener {
    address: String,
    node: Node,
    incarnation: u64,
}

pub struct StdListener {
    listener: TcpListener,
    socket: std::net::TcpListener,
}

impl std::os::fd::AsRawFd for StdListener {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.socket.as_raw_fd()
    }
}

impl TcpListener {
    pub async fn bind(address: &str) -> io::Result<Self> {
        let node = current_node();
        world(|world| {
            let incarnation = world.nodes[node].incarnation;
            if let Some(listening) = world.listeners.get(address)
                && world.alive(listening.node, listening.incarnation)
            {
                return Err(io::ErrorKind::AddrInUse.into());
            }
            world.listeners.insert(
                address.to_owned(),
                Listening {
                    node,
                    incarnation,
                    backlog: VecDeque::new(),
                    waker: None,
                },
            );
            world.addresses.insert(address.to_owned(), node);
            Ok(Self {
                address: address.to_owned(),
                node,
                incarnation,
            })
        })
    }

    pub fn into_std(self) -> io::Result<StdListener> {
        let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
        Ok(StdListener {
            listener: self,
            socket,
        })
    }

    pub fn from_std(listener: StdListener) -> io::Result<Self> {
        Ok(listener.listener)
    }

    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        std::future::poll_fn(|context| {
            world(|world| {
                let Some(listening) = world.listeners.get_mut(&self.address) else {
                    return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
                };
                if listening.node != self.node || listening.incarnation != self.incarnation {
                    return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
                }
                match listening.backlog.pop_front() {
                    Some(link) => Poll::Ready(Ok((
                        TcpStream { link, side: 1 },
                        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                    ))),
                    None => {
                        listening.waker = Some(context.waker().clone());
                        Poll::Pending
                    }
                }
            })
        })
        .await
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        let removed = world(|world| {
            let ours = world.listeners.get(&self.address).is_some_and(|listening| {
                listening.node == self.node && listening.incarnation == self.incarnation
            });
            if ours {
                world.listeners.remove(&self.address)
            } else {
                None
            }
        });
        drop(removed);
    }
}

pub struct TcpStream {
    link: u64,
    side: usize,
}

enum Dial {
    Connected(TcpStream),
    Refused,
    Cut(Node),
}

impl TcpStream {
    pub async fn connect(address: &str) -> io::Result<Self> {
        let me = current_node();
        let started = now_us();
        loop {
            let latency = world(World::latency);
            sleep(Duration::from_micros(latency)).await;
            let dial = world(|world| {
                let Some(&target) = world.addresses.get(address) else {
                    return Dial::Refused;
                };
                if world.cut(me, target) {
                    return Dial::Cut(target);
                }
                let incarnation = world.nodes[me].incarnation;
                let Some(listening) = world.listeners.get(address) else {
                    return Dial::Refused;
                };
                if !world.alive(listening.node, listening.incarnation) {
                    return Dial::Refused;
                }
                let target_incarnation = listening.incarnation;
                world.next_link += 1;
                let id = world.next_link;
                world.links.insert(
                    id,
                    Link {
                        ends: [me, target],
                        incarnations: [incarnation, target_incarnation],
                        open: [true, true],
                        pipes: [Pipe::new(), Pipe::new()],
                    },
                );
                let listening = world.listeners.get_mut(address).expect("checked above");
                listening.backlog.push_back(id);
                if let Some(waker) = listening.waker.take() {
                    waker.wake();
                }
                Dial::Connected(Self { link: id, side: 0 })
            });
            match dial {
                Dial::Connected(stream) => {
                    let latency = world(World::latency);
                    sleep(Duration::from_micros(latency)).await;
                    return Ok(stream);
                }
                Dial::Refused => return Err(io::ErrorKind::ConnectionRefused.into()),
                Dial::Cut(target) => {
                    let left = (started + SYN_GIVE_UP_US).saturating_sub(now_us());
                    if left == 0
                        || timeout(Duration::from_micros(left), healed(me, target))
                            .await
                            .is_err()
                    {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                }
            }
        }
    }

    pub const fn set_nodelay(&self, _nodelay: bool) -> io::Result<()> {
        Ok(())
    }

    pub async fn readable(&self) -> io::Result<()> {
        std::future::poll_fn(|context| {
            self.read_now(&mut [0; 0], Some(context.waker()))
                .map(|_| Ok(()))
        })
        .await
    }

    pub fn try_read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        match self.read_now(buffer, None) {
            Poll::Ready(result) => result,
            Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
        }
    }

    fn read_now(&self, buffer: &mut [u8], waker: Option<&Waker>) -> Poll<io::Result<usize>> {
        world(|world| {
            let now = world.now_us;
            let Some(link) = world.links.get(&self.link) else {
                return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
            };
            let (from, to) = (link.ends[1 - self.side], link.ends[self.side]);
            if world.cut(from, to) {
                if let Some(waker) = waker {
                    world.heal_waiters.push(waker.clone());
                }
                return Poll::Pending;
            }
            let link = world.links.get_mut(&self.link).expect("checked above");
            let pipe = &mut link.pipes[self.side];
            if pipe.reset.is_some_and(|at| at <= now) {
                return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
            }
            if let Some((at, chunk)) = pipe.chunks.front_mut()
                && *at <= now
            {
                let length = chunk.len().min(buffer.len());
                buffer[..length].copy_from_slice(&chunk[..length]);
                chunk.drain(..length);
                if chunk.is_empty() {
                    pipe.chunks.pop_front();
                }
                return Poll::Ready(Ok(length));
            }
            if pipe.chunks.is_empty() && pipe.fin.is_some_and(|at| at <= now) {
                return Poll::Ready(Ok(0));
            }
            let Some(waker) = waker else {
                return Poll::Pending;
            };
            pipe.waker = Some(waker.clone());
            let next = [pipe.chunks.front().map(|(at, _)| *at), pipe.fin, pipe.reset]
                .into_iter()
                .flatten()
                .min();
            if let Some(at) = next {
                world.timer(at, Timer::Wake(waker.clone()));
            }
            Poll::Pending
        })
    }

    fn write_now(&self, bytes: &[u8]) -> io::Result<usize> {
        world(|world| {
            let latency = world.latency();
            let now = world.now_us;
            let Some(link) = world.links.get(&self.link) else {
                return Err(io::ErrorKind::NotConnected.into());
            };
            if !link.open[self.side] {
                return Err(io::ErrorKind::NotConnected.into());
            }
            if link.pipes[self.side].reset.is_some_and(|at| at <= now) {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            let link = world.links.get_mut(&self.link).expect("checked above");
            let pipe = &mut link.pipes[1 - self.side];
            let at = (now + latency).max(pipe.last);
            pipe.last = at;
            pipe.chunks.push_back((at, bytes.to_vec()));
            let waker = pipe.waker.clone();
            if let Some(waker) = waker {
                world.timer(at, Timer::Wake(waker));
            }
            Ok(bytes.len())
        })
    }

    fn finish(&self) {
        world(|world| {
            let latency = world.latency();
            let now = world.now_us;
            let Some(link) = world.links.get_mut(&self.link) else {
                return;
            };
            let pipe = &mut link.pipes[1 - self.side];
            if pipe.fin.is_some() {
                return;
            }
            let at = (now + latency).max(pipe.last);
            pipe.fin = Some(at);
            let waker = pipe.waker.clone();
            if let Some(waker) = waker {
                world.timer(at, Timer::Wake(waker));
            }
        });
    }
}

impl AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let unfilled = buf.initialize_unfilled();
        match self.read_now(unfilled, Some(context.waker())) {
            Poll::Ready(Ok(length)) => {
                buf.advance(length);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(self.write_now(buf))
    }

    fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.finish();
        Poll::Ready(Ok(()))
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        let open = world(|world| {
            world.links.get(&self.link).is_some_and(|link| {
                link.open[self.side]
                    && world.alive(link.ends[self.side], link.incarnations[self.side])
            })
        });
        if open {
            self.finish();
        }
        let removed = world(|world| {
            let link = world.links.get_mut(&self.link)?;
            link.open[self.side] = false;
            if link.open.iter().any(|open| *open) {
                None
            } else {
                world.links.remove(&self.link)
            }
        });
        drop(removed);
    }
}
