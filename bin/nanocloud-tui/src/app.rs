use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nanocode_executor::{JoinHandle, sleep, spawn};
use nanocode_sync::mpsc::{UnboundedSender, unbounded_channel};
use nanocode_tui::composer::{Composer, ComposerAction};
use nanocode_tui::history::History;
use nanocode_tui::input::{
    Event as Input, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind,
};
use nanocode_tui::spinner::Spinner;
use nanocode_tui::terminal::{TerminalOptions, TerminalSession};
use nanocode_tui::theme::Theme;
use nanocode_tui::transcript::{CellKind, NoticeLevel, Transcript};
use nanocode_tui::ui::text::Line;

use crate::api::{Answer, Api, ApiError, Automation, Event, Page, Run, Session, WAIT_MS};
use crate::config;
use crate::model::{Hand, Log, needs_you, running, title_of};

pub const BACKENDS: [&str; 2] = ["claude", "codex"];
const HOME_STALE: Duration = Duration::from_secs(30);
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);
const SPINNER_FRAME: Duration = Duration::from_millis(80);
const STREAM_BATCH: Duration = Duration::from_millis(250);
const LABEL_TICK: Duration = Duration::from_secs(1);
const WHEEL_LINES: usize = 3;
const SHORT_ID: usize = 8;

pub enum Msg {
    Input(Input),
    InputClosed,
    Sessions(Answer<Vec<Session>>),
    Events(u64, Page),
    Link(u64, Link),
    Created(u64, Answer<Session>),
    Sent(u64, Answer<u64>),
    Interrupted(u64, Answer<bool>),
    Preview(String, u64, Answer<Page>),
    Automations(Answer<Vec<Automation>>),
    Hands(Answer<Vec<Hand>>),
    Ran(Answer<(String, u64)>),
    Paused(String, Answer<bool>),
    Runs(String, Answer<Vec<Run>>),
    SignedIn(String, Answer<Vec<Session>>),
}

#[derive(Clone, Debug)]
pub enum Link {
    Idle,
    Connecting,
    Live,
    Retrying(Duration, String),
    SignedOut,
    Gone(String),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Mode {
    Insert,
    View,
}

pub enum Load {
    Loading,
    Ready,
    Failed(String),
}

pub struct Review {
    pub files: usize,
    pub source: String,
    pub lines: Vec<Line<'static>>,
    pub width: u16,
    pub scroll: usize,
}

pub struct Tab {
    pub key: u64,
    pub id: Option<String>,
    pub session: Session,
    pub log: Log,
    pub composer: Composer,
    pub mode: Mode,
    pub load: Load,
    pub link: Link,
    stream: Option<JoinHandle<()>>,
    pub sending: bool,
    pub queued: VecDeque<String>,
    pub review: Option<Review>,
    pub review_on_load: bool,
    pub backend: usize,
    pub hand: Option<String>,
    pub stopping: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Pane {
    Sessions,
    Automations,
    Hands,
}

#[derive(Clone, Copy)]
pub enum Row {
    Header(usize, usize),
    Session(usize),
}

pub const SECTIONS: [&str; 3] = ["Running", "Needs you", "Recent"];

pub struct Previewed {
    pub id: String,
    pub version: u64,
    pub transcript: Transcript,
    events: Vec<Event>,
}

pub struct Home {
    pub pane: Pane,
    pub sessions: Vec<Session>,
    pub rows: Vec<Row>,
    pub selected: usize,
    pub scroll: usize,
    pub loaded: Option<Instant>,
    pub loading: bool,
    pub again: bool,
    pub error: Option<String>,
    pub filter: Option<String>,
    pub filtering: bool,
    pub preview: bool,
    pub previewed: Option<Previewed>,
    pub preview_loading: bool,
    pub preview_wanted: Option<(String, u64)>,
    pub automations: Option<Vec<Automation>>,
    pub automations_loading: bool,
    pub automation: usize,
    pub runs: Option<(String, Vec<Run>)>,
    pub runs_loading: Option<String>,
    pub hands: Option<Vec<Hand>>,
    pub hands_loading: bool,
    pub hand: usize,
}

pub enum Overlay {
    Help,
    SignIn {
        token: String,
        error: Option<String>,
        checking: bool,
    },
}

pub struct App {
    pub api: Api,
    tx: UnboundedSender<Msg>,
    pub theme: Theme,
    pub home: Home,
    pub tabs: Vec<Tab>,
    pub active: Option<usize>,
    next_key: u64,
    titles: BTreeMap<String, String>,
    pub signed_out: bool,
    pub overlay: Option<Overlay>,
    pub status: Option<(String, bool)>,
    chord: Option<char>,
    pub spinner: Spinner,
    pub spinning: bool,
    pub ticking: bool,
    pub page: usize,
    quit: bool,
    copy: Option<String>,
    pub requests: u64,
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

fn section(session: &Session) -> usize {
    if running(&session.state) {
        0
    } else if needs_you(&session.state) {
        1
    } else {
        2
    }
}

pub fn short(id: &str) -> &str {
    id.char_indices()
        .rev()
        .nth(SHORT_ID - 1)
        .map_or(id, |(start, _)| &id[start..])
}

fn pressed(key: &KeyEvent, code: KeyCode) -> bool {
    key.code == code && key.modifiers.is_empty()
}

fn ctrl(key: &KeyEvent, letter: char) -> bool {
    key.code == KeyCode::Char(letter) && key.modifiers.contains(KeyModifiers::CONTROL)
}

impl Tab {
    fn new(key: u64, session: Session) -> Self {
        let draft = session.id.is_empty();
        let mut composer = Composer::new(
            if draft {
                "Describe the task, enter starts the session"
            } else {
                "Message, enter sends (steers a running turn)"
            },
            History::default(),
        );
        composer.set_text("");
        Self {
            key,
            id: (!draft).then(|| session.id.clone()),
            session,
            log: Log::default(),
            composer,
            mode: Mode::Insert,
            load: if draft { Load::Ready } else { Load::Loading },
            link: Link::Idle,
            stream: None,
            sending: false,
            queued: VecDeque::new(),
            review: None,
            review_on_load: false,
            backend: 0,
            hand: None,
            stopping: false,
        }
    }

    pub fn title(&self) -> String {
        if let Some(title) = self.log.title.as_ref().filter(|title| !title.is_empty()) {
            return title.clone();
        }
        if !self.session.title.is_empty() {
            return self.session.title.clone();
        }
        match &self.id {
            Some(id) => format!("{} {}", self.session.backend, short(id)),
            None => "new session".to_owned(),
        }
    }

    pub fn state(&self) -> &str {
        self.log.state.as_deref().unwrap_or(&self.session.state)
    }

    pub fn running(&self) -> bool {
        self.log.turn_started.is_some() || running(self.state())
    }

    fn close(&mut self) {
        if let Some(stream) = self.stream.take() {
            stream.abort();
        }
    }
}

impl App {
    fn new(api: Api, tx: UnboundedSender<Msg>) -> Self {
        Self {
            api,
            tx,
            theme: Theme::default(),
            home: Home {
                pane: Pane::Sessions,
                sessions: Vec::new(),
                rows: Vec::new(),
                selected: 0,
                scroll: 0,
                loaded: None,
                loading: false,
                again: false,
                error: None,
                filter: None,
                filtering: false,
                preview: false,
                previewed: None,
                preview_loading: false,
                preview_wanted: None,
                automations: None,
                automations_loading: false,
                automation: 0,
                runs: None,
                runs_loading: None,
                hands: None,
                hands_loading: false,
                hand: 0,
            },
            tabs: Vec::new(),
            active: None,
            next_key: 1,
            titles: BTreeMap::new(),
            signed_out: false,
            overlay: None,
            status: None,
            chord: None,
            spinner: Spinner::new(Instant::now(), SPINNER_FRAME),
            spinning: false,
            ticking: false,
            page: 10,
            quit: false,
            copy: None,
            requests: 0,
        }
    }

    fn task<F>(&mut self, future: F)
    where
        F: Future<Output = Msg> + Send + 'static,
    {
        self.requests += 1;
        let tx = self.tx.clone();
        drop(spawn(async move {
            let _ = tx.send(future.await);
        }));
    }

    fn say(&mut self, text: impl Into<String>, error: bool) {
        self.status = Some((text.into(), error));
    }

    fn failed(&mut self, what: &str, error: &ApiError) {
        if matches!(error, ApiError::SignedOut) {
            self.signed_out();
            return;
        }
        self.say(format!("{what}: {error}"), true);
    }

    fn signed_out(&mut self) {
        self.signed_out = true;
        if self.overlay.is_none() {
            self.overlay = Some(Overlay::SignIn {
                token: String::new(),
                error: Some("signed out: paste a token to sign in".to_owned()),
                checking: false,
            });
        }
    }

    pub fn tab(&self) -> Option<&Tab> {
        self.active.and_then(|index| self.tabs.get(index))
    }

    fn tab_mut(&mut self) -> Option<&mut Tab> {
        self.active.and_then(|index| self.tabs.get_mut(index))
    }

    fn find(&self, key: u64) -> Option<usize> {
        self.tabs.iter().position(|tab| tab.key == key)
    }

    fn start(&mut self) {
        self.refresh_sessions();
    }

    fn refresh_sessions(&mut self) {
        if self.home.loading {
            self.home.again = true;
            return;
        }
        self.home.loading = true;
        let api = self.api.clone();
        self.task(async move { Msg::Sessions(api.sessions().await) });
    }

    fn maybe_refresh_home(&mut self) {
        if self
            .home
            .loaded
            .is_none_or(|loaded| loaded.elapsed() >= HOME_STALE)
        {
            self.refresh_sessions();
        }
    }

    fn set_sessions(&mut self, sessions: Vec<Session>) {
        self.home.sessions = sessions;
        self.apply_titles();
    }

    fn apply_titles(&mut self) {
        for session in &mut self.home.sessions {
            if session.title.is_empty()
                && let Some(title) = self.titles.get(&session.id)
            {
                session.title.clone_from(title);
            }
        }
        self.rebuild_rows();
    }

    pub fn rebuild_rows(&mut self) {
        let selected = self.selected_session().map(|session| session.id.clone());
        let filter = self
            .home
            .filter
            .as_ref()
            .map(|filter| filter.to_lowercase());
        let mut buckets: [Vec<usize>; 3] = [Vec::new(), Vec::new(), Vec::new()];
        for (index, session) in self.home.sessions.iter().enumerate() {
            if let Some(filter) = &filter
                && !session.title.to_lowercase().contains(filter)
                && !session.id.to_lowercase().contains(filter)
                && !session.backend.to_lowercase().contains(filter)
            {
                continue;
            }
            buckets[section(session)].push(index);
        }
        let sessions = &self.home.sessions;
        let mut rows = Vec::with_capacity(sessions.len() + SECTIONS.len());
        for (index, bucket) in buckets.iter_mut().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            bucket.sort_by(|a, b| sessions[*b].created_ms.cmp(&sessions[*a].created_ms));
            rows.push(Row::Header(index, bucket.len()));
            rows.extend(bucket.iter().map(|index| Row::Session(*index)));
        }
        self.home.rows = rows;
        let found = selected.and_then(|id| {
            self.home.rows.iter().position(
                |row| matches!(row, Row::Session(index) if self.home.sessions[*index].id == id),
            )
        });
        self.home.selected = found.unwrap_or_else(|| self.first_session_row(0));
    }

    fn first_session_row(&self, from: usize) -> usize {
        self.home
            .rows
            .iter()
            .enumerate()
            .skip(from)
            .find(|(_, row)| matches!(row, Row::Session(_)))
            .map_or(0, |(index, _)| index)
    }

    pub fn selected_session(&self) -> Option<&Session> {
        match self.home.rows.get(self.home.selected) {
            Some(Row::Session(index)) => self.home.sessions.get(*index),
            _ => None,
        }
    }

    fn move_selection(&mut self, delta: isize) {
        let rows = self.home.rows.len();
        if rows == 0 {
            return;
        }
        let mut index = self.home.selected;
        let mut left = delta.unsigned_abs();
        while left > 0 {
            let next = if delta < 0 {
                index.checked_sub(1)
            } else {
                (index + 1 < rows).then_some(index + 1)
            };
            let Some(next) = next else {
                break;
            };
            index = next;
            if matches!(self.home.rows[index], Row::Session(_)) {
                left -= 1;
            }
        }
        if matches!(self.home.rows[index], Row::Session(_)) {
            self.home.selected = index;
        }
        self.preview_selected();
    }

    fn jump_section(&mut self, forward: bool) {
        let rows = &self.home.rows;
        let headers: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| matches!(row, Row::Header(..)))
            .map(|(index, _)| index)
            .collect();
        let current = headers
            .iter()
            .rposition(|header| *header < self.home.selected)
            .unwrap_or(0);
        let target = if forward {
            headers.get(current + 1)
        } else {
            current.checked_sub(1).and_then(|index| headers.get(index))
        };
        if let Some(header) = target {
            self.home.selected = self.first_session_row(*header);
            self.preview_selected();
        }
    }

    fn preview_selected(&mut self) {
        if !self.home.preview {
            return;
        }
        let Some(session) = self.selected_session() else {
            return;
        };
        let want = (session.id.clone(), session.events);
        if let Some(previewed) = &self.home.previewed
            && previewed.id == want.0
            && previewed.version == want.1
        {
            return;
        }
        if self.home.preview_loading {
            self.home.preview_wanted = Some(want);
            return;
        }
        self.home.preview_loading = true;
        let api = self.api.clone();
        self.task(
            async move { Msg::Preview(want.0.clone(), want.1, api.events(&want.0, 0, 0).await) },
        );
    }

    fn open(&mut self, session: Session) {
        if let Some(index) = self
            .tabs
            .iter()
            .position(|tab| tab.id.as_deref() == Some(session.id.as_str()))
        {
            self.active = Some(index);
            return;
        }
        let key = self.next_key;
        self.next_key += 1;
        let seed =
            self.home.previewed.as_ref().filter(|previewed| {
                previewed.id == session.id && previewed.version == session.events
            });
        let mut tab = Tab::new(key, session);
        if let Some(previewed) = seed {
            for event in &previewed.events {
                tab.log.apply(event);
            }
            tab.log.status(&tab.session.state);
            tab.log.transcript.scroll_to_bottom();
            tab.load = Load::Ready;
        }
        self.tabs.push(tab);
        let index = self.tabs.len() - 1;
        self.active = Some(index);
        self.follow(index);
    }

    fn open_draft(&mut self) {
        let key = self.next_key;
        self.next_key += 1;
        self.tabs.push(Tab::new(key, Session::default()));
        self.active = Some(self.tabs.len() - 1);
    }

    fn follow(&mut self, index: usize) {
        let api = self.api.clone();
        let tx = self.tx.clone();
        let Some(tab) = self.tabs.get_mut(index) else {
            return;
        };
        let Some(id) = tab.id.clone() else {
            return;
        };
        tab.close();
        tab.link = Link::Connecting;
        let key = tab.key;
        let cursor = tab.log.cursor;
        let first_wait = if matches!(tab.load, Load::Ready) {
            WAIT_MS
        } else {
            0
        };
        tab.stream = Some(spawn(stream(api, key, id, cursor, first_wait, tx)));
    }

    fn close_tab(&mut self, index: usize) {
        if index >= self.tabs.len() {
            return;
        }
        let mut tab = self.tabs.remove(index);
        tab.close();
        self.active = match self.active {
            Some(active) if active == index => {
                if self.tabs.is_empty() {
                    None
                } else {
                    Some(index.saturating_sub(1).min(self.tabs.len() - 1))
                }
            }
            Some(active) if active > index => Some(active - 1),
            other => other,
        };
        if self.active.is_none() {
            self.maybe_refresh_home();
        }
    }

    fn switch(&mut self, target: Option<usize>) {
        self.active = target.filter(|index| *index < self.tabs.len());
        self.chord = None;
        if self.active.is_none() {
            self.maybe_refresh_home();
        }
    }

    fn cycle(&mut self, forward: bool) {
        let count = self.tabs.len() + 1;
        let position = self.active.map_or(0, |index| index + 1);
        let next = if forward {
            (position + 1) % count
        } else {
            (position + count - 1) % count
        };
        self.switch(next.checked_sub(1));
    }

    fn patch_home(&mut self, key: u64) {
        let Some(index) = self.find(key) else {
            return;
        };
        let tab = &self.tabs[index];
        let Some(id) = tab.id.clone() else {
            return;
        };
        let state = tab.state().to_owned();
        let title = tab.log.title.clone();
        let seen = tab.log.cursor;
        if let Some(title) = &title {
            self.titles.insert(id.clone(), title.clone());
        }
        let Some(session) = self
            .home
            .sessions
            .iter_mut()
            .find(|session| session.id == id)
        else {
            return;
        };
        let moved = section(session)
            != section(&Session {
                state: state.clone(),
                ..Session::default()
            });
        session.state = state;
        if let Some(title) = title {
            session.title = title;
        }
        session.events = session.events.max(seen);
        if moved || self.active.is_some() {
            self.rebuild_rows();
        }
    }

    fn submit(&mut self, text: String) {
        let text = text.trim().to_owned();
        if text.is_empty() {
            return;
        }
        if let Some(command) = text.strip_prefix('/')
            && self.slash(command)
        {
            return;
        }
        let api = self.api.clone();
        let Some(tab) = self.tab_mut() else {
            return;
        };
        let key = tab.key;
        match tab.id.clone() {
            None => {
                tab.log.said(&text);
                tab.queued.push_back(text);
                if tab.sending {
                    return;
                }
                tab.sending = true;
                tab.log.turn_started = Some(Instant::now());
                let backend = BACKENDS[tab.backend];
                let hand = tab.hand.clone();
                self.task(
                    async move { Msg::Created(key, api.create(backend, hand.as_deref()).await) },
                );
            }
            Some(id) => {
                tab.log.said(&text);
                tab.log.transcript.scroll_to_bottom();
                if tab.sending {
                    tab.queued.push_back(text);
                    return;
                }
                tab.sending = true;
                self.task(async move { Msg::Sent(key, api.send(&id, &text).await) });
            }
        }
    }

    fn send_next(&mut self, index: usize) {
        let api = self.api.clone();
        let Some(tab) = self.tabs.get_mut(index) else {
            return;
        };
        let (Some(id), Some(text)) = (tab.id.clone(), tab.queued.pop_front()) else {
            return;
        };
        tab.sending = true;
        let key = tab.key;
        self.task(async move { Msg::Sent(key, api.send(&id, &text).await) });
    }

    fn slash(&mut self, command: &str) -> bool {
        match command.trim() {
            "stop" => self.interrupt(),
            "review" | "diff" => self.review(),
            "home" => self.switch(None),
            "close" => {
                if let Some(index) = self.active {
                    self.close_tab(index);
                }
            }
            "help" => self.overlay = Some(Overlay::Help),
            "claude" | "codex" => {
                let picked = BACKENDS
                    .iter()
                    .position(|backend| *backend == command.trim());
                if let (Some(tab), Some(picked)) = (self.tab_mut(), picked)
                    && tab.id.is_none()
                {
                    tab.backend = picked;
                }
            }
            _ => return false,
        }
        true
    }

    fn interrupt(&mut self) {
        let api = self.api.clone();
        let Some(tab) = self.tab_mut() else {
            return;
        };
        let Some(id) = tab.id.clone() else {
            return;
        };
        if !tab.running() || tab.stopping {
            return;
        }
        tab.stopping = true;
        let key = tab.key;
        self.task(async move { Msg::Interrupted(key, api.cancel(&id).await) });
    }

    fn review(&mut self) {
        let Some(tab) = self.tab_mut() else {
            return;
        };
        if !matches!(tab.load, Load::Ready) {
            tab.review_on_load = true;
            return;
        }
        tab.review_on_load = false;
        tab.mode = Mode::View;
        tab.review = Some(Review {
            files: crate::diff::files(&tab.log.changes),
            source: crate::diff::source(&tab.log.changes),
            lines: Vec::new(),
            width: 0,
            scroll: 0,
        });
    }

    fn hands(&mut self) {
        if self.home.hands_loading {
            return;
        }
        self.home.hands_loading = true;
        let api = self.api.clone();
        self.task(async move { Msg::Hands(api.hands().await) });
    }

    fn cycle_hand(&mut self) {
        let online: Vec<String> = self
            .home
            .hands
            .iter()
            .flatten()
            .filter(|hand| hand.online)
            .map(|hand| hand.id.clone())
            .collect();
        let Some(tab) = self.tab_mut() else {
            return;
        };
        tab.hand = match tab
            .hand
            .as_ref()
            .and_then(|id| online.iter().position(|o| o == id))
        {
            Some(index) => online.get(index + 1).cloned(),
            None => online.first().cloned(),
        };
    }

    fn automations(&mut self) {
        if self.home.automations_loading {
            return;
        }
        self.home.automations_loading = true;
        let api = self.api.clone();
        self.task(async move { Msg::Automations(api.automations().await) });
    }

    pub fn selected_automation(&self) -> Option<&Automation> {
        self.home
            .automations
            .as_ref()
            .and_then(|list| list.get(self.home.automation))
    }

    fn run_now(&mut self) {
        let Some(id) = self
            .selected_automation()
            .map(|automation| automation.id.clone())
        else {
            return;
        };
        let api = self.api.clone();
        self.say("run…", false);
        self.task(async move { Msg::Ran(api.run(&id).await) });
    }

    fn toggle_pause(&mut self) {
        let Some((id, paused)) = self
            .selected_automation()
            .map(|automation| (automation.id.clone(), automation.paused))
        else {
            return;
        };
        let api = self.api.clone();
        self.say(if paused { "resume…" } else { "pause…" }, false);
        let answer_id = id.clone();
        self.task(async move { Msg::Paused(answer_id, api.pause(&id, !paused).await) });
    }

    fn load_runs(&mut self) {
        let Some(id) = self
            .selected_automation()
            .map(|automation| automation.id.clone())
        else {
            return;
        };
        if self.home.runs_loading.as_ref() == Some(&id) {
            return;
        }
        self.home.runs_loading = Some(id.clone());
        let api = self.api.clone();
        let answer_id = id.clone();
        self.task(async move { Msg::Runs(answer_id, api.runs(&id).await) });
    }

    fn open_automation(&mut self) {
        let Some((id, prompt)) = self
            .selected_automation()
            .map(|automation| (automation.session.clone(), automation.prompt.clone()))
        else {
            return;
        };
        if id.is_empty() {
            self.say("this automation has no session", true);
            return;
        }
        let known = self
            .home
            .sessions
            .iter()
            .find(|session| session.id == id)
            .cloned();
        let mut session = known.unwrap_or(Session {
            id: id.clone(),
            ..Session::default()
        });
        if session.title.is_empty() {
            session.title = title_of(&prompt);
            self.titles.insert(id, session.title.clone());
        }
        self.open(session);
    }

    fn handle(&mut self, msg: Msg) {
        match msg {
            Msg::Input(input) => self.input(input),
            Msg::InputClosed => self.quit = true,
            Msg::Sessions(answer) => {
                self.home.loading = false;
                match answer {
                    Ok(sessions) => {
                        self.signed_out = false;
                        self.set_sessions(sessions);
                        self.home.loaded = Some(Instant::now());
                        self.home.error = None;
                        self.rebuild_rows();
                        self.preview_selected();
                    }
                    Err(ApiError::SignedOut) => self.signed_out(),
                    Err(error) => self.home.error = Some(error.to_string()),
                }
                if std::mem::take(&mut self.home.again) {
                    self.refresh_sessions();
                }
            }
            Msg::Events(key, page) => {
                let Some(index) = self.find(key) else {
                    return;
                };
                let tab = &mut self.tabs[index];
                let first = !matches!(tab.load, Load::Ready);
                let mut changed = false;
                for event in &page.events {
                    changed |= tab.log.apply(event);
                }
                if first {
                    tab.load = Load::Ready;
                    tab.log.transcript.scroll_to_bottom();
                }
                if !tab.running() {
                    tab.stopping = false;
                }
                if first && tab.review_on_load {
                    self.review();
                }
                if changed {
                    self.patch_home(key);
                }
            }
            Msg::Link(key, link) => {
                let signed_out = matches!(link, Link::SignedOut);
                if let Some(index) = self.find(key) {
                    let tab = &mut self.tabs[index];
                    if !matches!(tab.load, Load::Ready) {
                        match &link {
                            Link::Gone(message) => tab.load = Load::Failed(message.clone()),
                            Link::SignedOut => tab.load = Load::Failed("refused".to_owned()),
                            _ => {}
                        }
                    }
                    tab.link = link;
                }
                if signed_out {
                    self.signed_out();
                }
            }
            Msg::Created(key, answer) => {
                let Some(index) = self.find(key) else {
                    return;
                };
                self.tabs[index].sending = false;
                match answer {
                    Ok(mut session) if !session.id.is_empty() => {
                        let tab = &mut self.tabs[index];
                        tab.id = Some(session.id.clone());
                        tab.load = Load::Ready;
                        if let Some(title) = &tab.log.title {
                            session.title.clone_from(title);
                            self.titles.insert(session.id.clone(), title.clone());
                        }
                        let tab = &mut self.tabs[index];
                        tab.session = session.clone();
                        tab.composer
                            .set_placeholder("Message, enter sends (steers a running turn)");
                        if !self
                            .home
                            .sessions
                            .iter()
                            .any(|known| known.id == session.id)
                        {
                            let mut listed = session;
                            if listed.created_ms == 0 {
                                listed.created_ms = now_ms();
                            }
                            self.home.sessions.push(listed);
                            self.rebuild_rows();
                        }
                        self.follow(index);
                        self.send_next(index);
                    }
                    Ok(_) => {
                        self.tabs[index].log.turn_started = None;
                        self.say("create session: the answer had no id", true);
                    }
                    Err(error) => {
                        let tab = &mut self.tabs[index];
                        tab.log.turn_started = None;
                        tab.queued.clear();
                        tab.log
                            .notice(NoticeLevel::Error, format!("not started: {error}"));
                        self.failed("create session", &error);
                    }
                }
            }
            Msg::Sent(key, answer) => {
                let Some(index) = self.find(key) else {
                    return;
                };
                self.tabs[index].sending = false;
                match answer {
                    Ok(_) => self.send_next(index),
                    Err(error) => {
                        let tab = &mut self.tabs[index];
                        let dropped = tab.queued.len();
                        tab.queued.clear();
                        let mut text = format!("not sent: {error}");
                        if dropped > 0 {
                            text.push_str(&format!(" ({dropped} queued messages not sent)"));
                        }
                        tab.log.notice(NoticeLevel::Error, text);
                        self.failed("send", &error);
                    }
                }
            }
            Msg::Interrupted(key, answer) => {
                if let Some(index) = self.find(key) {
                    self.tabs[index].stopping = false;
                }
                match answer {
                    Ok(true) => {}
                    Ok(false) => self.say("nothing to stop", false),
                    Err(error) => self.failed("stop", &error),
                }
            }
            Msg::Preview(id, version, answer) => {
                self.home.preview_loading = false;
                match answer {
                    Ok(page) => {
                        let mut log = Log::default();
                        for event in &page.events {
                            log.apply(event);
                        }
                        log.transcript.scroll_to_bottom();
                        if let Some(title) = log.title.take() {
                            self.titles.insert(id.clone(), title);
                            self.apply_titles();
                        }
                        self.home.previewed = Some(Previewed {
                            id,
                            version,
                            transcript: log.transcript,
                            events: page.events,
                        });
                    }
                    Err(error) => self.failed("preview", &error),
                }
                if self.home.preview_wanted.take().is_some() {
                    self.preview_selected();
                }
            }
            Msg::Automations(answer) => {
                self.home.automations_loading = false;
                match answer {
                    Ok(list) => {
                        self.home.automation =
                            self.home.automation.min(list.len().saturating_sub(1));
                        self.home.automations = Some(list);
                        self.load_runs();
                    }
                    Err(error) => {
                        self.home.automations.get_or_insert_with(Vec::new);
                        self.failed("automations", &error);
                    }
                }
            }
            Msg::Hands(answer) => {
                self.home.hands_loading = false;
                match answer {
                    Ok(list) => {
                        self.home.hand = self.home.hand.min(list.len().saturating_sub(1));
                        self.home.hands = Some(list);
                    }
                    Err(error) => {
                        self.home.hands.get_or_insert_with(Vec::new);
                        self.failed("hands", &error);
                    }
                }
            }
            Msg::Ran(answer) => match answer {
                Ok((session, turn)) => {
                    if let Some(listed) = self
                        .home
                        .sessions
                        .iter_mut()
                        .find(|listed| listed.id == session && !running(&listed.state))
                    {
                        listed.state = "queued".to_owned();
                        self.rebuild_rows();
                    }
                    self.say(
                        format!(
                            "queued turn {turn} in session {}, enter opens it",
                            short(&session)
                        ),
                        false,
                    );
                }
                Err(error) => self.failed("run", &error),
            },
            Msg::Paused(id, answer) => match answer {
                Ok(paused) => {
                    self.say(if paused { "paused" } else { "resumed" }, false);
                    if let Some(automation) = self
                        .home
                        .automations
                        .as_mut()
                        .and_then(|list| list.iter_mut().find(|automation| automation.id == id))
                    {
                        automation.paused = paused;
                    }
                    self.automations();
                }
                Err(error) => self.failed("pause", &error),
            },
            Msg::Runs(id, answer) => {
                if self.home.runs_loading.as_ref() == Some(&id) {
                    self.home.runs_loading = None;
                }
                match answer {
                    Ok(runs) => self.home.runs = Some((id, runs)),
                    Err(error) => self.failed("runs", &error),
                }
            }
            Msg::SignedIn(token, answer) => match answer {
                Ok(sessions) => {
                    self.overlay = None;
                    self.signed_out = false;
                    self.api = self.api.with_token(Some(token.clone()));
                    self.home.loaded = Some(Instant::now());
                    self.set_sessions(sessions);
                    match config::save_token(&token) {
                        Ok(path) => self.say(format!("signed in, token saved to {path}"), false),
                        Err(error) => {
                            self.say(format!("signed in; token not saved: {error}"), true)
                        }
                    }
                    for index in 0..self.tabs.len() {
                        if self.tabs[index].id.is_some() {
                            self.follow(index);
                        }
                    }
                }
                Err(error) => {
                    if let Some(Overlay::SignIn {
                        error: shown,
                        checking,
                        ..
                    }) = &mut self.overlay
                    {
                        *checking = false;
                        *shown = Some(error.to_string());
                    }
                }
            },
        }
    }

    fn input(&mut self, input: Input) {
        match input {
            Input::Key(key) if key.kind != KeyEventKind::Release => self.key(key),
            Input::Paste(text) => match &mut self.overlay {
                Some(Overlay::SignIn { token, .. }) => token.push_str(text.trim()),
                _ => {
                    if let Some(tab) = self.tab_mut() {
                        tab.mode = Mode::Insert;
                        tab.composer.paste(&text);
                    }
                }
            },
            Input::Mouse(mouse) => {
                let up = match mouse.kind {
                    MouseEventKind::ScrollUp => true,
                    MouseEventKind::ScrollDown => false,
                    _ => return,
                };
                match self.tab_mut() {
                    Some(tab) => match &mut tab.review {
                        Some(review) if up => {
                            review.scroll = review.scroll.saturating_sub(WHEEL_LINES)
                        }
                        Some(review) => review.scroll += WHEEL_LINES,
                        None if up => tab.log.transcript.scroll_up(WHEEL_LINES),
                        None => tab.log.transcript.scroll_down(WHEEL_LINES),
                    },
                    None => self.move_selection(if up { -1 } else { 1 }),
                }
            }
            Input::ColorScheme(scheme) => {
                self.theme.set_system_scheme(scheme);
            }
            _ => {}
        }
    }

    fn key(&mut self, key: KeyEvent) {
        self.status = None;
        if ctrl(&key, 'q') {
            self.quit = true;
            return;
        }
        if self.overlay.is_some() {
            self.overlay_key(key);
            return;
        }
        if key.modifiers.contains(KeyModifiers::ALT)
            && let KeyCode::Char(digit @ '1'..='9') = key.code
        {
            let index = usize::from(digit as u8 - b'1');
            self.switch(index.checked_sub(1));
            return;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) {
            match key.code {
                KeyCode::PageUp => return self.cycle(false),
                KeyCode::PageDown => return self.cycle(true),
                KeyCode::Char('w') => {
                    if let Some(index) = self.active {
                        self.close_tab(index);
                    }
                    return;
                }
                _ => {}
            }
        }
        match self.active {
            None => self.home_key(key),
            Some(_) => self.tab_key(key),
        }
    }

    fn overlay_key(&mut self, key: KeyEvent) {
        let api = self.api.clone();
        let Some(overlay) = &mut self.overlay else {
            return;
        };
        match overlay {
            Overlay::Help => {
                if matches!(
                    key.code,
                    KeyCode::Esc | KeyCode::Char('?' | 'q') | KeyCode::Enter
                ) {
                    self.overlay = None;
                }
            }
            Overlay::SignIn {
                token,
                error,
                checking,
            } => match key.code {
                KeyCode::Esc => self.overlay = None,
                KeyCode::Backspace => {
                    token.pop();
                }
                KeyCode::Char('u') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    token.clear()
                }
                KeyCode::Char(letter) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    token.push(letter);
                }
                KeyCode::Enter if !token.trim().is_empty() && !*checking => {
                    *checking = true;
                    *error = None;
                    let token = token.trim().to_owned();
                    let api = api.with_token(Some(token.clone()));
                    self.task(async move {
                        let answer = api.sessions().await;
                        Msg::SignedIn(token, answer)
                    });
                }
                _ => {}
            },
        }
    }

    fn chord(&mut self, letter: char) -> Option<char> {
        let previous = self.chord.take();
        if previous.is_none() {
            self.chord = Some(letter);
        }
        previous
    }

    fn home_key(&mut self, key: KeyEvent) {
        if self.home.filtering {
            let filter = self.home.filter.get_or_insert_with(String::new);
            match key.code {
                KeyCode::Esc => {
                    self.home.filter = None;
                    self.home.filtering = false;
                }
                KeyCode::Enter => self.home.filtering = false,
                KeyCode::Backspace => {
                    filter.pop();
                }
                KeyCode::Char(letter) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    filter.push(letter);
                }
                _ => return,
            }
            self.rebuild_rows();
            return;
        }
        if pressed(&key, KeyCode::Tab) || key.code == KeyCode::BackTab {
            self.home.pane = match self.home.pane {
                Pane::Sessions => Pane::Automations,
                Pane::Automations => Pane::Hands,
                Pane::Hands => Pane::Sessions,
            };
            if self.home.pane == Pane::Automations && self.home.automations.is_none() {
                self.automations();
            }
            if self.home.pane == Pane::Hands {
                self.hands();
            }
            if self.home.pane == Pane::Sessions {
                self.maybe_refresh_home();
            }
            return;
        }
        let chord = match key.code {
            KeyCode::Char(letter @ ('g' | 'G'))
                if !key.modifiers.contains(KeyModifiers::CONTROL) =>
            {
                self.chord(letter)
            }
            _ => {
                self.chord = None;
                None
            }
        };
        match (key.code, chord) {
            (KeyCode::Char('?'), _) => self.overlay = Some(Overlay::Help),
            (KeyCode::Char('q'), _) => self.quit = true,
            (KeyCode::Char('l'), _) => {
                self.overlay = Some(Overlay::SignIn {
                    token: String::new(),
                    error: None,
                    checking: false,
                });
            }
            (KeyCode::Char('h'), _) => {
                self.home.pane = if self.home.pane == Pane::Hands {
                    Pane::Sessions
                } else {
                    self.hands();
                    Pane::Hands
                };
            }
            (KeyCode::Char('n'), _) => self.open_draft(),
            (KeyCode::Char('t'), Some('g')) => self.cycle(true),
            (KeyCode::Char('T'), Some('g')) => self.cycle(false),
            _ if self.home.pane == Pane::Automations => self.automation_key(key, chord),
            _ if self.home.pane == Pane::Hands => self.hand_key(key, chord),
            _ => self.session_key(key, chord),
        }
    }

    fn session_key(&mut self, key: KeyEvent, chord: Option<char>) {
        let page = isize::try_from(self.page / 2).unwrap_or(1).max(1);
        match (key.code, chord) {
            (KeyCode::Char('j') | KeyCode::Down, _) => self.move_selection(1),
            (KeyCode::Char('k') | KeyCode::Up, _) => self.move_selection(-1),
            (KeyCode::Char('d'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.move_selection(page);
            }
            (KeyCode::Char('u'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.move_selection(-page);
            }
            (KeyCode::Char('r'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.refresh_sessions();
            }
            (KeyCode::PageDown, _) => self.move_selection(page * 2),
            (KeyCode::PageUp, _) => self.move_selection(-page * 2),
            (KeyCode::Char('g'), Some('g')) | (KeyCode::Home, _) => {
                self.home.selected = self.first_session_row(0);
                self.preview_selected();
            }
            (KeyCode::Char('G'), _) | (KeyCode::End, _) => {
                self.chord = None;
                self.move_selection(isize::MAX);
            }
            (KeyCode::Char(']'), _) => self.jump_section(true),
            (KeyCode::Char('['), _) => self.jump_section(false),
            (KeyCode::Enter | KeyCode::Char('o'), _) => {
                if let Some(session) = self.selected_session().cloned() {
                    self.open(session);
                }
            }
            (KeyCode::Char('p'), _) => {
                self.home.preview = !self.home.preview;
                self.preview_selected();
            }
            (KeyCode::Char('v'), _) => {
                if let Some(session) = self.selected_session().cloned() {
                    self.open(session);
                    self.review();
                }
            }
            (KeyCode::Char('/'), _) => {
                self.home.filtering = true;
                self.home.filter.get_or_insert_with(String::new);
            }
            (KeyCode::Esc, _) if self.home.filter.take().is_some() => self.rebuild_rows(),
            _ => {}
        }
    }

    fn hand_key(&mut self, key: KeyEvent, chord: Option<char>) {
        let count = self.home.hands.as_ref().map_or(0, Vec::len);
        match (key.code, chord) {
            (KeyCode::Char('j') | KeyCode::Down, _) => {
                self.home.hand = (self.home.hand + 1).min(count.saturating_sub(1));
            }
            (KeyCode::Char('k') | KeyCode::Up, _) => {
                self.home.hand = self.home.hand.saturating_sub(1);
            }
            (KeyCode::Char('g'), Some('g')) | (KeyCode::Home, _) => self.home.hand = 0,
            (KeyCode::Char('G') | KeyCode::End, _) => {
                self.chord = None;
                self.home.hand = count.saturating_sub(1);
            }
            (KeyCode::Char('r'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.hands();
            }
            _ => {}
        }
    }

    fn automation_key(&mut self, key: KeyEvent, chord: Option<char>) {
        let count = self.home.automations.as_ref().map_or(0, Vec::len);
        let before = self.home.automation;
        match (key.code, chord) {
            (KeyCode::Char('j') | KeyCode::Down, _) => {
                self.home.automation = (before + 1).min(count.saturating_sub(1));
            }
            (KeyCode::Char('k') | KeyCode::Up, _) => {
                self.home.automation = before.saturating_sub(1)
            }
            (KeyCode::Char('g'), Some('g')) | (KeyCode::Home, _) => self.home.automation = 0,
            (KeyCode::Char('G') | KeyCode::End, _) => {
                self.chord = None;
                self.home.automation = count.saturating_sub(1);
            }
            (KeyCode::Enter | KeyCode::Char('o') | KeyCode::Right, _) => self.open_automation(),
            (KeyCode::Char('r'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.automations();
            }
            (KeyCode::Char('r'), _) => self.run_now(),
            (KeyCode::Char('p'), _) => self.toggle_pause(),
            _ => {}
        }
        if self.home.automation != before {
            self.load_runs();
        }
    }

    fn tab_key(&mut self, key: KeyEvent) {
        let page = self.page;
        if let Some(tab) = self.tab_mut()
            && let Some(review) = &mut tab.review
        {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q') => tab.review = None,
                KeyCode::Char('j') | KeyCode::Down => review.scroll += 1,
                KeyCode::Char('k') | KeyCode::Up => review.scroll = review.scroll.saturating_sub(1),
                KeyCode::Char('d') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    review.scroll += page / 2;
                }
                KeyCode::Char('u') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    review.scroll = review.scroll.saturating_sub(page / 2);
                }
                KeyCode::PageDown | KeyCode::Char(' ') => review.scroll += page,
                KeyCode::PageUp => review.scroll = review.scroll.saturating_sub(page),
                KeyCode::Char('g') | KeyCode::Home => review.scroll = 0,
                KeyCode::Char('G') | KeyCode::End => review.scroll = usize::MAX,
                KeyCode::Char('r') => self.review(),
                _ => {}
            }
            return;
        }
        let Some(tab) = self.tab_mut() else {
            return;
        };
        if tab.mode == Mode::Insert {
            if key.code == KeyCode::Esc && key.modifiers.is_empty() {
                tab.mode = Mode::View;
                return;
            }
            if ctrl(&key, 'c') {
                if tab.composer.is_empty() {
                    self.interrupt();
                } else {
                    tab.composer.take();
                }
                return;
            }
            if tab.id.is_none() && pressed(&key, KeyCode::Tab) {
                tab.backend = (tab.backend + 1) % BACKENDS.len();
                return;
            }
            if tab.id.is_none() && key.code == KeyCode::BackTab {
                if self.home.hands.is_none() {
                    self.hands();
                }
                self.cycle_hand();
                return;
            }
            if let ComposerAction::Submit(text) = tab.composer.handle_key(key) {
                self.submit(text);
            }
            return;
        }
        let chord = match key.code {
            KeyCode::Char(letter @ ('g' | 'y')) if key.modifiers.is_empty() => self.chord(letter),
            _ => {
                self.chord = None;
                None
            }
        };
        let Some(tab) = self.tab_mut() else {
            return;
        };
        let transcript = &mut tab.log.transcript;
        match (key.code, chord) {
            (KeyCode::Char('i' | 'a'), _) => tab.mode = Mode::Insert,
            (KeyCode::Char('j') | KeyCode::Down, _) => transcript.scroll_down(1),
            (KeyCode::Char('k') | KeyCode::Up, _) => transcript.scroll_up(1),
            (KeyCode::Char('d'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                transcript.scroll_down(page / 2);
            }
            (KeyCode::Char('u'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                transcript.scroll_up(page / 2);
            }
            (KeyCode::Char('o'), _) if key.modifiers.contains(KeyModifiers::CONTROL) => {
                transcript.toggle_expanded();
            }
            (KeyCode::PageDown | KeyCode::Char(' '), _) => transcript.scroll_down(page),
            (KeyCode::PageUp, _) => transcript.scroll_up(page),
            (KeyCode::Char('g'), Some('g')) | (KeyCode::Home, _) => transcript.scroll_to_top(),
            (KeyCode::Char('G') | KeyCode::End, _) => transcript.scroll_to_bottom(),
            (KeyCode::Char('t'), Some('g')) => self.cycle(true),
            (KeyCode::Char('T'), Some('g')) => self.cycle(false),
            (KeyCode::Enter | KeyCode::Char('o'), _) => transcript.toggle_expanded(),
            (KeyCode::Char('m'), _) => {
                transcript.cycle_mode();
            }
            (KeyCode::Char('y'), Some('y')) => {
                let last =
                    (0..transcript.len())
                        .rev()
                        .find_map(|index| match transcript.get(index) {
                            Some(CellKind::Assistant(text)) => Some(text.clone()),
                            _ => None,
                        });
                match last {
                    Some(text) => self.copy = Some(text),
                    None => self.say("nothing to copy yet", true),
                }
            }
            (KeyCode::Char('v'), _) => self.review(),
            (KeyCode::Esc, _) => self.interrupt(),
            (KeyCode::Char('?'), _) => self.overlay = Some(Overlay::Help),
            (KeyCode::Char('q'), _) => self.switch(None),
            _ => {}
        }
    }

    fn animating(&self) -> Option<Duration> {
        let now = Instant::now();
        let spin = self.spinning.then(|| {
            self.spinner
                .next_deadline(now)
                .saturating_duration_since(now)
        });
        let label = self.ticking.then_some(LABEL_TICK);
        match (spin, label) {
            (Some(spin), Some(label)) => Some(spin.min(label)),
            (spin, label) => spin.or(label),
        }
    }
}

async fn stream(
    api: Api,
    key: u64,
    id: String,
    mut after: u64,
    mut wait: u64,
    tx: UnboundedSender<Msg>,
) {
    let mut backoff = RETRY_FIRST;
    let mut live = wait > 0;
    if live && tx.send(Msg::Link(key, Link::Live)).is_err() {
        return;
    }
    loop {
        match api.events(&id, after, wait).await {
            Ok(page) => {
                wait = WAIT_MS;
                backoff = RETRY_FIRST;
                if !live {
                    live = true;
                    if tx.send(Msg::Link(key, Link::Live)).is_err() {
                        return;
                    }
                }
                after = page.next;
                if page.events.is_empty() && after > 0 {
                    continue;
                }
                let batch = page.events.last().is_some_and(|event| {
                    !matches!(
                        event.kind.as_str(),
                        "turn.done" | "turn.failed" | "turn.cancelled" | "session.idle"
                    )
                });
                if tx.send(Msg::Events(key, page)).is_err() {
                    return;
                }
                if batch {
                    sleep(STREAM_BATCH).await;
                }
            }
            Err(ApiError::SignedOut) => {
                let _ = tx.send(Msg::Link(key, Link::SignedOut));
                return;
            }
            Err(ApiError::Status(404, message)) => {
                let _ = tx.send(Msg::Link(key, Link::Gone(message)));
                return;
            }
            Err(failure) => {
                live = false;
                if tx
                    .send(Msg::Link(key, Link::Retrying(backoff, failure.to_string())))
                    .is_err()
                {
                    return;
                }
                sleep(backoff).await;
                backoff = (backoff * 2).min(RETRY_MAX);
            }
        }
    }
}

pub fn run(api: Api) -> std::io::Result<()> {
    let runtime = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    runtime.block_on(main_loop(api))
}

async fn main_loop(api: Api) -> std::io::Result<()> {
    let (tx, mut rx) = unbounded_channel::<Msg>();
    let mut terminal = TerminalSession::enter(TerminalOptions::default())?;
    let mut events = EventStream::new()?;
    let keys = tx.clone();
    let reader = spawn(async move {
        while let Some(event) = events.next().await {
            let Ok(event) = event else {
                break;
            };
            if keys.send(Msg::Input(event)).is_err() {
                return;
            }
        }
        let _ = keys.send(Msg::InputClosed);
    });
    let mut app = App::new(api, tx);
    app.start();
    let mut title = String::new();
    loop {
        terminal.draw(|canvas| crate::view::draw(&mut app, canvas))?;
        let drawn = Instant::now();
        let wanted = app.tab().map_or_else(
            || "nanocloud".to_owned(),
            |tab| format!("nanocloud · {}", tab.title()),
        );
        if wanted != title {
            let _ = terminal.set_window_title(&wanted);
            title = wanted;
        }
        if let Some(text) = app.copy.take() {
            match terminal.copy(&text) {
                Ok(()) => app.say("copied the last reply", false),
                Err(error) => app.say(format!("copy failed: {error}"), true),
            }
            continue;
        }
        if app.quit {
            break;
        }
        let mut redraw = false;
        while !redraw {
            let wait = app.animating();
            nanocode_sync::select! {
                Some(msg) = rx.recv() => {
                    app.handle(msg);
                    while let Ok(msg) = rx.try_recv() {
                        app.handle(msg);
                    }
                    redraw = true;
                }
                _ = sleep(wait.unwrap_or(LABEL_TICK)), if wait.is_some() => {
                    if app.ticking && drawn.elapsed() >= LABEL_TICK {
                        redraw = true;
                    } else {
                        let frame = app.spinner.frame(Instant::now());
                        let _ = terminal.animate(frame)?;
                    }
                }
                else => break,
            }
        }
    }
    reader.abort();
    for tab in &mut app.tabs {
        tab.close();
    }
    terminal.close(&[])
}
