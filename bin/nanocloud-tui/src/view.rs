use std::time::Instant;

use nanocode_tui::spinner::elapsed_label;
use nanocode_tui::terminal::Canvas;
use nanocode_tui::ui::buffer::Buffer;
use nanocode_tui::ui::layout::{Position, Rect};
use nanocode_tui::ui::style::{Color, Modifier, Style};
use nanocode_tui::ui::text::{Line, Span};
use nanocode_tui::unicode::char_width;

use crate::api::Automation;
use crate::app::{
    App, BACKENDS, Home, Link, Load, Mode, Overlay, Pane, Row, SECTIONS, Tab, now_ms,
};
use crate::model::{needs_you, running, title_of};

const TAB_TITLE_WIDTH: usize = 24;
const COMPOSER_SHARE: u16 = 3;
const PREVIEW_SHARE: u16 = 2;
const HELP: [(&str, &str); 23] = [
    ("Home", ""),
    ("j k  ctrl+d ctrl+u  gg G", "move"),
    ("] [", "next or previous section"),
    ("enter o", "open the session in a tab"),
    ("n", "new session (tab picks claude or codex)"),
    ("h", "list hands and whether they are online"),
    (
        "shift+tab",
        "in a new session, pick the hand (hosted or an online one)",
    ),
    ("p", "preview beside the list"),
    ("v", "review the session's file edits"),
    ("/", "filter by title"),
    (
        "tab",
        "sessions, automations or hands (enter opens its session, r runs it now, p pauses or resumes)",
    ),
    ("ctrl+r", "reload"),
    (
        "l",
        "set the bearer token, for a server behind an auth proxy",
    ),
    ("Session", ""),
    ("esc", "INSERT to VIEW; in VIEW stops the running turn"),
    (
        "enter",
        "send; while a turn runs it queues as the next turn",
    ),
    ("shift+enter ctrl+j", "new line"),
    ("i a", "back to INSERT"),
    ("j k ctrl+d ctrl+u gg G", "scroll"),
    ("enter o ctrl+o  m", "expand tool runs, cycle tool display"),
    ("yy  v", "copy the last reply, review changes"),
    ("/stop /review /home /close /claude /codex", "commands"),
    (
        "alt+1..9 ctrl+pgup ctrl+pgdn gt gT ctrl+w q",
        "tabs: home is alt+1; close; q goes home",
    ),
];

fn width(text: &str) -> usize {
    text.chars().map(cells).sum()
}

fn cells(letter: char) -> usize {
    char_width(letter).unwrap_or(0)
}

fn clip(text: &str, max: usize) -> String {
    if width(text) <= max {
        return text.to_owned();
    }
    let mut out = String::new();
    let mut used = 0;
    for letter in text.chars() {
        let next = cells(letter);
        if used + next + 1 > max {
            break;
        }
        used += next;
        out.push(letter);
    }
    out.push('…');
    out
}

fn age(ms: i64) -> String {
    if ms <= 0 {
        return String::new();
    }
    let seconds = (now_ms() - ms).max(0) / 1000;
    match seconds {
        0..60 => "now".to_owned(),
        60..3600 => format!("{}m", seconds / 60),
        3600..86400 => format!("{}h", seconds / 3600),
        _ => format!("{}d", seconds / 86400),
    }
}

struct Paint<'a, 'b> {
    canvas: &'a mut Canvas<'b>,
    frame: &'static str,
    spinning: bool,
}

impl Paint<'_, '_> {
    fn buffer(&mut self) -> &mut Buffer {
        self.canvas.buffer_mut()
    }

    fn text(&mut self, x: u16, y: u16, text: &str, max: u16, style: Style) -> u16 {
        self.buffer()
            .set_stringn(x, y, text, usize::from(max), style)
            .0
    }

    fn line(&mut self, x: u16, y: u16, line: &Line<'_>, max: u16) -> u16 {
        self.buffer().set_line(x, y, line, max).0
    }

    fn spin(&mut self, x: u16, y: u16, style: Style) -> u16 {
        let frame = self.frame;
        self.canvas.spinner(Position::new(x, y));
        self.spinning = true;
        self.text(x, y, frame, 2, style)
    }

    fn clear(&mut self, area: Rect) {
        let blank = " ".repeat(usize::from(area.width));
        for y in area.top()..area.bottom() {
            self.buffer().set_string(area.x, y, &blank, Style::new());
        }
    }
}

pub fn draw(app: &mut App, canvas: &mut Canvas<'_>) {
    let area = canvas.area();
    app.spinning = false;
    app.ticking = false;
    app.page = usize::from(area.height.saturating_sub(6)).max(1);
    if area.height < 4 || area.width < 20 {
        return;
    }
    let frame = app.spinner.frame(Instant::now());
    let mut paint = Paint {
        canvas,
        frame,
        spinning: false,
    };
    tabs(app, &mut paint, Rect::new(0, 0, area.width, 1));
    let body = Rect::new(0, 1, area.width, area.height - 2);
    let footer = Rect::new(0, area.height - 1, area.width, 1);
    let mut cursor = None;
    match app.active {
        None => match app.home.pane {
            Pane::Sessions => sessions(app, &mut paint, body),
            Pane::Automations => automations(app, &mut paint, body),
            Pane::Hands => hands(app, &mut paint, body),
        },
        Some(index) => cursor = thread(app, index, &mut paint, body),
    }
    hints(app, &mut paint, footer);
    match &app.overlay {
        Some(Overlay::Help) => help(app, &mut paint, area),
        Some(Overlay::SignIn {
            token,
            error,
            checking,
        }) => {
            let (token, error, checking) = (token.chars().count(), error.clone(), *checking);
            cursor = Some(sign_in(
                app,
                &mut paint,
                area,
                token,
                error.as_deref(),
                checking,
            ));
        }
        None => {}
    }
    app.spinning = paint.spinning;
    if let Some(position) = cursor {
        paint.canvas.set_cursor_position(position);
    }
}

fn tabs(app: &App, paint: &mut Paint<'_, '_>, area: Rect) {
    let muted = Style::new().fg(app.theme.muted());
    let active = Style::new()
        .fg(app.theme.text())
        .add_modifier(Modifier::REVERSED);
    let mut x = area.x;
    let home = if app.active.is_none() { active } else { muted };
    x = paint.text(x, area.y, " home ", area.width, home);
    for (index, tab) in app.tabs.iter().enumerate() {
        if x >= area.right() {
            break;
        }
        let style = if app.active == Some(index) {
            active
        } else {
            muted
        };
        x = paint.text(x, area.y, "│", area.right() - x, muted);
        x = paint.text(x, area.y, " ", area.right().saturating_sub(x), style);
        if tab.running() && x + 2 < area.right() {
            x = paint.spin(x, area.y, style.fg(app.theme.accent()));
            x = paint.text(x, area.y, " ", area.right() - x, style);
        }
        let title = clip(&tab.title(), TAB_TITLE_WIDTH);
        x = paint.text(
            x,
            area.y,
            &format!("{title} "),
            area.right().saturating_sub(x),
            style,
        );
    }
    let who = if app.signed_out {
        "refused · l sets a token".to_owned()
    } else {
        format!(
            "{} · {} · {} req",
            app.api.scope(),
            app.api.base(),
            app.api.sent()
        )
    };
    let room = usize::from(area.right().saturating_sub(x + 1));
    let who = clip(&who, room);
    let start = area
        .right()
        .saturating_sub(u16::try_from(width(&who)).unwrap_or(0) + 1);
    if start > x {
        let style = if app.signed_out {
            Style::new().fg(Color::Yellow)
        } else {
            muted
        };
        paint.text(start, area.y, &who, area.right() - start, style);
    }
}

fn pane_title(app: &App, paint: &mut Paint<'_, '_>, area: Rect) {
    let on = Style::new()
        .fg(app.theme.accent())
        .add_modifier(Modifier::BOLD);
    let off = Style::new().fg(app.theme.muted());
    let (sessions, automations, hands) = match app.home.pane {
        Pane::Sessions => (on, off, off),
        Pane::Automations => (off, on, off),
        Pane::Hands => (off, off, on),
    };
    let mut x = paint.text(area.x + 1, area.y, "Sessions", area.width, sessions);
    x = paint.text(x, area.y, "   ", area.right().saturating_sub(x), off);
    x = paint.text(
        x,
        area.y,
        "Automations",
        area.right().saturating_sub(x),
        automations,
    );
    x = paint.text(x, area.y, "   ", area.right().saturating_sub(x), off);
    x = paint.text(x, area.y, "Hands", area.right().saturating_sub(x), hands);
    if let Some(filter) = &app.home.filter
        && app.home.pane == Pane::Sessions
    {
        let caret = if app.home.filtering { "▏" } else { "" };
        paint.text(
            x + 3,
            area.y,
            &format!("/{filter}{caret}"),
            area.right().saturating_sub(x + 3),
            Style::new().fg(app.theme.text()),
        );
    }
}

fn sessions(app: &mut App, paint: &mut Paint<'_, '_>, area: Rect) {
    pane_title(app, paint, Rect::new(area.x, area.y, area.width, 1));
    let list_width = if app.home.preview {
        area.width - area.width / PREVIEW_SHARE
    } else {
        area.width
    };
    let list = Rect::new(
        area.x,
        area.y + 2,
        list_width,
        area.height.saturating_sub(2),
    );
    if app.home.preview {
        let side = Rect::new(list_width, area.y + 2, area.width - list_width, list.height);
        preview(app, paint, side);
    }
    let muted = Style::new().fg(app.theme.muted());
    if let Some(error) = &app.home.error {
        paint.text(
            list.x + 1,
            list.y,
            &format!("could not load sessions: {error}"),
            list.width,
            Style::new().fg(Color::Red),
        );
        return;
    }
    if app.home.rows.is_empty() {
        let text = if app.home.loaded.is_none() {
            "loading sessions…"
        } else if app.home.filter.is_some() {
            "no session matches the filter"
        } else {
            "no sessions yet: n starts one"
        };
        paint.text(list.x + 1, list.y, text, list.width, muted);
        return;
    }
    let height = usize::from(list.height);
    if app.home.selected < app.home.scroll {
        app.home.scroll = app.home.selected.saturating_sub(1);
    }
    if app.home.selected >= app.home.scroll + height {
        app.home.scroll = app.home.selected + 1 - height;
    }
    let scroll = app.home.scroll;
    let end = (scroll + height).min(app.home.rows.len());
    for (offset, row) in app.home.rows[scroll..end].iter().enumerate() {
        let y = list.y + u16::try_from(offset).unwrap_or(0);
        match *row {
            Row::Header(section, count) => {
                let x = paint.text(
                    list.x + 1,
                    y,
                    SECTIONS[section],
                    list.width,
                    Style::new()
                        .fg(app.theme.text())
                        .add_modifier(Modifier::BOLD),
                );
                paint.text(
                    x + 1,
                    y,
                    &count.to_string(),
                    list.width.saturating_sub(x + 1),
                    muted,
                );
            }
            Row::Session(index) => {
                let session = &app.home.sessions[index];
                let selected = scroll + offset == app.home.selected;
                if selected {
                    paint.text(list.x, y, "▌", 1, Style::new().fg(app.theme.accent()));
                }
                let x = if running(&session.state) {
                    paint.spin(list.x + 2, y, Style::new().fg(app.theme.accent()))
                } else if needs_you(&session.state) {
                    paint.text(list.x + 2, y, "●", 1, Style::new().fg(Color::Yellow))
                } else {
                    list.x + 3
                };
                let hand = session
                    .hand
                    .as_deref()
                    .map(|id| hand_name(&app.home, id))
                    .unwrap_or_default();
                let meta = [
                    session.backend.as_str(),
                    session.model.as_str(),
                    hand.as_str(),
                ]
                .into_iter()
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join(" · ");
                let meta = format!("{meta}  {:>3}", age(session.created_ms));
                let meta_width = u16::try_from(width(&meta)).unwrap_or(0);
                let title_room = list.right().saturating_sub(x + 2 + meta_width + 2);
                let untitled;
                let title = if session.title.is_empty() {
                    untitled = format!(
                        "{} turn{} · {}",
                        session.turns,
                        if session.turns == 1 { "" } else { "s" },
                        crate::app::short(&session.id)
                    );
                    &untitled
                } else {
                    &session.title
                };
                let style = if selected {
                    Style::new()
                        .fg(app.theme.text())
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::new().fg(app.theme.text())
                };
                paint.text(
                    x + 1,
                    y,
                    &clip(title, usize::from(title_room)),
                    title_room,
                    style,
                );
                let meta_x = list.right().saturating_sub(meta_width + 1);
                if meta_x > x + 2 {
                    paint.text(meta_x, y, &meta, meta_width, muted);
                }
            }
        }
    }
}

fn preview(app: &mut App, paint: &mut Paint<'_, '_>, area: Rect) {
    let border = Style::new().fg(app.theme.border());
    for y in area.top()..area.bottom() {
        paint.text(area.x, y, "│", 1, border);
    }
    let inner = Rect::new(
        area.x + 2,
        area.y,
        area.width.saturating_sub(3),
        area.height,
    );
    let selected = app.selected_session().map(|session| session.id.clone());
    let theme = app.theme.clone();
    match (&mut app.home.previewed, selected) {
        (Some(previewed), Some(selected)) if previewed.id == selected => {
            let frame = paint.frame;
            previewed
                .transcript
                .render(inner, paint.buffer(), &theme, frame);
        }
        _ => {
            paint.text(
                inner.x,
                inner.y,
                "loading preview…",
                inner.width,
                Style::new().fg(theme.muted()),
            );
        }
    }
}

fn hand_name(home: &Home, id: &str) -> String {
    home.hands
        .iter()
        .flatten()
        .find(|hand| hand.id == id)
        .map_or_else(
            || crate::app::short(id).to_owned(),
            |hand| hand.name.clone(),
        )
}

fn hands(app: &mut App, paint: &mut Paint<'_, '_>, area: Rect) {
    pane_title(app, paint, Rect::new(area.x, area.y, area.width, 1));
    let muted = Style::new().fg(app.theme.muted());
    let list = Rect::new(
        area.x,
        area.y + 2,
        area.width,
        area.height.saturating_sub(2),
    );
    let Some(items) = &app.home.hands else {
        paint.text(list.x + 1, list.y, "loading hands…", list.width, muted);
        return;
    };
    if items.is_empty() {
        paint.text(list.x + 1, list.y, "no hands", list.width, muted);
        return;
    }
    let height = usize::from(list.height);
    let first = (app.home.hand + 1).saturating_sub(height);
    for (offset, hand) in items.iter().enumerate().skip(first).take(height) {
        let y = list.y + u16::try_from(offset - first).unwrap_or(0);
        let selected = offset == app.home.hand;
        if selected {
            paint.text(list.x, y, "▌", 1, Style::new().fg(app.theme.accent()));
        }
        let dot = if hand.online {
            Style::new().fg(Color::Green)
        } else {
            muted
        };
        paint.text(list.x + 2, y, "●", 1, dot);
        let name = if selected {
            Style::new()
                .fg(app.theme.text())
                .add_modifier(Modifier::BOLD)
        } else {
            Style::new().fg(app.theme.text())
        };
        let x = paint.text(list.x + 4, y, &clip(&hand.name, 20), 20, name);
        let state = if hand.online {
            "online".to_owned()
        } else {
            format!("offline {}", age(hand.seen_ms))
                .trim_end()
                .to_owned()
        };
        let meta = [
            hand.kind.as_str(),
            hand.os.as_str(),
            state.as_str(),
            hand.directory.as_str(),
        ]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" · ");
        let room = list.right().saturating_sub(x + 3);
        paint.text(x + 2, y, &clip(&meta, usize::from(room)), room, muted);
    }
}

fn automations(app: &mut App, paint: &mut Paint<'_, '_>, area: Rect) {
    pane_title(app, paint, Rect::new(area.x, area.y, area.width, 1));
    let muted = Style::new().fg(app.theme.muted());
    let list = Rect::new(
        area.x,
        area.y + 2,
        area.width / 2,
        area.height.saturating_sub(2),
    );
    let side = Rect::new(
        list.right() + 1,
        list.y,
        area.width - list.width - 1,
        list.height,
    );
    let Some(items) = &app.home.automations else {
        paint.text(
            list.x + 1,
            list.y,
            "loading automations…",
            list.width,
            muted,
        );
        return;
    };
    if items.is_empty() {
        paint.text(list.x + 1, list.y, "no automations", list.width, muted);
        return;
    }
    let height = usize::from(list.height);
    let first = (app.home.automation + 1).saturating_sub(height);
    for (offset, automation) in items.iter().enumerate().skip(first).take(height) {
        let y = list.y + u16::try_from(offset - first).unwrap_or(0);
        let selected = offset == app.home.automation;
        if selected {
            paint.text(list.x, y, "▌", 1, Style::new().fg(app.theme.accent()));
        }
        let cron = if automation.cron.is_empty() {
            "webhook"
        } else {
            automation.cron.as_str()
        };
        let x = paint.text(list.x + 2, y, &clip(cron, 12), 12, muted);
        let right = if automation.paused {
            "paused".to_owned()
        } else {
            next_run(automation).unwrap_or_default()
        };
        let right_width = u16::try_from(width(&right)).unwrap_or(0);
        let room = list.right().saturating_sub(x + 1 + right_width + 2);
        let style = if selected {
            Style::new()
                .fg(app.theme.text())
                .add_modifier(Modifier::BOLD)
        } else {
            Style::new().fg(app.theme.text())
        };
        paint.text(
            x + 1,
            y,
            &clip(&title_of(&automation.prompt), usize::from(room)),
            room,
            style,
        );
        let right_x = list.right().saturating_sub(right_width + 1);
        if right_x > x + 2 {
            paint.text(right_x, y, &right, right_width, muted);
        }
    }
    let border = Style::new().fg(app.theme.border());
    for y in side.top()..side.bottom() {
        paint.text(side.x.saturating_sub(1), y, "│", 1, border);
    }
    let Some(automation) = app.selected_automation() else {
        return;
    };
    let text = Style::new().fg(app.theme.text());
    let mut y = side.y;
    let mut facts = vec![schedule(automation)];
    if automation.paused {
        facts.push("paused".to_owned());
    } else {
        facts.extend(next_run(automation));
    }
    if let Some(run) = &automation.last_run {
        facts.push(format!("last run {} {}", age(run.fired_at_ms), run.outcome));
    }
    paint.text(side.x + 1, y, &facts.join(" · "), side.width, muted);
    y += 1;
    let known = app
        .home
        .sessions
        .iter()
        .find(|session| session.id == automation.session);
    let session = match known {
        Some(session) => format!(
            "session {} · {} · {} turn{}",
            crate::app::short(&automation.session),
            if session.state.is_empty() {
                "idle"
            } else {
                session.state.as_str()
            },
            session.turns,
            if session.turns == 1 { "" } else { "s" }
        ),
        None => format!("session {}", crate::app::short(&automation.session)),
    };
    paint.text(side.x + 1, y, &session, side.width, muted);
    y += 2;
    let room = usize::from(side.width.saturating_sub(2));
    for line in automation.prompt.lines() {
        if y >= side.bottom() {
            break;
        }
        paint.text(side.x + 1, y, &clip(line, room), side.width, text);
        y += 1;
    }
    let runs = app
        .home
        .runs
        .as_ref()
        .filter(|(id, _)| *id == automation.id)
        .map(|(_, runs)| runs.as_slice());
    let Some(runs) = runs else {
        return;
    };
    y += 1;
    if y >= side.bottom() {
        return;
    }
    let heading = if runs.is_empty() {
        "no runs yet".to_owned()
    } else {
        format!("Runs · {}", runs.len())
    };
    paint.text(side.x + 1, y, &heading, side.width, muted);
    y += 1;
    for run in runs {
        if y >= side.bottom() {
            break;
        }
        let mut line = format!(
            "{:>4} · turn {} · {} · {}",
            age(run.fired_at_ms),
            run.turn,
            run.origin,
            run.outcome
        );
        if !run.error.is_empty() {
            line.push_str(" · ");
            line.push_str(&run.error);
        }
        let style = if run.outcome == "failed" {
            Style::new().fg(Color::Red)
        } else {
            text
        };
        paint.text(side.x + 1, y, &clip(&line, room), side.width, style);
        y += 1;
    }
}

fn schedule(automation: &Automation) -> String {
    if automation.cron.is_empty() {
        "webhook only".to_owned()
    } else {
        format!("{} UTC", automation.cron)
    }
}

fn next_run(automation: &Automation) -> Option<String> {
    if automation.cron.is_empty() {
        return None;
    }
    automation.next_ms.map(|next| {
        let minutes = (next - now_ms()).max(0) / 60_000;
        format!("next in {minutes}m")
    })
}

fn thread(app: &mut App, index: usize, paint: &mut Paint<'_, '_>, area: Rect) -> Option<Position> {
    let theme = app.theme.clone();
    let muted = Style::new().fg(theme.muted());
    let overlay = app.overlay.is_some();
    let tab: &mut Tab = &mut app.tabs[index];
    if let Some(review) = &mut tab.review {
        let header = format!(
            " Review · {} file{} edited by the agent's edit tools · j/k scroll · r rebuild · esc close",
            review.files,
            if review.files == 1 { "" } else { "s" }
        );
        paint.text(
            area.x,
            area.y,
            &header,
            area.width,
            Style::new().fg(theme.text()).add_modifier(Modifier::BOLD),
        );
        let body = Rect::new(
            area.x,
            area.y + 1,
            area.width,
            area.height.saturating_sub(1),
        );
        if review.width != body.width {
            review.lines = nanocode_tui::diff::render(&review.source, body.width, &theme);
            review.width = body.width;
        }
        if review.lines.is_empty() {
            paint.text(
                body.x + 1,
                body.y + 1,
                "no file edits in this session yet",
                body.width,
                muted,
            );
            return None;
        }
        let height = usize::from(body.height);
        review.scroll = review.scroll.min(review.lines.len().saturating_sub(height));
        for (offset, line) in review
            .lines
            .iter()
            .skip(review.scroll)
            .take(height)
            .enumerate()
        {
            let y = body.y + u16::try_from(offset).unwrap_or(0);
            paint.line(body.x, y, line, body.width);
        }
        return None;
    }
    let draft = tab.id.is_none();
    let composer_height = tab
        .composer
        .height(area.width.saturating_sub(2))
        .clamp(1, (area.height / COMPOSER_SHARE).max(1));
    let status_y = area.bottom().saturating_sub(composer_height + 1);
    let transcript = Rect::new(area.x, area.y, area.width, status_y.saturating_sub(area.y));
    match &tab.load {
        Load::Loading => {
            paint.text(
                transcript.x + 1,
                transcript.y + 1,
                "loading session…",
                transcript.width,
                muted,
            );
        }
        Load::Failed(error) => {
            paint.text(
                transcript.x + 1,
                transcript.y + 1,
                &format!("could not load the session: {error}"),
                transcript.width,
                Style::new().fg(Color::Red),
            );
        }
        Load::Ready if draft && tab.log.transcript.is_empty() => {
            let lines = [
                "New session".to_owned(),
                String::new(),
                format!(
                    "backend: {}   (tab switches, or /claude /codex)",
                    BACKENDS
                        .iter()
                        .enumerate()
                        .map(|(index, backend)| if index == tab.backend {
                            format!("[{backend}]")
                        } else {
                            (*backend).to_owned()
                        })
                        .collect::<Vec<_>>()
                        .join(" ")
                ),
                format!(
                    "hand: {}   (shift+tab cycles hosted and online hands)",
                    tab.hand
                        .as_deref()
                        .map_or_else(|| "hosted".to_owned(), |id| hand_name(&app.home, id))
                ),
                "Type the task below; enter starts the session.".to_owned(),
            ];
            for (offset, line) in lines.iter().enumerate() {
                let y = transcript.y + 1 + u16::try_from(offset).unwrap_or(0);
                let style = if offset == 0 {
                    Style::new().fg(theme.text()).add_modifier(Modifier::BOLD)
                } else {
                    muted
                };
                paint.text(
                    transcript.x + 2,
                    y,
                    line,
                    transcript.width.saturating_sub(2),
                    style,
                );
            }
        }
        Load::Ready => {
            let frame = paint.frame;
            tab.log
                .transcript
                .render(transcript, paint.buffer(), &theme, frame);
            let cells = tab.log.transcript.spinner_cells().to_vec();
            for cell in cells {
                paint.canvas.spinner(cell);
                paint.spinning = true;
            }
            if tab.log.transcript.clock_deadline().is_some() {
                app.ticking = true;
            }
        }
    }
    let tab: &Tab = &app.tabs[index];
    let status = Rect::new(area.x, status_y, area.width, 1);
    paint.clear(status);
    let mut x = status.x + 1;
    if tab.running() {
        x = paint.spin(x, status.y, Style::new().fg(theme.accent()));
        let elapsed = tab
            .log
            .turn_started
            .map(|started| elapsed_label(started.elapsed()))
            .unwrap_or_default();
        let label = if tab.stopping {
            format!(" stopping {elapsed}")
        } else {
            format!(" working {elapsed}")
        };
        x = paint.text(
            x,
            status.y,
            &label,
            status.right().saturating_sub(x),
            Style::new().fg(theme.accent()),
        );
        app.ticking = true;
    }
    let link = match &tab.link {
        Link::Retrying(after, error) => Some((
            format!("reconnecting in {}s: {error}", after.as_secs()),
            Color::Yellow,
        )),
        Link::Gone(error) => Some((format!("session gone: {error}"), Color::Red)),
        Link::SignedOut => Some(("signed out: l on home signs in".to_owned(), Color::Yellow)),
        Link::Connecting => Some(("connecting…".to_owned(), theme.muted())),
        Link::Idle | Link::Live => None,
    };
    if let Some((text, color)) = link {
        x = paint.text(
            x + 2,
            status.y,
            &text,
            status.right().saturating_sub(x + 2),
            Style::new().fg(color),
        );
    }
    if !tab.queued.is_empty() {
        paint.text(
            x + 2,
            status.y,
            &format!("{} queued", tab.queued.len()),
            status.right().saturating_sub(x + 2),
            muted,
        );
    }
    let backend = if draft {
        BACKENDS[tab.backend]
    } else {
        tab.session.backend.as_str()
    };
    let mode = match tab.mode {
        Mode::Insert => "INSERT",
        Mode::View => "VIEW",
    };
    let hand = if draft {
        tab.hand.as_deref().map(|id| hand_name(&app.home, id))
    } else {
        tab.session
            .hand
            .as_deref()
            .map(|id| hand_name(&app.home, id))
    }
    .unwrap_or_default();
    let right = [
        backend,
        tab.session.model.as_str(),
        hand.as_str(),
        tab.state(),
        mode,
    ]
    .into_iter()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join(" · ");
    let right_width = u16::try_from(width(&right)).unwrap_or(0);
    let right_x = status.right().saturating_sub(right_width + 1);
    if right_x > x + 2 {
        paint.text(right_x, status.y, &right, right_width, muted);
    }
    let composer = Rect::new(
        area.x + 1,
        status_y + 1,
        area.width.saturating_sub(2),
        composer_height,
    );
    paint.clear(Rect::new(area.x, composer.y, area.width, composer.height));
    let active = tab.mode == Mode::Insert && !overlay;
    paint.text(
        area.x,
        composer.y,
        "›",
        1,
        Style::new().fg(if active {
            theme.accent()
        } else {
            theme.muted()
        }),
    );
    let tab: &Tab = &app.tabs[index];
    tab.composer
        .render(composer, paint.buffer(), &theme, active)
        .filter(|_| active)
}

fn hints(app: &App, paint: &mut Paint<'_, '_>, area: Rect) {
    paint.clear(area);
    if let Some((text, error)) = &app.status {
        let style = if *error {
            Style::new().fg(Color::Red)
        } else {
            Style::new().fg(app.theme.accent())
        };
        paint.text(
            area.x + 1,
            area.y,
            text,
            area.width.saturating_sub(1),
            style,
        );
        return;
    }
    let text = match app.tab() {
        None if app.home.filtering => "type to filter · enter keeps it · esc clears",
        None if app.home.pane == Pane::Hands => {
            "j/k move · ctrl+r reload · tab sessions · h back · n new · ? help"
        }
        None if app.home.pane == Pane::Automations => {
            "j/k move · enter opens its session · r run now · p pause · ctrl+r reload · tab sessions · ? help"
        }
        None => {
            "j/k move · enter open · n new · p preview · v review · / filter · tab automations · ? help · q quit"
        }
        Some(tab) if tab.review.is_some() => {
            "j/k scroll · ctrl+d/u page · gg/G · r rebuild · esc close"
        }
        Some(tab) if tab.mode == Mode::Insert => {
            "enter send · shift+enter newline · esc VIEW · ctrl+c clear/stop · alt+1 home"
        }
        Some(_) => {
            "j/k scroll · enter/ctrl+o expand · yy copy · v review · esc stop · i insert · q home · ? help"
        }
    };
    paint.text(
        area.x + 1,
        area.y,
        text,
        area.width.saturating_sub(1),
        Style::new().fg(app.theme.muted()),
    );
}

fn boxed(
    app: &App,
    paint: &mut Paint<'_, '_>,
    area: Rect,
    width: u16,
    height: u16,
    title: &str,
) -> Rect {
    let width = width.min(area.width.saturating_sub(2));
    let height = height.min(area.height.saturating_sub(2));
    let x = area.x + (area.width - width) / 2;
    let y = area.y + (area.height - height) / 2;
    let outer = Rect::new(x, y, width, height);
    paint.clear(outer);
    let border = Style::new().fg(app.theme.border());
    let inner_width = usize::from(width.saturating_sub(2));
    let top = format!(
        "╭ {title} {}╮",
        "─".repeat(inner_width.saturating_sub(width_of(title) + 2))
    );
    paint.text(x, y, &top, width, border);
    for row in y + 1..y + height - 1 {
        paint.text(x, row, "│", 1, border);
        paint.text(x + width - 1, row, "│", 1, border);
    }
    paint.text(
        x,
        y + height - 1,
        &format!("╰{}╯", "─".repeat(inner_width)),
        width,
        border,
    );
    Rect::new(
        x + 2,
        y + 1,
        width.saturating_sub(4),
        height.saturating_sub(2),
    )
}

fn width_of(text: &str) -> usize {
    width(text)
}

fn help(app: &App, paint: &mut Paint<'_, '_>, area: Rect) {
    let height = u16::try_from(HELP.len() + 2).unwrap_or(u16::MAX);
    let key_width = HELP.iter().map(|(key, _)| width(key)).max().unwrap_or(0) + 2;
    let what_width = HELP.iter().map(|(_, what)| width(what)).max().unwrap_or(0);
    let box_width = u16::try_from(key_width + what_width + 4).unwrap_or(u16::MAX);
    let inner = boxed(app, paint, area, box_width, height, "keys");
    for (offset, (key, what)) in HELP.iter().enumerate().take(usize::from(inner.height)) {
        let y = inner.y + u16::try_from(offset).unwrap_or(0);
        if what.is_empty() {
            paint.text(
                inner.x,
                y,
                key,
                inner.width,
                Style::new()
                    .fg(app.theme.accent())
                    .add_modifier(Modifier::BOLD),
            );
            continue;
        }
        let line = Line::from(vec![
            Span::styled(
                format!("{key:<key_width$}"),
                Style::new().fg(app.theme.text()),
            ),
            Span::styled((*what).to_owned(), Style::new().fg(app.theme.muted())),
        ]);
        paint.line(inner.x, y, &line, inner.width);
    }
}

fn sign_in(
    app: &App,
    paint: &mut Paint<'_, '_>,
    area: Rect,
    token: usize,
    error: Option<&str>,
    checking: bool,
) -> Position {
    let inner = boxed(app, paint, area, 72, 8, "sign in");
    let muted = Style::new().fg(app.theme.muted());
    paint.text(
        inner.x,
        inner.y,
        &format!("Paste a bearer token for {}", app.api.base()),
        inner.width,
        Style::new().fg(app.theme.text()),
    );
    let masked = "•".repeat(token.min(usize::from(inner.width.saturating_sub(2))));
    let end = paint.text(
        inner.x,
        inner.y + 2,
        &format!("› {masked}"),
        inner.width,
        Style::new().fg(app.theme.text()),
    );
    let note = if checking {
        ("checking…", muted)
    } else {
        (
            "enter verifies and saves · ctrl+u clears · esc cancels",
            muted,
        )
    };
    paint.text(inner.x, inner.y + 4, note.0, inner.width, note.1);
    if let Some(error) = error {
        paint.text(
            inner.x,
            inner.y + 5,
            error,
            inner.width,
            Style::new().fg(Color::Red),
        );
    }
    Position::new(end, inner.y + 2)
}
