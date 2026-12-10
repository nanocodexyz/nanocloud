use std::fmt::Write;

const CONTEXT_LINES: usize = 3;

#[derive(Clone, Copy, Eq, PartialEq)]
enum Edit {
    Keep(usize, usize),
    Remove(usize),
    Add(usize),
}

fn script(before: &[&str], after: &[&str]) -> Vec<Edit> {
    let (n, m) = (before.len(), after.len());
    let max = n + m;
    let offset = max + 1;
    let mut frontier = vec![0usize; 2 * max + 3];
    let mut trace: Vec<Vec<usize>> = Vec::new();
    'search: for depth in 0..=max {
        trace.push(frontier.clone());
        for diagonal in (0..=depth).map(|step| 2 * step) {
            let k = offset + diagonal - depth;
            let mut x =
                if diagonal == 0 || (diagonal != 2 * depth && frontier[k - 1] < frontier[k + 1]) {
                    frontier[k + 1]
                } else {
                    frontier[k - 1] + 1
                };
            let mut y = (x + offset).saturating_sub(k);
            while x < n && y < m && before[x] == after[y] {
                x += 1;
                y += 1;
            }
            frontier[k] = x;
            if x >= n && y >= m {
                break 'search;
            }
        }
    }
    let mut edits = Vec::with_capacity(max);
    let (mut x, mut y) = (n, m);
    for (depth, row) in trace.iter().enumerate().rev() {
        let k = x + offset - y;
        let diagonal = k + depth - offset;
        let down = diagonal == 0 || (diagonal != 2 * depth && row[k - 1] < row[k + 1]);
        let previous_k = if down { k + 1 } else { k - 1 };
        let previous_x = row[previous_k];
        let previous_y = (previous_x + offset).saturating_sub(previous_k);
        while x > previous_x && y > previous_y {
            x -= 1;
            y -= 1;
            edits.push(Edit::Keep(x, y));
        }
        if depth > 0 {
            if down {
                y -= 1;
                edits.push(Edit::Add(y));
            } else {
                x -= 1;
                edits.push(Edit::Remove(x));
            }
        }
    }
    edits.reverse();
    edits
}

pub fn unified(path: &str, before: &str, after: &str) -> String {
    let old: Vec<&str> = before.lines().collect();
    let new: Vec<&str> = after.lines().collect();
    let edits = script(&old, &new);
    let mut out = format!("--- a/{path}\n+++ b/{path}\n");
    let changed: Vec<usize> = edits
        .iter()
        .enumerate()
        .filter(|(_, edit)| !matches!(edit, Edit::Keep(..)))
        .map(|(index, _)| index)
        .collect();
    let mut start = 0;
    while start < changed.len() {
        let mut end = start;
        while end + 1 < changed.len() && changed[end + 1] - changed[end] <= 2 * CONTEXT_LINES + 1 {
            end += 1;
        }
        let first = changed[start].saturating_sub(CONTEXT_LINES);
        let last = (changed[end] + CONTEXT_LINES + 1).min(edits.len());
        let hunk = &edits[first..last];
        let (mut old_start, mut new_start) = (None, None);
        let (mut old_count, mut new_count) = (0, 0);
        let mut body = String::new();
        for edit in hunk {
            match *edit {
                Edit::Keep(x, y) => {
                    old_start.get_or_insert(x);
                    new_start.get_or_insert(y);
                    old_count += 1;
                    new_count += 1;
                    let _ = writeln!(body, " {}", old[x]);
                }
                Edit::Remove(x) => {
                    old_start.get_or_insert(x);
                    old_count += 1;
                    let _ = writeln!(body, "-{}", old[x]);
                }
                Edit::Add(y) => {
                    new_start.get_or_insert(y);
                    new_count += 1;
                    let _ = writeln!(body, "+{}", new[y]);
                }
            }
        }
        let old_line = old_start.map_or(0, |line| line + 1);
        let new_line = new_start.map_or(0, |line| line + 1);
        let _ = writeln!(out, "@@ -{old_line},{old_count} +{new_line},{new_count} @@");
        out.push_str(&body);
        start = end + 1;
    }
    out
}

#[derive(Clone, Debug)]
pub enum Change {
    Snippet {
        path: String,
        before: String,
        after: String,
    },
    Patch(String),
}

const PATCH_FILE_MARKERS: [&str; 3] = ["*** Add File: ", "*** Update File: ", "*** Delete File: "];

fn paths(change: &Change) -> Vec<&str> {
    match change {
        Change::Snippet { path, .. } => vec![path.as_str()],
        Change::Patch(patch) => patch
            .lines()
            .filter_map(|line| {
                PATCH_FILE_MARKERS
                    .iter()
                    .find_map(|marker| line.strip_prefix(marker))
            })
            .map(str::trim)
            .collect(),
    }
}

pub fn files(changes: &[Change]) -> usize {
    let mut seen: Vec<&str> = changes.iter().flat_map(paths).collect();
    seen.sort_unstable();
    seen.dedup();
    seen.len()
}

pub fn source(changes: &[Change]) -> String {
    let mut out = String::new();
    for change in changes {
        match change {
            Change::Snippet {
                path,
                before,
                after,
            } => out.push_str(&unified(path, before, after)),
            Change::Patch(patch) => {
                out.push_str(patch);
                if !patch.ends_with('\n') {
                    out.push('\n');
                }
            }
        }
    }
    out
}
