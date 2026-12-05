//! The federated postman UI's map (decision notes 61, 93 and 97): every postman the UI lists
//! asked at once, their views merged (postmen sharing an id within a federation one, buses by
//! kind, brokers and prefix, trust by name and fingerprint), laid out here, the same picture
//! each time: the brokers a row in the middle, each federation's block above or below it,
//! postmen inside with their deployments, trust between postmen.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use schedr_api::messages::{BusReport, PostmanView, ViewDeployment};
use schedr_api::views::ProblemView;

use crate::deployments::{BusKey, Level, NodePanel};

#[cfg(test)]
mod tests;

/// A postman's box: its name in a larger font (decision note 98, the user).
const POSTMAN_W: u32 = 250;
const POSTMAN_H: u32 = 50;
/// A deployment's box.
const DEPLOYMENT_W: u32 = 170;
const DEPLOYMENT_H: u32 = 28;
/// A bus's label at its line's left end, in the postmen's larger font.
const BUS_LABEL_W: u32 = 270;
/// The space between two buses' lines.
const BUS_GAP: u32 = 52;
/// A broker's band: the room for its label above its lines, and its margin below them.
const BAND_TITLE: u32 = 26;
const BAND_PAD: u32 = 10;
/// A bus's label (its prefix) at its line's left end.
const BUS_PREFIX_H: u32 = 30;
/// An outline's margin around its federations' blocks.
const OUTLINE: u32 = 10;
/// Space between boxes, and around them in a block.
const GAP: u32 = 14;
/// A block's title.
const TITLE: u32 = 24;
/// Between the blocks and the buses' lines.
const ROW_GAP: u32 = 70;
/// A label's characters, at most (the rest in its tooltip).
const LABEL_CHARS: usize = 26;

/// A postman as the UI asked it.
#[derive(Debug, Clone)]
pub struct Asked {
    /// Its name in the UI's config.
    pub name: String,
    /// Its view, or why there is none.
    pub answer: Result<PostmanView, String>,
    /// How long it took.
    pub took: Duration,
}

/// A box on the map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// Its panel's anchor.
    pub anchor: String,
    /// `postman`, `deployment` or `broker`: its CSS class.
    pub kind: &'static str,
    /// Its name, cut to fit.
    pub label: String,
    /// Its second line.
    pub sub: String,
    /// Its whole name and lines.
    pub tooltip: String,
    /// How bad its problems are.
    pub level: Level,
    /// Where it is.
    pub x: u32,
    /// Where it is.
    pub y: u32,
    /// Its width.
    pub width: u32,
    /// Its height.
    pub height: u32,
}

/// A broker's band around its buses' lines (decision note 98), on both pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Band {
    /// Its broker: its kind and brokers, whole (the tooltip).
    pub title: String,
    /// Its label: the title cut to fit (Codex's fourth round: several long broker addresses ran
    /// past the drawing).
    pub label: String,
    /// Where it is.
    pub x: u32,
    /// Where it is.
    pub y: u32,
    /// Its width.
    pub width: u32,
    /// Its height.
    pub height: u32,
}

/// The most characters of a band's label, and the room its text takes: its inset, a character's
/// width at its size (14 px monospace) and the margin after it.
const BAND_LABEL_CHARS: usize = 60;
const BAND_LABEL_INSET: u32 = 12;
const BAND_LABEL_PX: u32 = 9;

/// A band's label for a broker's `title`: cut to its most characters.
pub(crate) fn band_label(title: &str) -> String {
    if title.chars().count() <= BAND_LABEL_CHARS {
        return title.to_owned();
    }
    let mut cut: String = title.chars().take(BAND_LABEL_CHARS - 1).collect();
    cut.push('…');
    cut
}

/// The width a band needs for its `label`: its inset on both sides and the text.
pub(crate) fn band_label_width(label: &str) -> u32 {
    let chars = u32::try_from(label.chars().count()).unwrap_or(u32::MAX);
    chars
        .saturating_mul(BAND_LABEL_PX)
        .saturating_add(2 * BAND_LABEL_INSET)
}

/// A federation's block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    /// The federation.
    pub title: String,
    /// Where it is.
    pub x: u32,
    /// Where it is.
    pub y: u32,
    /// Its width.
    pub width: u32,
    /// Its height.
    pub height: u32,
}

/// A line on the map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    /// Its id, for a warning to highlight it.
    pub id: String,
    /// `bus` (a postman's link to a broker), `wire` (to its deployment) or `trust`: its CSS
    /// class.
    pub kind: &'static str,
    /// Its tooltip.
    pub title: String,
    /// Its SVG path.
    pub path: String,
    /// Marked as warned about.
    pub warned: bool,
    /// Its panel, when it has one (a trust edge's).
    pub anchor: String,
}

/// A warning in the strip above the map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Warning {
    /// An error; a warning otherwise.
    pub error: bool,
    /// What it is.
    pub message: String,
    /// The panel it opens.
    pub anchor: String,
    /// The line it highlights, if any.
    pub line: String,
}

/// A name messages are sent or listened to under, in the list beside the map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameRow {
    /// The name, or a prefix ending with `.`.
    pub name: String,
    /// Its panel's anchor.
    pub anchor: String,
    /// How many deployments listen to it.
    pub listeners: usize,
    /// Taken from outboxes in the last hour.
    pub taken: u64,
    /// Delivered in the last hour.
    pub delivered: u64,
}

/// The map, ready to draw.
#[derive(Debug, Clone, Default)]
pub struct Map {
    /// Its size.
    pub width: u32,
    /// Its size.
    pub height: u32,
    /// The outlines around federations trusting each other both ways (decision note 98).
    pub outlines: Vec<Block>,
    /// The brokers' bands, each holding its buses' lines (decision note 98).
    pub bands: Vec<Band>,
    /// The federations' blocks.
    pub blocks: Vec<Block>,
    /// The lines, drawn under the boxes.
    pub lines: Vec<Line>,
    /// The boxes.
    pub nodes: Vec<Node>,
    /// What the map marks.
    pub warnings: Vec<Warning>,
    /// The names.
    pub names: Vec<NameRow>,
    /// Every panel.
    pub panels: Vec<NodePanel>,
}

/// One postman on the map: its view (the freshest of those sharing its federation and id), or
/// the UI's name for it and why it didn't answer.
#[derive(Debug, Clone)]
struct One {
    name: String,
    view: Option<PostmanView>,
    error: Option<String>,
    took: Duration,
}

impl One {
    fn federation(&self) -> &str {
        self.view.as_ref().map_or("", |v| v.federation.as_str())
    }

    fn anchor(&self) -> String {
        match &self.view {
            Some(v) => format!("map.postman.{}.{}", part(&v.federation), part(&v.id)),
            None => format!("map.postman.unanswered.{}", part(&self.name)),
        }
    }
}

/// A part of an anchor: every character but `A-Z a-z 0-9 _ -` percent-encoded.
fn part(text: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn cut(text: &str) -> String {
    if text.chars().count() <= LABEL_CHARS {
        return text.to_owned();
    }
    let mut cut: String = text.chars().take(LABEL_CHARS - 1).collect();
    cut.push('…');
    cut
}

/// Merges the answers: postmen sharing a federation and id are one, its freshest view kept;
/// one not answering is kept by its name in the UI's config.
fn merged(asked: &[Asked]) -> Vec<One> {
    let mut by_key: BTreeMap<(String, String), One> = BTreeMap::new();
    let mut unanswered = Vec::new();
    for one in asked {
        match &one.answer {
            Ok(view) => {
                let key = (view.federation.clone(), view.id.clone());
                let newer = by_key
                    .get(&key)
                    .is_none_or(|had| had.view.as_ref().map(|v| v.at) < Some(view.at));
                if newer {
                    by_key.insert(
                        key,
                        One {
                            name: one.name.clone(),
                            view: Some(view.clone()),
                            error: None,
                            took: one.took,
                        },
                    );
                }
            }
            Err(error) => unanswered.push(One {
                name: one.name.clone(),
                view: None,
                error: Some(error.clone()),
                took: one.took,
            }),
        }
    }
    by_key.into_values().chain(unanswered).collect()
}

/// Whether the filter's `prefix` covers `name`, by whole segments as `EventNamed(prefix=...)`
/// takes one (Grok's review of M5.4g: `orders` doesn't cover `ordersomething`); empty, all.
fn covers(prefix: &str, name: &str) -> bool {
    prefix.is_empty()
        || name
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || prefix.ends_with('.') || rest.starts_with('.'))
}

/// Whether a listener of `listened` shows under `prefix`: a name the prefix covers, or a
/// prefix of its own covering the filter's (`orders.` under `orders.paid`).
fn listener_under(prefix: &str, listened: &str) -> bool {
    covers(prefix, listened) || (listened.ends_with('.') && covers(listened, prefix))
}

/// Whether a deployment shows under `prefix`: it listens to or sent a name under it.
fn under(prefix: &str, deployment: &ViewDeployment, sent: &BTreeSet<String>) -> bool {
    prefix.is_empty()
        || deployment
            .listening
            .iter()
            .any(|l| listener_under(prefix, &l.listened))
        || sent.iter().any(|name| covers(prefix, name))
}

/// The map of `asked` at `now`, only what is under `prefix` shown; a view older than `stale`
/// is warned about.
#[must_use]
pub fn map(asked: &[Asked], prefix: &str, (now, stale): (jiff::Timestamp, Duration)) -> Map {
    let all = merged(asked);
    let mut map = Map::default();
    // Each postman's deployments shown, and the names each deployment sent.
    let mut shown: Vec<Vec<&ViewDeployment>> = Vec::new();
    for one in &all {
        let deployments = one
            .view
            .as_ref()
            .map(|v| {
                v.deployments
                    .iter()
                    .filter(|d| prefix.is_empty() || under(prefix, d, &sent_by(v, &d.name)))
                    .collect()
            })
            .unwrap_or_default();
        shown.push(deployments);
    }
    // A postman shows when it didn't answer, the filter is off, or a deployment of it shows.
    let visible: Vec<usize> = (0..all.len())
        .filter(|at| all[*at].view.is_none() || prefix.is_empty() || !shown[*at].is_empty())
        .collect();
    let buses = buses_of(&all, &visible);
    lay_out(&mut map, &all, &visible, &shown, &buses);
    warn(&mut map, &all, &visible, (now, stale));
    names(&mut map, &all, (&visible, &shown), prefix);
    // What the page links to is drawn: a warning, a panel, a level only for what the map
    // shows; the filter hides the rest (agy's review of M5.4g: dead links in the strip).
    let drawn: BTreeSet<String> = map
        .nodes
        .iter()
        .map(|n| n.anchor.clone())
        .chain(map.lines.iter().map(|l| l.anchor.clone()))
        .chain(map.names.iter().map(|n| n.anchor.clone()))
        .collect();
    map.warnings.retain(|w| drawn.contains(&w.anchor));
    marked(&mut map);
    panels(&mut map, &all, (&buses, &visible), (prefix, now));
    map.panels.retain(|p| drawn.contains(&p.anchor));
    map
}

/// Each box's colour and each line's mark from the warnings at it, the worst taken: one place
/// for both (agy's review of M5.4g: a postman's own warnings left its box uncoloured). Marked
/// lines are drawn last, on top.
fn marked(map: &mut Map) {
    for node in &mut map.nodes {
        let at: Vec<ProblemView> = map
            .warnings
            .iter()
            .filter(|w| w.anchor == node.anchor)
            .map(|w| ProblemView {
                error: w.error,
                message: w.message.clone(),
            })
            .collect();
        node.level = Level::of(&at);
    }
    for line in &mut map.lines {
        line.warned = map.warnings.iter().any(|w| w.line == line.id);
    }
    map.lines.sort_by_key(|l| l.warned);
}

/// The names `view`'s deployment `name` sent in the last hour.
fn sent_by(view: &PostmanView, name: &str) -> BTreeSet<String> {
    view.counts
        .iter()
        .filter(|c| c.from_deployment.as_deref() == Some(name) && c.taken > 0)
        .map(|c| c.name.clone())
        .collect()
}

/// Every bus of the `visible` postmen once, in order of first appearance.
fn buses_of(all: &[One], visible: &[usize]) -> Vec<(BusKey, BusReport)> {
    let mut buses: Vec<(BusKey, BusReport)> = Vec::new();
    for at in visible {
        for bus in all[*at].view.iter().flat_map(|v| &v.buses) {
            let key = bus_key(bus);
            if !buses.iter().any(|(k, _)| *k == key) {
                buses.push((key, bus.clone()));
            }
        }
    }
    // One broker's buses (its prefixes) side by side, the brokers in the order first seen
    // (decision note 98: a band per broker).
    let mut brokers: Vec<(String, Vec<String>)> = Vec::new();
    for (key, _) in &buses {
        let broker = (key.kind.clone(), key.brokers.clone());
        if !brokers.contains(&broker) {
            brokers.push(broker);
        }
    }
    buses.sort_by_key(|(key, _)| {
        brokers
            .iter()
            .position(|(kind, list)| *kind == key.kind && *list == key.brokers)
    });
    buses
}

/// Each bus's line's offset from the top of the buses' room, each broker's band (its label, its
/// offset and height) and the room's height: a broker's buses one under another in its band, the
/// bands one under another (decision note 98).
fn bus_rows(buses: &[(BusKey, BusReport)]) -> (Vec<u32>, Vec<(String, u32, u32)>, u32) {
    let mut offsets = Vec::with_capacity(buses.len());
    let mut bands: Vec<(String, u32, u32)> = Vec::new();
    let mut at = 0;
    for (i, (key, _)) in buses.iter().enumerate() {
        let new =
            i == 0 || buses[i - 1].0.kind != key.kind || buses[i - 1].0.brokers != key.brokers;
        if new {
            if let Some(band) = bands.last_mut() {
                band.2 = at + BAND_PAD - band.1;
                at += BAND_PAD + GAP;
            }
            bands.push((format!("{} {}", key.kind, key.brokers.join(",")), at, 0));
            at += BAND_TITLE;
        }
        offsets.push(at + BUS_GAP / 2);
        at += BUS_GAP;
    }
    if let Some(band) = bands.last_mut() {
        band.2 = at + BAND_PAD - band.1;
        at += BAND_PAD;
    }
    (offsets, bands, at)
}

fn bus_key(bus: &BusReport) -> BusKey {
    let mut brokers = bus.brokers.clone();
    brokers.sort();
    BusKey {
        kind: bus.kind.clone(),
        brokers,
        prefix: bus.prefix.clone(),
    }
}

fn broker_anchor(at: usize) -> String {
    format!("map.broker.{at}")
}

fn deployment_anchor(one: &One, name: &str) -> String {
    format!("{}.d.{}", one.anchor(), part(name))
}

/// What each answering postman's federation trusts, by name (its own left out).
fn trusts_of(all: &[One]) -> BTreeMap<String, BTreeSet<String>> {
    let mut trusts: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for view in all.iter().filter_map(|o| o.view.as_ref()) {
        trusts.entry(view.federation.clone()).or_default().extend(
            view.peers
                .iter()
                .filter(|p| p.name != view.federation)
                .map(|p| p.name.clone()),
        );
    }
    trusts
}

/// The postmen's federations, in order, a trust group's side by side (decision note 98): each
/// with its visible postmen and its group's place; one not answering in a block of its own at
/// the end.
fn federations(all: &[One], visible: &[usize]) -> Vec<(String, Vec<usize>, Option<usize>)> {
    let groups = crate::trust::groups(&trusts_of(all));
    let mut feds: BTreeMap<(usize, String), Vec<usize>> = BTreeMap::new();
    let mut unanswered = Vec::new();
    for at in visible {
        if all[*at].view.is_some() {
            feds.entry(crate::trust::order_key(&groups, all[*at].federation()))
                .or_default()
                .push(*at);
        } else {
            unanswered.push(*at);
        }
    }
    let mut out: Vec<(String, Vec<usize>, Option<usize>)> = feds
        .into_iter()
        .map(|((group, name), postmen)| (name, postmen, (group < groups.len()).then_some(group)))
        .collect();
    if !unanswered.is_empty() {
        out.push(("not answering".to_owned(), unanswered, None));
    }
    out
}

/// The federations (indexes into `feds`) in runs kept together, a trust group's or one alone,
/// each run in the row above or below the buses that is narrower so far (decision note 98).
fn rows(
    feds: &[(String, Vec<usize>, Option<usize>)],
    block_width: impl Fn(&[usize]) -> u32,
) -> (Vec<Vec<usize>>, Vec<Vec<usize>>) {
    let mut runs: Vec<Vec<usize>> = Vec::new();
    for (i, (_, _, group)) in feds.iter().enumerate() {
        match runs.last_mut() {
            Some(run) if group.is_some() && feds[run[0]].2 == *group => run.push(i),
            _ => runs.push(vec![i]),
        }
    }
    let (mut above, mut below) = (Vec::new(), Vec::new());
    let (mut above_w, mut below_w) = (0, 0);
    for run in runs {
        let width = run
            .iter()
            .map(|i| block_width(&feds[*i].1) + GAP)
            .sum::<u32>()
            + 2 * OUTLINE;
        if above_w <= below_w {
            above_w += width;
            above.push(run);
        } else {
            below_w += width;
            below.push(run);
        }
    }
    (above, below)
}

/// Places the blocks, boxes and lines (decision note 98): each bus a thick line across the map,
/// its label at the left; the federations' blocks above and below them, a trust group's side by
/// side in one row (each group to the narrower row so far) inside its outline; in a block
/// above, each postman at its bottom with its deployments stacked over it, below, at its top
/// with them under it; a wire from each postman to each of its buses.
fn lay_out(
    map: &mut Map,
    all: &[One],
    visible: &[usize],
    shown: &[Vec<&ViewDeployment>],
    buses: &[(BusKey, BusReport)],
) {
    let feds = federations(all, visible);
    let column = POSTMAN_W.max(DEPLOYMENT_W);
    let block_size = |postmen: &[usize]| -> (u32, u32) {
        let count = u32::try_from(postmen.len()).unwrap_or(0).max(1);
        let tallest = postmen
            .iter()
            .map(|at| u32::try_from(shown[*at].len()).unwrap_or(0))
            .max()
            .unwrap_or(0);
        (
            count * (column + GAP) - GAP + 2 * GAP,
            TITLE + GAP + POSTMAN_H + tallest * (DEPLOYMENT_H + GAP / 2) + 2 * GAP,
        )
    };
    let (above, below) = rows(&feds, |postmen| block_size(postmen).0);
    let row_height = |row: &[Vec<usize>]| {
        row.iter()
            .flat_map(|run| run.iter())
            .map(|i| block_size(&feds[*i].1).1)
            .max()
            .unwrap_or(0)
    };
    let top_height = row_height(&above);
    let buses_y = GAP + OUTLINE + top_height + ROW_GAP;
    let (offsets, bands, room) = bus_rows(buses);
    let below_y = buses_y + room.max(BUS_GAP) + ROW_GAP;
    let left = GAP + BUS_LABEL_W + 2 * GAP;
    let mut postman_at: BTreeMap<usize, (u32, u32)> = BTreeMap::new();
    let mut right = left;
    for (row, top) in [(&above, true), (&below, false)] {
        let mut x = left;
        for run in row {
            let first_x = x;
            x += OUTLINE;
            let (mut lowest, mut highest) = (u32::MAX, 0);
            for i in run {
                let (title, postmen, _) = &feds[*i];
                let (width, height) = block_size(postmen);
                let y = if top {
                    GAP + OUTLINE + top_height - height
                } else {
                    below_y
                };
                lowest = lowest.min(y);
                highest = highest.max(y + height);
                map.blocks.push(Block {
                    title: title.clone(),
                    x,
                    y,
                    width,
                    height,
                });
                for (j, at) in postmen.iter().enumerate() {
                    let cx = x + GAP + u32::try_from(j).unwrap_or(0) * (column + GAP);
                    let py = if top {
                        y + height - GAP - POSTMAN_H
                    } else {
                        y + TITLE + GAP
                    };
                    postman_at.insert(*at, (cx, py));
                    place_postman(map, &all[*at], &shown[*at], (cx, py), top);
                }
                x += width + GAP;
            }
            if run.len() > 1 {
                let names: Vec<&str> = run.iter().map(|i| feds[*i].0.as_str()).collect();
                map.outlines.push(Block {
                    title: format!("trust both ways: {}", names.join(", ")),
                    x: first_x,
                    y: lowest - OUTLINE,
                    width: x - GAP + OUTLINE - first_x,
                    height: highest - lowest + 2 * OUTLINE,
                });
            }
            x += OUTLINE + GAP;
        }
        right = right.max(x);
    }
    // As wide as each broker's band label needs too.
    let width = bands
        .iter()
        .map(|(title, _, _)| band_label_width(&band_label(title)))
        .fold(right.max(left + BUS_LABEL_W), u32::max);
    let bus_y: Vec<u32> = offsets.iter().map(|o| buses_y + o).collect();
    for (title, offset, height) in bands {
        map.bands.push(Band {
            label: band_label(&title),
            title,
            x: GAP / 2,
            y: buses_y + offset,
            width: width + GAP / 2,
            height,
        });
    }
    place_buses(map, buses, &bus_y, width);
    bus_wires(map, all, buses, &postman_at, &bus_y);
    map.width = width + GAP;
    map.height = below_y + row_height(&below) + OUTLINE + GAP;
}

/// A postman's box at (`cx`, `py`) and its `shown` deployments stacked away from the brokers
/// (over it in a block `top`, under it otherwise), each wired to it.
fn place_postman(
    map: &mut Map,
    one: &One,
    shown: &[&ViewDeployment],
    (cx, py): (u32, u32),
    top: bool,
) {
    // Its colour, and its deployments', come from their warnings, in `marked`.
    let (label, sub) = match &one.view {
        Some(v) => (v.id.clone(), format!("{} · {}", v.federation, v.version)),
        None => (one.name.clone(), "not answering".to_owned()),
    };
    map.nodes.push(Node {
        anchor: one.anchor(),
        kind: "postman",
        tooltip: format!("{label}\n{sub}"),
        label: cut(&label),
        sub: cut(&sub),
        level: Level::Fine,
        x: cx,
        y: py,
        width: POSTMAN_W,
        height: POSTMAN_H,
    });
    for (j, deployment) in shown.iter().enumerate() {
        let step = u32::try_from(j + 1).unwrap_or(0) * (DEPLOYMENT_H + GAP / 2);
        let dy = if top {
            py - step
        } else {
            py + POSTMAN_H + step - DEPLOYMENT_H
        };
        let dx = cx + (POSTMAN_W - DEPLOYMENT_W) / 2;
        let sub = deployment
            .sender
            .as_deref()
            .map_or_else(|| "sends nothing".to_owned(), |s| format!("sends as {s}"));
        map.nodes.push(Node {
            anchor: deployment_anchor(one, &deployment.name),
            kind: "deployment",
            tooltip: format!("{}\n{sub}", deployment.name),
            label: cut(&deployment.name),
            sub: cut(&sub),
            level: Level::Fine,
            x: dx,
            y: dy,
            width: DEPLOYMENT_W,
            height: DEPLOYMENT_H,
        });
        let (from, to) = if top {
            (dy + DEPLOYMENT_H, py)
        } else {
            (py + POSTMAN_H, dy)
        };
        let mx = cx + POSTMAN_W / 2;
        map.lines.push(Line {
            id: format!("line.wire.{}.{j}", part(&one.anchor())),
            kind: "wire",
            title: format!("{} carries {}'s messages", label, deployment.name),
            path: format!("M{mx} {from} V{to}"),
            warned: false,
            anchor: String::new(),
        });
    }
}

/// Each bus a thick line across the map at its `bus_y`, in its broker's band, from its label
/// (its prefix: the band names the broker) at the left to the map's `width` (decision note 98).
fn place_buses(map: &mut Map, buses: &[(BusKey, BusReport)], bus_y: &[u32], width: u32) {
    for (i, (key, _)) in buses.iter().enumerate() {
        let y = bus_y[i];
        let label = format!("{} {}", key.kind, key.brokers.join(","));
        let prefix = if key.prefix.is_empty() {
            "(no prefix)".to_owned()
        } else {
            key.prefix.clone()
        };
        map.lines.push(Line {
            id: format!("line.busline.{i}"),
            kind: "busline",
            title: key.title(),
            path: format!("M{} {y} H{width}", GAP + BUS_LABEL_W),
            warned: false,
            anchor: broker_anchor(i),
        });
        map.nodes.push(Node {
            anchor: broker_anchor(i),
            kind: "bus",
            tooltip: format!("{label}\nprefix {}", key.prefix),
            label: cut(&prefix),
            sub: String::new(),
            level: Level::Fine,
            x: GAP,
            y: y - BUS_PREFIX_H / 2,
            width: BUS_LABEL_W,
            height: BUS_PREFIX_H,
        });
    }
}

/// A count as a float, exact up to `u32::MAX` (a postman's buses are far fewer).
fn float(n: usize) -> f64 {
    u32::try_from(n).map_or(f64::from(u32::MAX), f64::from)
}

/// Each postman's wire to each of its buses: straight down (or up) from its box to the bus's
/// line, a postman's wires side by side.
fn bus_wires(
    map: &mut Map,
    all: &[One],
    buses: &[(BusKey, BusReport)],
    postman_at: &BTreeMap<usize, (u32, u32)>,
    bus_y: &[u32],
) {
    for (at, (px, py)) in postman_at {
        let Some(view) = &all[*at].view else { continue };
        let mine: Vec<usize> = view
            .buses
            .iter()
            .filter_map(|bus| {
                let key = bus_key(bus);
                buses.iter().position(|(k, _)| *k == key)
            })
            .collect();
        // Side by side about its middle, 10 apart, closer when many wouldn't fit inside its box
        // (Codex's review of decision note 98: they spread past it, then overflowed).
        let room = f64::from(POSTMAN_W - 2 * GAP);
        let count = mine.len();
        let apart = if count > 1 {
            (room / float(count - 1)).min(10.0)
        } else {
            0.0
        };
        let first = f64::from(px + POSTMAN_W / 2) - apart * float(count.saturating_sub(1)) / 2.0;
        for (k, i) in mine.iter().enumerate() {
            let x = first + apart * float(k);
            let by = bus_y[*i];
            let from = if *py < by { py + POSTMAN_H } else { *py };
            map.lines.push(Line {
                id: format!("line.bus.{}.{i}", part(&all[*at].anchor())),
                kind: "bus",
                title: format!("{} on {}", view.id, buses[*i].0.title()),
                path: format!("M{x:.0} {from} V{by}"),
                warned: false,
                anchor: broker_anchor(*i),
            });
        }
    }
}

/// What the map marks: a postman not answering, its counts its own copy's only, a deployment
/// failing, unverified traffic, trust on one side only, a key that isn't the peer's own.
fn warn(map: &mut Map, all: &[One], visible: &[usize], (now, stale): (jiff::Timestamp, Duration)) {
    let mut warnings = Vec::new();
    for at in visible {
        let one = &all[*at];
        let Some(view) = &one.view else {
            warnings.push(Warning {
                error: true,
                message: format!(
                    "postman `{}` doesn't answer: {}",
                    one.name,
                    one.error.clone().unwrap_or_default()
                ),
                anchor: one.anchor(),
                line: String::new(),
            });
            continue;
        };
        // Its rounds stopped: the snapshot it serves is old (Grok's review of M5.4g).
        // Only a time behind ours: a postman whose clock is ahead isn't stopped (agy's second
        // review of M5.4g).
        if let Some(at) = view.at {
            let behind = now.duration_since(at);
            if behind.is_positive() && behind.unsigned_abs() > stale {
                warnings.push(Warning {
                    error: true,
                    message: format!(
                        "postman `{}`'s view is from {} s ago: its rounds have stopped (a call \
                         stuck, or its process hung)",
                        view.id,
                        behind.as_secs()
                    ),
                    anchor: one.anchor(),
                    line: String::new(),
                });
            }
        }
        if view.counted == "own" {
            warnings.push(Warning {
                error: false,
                message: format!(
                    "postman `{}`'s counts are one copy's: none of its deployments gave its copies' reports",
                    view.id
                ),
                anchor: one.anchor(),
                line: String::new(),
            });
        }
        for deployment in &view.deployments {
            if let Some(down) = &deployment.down {
                warnings.push(Warning {
                    error: false,
                    message: format!("`{}` (postman `{}`): {down}", deployment.name, view.id),
                    anchor: deployment_anchor(one, &deployment.name),
                    line: String::new(),
                });
            }
        }
        let unverified: u64 = view.unverified.iter().map(|u| u.count).sum();
        if unverified > 0 {
            let why: Vec<String> = view
                .unverified
                .iter()
                .map(|u| format!("{} {} on {}", u.count, u.why, u.bus))
                .collect();
            warnings.push(Warning {
                error: false,
                message: format!(
                    "postman `{}` delivered {unverified} unverified messages in the last hour ({})",
                    view.id,
                    why.join(", ")
                ),
                anchor: one.anchor(),
                line: String::new(),
            });
        }
        trust_warnings(&mut warnings, all, one, view);
    }
    warnings.sort_by_key(|w| !w.error);
    map.warnings = warnings;
}

/// What `one`'s trust is warned about: a peer trusted by a key that isn't its postman's own,
/// and trust on one side only.
fn trust_warnings(warnings: &mut Vec<Warning>, all: &[One], one: &One, view: &PostmanView) {
    for peer in &view.peers {
        if peer.name == view.federation {
            continue;
        }
        for other in all.iter().filter(|o| o.federation() == peer.name) {
            let Some(theirs) = &other.view else { continue };
            if let Some(key) = &theirs.key
                && !peer.fingerprints.iter().any(|f| f == key)
            {
                warnings.push(Warning {
                    error: true,
                    message: format!(
                        "`{}` trusts `{}` by {}, but its postman `{}` signs with {key}",
                        view.federation,
                        peer.name,
                        peer.fingerprints.join(", "),
                        theirs.id
                    ),
                    anchor: one.anchor(),
                    line: String::new(),
                });
            }
            let back = theirs.peers.iter().any(|p| p.name == view.federation);
            if !back {
                warnings.push(Warning {
                    error: false,
                    message: format!(
                        "`{}` trusts `{}`, but `{}`'s postman `{}` doesn't trust `{}`: its messages arrive there unverified",
                        view.federation, peer.name, peer.name, theirs.id, view.federation
                    ),
                    anchor: one.anchor(),
                    line: String::new(),
                });
            }
        }
    }
}

/// The names listened to or sent, under the filter's prefix: by the shown deployments and the
/// visible postmen only, so the totals are those of what is drawn (Grok's review of M5.4g).
fn names(
    map: &mut Map,
    all: &[One],
    (visible, shown): (&[usize], &[Vec<&ViewDeployment>]),
    prefix: &str,
) {
    let mut rows: BTreeMap<String, NameRow> = BTreeMap::new();
    let row = |rows: &mut BTreeMap<String, NameRow>, name: &str| {
        rows.entry(name.to_owned())
            .or_insert_with(|| NameRow {
                name: name.to_owned(),
                anchor: format!("map.name.{}", part(name)),
                listeners: 0,
                taken: 0,
                delivered: 0,
            })
            .clone()
    };
    for at in visible {
        let Some(view) = &all[*at].view else { continue };
        for deployment in &shown[*at] {
            for listener in &deployment.listening {
                if !listener_under(prefix, &listener.listened) {
                    continue;
                }
                let _ = row(&mut rows, &listener.listened);
                if let Some(r) = rows.get_mut(&listener.listened) {
                    r.listeners += 1;
                }
            }
        }
        for count in view.counts.iter().filter(|c| covers(prefix, &c.name)) {
            let _ = row(&mut rows, &count.name);
            if let Some(r) = rows.get_mut(&count.name) {
                r.taken += count.taken;
                r.delivered += count.delivered;
            }
        }
    }
    map.names = rows.into_values().collect();
}

/// A panel of `facts` and `problems`.
fn panel(
    anchor: String,
    title: String,
    facts: Vec<(String, String)>,
    problems: Vec<ProblemView>,
) -> NodePanel {
    NodePanel {
        anchor,
        title,
        facts,
        problems,
        config: String::new(),
        no_config: "",
        connections: Vec::new(),
        metrics: String::new(),
    }
}

/// How long ago `at` was, at `now`.
fn age(at: Option<jiff::Timestamp>, now: jiff::Timestamp) -> String {
    at.map_or_else(
        || "never".to_owned(),
        |at| format!("{} s ago", now.duration_since(at).as_secs().max(0)),
    )
}

/// The warnings opening `anchor`, as its panel's problems.
fn warned_about(map: &Map, anchor: &str) -> Vec<ProblemView> {
    map.warnings
        .iter()
        .filter(|w| w.anchor == anchor)
        .map(|w| ProblemView {
            error: w.error,
            message: w.message.clone(),
        })
        .collect()
}

/// `items` joined, or `none`.
fn listed(items: &[String]) -> String {
    if items.is_empty() {
        "none".to_owned()
    } else {
        items.join("; ")
    }
}

/// Each clickable thing's panel: postmen, deployments, brokers, trust edges, names.
fn panels(
    map: &mut Map,
    all: &[One],
    (buses, visible): (&[(BusKey, BusReport)], &[usize]),
    (prefix, now): (&str, jiff::Timestamp),
) {
    // A panel's names follow the filter as the page's do (Codex's review of M5.4g).
    for one in all {
        let problems = warned_about(map, &one.anchor());
        let Some(view) = &one.view else {
            let facts = vec![(
                "Asked for".to_owned(),
                format!("{} ms", one.took.as_millis()),
            )];
            let titled = format!("Postman {}", one.name);
            map.panels
                .push(panel(one.anchor(), titled, facts, problems));
            continue;
        };
        let titled = format!("Postman {} · {}", view.id, view.federation);
        let facts = postman_facts(all, one, view, (prefix, now));
        map.panels
            .push(panel(one.anchor(), titled, facts, problems));
        for deployment in &view.deployments {
            map.panels
                .push(deployment_panel(one, view, deployment, (prefix, now)));
        }
    }
    let seen: Vec<&One> = visible.iter().map(|at| &all[*at]).collect();
    broker_panels(map, &seen, buses);
    name_panels(map, &seen);
}

/// A postman's facts: who it is, its copies, buses, peers and the last hour's counts.
fn postman_facts(
    all: &[One],
    one: &One,
    view: &PostmanView,
    (prefix, now): (&str, jiff::Timestamp),
) -> Vec<(String, String)> {
    let mut facts = vec![
        ("Federation".to_owned(), view.federation.clone()),
        ("Version".to_owned(), view.version.clone()),
        (
            "Its key".to_owned(),
            view.key
                .clone()
                .unwrap_or_else(|| "none (no bus)".to_owned()),
        ),
        ("Answered by copy".to_owned(), view.copy.clone()),
        (
            "Answered in".to_owned(),
            format!("{} ms", one.took.as_millis()),
        ),
        ("Its round".to_owned(), age(view.at, now)),
        (
            "Counts".to_owned(),
            if view.counted == "own" {
                "this copy's only".to_owned()
            } else {
                format!("summed over {} copies' reports", view.copies.len())
            },
        ),
    ];
    for copy in &view.copies {
        facts.push((
            format!("Copy {}", copy.copy),
            format!("reported {}", age(copy.received_at, now)),
        ));
    }
    let buses: Vec<String> = view.buses.iter().map(|b| bus_key(b).title()).collect();
    facts.push(("Buses".to_owned(), listed(&buses)));
    let peers: Vec<String> = view
        .peers
        .iter()
        .map(|p| format!("{} ({})", p.name, p.fingerprints.join(", ")))
        .collect();
    facts.push(("Trusts".to_owned(), listed(&peers)));
    // Who trusts it: the federations whose postmen list its own (decision note 98).
    let trusted_by: BTreeSet<String> = all
        .iter()
        .filter_map(|o| o.view.as_ref())
        .filter(|v| {
            v.federation != view.federation && v.peers.iter().any(|p| p.name == view.federation)
        })
        .map(|v| v.federation.clone())
        .collect();
    facts.push((
        "Trusted by".to_owned(),
        listed(&trusted_by.into_iter().collect::<Vec<_>>()),
    ));
    let mut by_name: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for count in view.counts.iter().filter(|c| covers(prefix, &c.name)) {
        let entry = by_name.entry(count.name.as_str()).or_default();
        entry.0 += count.taken;
        entry.1 += count.delivered;
    }
    for (name, (taken, delivered)) in by_name {
        facts.push((
            format!("Last hour · {name}"),
            format!("taken {taken} · delivered {delivered}"),
        ));
    }
    facts
}

/// A deployment's panel: its postman, sender name, last heard, what it listens to.
fn deployment_panel(
    one: &One,
    view: &PostmanView,
    deployment: &ViewDeployment,
    (prefix, now): (&str, jiff::Timestamp),
) -> NodePanel {
    let mut facts = vec![
        ("Postman".to_owned(), view.id.clone()),
        (
            "Sends as".to_owned(),
            deployment
                .sender
                .clone()
                .unwrap_or_else(|| "nothing".to_owned()),
        ),
        ("Last heard".to_owned(), age(deployment.last_heard, now)),
    ];
    for listener in deployment
        .listening
        .iter()
        .filter(|l| listener_under(prefix, &l.listened))
    {
        facts.push((
            format!("Listens to {}", listener.listened),
            format!("messages={}", listener.messages),
        ));
    }
    let problems = deployment
        .down
        .iter()
        .map(|d| ProblemView {
            error: false,
            message: d.clone(),
        })
        .collect();
    panel(
        deployment_anchor(one, &deployment.name),
        format!("Deployment {}", deployment.name),
        facts,
        problems,
    )
}

/// Each broker's panel: its bus and the postmen on it.
fn broker_panels(map: &mut Map, seen: &[&One], buses: &[(BusKey, BusReport)]) {
    for (i, (key, _)) in buses.iter().enumerate() {
        let users: Vec<String> = seen
            .iter()
            .filter_map(|o| o.view.as_ref())
            .filter(|v| v.buses.iter().any(|b| bus_key(b) == *key))
            .map(|v| format!("{} ({})", v.id, v.federation))
            .collect();
        let facts = vec![
            ("Kind".to_owned(), key.kind.clone()),
            ("Brokers".to_owned(), key.brokers.join(", ")),
            ("Prefix".to_owned(), key.prefix.clone()),
            ("Postmen on it".to_owned(), users.join(", ")),
        ];
        map.panels.push(panel(
            broker_anchor(i),
            format!("Bus {}", key.title()),
            facts,
            Vec::new(),
        ));
    }
}

/// Each name's panel: who listens to it with which `messages=`, who sent it, the counts.
fn name_panels(map: &mut Map, seen: &[&One]) {
    // Who listens to and who sent each name, gathered in one pass: a name's panel then reads
    // its own (agy's review of M5.4g: every name rescanned every view).
    let mut said: BTreeMap<&str, Vec<(String, String)>> = BTreeMap::new();
    for view in seen.iter().filter_map(|o| o.view.as_ref()) {
        for deployment in &view.deployments {
            for listener in &deployment.listening {
                said.entry(listener.listened.as_str()).or_default().push((
                    format!("Listened to by {}", deployment.name),
                    format!("messages={} (postman {})", listener.messages, view.id),
                ));
            }
        }
        for count in view.counts.iter().filter(|c| c.taken > 0) {
            if let Some(from) = &count.from_deployment {
                said.entry(count.name.as_str()).or_default().push((
                    format!("Sent by {from}"),
                    format!("{} in the last hour (postman {})", count.taken, view.id),
                ));
            }
        }
    }
    let named: Vec<NodePanel> = map
        .names
        .iter()
        .map(|name| {
            let mut facts = vec![(
                "Last hour".to_owned(),
                format!("taken {} · delivered {}", name.taken, name.delivered),
            )];
            facts.extend(said.get(name.name.as_str()).into_iter().flatten().cloned());
            panel(
                name.anchor.clone(),
                format!("Name {}", name.name),
                facts,
                Vec::new(),
            )
        })
        .collect();
    map.panels.extend(named);
}
