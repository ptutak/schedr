//! The Deployments page (M4.4b, decisions 121-129): one graph of everything the UI shows. The
//! UI on top (in standalone inside its process), linked by HTTP to each deployment's
//! webserver; in each deployment's frame its webserver, linked by the database to its
//! masters, and its workers, each linked by gRPC to the master it registered with. Each
//! rectangle around nodes is a process. A node with a problem is yellow (a warning) or red
//! (an error). Clicking a node opens its panel: its facts, its problems and its configuration,
//! as TOML. Every configuration was masked by the node it belongs to before it left that
//! node's process, and is masked again before it is shown.

use schedr_model::WorkerState;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use askama::Template;

use crate::postman_map::{Band, band_label, band_label_width};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use schedr_api::views::{
    DeploymentView, MasterView, MemoryTotals, NodeView, ProblemView, WorkerNodeView,
};
use schedr_client::{ClientError, Transport};

use crate::Ui;
use crate::page::Page;
use crate::pages::render;

mod postmen;

pub use postmen::{BusKey, postman_anchor};

/// A node's width on the graph.
pub const NODE_WIDTH: u32 = 200;
/// A node's height on the graph (three lines).
pub const NODE_HEIGHT: u32 = 52;
/// The space above a process's first node (its title).
const PROCESS_TITLE: u32 = 24;
/// The space above a deployment frame's first process (its name).
const FRAME_TITLE: u32 = 30;
/// The space between nodes, and around them in a process.
const GAP: u32 = 10;
/// The space between rows (and around frames): room for the lines between them.
const ROW_GAP: u32 = 40;
/// A process's width.
const PROCESS_WIDTH: u32 = NODE_WIDTH + 2 * GAP;
/// The space between two bus lines (or a postman's own line, without a bus) along the top.
const BUS_GAP: u32 = 34;
/// A broker's band: room for its label above its lines, its margin, and between two bands.
const BAND_TITLE: u32 = 22;
const BAND_PAD: u32 = 8;
const BAND_GAP: u32 = 14;
/// The space between the last bus line and the federation blocks: the wires' labels.
const DROP: u32 = 34;
/// The room below a federation block's frames for its name.
const BLOCK_TITLE: u32 = 26;
/// The space between two postmen's wires into one deployment's frame.
const WIRE_GAP: u32 = 18;
/// A label's width per character, at most (11 px text).
const LABEL_PX: u32 = 7;
/// An outbox whose oldest message is older is warned about (decision note 83).
const OUTBOX_OLD: jiff::SignedDuration = jiff::SignedDuration::from_hours(1);
/// Processes side by side in a row of a frame, at most.
const PER_ROW: usize = 3;
/// A node's label, at most (characters; the rest is cut, the whole kept in its tooltip).
const LABEL_CHARS: usize = 24;
/// A node's other lines, at most.
const LINE_CHARS: usize = 30;

/// How bad a node's problems are: its colour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// None.
    Fine,
    /// A warning: yellow.
    Warning,
    /// An error: red.
    Error,
}

impl Level {
    /// The worst of `problems`.
    #[must_use]
    pub fn of(problems: &[ProblemView]) -> Self {
        problems.iter().fold(Self::Fine, |level, problem| {
            level.max(if problem.error {
                Self::Error
            } else {
                Self::Warning
            })
        })
    }

    /// Its CSS class (empty when fine).
    #[must_use]
    pub const fn class(self) -> &'static str {
        match self {
            Self::Fine => "",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }
}

/// A node on the graph.
#[derive(Debug, Clone)]
pub struct GraphNode {
    /// Its anchor: its panel's ID.
    pub anchor: String,
    /// `ui`, `webserver`, `master` or `worker`.
    pub kind: &'static str,
    /// Its name on the graph (cut to fit).
    pub label: String,
    /// Its second line: its role or state, and its version.
    pub sub: String,
    /// Its third line (a worker's queues; may be empty).
    pub extra: String,
    /// Its whole name and lines, as its tooltip.
    pub tooltip: String,
    /// Its role or state as a CSS class (`leader`, `standby`, a worker's state).
    pub state: String,
    /// How bad its problems are.
    pub level: Level,
    /// Its top-left corner.
    pub x: u32,
    /// Its top.
    pub y: u32,
}

impl GraphNode {
    /// Its box's CSS classes: its state, and its problems' level, which colours it.
    #[must_use]
    pub fn classes(&self) -> String {
        ["box", self.state.as_str(), self.level.class()]
            .into_iter()
            .filter(|class| !class.is_empty())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The mark on its corner: `!` for a warning, `×` for an error.
    #[must_use]
    pub const fn mark(&self) -> &'static str {
        match self.level {
            Level::Fine => "",
            Level::Warning => "!",
            Level::Error => "×",
        }
    }
}

/// A rectangle on the graph: a process (around its nodes) or a deployment's frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Its title.
    pub title: String,
    /// Marks after its title: a deployment's fan-in and fan-out (decision note 54).
    pub marks: String,
    /// Its top-left corner.
    pub x: u32,
    /// Its top.
    pub y: u32,
    /// Its width.
    pub width: u32,
    /// Its height.
    pub height: u32,
}

/// A line between two nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edge {
    /// `http`, `database` or `grpc`: its CSS class.
    pub kind: &'static str,
    /// Drawn dashed: not connected now.
    pub dashed: bool,
    /// What it is, as its tooltip.
    pub title: String,
    /// Its SVG path.
    pub path: String,
}

/// The graph: deployment frames, processes, the lines between nodes, the nodes, in drawing
/// order.
#[derive(Debug, Clone)]
pub struct Graph {
    /// Its width.
    pub width: u32,
    /// Its height.
    pub height: u32,
    /// Each deployment's frame.
    pub frames: Vec<Frame>,
    /// Each process.
    pub processes: Vec<Frame>,
    /// The lines (none inside a process).
    pub edges: Vec<Edge>,
    /// The nodes.
    pub nodes: Vec<GraphNode>,
    /// The federations: a block around the frames of the deployments whose postmen name one
    /// (decision note 94).
    pub blocks: Vec<Frame>,
    /// The outlines around federations trusting each other both ways (decision note 98).
    pub outlines: Vec<Frame>,
    /// The buses, thick lines along the top (decision notes 94 and 96).
    pub buses: Vec<BusLine>,
    /// Each broker's band around its buses' lines (decision note 98).
    pub bands: Vec<Band>,
    /// The postmen's wires from a bus (or between their deployments) into each deployment.
    pub wires: Vec<Wire>,
}

/// A bus: a thick line along the top.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusLine {
    /// Its kind, brokers and prefix.
    pub title: String,
    /// Its label: its prefix (its broker's band names the broker, decision note 98).
    pub label: String,
    /// Its broker: its kind and brokers.
    pub broker: String,
    /// Where it starts.
    pub x1: u32,
    /// Where it ends.
    pub x2: u32,
    /// Its height.
    pub y: u32,
}

/// A postman's wire: its path, its label (its ID) and its panel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wire {
    /// The postman's ID, its label.
    pub label: String,
    /// What it joins, as its tooltip.
    pub title: String,
    /// Its SVG path.
    pub path: String,
    /// Where its label starts (none: unlabelled, another of its wires carries it); a label
    /// runs up along its wire, so two postmen's side by side never overlap (agy's review of
    /// M5.4f), unless it is its own line's, along it.
    pub label_at: Option<(u32, u32)>,
    /// The postman's panel.
    pub anchor: String,
    /// Drawn thick: a postman without a bus, its own line along the top.
    pub own_line: bool,
    /// How bad the postman's problems are: its colour.
    pub level: Level,
}

/// A node's panel, shown when its node is clicked.
#[derive(Debug, Clone)]
pub struct NodePanel {
    /// Its anchor (see [`GraphNode::anchor`]).
    pub anchor: String,
    /// Its title: `Master …0d3a9c1f (leader) · prod`.
    pub title: String,
    /// What else there is to say: its host, process, version, master.
    pub facts: Vec<(String, String)>,
    /// Its problems now.
    pub problems: Vec<ProblemView>,
    /// Its configuration as TOML (masked, unset values left out); empty when it sent none.
    pub config: String,
    /// What to say when there is no configuration (empty: nothing).
    pub no_config: &'static str,
    /// The UI's connections (the UI's panel only).
    pub connections: Vec<ConnectionRow>,
    /// Its process on the Metrics page, as a query (`deployment=…&process=…`); empty when not
    /// known (M5.1j: the panel loads its 24 h chart from it).
    pub metrics: String,
}

impl NodePanel {
    /// Its chart's element id, kept across the page's refreshes (`hx-preserve`): its anchor and
    /// its process's query in hex, as htmx finds it by a CSS selector, where the anchor's dots
    /// would read as classes; another process (a restart) another id, so a chart is never kept
    /// for a process it isn't of (Codex's review of the blink fix).
    #[must_use]
    pub fn chart_id(&self) -> String {
        chart_id(&self.anchor, &self.metrics)
    }
}

/// A node's chart id from its panel's `anchor` and `metrics` query (see `NodePanel::chart_id`).
pub(crate) fn chart_id(anchor: &str, metrics: &str) -> String {
    let mut id = String::from("chart-");
    for byte in anchor.bytes().chain([0]).chain(metrics.bytes()) {
        let _ = write!(id, "{byte:02x}");
    }
    id
}

/// The Metrics page's query for `process` of `deployment`; empty without a process.
fn metrics_query(deployment: &str, process: &str) -> String {
    if process.is_empty() {
        return String::new();
    }
    format!(
        "deployment={}&process={}",
        schedr_client::path_segment(deployment),
        schedr_client::path_segment(process)
    )
}

/// One of the UI's connections, in its panel.
#[derive(Debug, Clone)]
pub struct ConnectionRow {
    /// The deployment.
    pub name: String,
    /// Its webserver's node.
    pub href: String,
    /// Its webserver's version (empty when unreachable).
    pub version: String,
    /// Whether that differs from this UI's.
    pub mismatch: bool,
    /// How long the answer took.
    pub latency: String,
    /// How the UI proves itself to it.
    pub proof: &'static str,
    /// Who the webserver took the request as.
    pub user: String,
    /// Why it couldn't be reached.
    pub error: Option<String>,
}

/// The UI's own side, as the graph shows it.
#[derive(Debug, Clone)]
pub struct UiSide {
    /// Its process (empty: not known).
    pub process_id: String,
    /// Its host (empty: not known).
    pub host: String,
    /// Its version.
    pub version: String,
    /// Who is signed in.
    pub user: String,
    /// Its configuration, masked.
    pub config: serde_json::Value,
    /// Now, for the age of an outbox's oldest message and of a postman's report.
    pub now: jiff::Timestamp,
    /// A postman's report older than this is stale (decision note 94).
    pub postman_stale: Duration,
}

/// A deployment as asked.
#[derive(Debug, Clone)]
pub struct Asked {
    /// Its name.
    pub name: String,
    /// How the UI proves itself to its webserver.
    pub proof: &'static str,
    /// Its answer, or why there was none.
    pub answer: Result<DeploymentView, String>,
    /// How long that took.
    pub took: Duration,
    /// Every process's memory together over 24 h (decision 462's sparkline); none when it
    /// couldn't be read (an older webserver).
    pub memory: Option<MemoryTotals>,
}

/// Said in a panel of a node that sent no configuration.
const NO_CONFIG: &str = "It sent no configuration (an older agent).";

/// The UI's anchor.
pub const UI_ANCHOR: &str = "node.ui";

/// A part of an anchor: every character but `A-Z a-z 0-9 _ -` percent-encoded, so the `.`
/// between parts never comes from a name (two nodes never share an anchor).
fn anchor_part(text: &str) -> String {
    let mut part = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
            part.push(char::from(byte));
        } else {
            let _ = write!(part, "%{byte:02X}");
        }
    }
    part
}

/// A deployment's webserver's anchor.
#[must_use]
pub fn webserver_anchor(deployment: &str) -> String {
    format!("node.{}.webserver", anchor_part(deployment))
}

/// A master's anchor on the Deployments page.
#[must_use]
pub fn master_anchor(deployment: &str, master_id: &str) -> String {
    format!(
        "node.{}.master.{}",
        anchor_part(deployment),
        anchor_part(master_id)
    )
}

/// A worker's anchor on the Deployments page.
#[must_use]
pub fn worker_anchor(deployment: &str, worker_id: &str) -> String {
    format!(
        "node.{}.worker.{}",
        anchor_part(deployment),
        anchor_part(worker_id)
    )
}

/// An ID's last 8 characters: a UUIDv7's are random, enough to tell its masters apart (its
/// first ones are its time, the same for masters started within a minute).
#[must_use]
pub fn short(id: &str) -> &str {
    id.char_indices()
        .rev()
        .nth(7)
        .map_or(id, |(at, _)| &id[at..])
}

/// `text` cut to `chars` characters, `…` saying it was.
fn cut(text: &str, chars: usize) -> String {
    if text.chars().count() <= chars {
        return text.to_owned();
    }
    let mut cut: String = text.chars().take(chars.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

/// `value` without its unset (null) values, in objects and arrays alike.
fn without_nulls(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            map.retain(|_, v| !v.is_null());
            map.values_mut().for_each(without_nulls);
        }
        serde_json::Value::Array(items) => {
            items.retain(|v| !v.is_null());
            items.iter_mut().for_each(without_nulls);
        }
        _ => {}
    }
}

/// A configuration as shown: masked again here (each node masked its own before it left its
/// process; one that didn't, an older or altered node, still shows no secret), its unset
/// values left out, as TOML (as JSON, indented, should TOML not hold it).
#[must_use]
pub fn pretty(config: &serde_json::Value) -> String {
    let mut config = config.clone();
    schedr_config::masked::mask(&mut config);
    without_nulls(&mut config);
    if config.is_object()
        && let Ok(toml) = toml::to_string_pretty(&config)
    {
        // An empty one is still one (not "it sent none").
        return if toml.is_empty() {
            "# nothing set".to_owned()
        } else {
            toml
        };
    }
    serde_json::to_string_pretty(&config).unwrap_or_default()
}

/// A process being laid out: its key, host, and nodes (with their tiers).
struct Group {
    key: String,
    host: String,
    nodes: Vec<(u8, GraphNode)>,
}

impl Group {
    fn tier(&self) -> u8 {
        self.nodes.first().map_or(u8::MAX, |(tier, _)| *tier)
    }

    fn height(&self) -> u32 {
        let count = u32::try_from(self.nodes.len()).unwrap_or(u32::MAX);
        PROCESS_TITLE + count.saturating_mul(NODE_HEIGHT + GAP)
    }

    fn title(&self) -> String {
        let host = if self.host.is_empty() {
            "process"
        } else {
            &self.host
        };
        if self.key.contains(':') || self.key.is_empty() {
            host.to_owned()
        } else {
            format!("{host} · {}", short(&self.key))
        }
    }
}

/// The processes being laid out, found by key.
#[derive(Default)]
struct Groups {
    list: Vec<Group>,
    by_key: HashMap<String, usize>,
}

impl Groups {
    /// Adds `node` to its process's group (`key`), or a new one.
    fn add(&mut self, key: String, host: &str, tier: u8, node: GraphNode) {
        if let Some(&at) = self.by_key.get(&key) {
            let group = &mut self.list[at];
            if group.host.is_empty() {
                host.clone_into(&mut group.host);
            }
            group.nodes.push((tier, node));
        } else {
            self.by_key.insert(key.clone(), self.list.len());
            self.list.push(Group {
                key,
                host: host.to_owned(),
                nodes: vec![(tier, node)],
            });
        }
    }
}

fn node(anchor: String, kind: &'static str, label: &str, sub: &str) -> GraphNode {
    GraphNode {
        anchor,
        kind,
        tooltip: format!("{label}\n{sub}"),
        label: cut(label, LABEL_CHARS),
        sub: cut(sub, LINE_CHARS),
        extra: String::new(),
        state: String::new(),
        level: Level::Fine,
        x: 0,
        y: 0,
    }
}

/// Lays `groups` out from (`x`, `y`): a row for each tier (wrapping at [`PER_ROW`]), the
/// processes' nodes stacked. Returns each process's rectangle, with its nodes, and the size.
fn place(groups: Vec<Group>, x: u32, y: u32) -> (Vec<(Frame, Vec<GraphNode>)>, u32, u32) {
    let mut rows: Vec<Vec<Group>> = Vec::new();
    let mut groups = groups;
    groups.sort_by_key(Group::tier);
    for group in groups {
        match rows.last_mut() {
            Some(row) if row.len() < PER_ROW && row[0].tier() == group.tier() => row.push(group),
            _ => rows.push(vec![group]),
        }
    }
    let mut placed = Vec::new();
    let (mut width, mut top) = (0, y);
    for row in rows {
        let tallest = row.iter().map(Group::height).max().unwrap_or(0);
        let mut left = x;
        for group in row {
            let height = group.height();
            let frame = Frame {
                title: group.title(),
                marks: String::new(),
                x: left,
                y: top,
                width: PROCESS_WIDTH,
                height,
            };
            let nodes = group
                .nodes
                .into_iter()
                .enumerate()
                .map(|(i, (_, mut node))| {
                    node.x = left + GAP;
                    node.y = top
                        + PROCESS_TITLE
                        + u32::try_from(i)
                            .unwrap_or(0)
                            .saturating_mul(NODE_HEIGHT + GAP);
                    node
                })
                .collect();
            placed.push((frame, nodes));
            left += PROCESS_WIDTH + GAP;
        }
        width = width.max(left - GAP - x);
        top += tallest + ROW_GAP;
    }
    (placed, width, (top - y).saturating_sub(ROW_GAP))
}

/// A line to draw: from a node to a node (anchors), its kind, dashed, its tooltip.
struct Link {
    from: String,
    to: String,
    kind: &'static str,
    dashed: bool,
    title: String,
}

/// The SVG path from `from`'s bottom to `to`'s top (`to`'s left side from `from`'s right when
/// `to` isn't below it).
fn path(from: (u32, u32), to: (u32, u32)) -> String {
    let (fx, fy) = (from.0 + NODE_WIDTH / 2, from.1 + NODE_HEIGHT);
    let (tx, ty) = (to.0 + NODE_WIDTH / 2, to.1);
    if ty > fy {
        let bend = (ty - fy) / 2;
        format!(
            "M{fx} {fy} C{fx} {} {tx} {} {tx} {ty}",
            fy + bend,
            ty - bend
        )
    } else {
        let (fx, fy) = (from.0 + NODE_WIDTH, from.1 + NODE_HEIGHT / 2);
        let (tx, ty) = (to.0, to.1 + NODE_HEIGHT / 2);
        format!("M{fx} {fy} L{tx} {ty}")
    }
}

/// What the graph gathers while going through the deployments: the panels, the lines, the
/// UI's connections and problems.
#[derive(Default)]
struct Gathered {
    now: jiff::Timestamp,
    panels: Vec<NodePanel>,
    links: Vec<Link>,
    connections: Vec<ConnectionRow>,
    ui_problems: Vec<ProblemView>,
}

impl Gathered {
    /// A deployment whose webserver couldn't be reached (`error`): a red placeholder.
    fn unreachable(&mut self, asked: &Asked, error: &str, groups: &mut Groups) {
        let ws_anchor = webserver_anchor(&asked.name);
        let latency = format!("{} ms", asked.took.as_millis());
        self.ui_problems.push(ProblemView {
            error: true,
            message: format!("can't reach `{}`'s webserver: {error}", asked.name),
        });
        let mut placeholder = node(ws_anchor.clone(), "webserver", "webserver", "unreachable");
        "unreachable".clone_into(&mut placeholder.state);
        placeholder.level = Level::Error;
        groups.add(format!("webserver:{}", asked.name), "", 1, placeholder);
        self.panels.push(NodePanel {
            anchor: ws_anchor.clone(),
            title: format!("Webserver · {}", asked.name),
            facts: vec![
                ("The UI proves itself by".to_owned(), asked.proof.to_owned()),
                ("Gave up after".to_owned(), latency.clone()),
            ],
            problems: vec![ProblemView {
                error: true,
                message: format!("unreachable: {error}"),
            }],
            config: String::new(),
            no_config: "",
            metrics: String::new(),
            connections: Vec::new(),
        });
        self.connections.push(ConnectionRow {
            name: asked.name.clone(),
            href: format!("#{ws_anchor}"),
            version: String::new(),
            mismatch: false,
            latency,
            proof: asked.proof,
            user: String::new(),
            error: Some(error.to_owned()),
        });
    }

    /// A deployment that answered (`view`); the UI's node drawn in its webserver's process when
    /// `ui_node` is given.
    fn answered(
        &mut self,
        (ui, ui_node): (&UiSide, Option<GraphNode>),
        asked: &Asked,
        view: &DeploymentView,
        groups: &mut Groups,
    ) {
        let ws_anchor = webserver_anchor(&asked.name);
        let latency = format!("{} ms", asked.took.as_millis());
        let mismatch = view.webserver.schedr_version != ui.version;
        if mismatch {
            self.ui_problems.push(ProblemView {
                error: false,
                message: format!(
                    "`{}`'s webserver is version {}; this UI is {}",
                    asked.name, view.webserver.schedr_version, ui.version
                ),
            });
        }
        self.connections.push(ConnectionRow {
            name: asked.name.clone(),
            href: format!("#{ws_anchor}"),
            version: view.webserver.schedr_version.clone(),
            mismatch,
            latency: latency.clone(),
            proof: asked.proof,
            user: view.user.clone(),
            error: None,
        });
        let ws_key = process_key(&view.webserver.process_id, "webserver", &asked.name);
        if let Some(ui_node) = ui_node {
            groups.add(ws_key.clone(), &view.webserver.host, 0, ui_node);
        }
        deployment_nodes(asked, view, &ws_key, groups, self);
        if let Some(panel) = self.panels.iter_mut().find(|p| p.anchor == ws_anchor) {
            panel.facts.extend([
                ("Answered in".to_owned(), latency),
                ("The UI proves itself by".to_owned(), asked.proof.to_owned()),
                ("It took the UI's requests as".to_owned(), view.user.clone()),
            ]);
        }
    }
}

/// The graph and the nodes' panels for the UI (`ui`) and the deployments as asked.
#[must_use]
pub fn graph(ui: &UiSide, deployments: &[Asked]) -> (Graph, Vec<NodePanel>) {
    let mut gathered = Gathered {
        now: ui.now,
        ..Gathered::default()
    };
    let postmen = postmen::postmen(deployments, ui.now, ui.postman_stale);
    // The UI's node, in its own process unless it shares one with a webserver (standalone).
    let ui_home = deployments.iter().position(|d| {
        !ui.process_id.is_empty()
            && d.answer
                .as_ref()
                .is_ok_and(|v| v.webserver.process_id == ui.process_id)
    });
    let mut ui_node = Some(node(
        UI_ANCHOR.to_owned(),
        "ui",
        "UI",
        &format!("signed in as {} · {}", ui.user, ui.version),
    ));
    let mut deployment_groups = Vec::new();
    for (index, asked) in deployments.iter().enumerate() {
        let mut groups = Groups::default();
        match &asked.answer {
            Err(error) => gathered.unreachable(asked, error, &mut groups),
            Ok(view) => {
                let home = if ui_home == Some(index) {
                    ui_node.take()
                } else {
                    None
                };
                gathered.answered((ui, home), asked, view, &mut groups);
            }
        }
        deployment_groups.push((asked.name.clone(), groups.list));
    }
    let Gathered {
        mut panels,
        links,
        connections,
        ui_problems,
        ..
    } = gathered;
    panels.extend(postmen.drawn.iter().map(|p| p.panel.clone()));
    let ui_level = Level::of(&ui_problems);
    let mut ui_facts = vec![
        ("Signed in as".to_owned(), ui.user.clone()),
        ("Version".to_owned(), ui.version.clone()),
    ];
    if !ui.host.is_empty() {
        ui_facts.push(("Host".to_owned(), ui.host.clone()));
    }
    if !ui.process_id.is_empty() {
        ui_facts.push(("Process".to_owned(), ui.process_id.clone()));
    }
    panels.insert(
        0,
        NodePanel {
            anchor: UI_ANCHOR.to_owned(),
            title: "UI".to_owned(),
            facts: ui_facts,
            problems: ui_problems,
            config: pretty(&ui.config),
            no_config: NO_CONFIG,
            connections,
            metrics: String::new(),
        },
    );
    let ui_group = ui_node.map(|ui_node| Group {
        key: process_key(&ui.process_id, "ui", ""),
        host: ui.host.clone(),
        nodes: vec![(0, ui_node)],
    });
    let mut graph = lay_out(ui_group, deployment_groups, links, &postmen);
    if let Some(ui) = graph.nodes.iter_mut().find(|n| n.anchor == UI_ANCHOR) {
        ui.level = ui_level;
    }
    (graph, panels)
}

/// The graph laid out (decision notes 94 and 96): the UI's own process (`ui`, when it has one)
/// on top, linked to nothing; below it the buses, thick lines along the top, and a line of its
/// own for each postman without a bus; then the deployments' frames side by side, a federation's
/// together in a block, each hanging off its postmen's lines by a wire labelled with the
/// postman's ID; and the lines between nodes of different processes.
fn lay_out(
    ui: Option<Group>,
    deployments: Vec<(String, Vec<Group>)>,
    links: Vec<Link>,
    postmen: &postmen::Postmen,
) -> Graph {
    let mut placed: Vec<(Frame, Vec<GraphNode>)> = Vec::new();
    let mut top = ROW_GAP / 2;
    let mut width = 0;
    if let Some(group) = ui {
        let (mut process, w, h) = place(vec![group], ROW_GAP / 2, top);
        placed.append(&mut process);
        width = width.max(w);
        top += h + ROW_GAP;
    }
    // The band along the top: each bus once, then each postman without one.
    let mut buses: Vec<&BusKey> = Vec::new();
    for drawn in &postmen.drawn {
        for bus in &drawn.buses {
            if !buses.contains(&bus) {
                buses.push(bus);
            }
        }
    }
    let own_lines: Vec<usize> = (0..postmen.drawn.len())
        .filter(|at| {
            let drawn = &postmen.drawn[*at];
            drawn.buses.is_empty() && !drawn.deployments.is_empty()
        })
        .collect();
    let (offsets, rows) = bus_rows(&mut buses, own_lines.len());
    let band = top;
    let row_y = move |row: usize| band + offsets.get(row).copied().unwrap_or(0);
    // As tall as the longest label running up a wire below the last line (agy's second review
    // of M5.4f: a long ID crossed the bus above it).
    let longest = postmen
        .drawn
        .iter()
        .filter(|d| !d.buses.is_empty())
        .map(|d| u32::try_from(d.id.chars().count().min(LABEL_CHARS)).unwrap_or(0))
        .max()
        .unwrap_or(0);
    if rows > 0 {
        top += rows + DROP.max(longest * LABEL_PX + 2 * GAP);
    }
    let Placed {
        frames,
        frame_of,
        blocks,
        mut processes,
        left,
        bottom,
    } = place_frames(deployments, postmen, top);
    placed.append(&mut processes);
    width = width.max(left.saturating_sub(ROW_GAP / 2));
    let (bus_lines, wires) = wire(postmen, (&buses, &own_lines), &frames, &frame_of, row_y);
    // A postman's own line's label runs along it, maybe past its end.
    for wire in wires.iter().filter(|w| w.own_line) {
        if let Some((x, _)) = wire.label_at {
            let chars = u32::try_from(wire.label.chars().count()).unwrap_or(u32::MAX);
            width = width.max(x.saturating_add(chars.saturating_mul(LABEL_PX)));
        }
    }
    // A bus's label may reach past its line (agy's review of M5.4f).
    for line in &bus_lines {
        let title = u32::try_from(line.label.chars().count()).unwrap_or(u32::MAX);
        width = width
            .max(line.x2)
            .max(line.x1.saturating_add(title.saturating_mul(LABEL_PX)));
    }
    let bands = broker_bands(&bus_lines);
    for band in &bands {
        width = width.max(band.x + band.width);
    }
    let mut processes = Vec::new();
    let mut nodes = Vec::new();
    let mut at = HashMap::new();
    for (process, process_nodes) in placed {
        for node in &process_nodes {
            at.insert(node.anchor.clone(), (node.x, node.y, processes.len()));
        }
        processes.push(process);
        nodes.extend(process_nodes);
    }
    let edges = links
        .into_iter()
        .filter_map(|link| {
            let (fx, fy, from_process) = *at.get(&link.from)?;
            let (tx, ty, to_process) = *at.get(&link.to)?;
            (from_process != to_process).then(|| Edge {
                kind: link.kind,
                dashed: link.dashed,
                title: link.title,
                path: path((fx, fy), (tx, ty)),
            })
        })
        .collect();
    let outlines = trust_outlines(&blocks, &postmen.trust_groups);
    Graph {
        width: width + ROW_GAP / 2,
        height: bottom + ROW_GAP / 2,
        frames,
        processes,
        edges,
        nodes,
        blocks,
        outlines,
        buses: bus_lines,
        bands,
        wires,
    }
}

/// The rows along the top: one broker's buses side by side in its band, the brokers in the order
/// first seen (`buses` sorted so), room for each band's label above its lines (decision note 98),
/// then `own` postmen's own lines. Each row's offset from the top, and their height.
fn bus_rows(buses: &mut [&BusKey], own: usize) -> (Vec<u32>, u32) {
    let mut brokers: Vec<(String, Vec<String>)> = Vec::new();
    for bus in buses.iter() {
        let broker = (bus.kind.clone(), bus.brokers.clone());
        if !brokers.contains(&broker) {
            brokers.push(broker);
        }
    }
    buses.sort_by_key(|bus| {
        brokers
            .iter()
            .position(|(kind, list)| *kind == bus.kind && *list == bus.brokers)
    });
    let mut offsets = Vec::with_capacity(buses.len() + own);
    let mut at = 0;
    for (i, bus) in buses.iter().enumerate() {
        if i == 0 || buses[i - 1].kind != bus.kind || buses[i - 1].brokers != bus.brokers {
            if i > 0 {
                at += BAND_GAP;
            }
            at += BAND_TITLE;
        }
        offsets.push(at + BUS_GAP / 2);
        at += BUS_GAP;
    }
    if !buses.is_empty() {
        at += BAND_PAD;
    }
    for _ in 0..own {
        offsets.push(at + BUS_GAP / 2);
        at += BUS_GAP;
    }
    (offsets, at)
}

/// A band around each broker's buses' lines (decision note 98), its label above them.
fn broker_bands(lines: &[BusLine]) -> Vec<Band> {
    let mut bands: Vec<Band> = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let x = line.x1.saturating_sub(BAND_PAD);
        let right = line.x2 + BAND_PAD;
        let bottom = line.y + BUS_GAP / 2;
        if i > 0
            && lines[i - 1].broker == line.broker
            && let Some(band) = bands.last_mut()
        {
            let r = (band.x + band.width).max(right);
            band.x = band.x.min(x);
            band.width = r - band.x;
            band.height = bottom - band.y;
            continue;
        }
        let y = line.y.saturating_sub(BUS_GAP / 2 + BAND_TITLE);
        bands.push(Band {
            title: line.broker.clone(),
            label: band_label(&line.broker),
            x,
            y,
            width: right - x,
            height: bottom - y,
        });
    }
    // Each as wide as its label needs (Codex's fourth round: long broker addresses ran past it).
    for band in &mut bands {
        band.width = band.width.max(band_label_width(&band.label));
    }
    bands
}

/// An outline around each trust group's federation blocks, side by side (decision note 98), a
/// little outside them.
fn trust_outlines(blocks: &[Frame], groups: &[BTreeSet<String>]) -> Vec<Frame> {
    const MARGIN: u32 = 6;
    groups
        .iter()
        .filter_map(|group| {
            let inside: Vec<&Frame> = blocks.iter().filter(|b| group.contains(&b.title)).collect();
            if inside.len() < 2 {
                return None;
            }
            let x = inside.iter().map(|b| b.x).min()?;
            let y = inside.iter().map(|b| b.y).min()?;
            let right = inside.iter().map(|b| b.x + b.width).max()?;
            let bottom = inside.iter().map(|b| b.y + b.height).max()?;
            Some(Frame {
                title: format!(
                    "trust both ways: {}",
                    group.iter().cloned().collect::<Vec<_>>().join(", ")
                ),
                marks: String::new(),
                x: x.saturating_sub(MARGIN),
                y: y.saturating_sub(MARGIN),
                width: right - x + 2 * MARGIN,
                height: bottom - y + 2 * MARGIN,
            })
        })
        .collect()
}

/// The deployments' frames, placed side by side from `top`, with their federations' blocks.
struct Placed {
    frames: Vec<Frame>,
    /// Each asked deployment's frame.
    frame_of: HashMap<usize, usize>,
    blocks: Vec<Frame>,
    processes: Vec<(Frame, Vec<GraphNode>)>,
    /// The right edge so far, and the bottom.
    left: u32,
    bottom: u32,
}

/// Places the deployments' frames from `top`: a federation's side by side in its block,
/// those of none after; each frame marked with its fan.
fn place_frames(
    deployments: Vec<(String, Vec<Group>)>,
    postmen: &postmen::Postmen,
    top: u32,
) -> Placed {
    let mut placed: Vec<(Frame, Vec<GraphNode>)> = Vec::new();
    // A federation's deployments side by side, in a block; those of none after.
    let federation = |at: usize| postmen.federation.get(at).cloned().flatten();
    let mut order: Vec<usize> = (0..deployments.len()).collect();
    // A trust group's federations side by side, inside its outline (decision note 98).
    order.sort_by_key(|at| {
        let fed = federation(*at);
        let key = fed
            .as_deref()
            .map(|f| crate::trust::order_key(&postmen.trust_groups, f));
        (fed.is_none(), key)
    });
    let mut slots: Vec<Option<(String, Vec<Group>)>> = deployments.into_iter().map(Some).collect();
    let mut frames = Vec::new();
    let mut frame_of = HashMap::new();
    let mut blocks: Vec<Frame> = Vec::new();
    let mut left = ROW_GAP / 2;
    let mut bottom = top;
    let mut previous: Option<Option<String>> = None;
    for at in order {
        let Some((name, groups)) = slots[at].take() else {
            continue;
        };
        let fed = federation(at);
        if previous.as_ref().is_some_and(|p| *p != fed) {
            left += ROW_GAP;
        }
        if fed.is_some() {
            left += GAP;
        }
        let (mut processes, w, h) = place(groups, left + GAP, top + FRAME_TITLE);
        let (fan_in, fan_out) = postmen.fan.get(at).copied().unwrap_or_default();
        let marks = [(fan_in, "⇣ in"), (fan_out, "⇡ out")]
            .iter()
            .filter(|(on, _)| *on)
            .map(|(_, mark)| *mark)
            .collect::<Vec<_>>()
            .join(" ");
        let frame = Frame {
            title: name,
            marks,
            x: left,
            y: top,
            width: w + 2 * GAP,
            height: FRAME_TITLE + h + GAP,
        };
        left += frame.width + ROW_GAP;
        bottom = bottom.max(frame.y + frame.height);
        if let Some(fed) = &fed {
            match blocks.last_mut() {
                Some(block) if previous.as_ref() == Some(&Some(fed.clone())) => {
                    block.width = frame.x + frame.width + GAP - block.x;
                    block.height = block.height.max(frame.height + 2 * GAP + BLOCK_TITLE);
                }
                _ => blocks.push(Frame {
                    title: fed.clone(),
                    marks: String::new(),
                    x: frame.x - GAP,
                    y: frame.y - GAP,
                    width: frame.width + 2 * GAP,
                    height: frame.height + 2 * GAP + BLOCK_TITLE,
                }),
            }
            left += GAP;
        }
        previous = Some(fed);
        frame_of.insert(at, frames.len());
        frames.push(frame);
        placed.append(&mut processes);
    }
    for block in &blocks {
        bottom = bottom.max(block.y + block.height);
    }
    Placed {
        frames,
        frame_of,
        blocks,
        processes: placed,
        left,
        bottom,
    }
}

/// The bus lines and the postmen's wires: from each of a postman's buses (or its own line)
/// down into each of its deployments' frames, side by side when a frame has several postmen;
/// one label per postman and deployment.
fn wire(
    postmen: &postmen::Postmen,
    (buses, own_lines): (&[&BusKey], &[usize]),
    frames: &[Frame],
    frame_of: &HashMap<usize, usize>,
    row_y: impl Fn(usize) -> u32,
) -> (Vec<BusLine>, Vec<Wire>) {
    let mut wires = Vec::new();
    let mut spans: Vec<Option<(u32, u32)>> = vec![None; buses.len()];
    let mut taken: HashMap<usize, u32> = HashMap::new();
    for (index, drawn) in postmen.drawn.iter().enumerate() {
        let anchor = postman_anchor(&drawn.id);
        let rows: Vec<usize> = match own_lines.iter().position(|at| *at == index) {
            Some(own) => vec![buses.len() + own],
            None => drawn
                .buses
                .iter()
                .filter_map(|bus| buses.iter().position(|b| *b == bus))
                .collect(),
        };
        let own = own_lines.contains(&index);
        let mut xs = Vec::new();
        for deployment in &drawn.deployments {
            let Some(frame) = frame_of.get(deployment).map(|at| &frames[*at]) else {
                continue;
            };
            let slot = taken.entry(*deployment).or_default();
            let x = frame.x + 2 * WIRE_GAP + *slot * WIRE_GAP;
            *slot += 1;
            xs.push(x);
            for (n, row) in rows.iter().enumerate() {
                let y = row_y(*row);
                if let Some(span) = spans.get_mut(*row) {
                    *span = Some(span.map_or((x, x), |(a, b)| (a.min(x), b.max(x))));
                }
                wires.push(Wire {
                    label: cut(&drawn.id, LABEL_CHARS),
                    title: format!("postman {} · {}", drawn.id, frame.title),
                    path: format!("M{x} {y} V{}", frame.y),
                    // Its own line carries the label of a postman without a bus.
                    label_at: (n == 0 && !own)
                        .then_some((x.saturating_sub(4), frame.y.saturating_sub(6))),
                    anchor: anchor.clone(),
                    own_line: false,
                    level: drawn.level,
                });
            }
        }
        // Without a bus, its own line joins its deployments.
        if let (Some(row), Some(first), Some(last)) =
            (rows.first(), xs.iter().min(), xs.iter().max())
            && rows.len() == 1
            && *row >= buses.len()
        {
            let y = row_y(*row);
            let (from, to) = (first.saturating_sub(WIRE_GAP), last + WIRE_GAP);
            wires.push(Wire {
                label: cut(&drawn.id, LABEL_CHARS),
                title: format!("postman {}, no bus: its deployments joined", drawn.id),
                path: format!("M{from} {y} H{to}"),
                label_at: Some((from, y.saturating_sub(6))),
                anchor,
                own_line: true,
                level: drawn.level,
            });
        }
    }
    let lines = buses
        .iter()
        .zip(spans)
        .enumerate()
        .filter_map(|(row, (bus, span))| {
            let (a, b) = span?;
            Some(BusLine {
                title: bus.title(),
                label: bus.prefix.clone(),
                broker: format!("{} {}", bus.kind, bus.brokers.join(",")),
                x1: a.saturating_sub(2 * WIRE_GAP),
                x2: b + 2 * WIRE_GAP,
                y: row_y(row),
            })
        })
        .collect();
    (lines, wires)
}

/// A process's key: its ID, or (an older node, which doesn't send it) one of its own.
fn process_key(process_id: &str, kind: &str, id: &str) -> String {
    if process_id.is_empty() {
        format!("{kind}:{id}")
    } else {
        process_id.to_owned()
    }
}

/// One deployment's webserver, masters and workers: their nodes in `groups`, their panels and
/// the lines between them.
fn deployment_nodes(
    asked: &Asked,
    view: &DeploymentView,
    ws_key: &str,
    groups: &mut Groups,
    gathered: &mut Gathered,
) {
    let Gathered {
        panels, links, now, ..
    } = gathered;
    let name = &asked.name;
    let ws_anchor = webserver_anchor(name);
    let ws = &view.webserver;
    let problems = outbox_problems(view.outbox_oldest, *now);
    let mut ws_node = node(
        ws_anchor.clone(),
        "webserver",
        "webserver",
        &ws.schedr_version,
    );
    ws_node.level = Level::of(&problems);
    groups.add(ws_key.to_owned(), &ws.host, 1, ws_node);
    panels.push(NodePanel {
        anchor: ws_anchor.clone(),
        title: format!("Webserver · {name}"),
        facts: node_facts(ws),
        problems,
        config: pretty(&ws.config),
        no_config: NO_CONFIG,
        connections: Vec::new(),
        metrics: metrics_query(name, &ws.process_id),
    });
    for master in &view.masters {
        let anchor = master_anchor(name, &master.master_id);
        let mut graph_node = node(
            anchor.clone(),
            "master",
            &format!("master {}", short(&master.master_id)),
            &format!("{} · {}", master.role, master.node.schedr_version),
        );
        graph_node.state.clone_from(&master.role);
        graph_node.level = Level::of(&master.problems);
        groups.add(
            process_key(&master.node.process_id, "master", &master.master_id),
            &master.node.host,
            2,
            graph_node,
        );
        panels.push(master_panel(name, master));
        links.push(Link {
            from: ws_anchor.clone(),
            to: anchor,
            kind: "database",
            dashed: false,
            title: format!(
                "database: the webserver and master {} share it",
                short(&master.master_id)
            ),
        });
    }
    for worker in &view.workers {
        worker_node(name, view, worker, groups, (panels, links));
    }
}

/// The outbox's warning (decision note 83): its oldest message waited over an hour.
fn outbox_problems(oldest: Option<jiff::Timestamp>, now: jiff::Timestamp) -> Vec<ProblemView> {
    let Some(oldest) = oldest else {
        return Vec::new();
    };
    let waited = now.duration_since(oldest);
    if waited <= OUTBOX_OLD {
        return Vec::new();
    }
    vec![ProblemView {
        error: false,
        message: format!(
            "the outbox's oldest message has waited {} min: no postman is taking its messages",
            waited.as_mins()
        ),
    }]
}

/// A worker's node in `groups`, its panel, and its line to its master.
fn worker_node(
    name: &str,
    view: &DeploymentView,
    worker: &WorkerNodeView,
    groups: &mut Groups,
    (panels, links): (&mut Vec<NodePanel>, &mut Vec<Link>),
) {
    let anchor = worker_anchor(name, worker.worker_id.as_str());
    let mut graph_node = node(
        anchor.clone(),
        "worker",
        &format!("worker {}", worker.worker_id),
        &format!("{} · {}", worker.state, worker.schedr_version),
    );
    if !worker.queues.is_empty() {
        let queues = format!("queues: {}", worker.queues.join(", "));
        graph_node.extra = cut(&queues, LINE_CHARS);
        graph_node.tooltip = format!("{}\n{queues}", graph_node.tooltip);
    }
    graph_node.state.clone_from(&worker.state);
    graph_node.level = Level::of(&worker.problems);
    groups.add(
        process_key(
            worker.process_id.as_deref().unwrap_or_default(),
            "worker",
            worker.worker_id.as_str(),
        ),
        "",
        3,
        graph_node,
    );
    panels.push(worker_panel(name, view, worker));
    if let Some(master) = &worker.master_id
        && view.masters.iter().any(|m| &m.master_id == master)
    {
        let connected = WorkerState::named(&worker.state).is_some_and(WorkerState::is_connected);
        links.push(Link {
            from: master_anchor(name, master),
            to: anchor,
            kind: "grpc",
            dashed: !connected,
            title: format!(
                "gRPC: worker {} {} master {}",
                worker.worker_id,
                if connected {
                    "is connected to"
                } else {
                    "isn't connected to"
                },
                short(master)
            ),
        });
    }
}

/// A node's problems as shown: masked again (an older webserver didn't).
fn masked_problems(problems: &[ProblemView]) -> Vec<ProblemView> {
    problems
        .iter()
        .map(|problem| ProblemView {
            error: problem.error,
            message: schedr_config::masked::mask_text(&problem.message),
        })
        .collect()
}

fn node_facts(node: &NodeView) -> Vec<(String, String)> {
    let mut facts = Vec::new();
    if !node.host.is_empty() {
        facts.push(("Host".to_owned(), node.host.clone()));
    }
    if !node.process_id.is_empty() {
        facts.push(("Process".to_owned(), node.process_id.clone()));
    }
    facts.push(("Version".to_owned(), node.schedr_version.clone()));
    facts
}

fn master_panel(deployment: &str, master: &MasterView) -> NodePanel {
    let mut facts = vec![
        ("ID".to_owned(), master.master_id.clone()),
        ("Role".to_owned(), master.role.clone()),
    ];
    facts.extend(node_facts(&master.node));
    NodePanel {
        anchor: master_anchor(deployment, &master.master_id),
        title: format!(
            "Master {} ({}) · {deployment}",
            short(&master.master_id),
            master.role
        ),
        facts,
        problems: masked_problems(&master.problems),
        config: pretty(&master.node.config),
        no_config: NO_CONFIG,
        connections: Vec::new(),
        metrics: metrics_query(deployment, &master.node.process_id),
    }
}

fn worker_panel(deployment: &str, view: &DeploymentView, worker: &WorkerNodeView) -> NodePanel {
    let mut facts = vec![
        ("State".to_owned(), worker.state.clone()),
        ("Queues".to_owned(), worker.queues.join(", ")),
        ("Version".to_owned(), worker.schedr_version.clone()),
    ];
    if let Some(process) = &worker.process_id {
        facts.push(("Process".to_owned(), process.clone()));
    }
    if let Some(master) = &worker.master_id {
        let heard = view.masters.iter().any(|m| &m.master_id == master);
        facts.push((
            "Registered with".to_owned(),
            if heard {
                format!("master {}", short(master))
            } else {
                format!("master {} (not heard from lately)", short(master))
            },
        ));
    }
    NodePanel {
        anchor: worker_anchor(deployment, worker.worker_id.as_str()),
        title: format!("Worker {} · {deployment}", worker.worker_id),
        facts,
        problems: masked_problems(&worker.problems),
        config: worker.config.as_ref().map(pretty).unwrap_or_default(),
        no_config: NO_CONFIG,
        connections: Vec::new(),
        metrics: metrics_query(deployment, worker.process_id.as_deref().unwrap_or_default()),
    }
}

/// The worker states in the order the Status block counts them: the ones that need a look
/// first after `active`.
pub const WORKER_STATES: [&str; 5] = [
    WorkerState::Active.as_str(),
    WorkerState::Draining.as_str(),
    WorkerState::Disconnected.as_str(),
    WorkerState::Lost.as_str(),
    WorkerState::Offline.as_str(),
];

/// A problem in the Status block's list, opening its node's panel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusProblem {
    /// An error; a warning otherwise.
    pub error: bool,
    /// The node it is on (`master 1a2b3c4d`, `worker w1`).
    pub node: String,
    /// What it is.
    pub message: String,
    /// Its node's panel.
    pub href: String,
}

/// A deployment's line in the Status block above the graph (decision 462).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusRow {
    /// The deployment.
    pub name: String,
    /// Its webserver's panel.
    pub href: String,
    /// Why its webserver couldn't be reached; none when it answered.
    pub unreachable: Option<String>,
    /// How long the answer (or giving up) took.
    pub took: String,
    /// Its masters leading (one, unless the lease is changing hands) and standing by.
    pub leaders: usize,
    /// Its standbys.
    pub standbys: usize,
    /// Its workers by state, those there are: `active`, `draining`, `disconnected`, `lost`,
    /// `offline`, in that order.
    pub workers: Vec<(&'static str, usize)>,
    /// The attempts running on its active workers.
    pub running: u32,
    /// Its active workers' task slots.
    pub slots: u32,
    /// The wait steps running on its active workers, against their watcher slots apart
    /// (B254).
    pub wait_steps: u32,
    /// Its nodes' problems, errors first.
    pub problems: Vec<StatusProblem>,
    /// Its schedr versions, each with how many processes run it (webserver, masters and the
    /// workers not gone): more than one is warned.
    pub versions: Vec<(String, usize)>,
    /// Every process's memory now, tasks included (empty: not known).
    pub memory: String,
    /// A sparkline of it over 24 h (SVG; empty: none).
    pub sparkline: String,
    /// Its Metrics page.
    pub metrics_href: String,
}

impl StatusRow {
    /// How many of its problems are errors.
    #[must_use]
    pub fn errors(&self) -> usize {
        self.problems.iter().filter(|p| p.error).count()
    }

    /// How many are warnings.
    #[must_use]
    pub fn warnings(&self) -> usize {
        self.problems.len() - self.errors()
    }

    /// No master leads: nothing is scheduled.
    #[must_use]
    pub const fn leaderless(&self) -> bool {
        self.unreachable.is_none() && self.leaders == 0
    }

    /// Its processes run more than one version.
    #[must_use]
    pub fn mixed(&self) -> bool {
        self.versions.len() > 1
    }
}

/// The Status block: a line per deployment as asked, in their order (decision 462).
#[must_use]
pub fn status(deployments: &[Asked], now: jiff::Timestamp) -> Vec<StatusRow> {
    deployments
        .iter()
        .map(|asked| status_row(asked, now))
        .collect()
}

/// One deployment's line.
/// A deployment's memory now and its 24 h sparkline; none without a point.
fn memory_now(name: &str, totals: &MemoryTotals) -> Option<(String, String)> {
    let last = totals.points.last()?;
    #[expect(clippy::cast_precision_loss, reason = "a chart's coordinates")]
    let points: Vec<(i64, f64)> = totals
        .points
        .iter()
        .map(|p| (p.at.as_second(), p.resident as f64))
        .collect();
    #[expect(clippy::cast_precision_loss, reason = "a size shown")]
    let now = crate::chart::bytes(last.resident as f64);
    let sparkline = crate::chart::sparkline(
        &points,
        totals.from.as_second(),
        totals.to.as_second(),
        i64::from(totals.step_s),
        &format!("{name}'s memory over 24 h, now {now}"),
    );
    Some((now, sparkline))
}

fn status_row(asked: &Asked, now: jiff::Timestamp) -> StatusRow {
    let name = &asked.name;
    let mut row = StatusRow {
        name: name.clone(),
        href: format!("#{}", webserver_anchor(name)),
        unreachable: None,
        took: format!("{} ms", asked.took.as_millis()),
        leaders: 0,
        standbys: 0,
        workers: Vec::new(),
        running: 0,
        slots: 0,
        wait_steps: 0,
        problems: Vec::new(),
        versions: Vec::new(),
        memory: String::new(),
        sparkline: String::new(),
        metrics_href: format!("metrics?deployment={}", schedr_client::path_segment(name)),
    };
    if let Some((memory, sparkline)) = asked.memory.as_ref().and_then(|t| memory_now(name, t)) {
        row.memory = memory;
        row.sparkline = sparkline;
    }
    let view = match &asked.answer {
        Err(error) => {
            row.unreachable = Some(error.clone());
            return row;
        }
        Ok(view) => view,
    };
    let mut versions: BTreeMap<&str, usize> = BTreeMap::new();
    *versions.entry(&view.webserver.schedr_version).or_default() += 1;
    for master in &view.masters {
        if master.role == "leader" {
            row.leaders += 1;
        } else {
            row.standbys += 1;
        }
        *versions.entry(&master.node.schedr_version).or_default() += 1;
        let href = format!("#{}", master_anchor(name, &master.master_id));
        row.problems.extend(
            masked_problems(&master.problems)
                .into_iter()
                .map(|p| StatusProblem {
                    error: p.error,
                    node: format!("master {}", short(&master.master_id)),
                    message: p.message,
                    href: href.clone(),
                }),
        );
    }
    // The outbox's warning, as its webserver shows it (agy's review of M5.4f).
    let ws_href = format!("#{}", webserver_anchor(name));
    row.problems.extend(
        outbox_problems(view.outbox_oldest, now)
            .into_iter()
            .map(|p| StatusProblem {
                error: p.error,
                node: "webserver".to_owned(),
                message: p.message,
                href: ws_href.clone(),
            }),
    );
    let mut states: BTreeMap<usize, usize> = BTreeMap::new();
    for worker in &view.workers {
        let at = WORKER_STATES
            .iter()
            .position(|s| *s == worker.state)
            .unwrap_or(WORKER_STATES.len() - 1);
        *states.entry(at).or_default() += 1;
        if worker.state == WorkerState::Active.as_str() {
            row.running += worker.running;
            row.slots += worker.slots;
            row.wait_steps += worker.running_wait_steps;
        }
        if !WorkerState::named(&worker.state).is_some_and(WorkerState::is_gone) {
            *versions.entry(&worker.schedr_version).or_default() += 1;
        }
        let href = format!("#{}", worker_anchor(name, worker.worker_id.as_str()));
        row.problems.extend(
            masked_problems(&worker.problems)
                .into_iter()
                .map(|p| StatusProblem {
                    error: p.error,
                    node: format!("worker {}", worker.worker_id),
                    message: p.message,
                    href: href.clone(),
                }),
        );
    }
    row.workers = states
        .into_iter()
        .map(|(at, count)| (WORKER_STATES[at], count))
        .collect();
    // Errors first, each kind in node order.
    row.problems.sort_by_key(|p| !p.error);
    row.versions = versions
        .into_iter()
        .map(|(version, count)| (version.to_owned(), count))
        .collect();
    row
}

/// Each deployment's nodes (asked at once), in deployment order, each with how long its answer
/// took.
async fn ask_all<T: Transport + Send + Sync + 'static>(
    ui: &Arc<Ui<T>>,
) -> Vec<(
    Result<DeploymentView, ClientError>,
    Duration,
    Option<MemoryTotals>,
    Vec<schedr_api::parcels::DepotView>,
)> {
    let mut asked = tokio::task::JoinSet::new();
    for index in 0..ui.deployments.len() {
        let ui = Arc::clone(ui);
        asked.spawn(schedr_client::for_same_user(async move {
            let started = Instant::now();
            let client = &ui.deployments[index].client;
            let (answer, memory, depots) = tokio::join!(
                client.deployment(),
                client.memory_totals("24h"),
                client.depots()
            );
            // A webserver before Parcels has no depots' route: none shown.
            let depots = depots.unwrap_or_default();
            (index, answer, started.elapsed(), memory.ok(), depots)
        }));
    }
    let mut answers = asked.join_all().await;
    answers.sort_by_key(|(index, _, _, _, _)| *index);
    answers
        .into_iter()
        .map(|(_, answer, took, memory, depots)| (answer, took, memory, depots))
        .collect()
}

/// A DAG reading a depot, as the Deployments page lists it (`parcels/depots/page`).
struct DepotRow {
    deployment: String,
    depot: String,
    /// Its read rule as people read it.
    read_by: String,
    /// The rule this DAG declares, where the depot's readers disagree: a problem, the depot
    /// read `all` (decision note 124).
    disagrees: Option<String>,
    dag: String,
    dag_href: String,
    waiting: u64,
    unread: u64,
    /// Its held copies: each Parcel's ID, sender and the page of the run holding it.
    held: Vec<(String, String, String)>,
}

fn depot_rows(
    page: &Page,
    deployment: &str,
    depots: Vec<schedr_api::parcels::DepotView>,
) -> Vec<DepotRow> {
    let at = format!(
        "{}/d/{}",
        page.base,
        schedr_client::path_segment(deployment)
    );
    depots
        .into_iter()
        .flat_map(|depot| {
            let at = at.clone();
            let (name, read_by) = (depot.depot, depot.read_by.replace('_', " "));
            let disagree = depot
                .readers
                .iter()
                .any(|r| r.read_by != depot.readers[0].read_by);
            depot.readers.into_iter().map(move |reader| DepotRow {
                deployment: deployment.to_owned(),
                depot: name.clone(),
                read_by: read_by.clone(),
                disagrees: disagree.then(|| reader.read_by.replace('_', " ")),
                dag_href: format!("{at}/dags/{}", schedr_client::path_segment(&reader.dag)),
                held: reader
                    .held
                    .into_iter()
                    .map(|held| {
                        let run = held
                            .run
                            .map(|run| {
                                format!("{at}/runs/{}", schedr_client::path_segment(run.as_str()))
                            })
                            .unwrap_or_default();
                        (held.parcel, held.sender, run)
                    })
                    .collect(),
                dag: reader.dag,
                waiting: reader.waiting,
                unread: reader.unread,
            })
        })
        .collect()
}

#[derive(Template)]
#[template(path = "deployments.html")]
struct DeploymentsPage {
    page: Page,
    status: Vec<StatusRow>,
    /// Each deployment's depots, a row per DAG reading one (`parcels/depots/page`).
    depots: Vec<DepotRow>,
    graph: Graph,
    panels: Vec<NodePanel>,
}

/// `GET /deployments`: the graph of everything the UI shows, each deployment asked at once,
/// and each node's panel.
pub async fn list<T: Transport + Send + Sync + 'static>(
    State(ui): State<Arc<Ui<T>>>,
    headers: HeaderMap,
) -> Response {
    let page = ui.page(&headers).live("kinds=workers", "/deployments");
    let mut depots = Vec::new();
    let asked: Vec<Asked> = ui
        .deployments
        .iter()
        .zip(ask_all(&ui).await)
        .map(|(deployment, (answer, took, memory, its_depots))| {
            depots.extend(depot_rows(&page, &deployment.name, its_depots));
            Asked {
                name: deployment.name.clone(),
                proof: deployment.proof,
                answer: answer.map_err(|e| e.to_string()),
                took,
                memory,
            }
        })
        .collect();
    let side = UiSide {
        process_id: ui.process_id.clone(),
        host: ui.host.clone(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        user: schedr_client::current_user().unwrap_or_else(|| "anonymous".to_owned()),
        config: ui.config.clone(),
        now: jiff::Timestamp::now(),
        postman_stale: ui.timings.postman_stale,
    };
    let (graph, panels) = graph(&side, &asked);
    render(
        &DeploymentsPage {
            page,
            status: status(&asked, side.now),
            depots,
            graph,
            panels,
        },
        StatusCode::OK,
    )
}
