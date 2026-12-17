//! The run graph's layout: its boxes, edges, groups, resource rails and caps.

use super::*;
use schedr_model::RunId;

/// A task node of the graph.
#[derive(Debug, Clone)]
pub struct Node {
    /// Whether the master ends it with the first of several tasks (`first_of`, `at_least`).
    pub first_of: bool,
    /// Whether it is what ended such a node.
    pub won: bool,
    /// The box's left edge.
    pub left: f64,
    /// The box's top edge.
    pub top: f64,
    /// The task's ID.
    pub task_id: String,
    /// The ID as it fits in the box.
    pub label: String,
    /// Its state (`none` before the run created it).
    pub state: String,
    /// How its state looks (its CSS classes).
    pub look: String,
    /// Its outcome when it says something (not `SUCCESS`).
    pub outcome: String,
    /// A mapped task: how far its instances are (`2/3 done · 1 failed`).
    pub counts: String,
    /// Its panel: the run page with it open.
    pub href: String,
    /// Its panel alone (htmx).
    pub panel: String,
    /// Whether its panel is open.
    pub selected: bool,
    /// A resource's setup or cleanup: its cap's outline (rounded on top for the setup, at the
    /// bottom for the cleanup, decision 262); empty for any other task.
    pub cap: String,
    /// The band across a cap's rounded side, in the resources' colour: `(x1, x2, y)`.
    pub band: (f64, f64, f64),
    /// The resource it sets up or cleans up; empty for any other task.
    pub resource: String,
    /// The resources it uses, a dot each.
    pub uses: Vec<Badge>,
}

/// A resource's rail on the graph: a line in the side gutter from its setup to its cleanup,
/// shown on hover or selection (decision 262).
#[derive(Debug, Clone)]
pub struct Rail {
    /// The resource.
    pub resource: String,
    /// The SVG path.
    pub path: String,
}

/// An edge of the graph.
#[derive(Debug, Clone)]
pub struct EdgeLine {
    /// The SVG path.
    pub path: String,
    /// Its upstream task.
    pub from: String,
    /// Its downstream task.
    pub to: String,
    /// `data`, `order`, `selection` or `requirement`, with `released` for the link to a
    /// cleanup nothing waits for (its CSS classes).
    pub kind: String,
    /// The outcomes it is taken on (`Rows | Unavailable`); empty for any.
    pub on: String,
    /// Where its label goes: beside its end.
    pub label_x: f64,
    /// See `label_x`.
    pub label_y: f64,
    /// Whether its upstream task ended with an outcome it isn't taken on, was skipped, or is a
    /// branch that didn't choose its downstream task.
    pub not_taken: bool,
    /// A resource's line drawn only on hover or selection of the resource (its setup), or its
    /// summary line (decision 291); empty for any other.
    pub resource: String,
}

/// A dot on a task using a resource, in the resources' colour (decision 291).
#[derive(Debug, Clone)]
pub struct Badge {
    /// Its centre.
    pub x: f64,
    /// See `x`.
    pub y: f64,
    /// The resource (its setup's ID).
    pub resource: String,
}

/// The graph as drawn.
#[derive(Debug, Clone)]
pub struct Graph {
    /// Its width.
    pub width: f64,
    /// Its height.
    pub height: f64,
    /// The task boxes' size.
    pub node_width: f64,
    /// The task boxes' size.
    pub node_height: f64,
    /// The tasks.
    pub nodes: Vec<Node>,
    /// The dependencies.
    pub edges: Vec<EdgeLine>,
    /// The task groups' boxes, outer before inner (decision 65).
    pub groups: Vec<GroupFrame>,
    /// The resources' rails.
    pub rails: Vec<Rail>,
    /// The resources' section, left of the tasks: `(left, top, width, height)`.
    pub resources: Option<(f64, f64, f64, f64)>,
}

/// A task group's box on the graph.
#[derive(Debug, Clone)]
pub struct GroupFrame {
    /// Its left edge.
    pub left: f64,
    /// Its top edge.
    pub top: f64,
    /// Its width.
    pub width: f64,
    /// Its height.
    pub height: f64,
    /// Its name (its own part of its ID).
    pub label: String,
    /// Its ID, for the tooltip.
    pub group_id: String,
    /// Whether it holds what a `first_of` chooses from, not a group of the DAG.
    pub options: bool,
}

/// The run's graph, with what its branches chose.
pub(super) async fn run_graph<T: Transport>(
    deployment: &Deployment<T>,
    run_id: &RunId,
    dag: &serde_json::Value,
    tasks: &[TaskView],
    run_href: &str,
    query: &RunQuery,
) -> Graph {
    let mut chosen = chosen_by_branches(deployment, run_id, dag, tasks).await;
    chosen.extend(first_of_winners(deployment, run_id, dag, tasks).await);
    graph_of(dag, tasks, &chosen, run_href, query.task.as_deref())
}

/// The tasks of a DAG's `first_of` nodes (`first_of`, `at_least`).
pub(super) fn first_of_nodes(dag: &serde_json::Value) -> impl Iterator<Item = &str> {
    dag["tasks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["kind"].as_str() == Some("first_of"))
        .filter_map(|t| t["id"].as_str())
}

/// Who won each `first_of` that succeeded, from its stored output; one that can't be read is
/// left out, its options drawn with no winner.
pub(super) async fn first_of_winners<T: Transport>(
    deployment: &Deployment<T>,
    run_id: &RunId,
    dag: &serde_json::Value,
    tasks: &[TaskView],
) -> BTreeMap<String, Vec<String>> {
    let nodes: Vec<String> = first_of_nodes(dag)
        .filter(|id| {
            tasks.iter().any(|t| {
                t.task_id == *id && t.state == schedr_model::TaskInstanceState::Success.as_str()
            })
        })
        .map(str::to_owned)
        .collect();
    futures_util::stream::iter(nodes)
        .map(|id| async move {
            let output = deployment.client.output(run_id, &id).await.ok()?;
            let winner = &output.value["winner"];
            let winners = match winner.as_str() {
                Some(one) => vec![one.to_owned()],
                None => winner
                    .as_array()?
                    .iter()
                    .filter_map(|w| w.as_str().map(str::to_owned))
                    .collect(),
            };
            Some((id, winners))
        })
        .buffer_unordered(BRANCH_READS)
        .filter_map(std::future::ready)
        .collect()
        .await
}

/// A box around the options of a `first_of`.
pub(super) struct OptionsBox {
    /// The node they lead to.
    pub(super) node: usize,
    /// Its label.
    pub(super) label: String,
    /// The options.
    pub(super) options: Vec<usize>,
}

/// Which `first_of` nodes have their options in one box (decision 351): not a task that is an
/// option of two nodes, options at different depths, in different groups or among the
/// resources. Those keep a dashed line each.
pub(super) fn options_boxes(
    dag: &serde_json::Value,
    ids: &[String],
    pairs: &[(usize, usize)],
    node_group: &[Option<usize>],
    sides: &[(usize, usize)],
) -> Vec<OptionsBox> {
    let index = |id: &str| ids.iter().position(|i| i == id);
    let layer = graph::layers(ids.len(), pairs);
    let aside = |n: usize| {
        sides
            .iter()
            .any(|(setup, cleanup)| *setup == n || *cleanup == n)
    };
    let wanted: Vec<OptionsBox> = dag["tasks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["kind"].as_str() == Some("first_of"))
        .filter_map(|t| {
            let node = index(t["id"].as_str()?)?;
            let options: Vec<usize> = pairs
                .iter()
                .filter(|(_, to)| *to == node)
                .map(|(from, _)| *from)
                .filter(|from| !aside(*from))
                .collect();
            let label = t["at_least"]
                .as_u64()
                .map_or_else(|| "first of".to_owned(), |n| format!("at least {n} of"));
            Some(OptionsBox {
                node,
                label,
                options,
            })
        })
        .collect();
    let in_one = |b: &OptionsBox| {
        let first = b.options.first().copied();
        first.is_some_and(|first| {
            b.options
                .iter()
                .all(|o| layer[*o] == layer[first] && node_group.get(*o) == node_group.get(first))
        }) && wanted.iter().all(|other| {
            other.node == b.node || !other.options.iter().any(|o| b.options.contains(o))
        })
    };
    let keep: Vec<bool> = wanted.iter().map(in_one).collect();
    wanted
        .into_iter()
        .zip(keep)
        .filter_map(|(b, keep)| keep.then_some(b))
        .collect()
}

/// What each `@branch` task that succeeded chose (its stored output, the IDs of its targets;
/// anything else chose nothing, as the master reads it); a branch whose output can't be read
/// is left out, its edges drawn as taken.
pub(crate) async fn chosen_by_branches<T: Transport>(
    deployment: &Deployment<T>,
    run_id: &RunId,
    dag: &serde_json::Value,
    tasks: &[TaskView],
) -> BTreeMap<String, Vec<String>> {
    let succeeded = |id: &str| {
        tasks.iter().any(|t| {
            t.task_id == id && t.state == schedr_model::TaskInstanceState::Success.as_str()
        })
    };
    // Owned: a stream of borrowed IDs isn't `Send` for every lifetime the router asks.
    let branches: Vec<String> = dag["tasks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["branch"].as_bool() == Some(true))
        .filter_map(|t| t["id"].as_str())
        .filter(|id| succeeded(id))
        .map(str::to_owned)
        .collect();
    // Read together, a few at once (B147): one at a time, a refresh took their sum.
    futures_util::stream::iter(branches)
        .map(|id| async move {
            let output = deployment.client.output(run_id, &id).await.ok()?;
            // As the master reads it: anything but a list of IDs chose nothing.
            let targets = output.value.as_array().into_iter().flatten();
            let targets = targets.filter_map(|v| v.as_str().map(str::to_owned));
            Some((id, targets.collect()))
        })
        .buffer_unordered(BRANCH_READS)
        .filter_map(std::future::ready)
        .collect()
        .await
}

/// How many branches' outputs a run's page reads at once.
pub(super) const BRANCH_READS: usize = 8;

/// The graph of the DAG version the run ran with, its tasks coloured by their state; `chosen`
/// is what its branches chose (see [`chosen_by_branches`]).
pub(super) fn graph_of(
    dag: &serde_json::Value,
    tasks: &[TaskView],
    chosen: &BTreeMap<String, Vec<String>>,
    run_href: &str,
    selected: Option<&str>,
) -> Graph {
    let ids: Vec<String> = dag["tasks"]
        .as_array()
        .map(|tasks| {
            tasks
                .iter()
                .filter_map(|t| t["id"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let wait_steps = WaitSteps::of(dag);
    let index = |id: &str| ids.iter().position(|i| i == id);
    let resources = resources_of(dag, index);
    let mut edges = joined_edges(dag, index);
    resource_edges(&mut edges, &resources);
    let pairs: Vec<(usize, usize)> = edges.iter().map(|(f, t, _, _)| (*f, *t)).collect();
    let (mut group_ids, mut specs, mut node_group) = groups_of(dag, &ids);
    // The resources beside the tasks, in a section of their own (the user, 2026-11-05).
    let sides: Vec<(usize, usize)> = resources.iter().map(|r| (r.setup, r.cleanup)).collect();
    let declared_groups = group_ids.len();
    let boxes = options_boxes(dag, &ids, &pairs, &node_group, &sides);
    add_options_groups(&boxes, &mut group_ids, &mut specs, &mut node_group);
    let is_first_of = |id: &str| first_of_nodes(dag).any(|node| node == id);
    let layout = graph::layout_sided(ids.len(), &pairs, &specs, &node_group, &sides);
    let nodes = ids
        .iter()
        .zip(&layout.nodes)
        .map(|(id, placed)| {
            let task = tasks.iter().find(|t| &t.task_id == id && t.map_index == -1);
            let segment = path_segment(id);
            let label = task
                .and_then(|t| t.instances)
                .map_or_else(|| fitted(id, 22), |n| format!("{} ×{n}", fitted(id, 17)));
            let (left, top) = (placed.x - NODE_WIDTH / 2.0, placed.y - NODE_HEIGHT / 2.0);
            let (cap, band, resource) = cap_of(&resources, &ids, index(id), left, top);
            let uses = badges(&resources, &ids, index(id), left, top);
            Node {
                uses,
                left,
                top,
                cap,
                band,
                resource,
                task_id: id.clone(),
                label,
                first_of: is_first_of(id),
                won: first_of_nodes(dag)
                    .any(|node| chosen.get(node).is_some_and(|won| won.contains(id))),
                counts: task
                    .and_then(|t| t.instances)
                    .map(|n| counts(id, n, tasks))
                    .unwrap_or_default(),
                state: task.map_or_else(|| "none".to_owned(), |t| t.state.clone()),
                look: task.map_or_else(|| "none".to_owned(), |t| wait_steps.look(t)),
                outcome: chosen
                    .get(id)
                    .filter(|_| is_first_of(id))
                    .map(|won| won.join(", "))
                    .or_else(|| task.and_then(|t| t.outcome.clone()))
                    .filter(|o| o != "SUCCESS")
                    .map(|o| fitted(&o, 24))
                    .unwrap_or_default(),
                href: format!("{run_href}?task={segment}"),
                panel: format!("{run_href}/tasks/{segment}"),
                selected: selected == Some(id.as_str()),
            }
        })
        .collect();
    let lines = edge_lines(&layout, &edges, tasks, chosen, &ids, dag);
    let grouping = (
        group_ids.as_slice(),
        specs.as_slice(),
        node_group.as_slice(),
    );
    let lines = resource_lines(&resources, &ids, &edges, &layout, grouping, lines);
    let mut groups = group_frames(&layout.boxes, &group_ids);
    let lines = one_line_per_box(lines, &boxes, &layout.boxes, declared_groups, &ids);
    mark_options_frames(&mut groups, &layout.boxes, &boxes, declared_groups, &ids);
    Graph {
        width: layout.width,
        height: layout.height,
        node_width: NODE_WIDTH,
        node_height: NODE_HEIGHT,
        nodes,
        edges: lines,
        groups,
        rails: rails_of(&resources, &ids, &layout.nodes),
        resources: layout.side.map(|b| (b.left, b.top, b.width, b.height)),
    }
}

/// Each options box as a group of the layout, inside the group its tasks are in.
pub(super) fn add_options_groups(
    boxes: &[OptionsBox],
    group_ids: &mut Vec<String>,
    specs: &mut Vec<graph::GroupSpec>,
    node_group: &mut [Option<usize>],
) {
    for options in boxes {
        let parent = options.options.first().and_then(|o| node_group[*o]);
        specs.push(graph::GroupSpec { parent });
        for option in &options.options {
            node_group[*option] = Some(group_ids.len());
        }
        group_ids.push(options.label.clone());
    }
}

/// Which of the frames are options boxes, and what they say.
pub(super) fn mark_options_frames(
    frames: &mut [GroupFrame],
    placed: &[graph::GroupBox],
    boxes: &[OptionsBox],
    declared_groups: usize,
    ids: &[String],
) {
    for (frame, group) in frames.iter_mut().zip(placed) {
        if let Some(options) = group.group.checked_sub(declared_groups) {
            frame.options = true;
            frame.group_id = format!("what {} chooses from", ids[boxes[options].node]);
            frame.label.clone_from(&boxes[options].label);
        }
    }
}

/// A line per route; into a `first_of`, it is an option's.
pub(super) fn edge_lines(
    layout: &graph::Layout,
    edges: &[Joined],
    tasks: &[TaskView],
    chosen: &BTreeMap<String, Vec<String>>,
    ids: &[String],
    dag: &serde_json::Value,
) -> Vec<EdgeLine> {
    layout
        .routes
        .iter()
        .map(|route| {
            let (from, to, kind, on) = &edges[route.edge];
            let upstream = tasks.iter().find(|t| t.task_id == ids[*from]);
            let chose = chosen.get(&ids[*from]);
            let not_taken = not_taken(&edges[route.edge], upstream, chose, &ids[*to]);
            let end = route.points.last().copied().unwrap_or_default();
            EdgeLine {
                from: ids[*from].clone(),
                to: ids[*to].clone(),
                path: path_of(&route.points),
                kind: if first_of_nodes(dag).any(|node| node == ids[*to]) {
                    "option".to_owned()
                } else {
                    kind.clone()
                },
                on: on
                    .as_ref()
                    .map(|on| fitted(&on.join(" | "), 28))
                    .unwrap_or_default(),
                label_x: end.0 + 6.0,
                label_y: end.1 - 12.0,
                not_taken,
                resource: String::new(),
            }
        })
        .collect()
}

/// Each options box's lines replaced by one dashed line from the box to its node (decision 351).
pub(super) fn one_line_per_box(
    lines: Vec<EdgeLine>,
    boxes: &[OptionsBox],
    placed: &[graph::GroupBox],
    declared_groups: usize,
    ids: &[String],
) -> Vec<EdgeLine> {
    let mut kept = Vec::with_capacity(lines.len());
    let mut joined: Vec<(usize, (f64, f64))> = Vec::new();
    for line in lines {
        let its_box = boxes
            .iter()
            .position(|b| ids[b.node] == line.to && b.options.iter().any(|o| ids[*o] == line.from));
        match its_box {
            Some(at) => {
                if !joined.iter().any(|(b, _)| *b == at) {
                    let end = end_of(&line.path).unwrap_or_default();
                    joined.push((at, end));
                }
            }
            None => kept.push(line),
        }
    }
    for (at, end) in joined {
        let frame = placed
            .iter()
            .find(|b| b.group.checked_sub(declared_groups) == Some(at));
        let Some(frame) = frame else { continue };
        let start = (frame.left + frame.width / 2.0, frame.top + frame.height);
        kept.push(EdgeLine {
            from: String::new(),
            to: ids[boxes[at].node].clone(),
            path: path_of(&[start, end]),
            kind: "option".to_owned(),
            on: String::new(),
            label_x: 0.0,
            label_y: 0.0,
            not_taken: false,
            resource: String::new(),
        });
    }
    kept
}

/// The last point of an SVG path from [`path_of`].
pub(super) fn end_of(path: &str) -> Option<(f64, f64)> {
    let last = path
        .rsplit([' ', 'C', 'M', 'L'])
        .find(|part| !part.is_empty())?;
    let (x, y) = last.split_once(',')?;
    Some((x.parse().ok()?, y.parse().ok()?))
}

/// The dots of the resources the task at `at` uses, along its box's top right corner.
pub(super) fn badges(
    resources: &[GraphResource],
    ids: &[String],
    at: Option<usize>,
    left: f64,
    top: f64,
) -> Vec<Badge> {
    resources
        .iter()
        .filter(|r| at.is_some_and(|at| r.users.contains(&at)))
        .enumerate()
        .map(|(k, r)| Badge {
            x: left + NODE_WIDTH - 10.0 - 10.0 * to_f64(k),
            y: top + 10.0,
            resource: ids[r.setup].clone(),
        })
        .collect()
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a small count: a task's resources"
)]
pub(super) const fn to_f64(n: usize) -> f64 {
    n as f64
}

/// A resource's lines cut down (decision 291): when its users share a group, one line from its
/// setup into the group's box and one from the box to its cleanup, the lines to and from each
/// user drawn only on hover; otherwise the lines to its first users and from its last ones, the
/// others on hover. `lines` are `layout`'s routes drawn, in the same order.
pub(super) fn resource_lines(
    resources: &[GraphResource],
    ids: &[String],
    edges: &[Joined],
    layout: &graph::Layout,
    groups: (&[String], &[graph::GroupSpec], &[Option<usize>]),
    mut lines: Vec<EdgeLine>,
) -> Vec<EdgeLine> {
    let (group_ids, specs, node_group) = groups;
    let mut summaries = Vec::new();
    for r in resources {
        let setup_id = &ids[r.setup];
        let into: Vec<usize> = (0..layout.routes.len())
            .filter(|&i| {
                let route = &layout.routes[i];
                route.from == r.setup && r.users.contains(&route.to)
            })
            .collect();
        let out: Vec<usize> = (0..layout.routes.len())
            .filter(|&i| {
                let route = &layout.routes[i];
                route.to == r.cleanup && r.users.contains(&route.from)
            })
            .collect();
        let shared = shared_group(&r.users, (specs, node_group))
            .and_then(|g| layout.boxes.iter().find(|b| b.group == g));
        let hidden: Vec<usize> = if let (Some(frame), Some(&first_in), Some(&first_out)) =
            (shared, into.first(), out.first())
        {
            let rows = r
                .users
                .iter()
                .filter_map(|&u| layout.nodes.get(u))
                .map(|n| n.y);
            let first = rows.clone().fold(f64::INFINITY, f64::min);
            let last = rows.fold(f64::NEG_INFINITY, f64::max);
            let (going, coming) = (&layout.routes[first_in], &layout.routes[first_out]);
            if going.points.len() < 3 || coming.points.len() < 4 {
                continue;
            }
            // Out of the setup to its track (as its own lines go), along it to the users'
            // first row, into the box's left side.
            let mut to_box = going.points[..3].to_vec();
            let track = going.points[2].0;
            to_box.extend([(track, first), (frame.left, first)]);
            // Out of the box's left side at the users' last row, to the cleanup's track,
            // and on as the users' own lines go.
            let back = coming.points[2].0;
            let mut from_box = vec![(frame.left, last), (back, last)];
            from_box.extend_from_slice(&coming.points[3..]);
            let group_id = group_ids.get(frame.group).cloned().unwrap_or_default();
            for (points, kind, from, to) in [
                (
                    to_box,
                    "requirement".to_owned(),
                    setup_id.clone(),
                    group_id.clone(),
                ),
                (
                    from_box,
                    lines[first_out].kind.clone(),
                    group_id,
                    ids[r.cleanup].clone(),
                ),
            ] {
                summaries.push(EdgeLine {
                    path: path_of(&points),
                    from,
                    to,
                    kind: format!("{kind} resource-summary"),
                    on: String::new(),
                    label_x: 0.0,
                    label_y: 0.0,
                    not_taken: false,
                    resource: setup_id.clone(),
                });
            }
            into.into_iter().chain(out).collect()
        } else {
            // Only the lines to its first users stay; those from its last ones are all there
            // is (`resource_edges`).
            let first = first_users(edges, &r.users);
            into.into_iter()
                .filter(|&i| !first.contains(&layout.routes[i].to))
                .collect()
        };
        for i in hidden {
            let line = &mut lines[i];
            line.kind.push_str(" resource-detail");
            line.resource.clone_from(setup_id);
        }
    }
    lines.extend(summaries);
    lines
}

/// The innermost group every one of `users` is in, if any (`groups`: the specs and each
/// node's innermost group).
pub(super) fn shared_group(
    users: &[usize],
    (specs, node_group): (&[graph::GroupSpec], &[Option<usize>]),
) -> Option<usize> {
    let path = |n: usize| {
        let mut path = Vec::new();
        let mut at = node_group.get(n).copied().flatten();
        while let Some(g) = at.filter(|&g| g < specs.len() && path.len() <= specs.len()) {
            path.push(g);
            at = specs[g].parent;
        }
        path.reverse();
        path
    };
    let mut paths = users.iter().map(|&u| path(u));
    let mut common = paths.next()?;
    for other in paths {
        let same = common
            .iter()
            .zip(&other)
            .take_while(|(a, b)| a == b)
            .count();
        common.truncate(same);
    }
    common.last().copied()
}

/// The users no other user comes before: [`last_users`] on the lines reversed.
pub(super) fn first_users(edges: &[Joined], users: &[usize]) -> Vec<usize> {
    let reversed: Vec<Joined> = edges
        .iter()
        .map(|(f, t, kind, on)| (*t, *f, kind.clone(), on.clone()))
        .collect();
    last_users(&reversed, users)
}

/// The task groups' boxes as drawn, labelled with their last segment.
pub(super) fn group_frames(boxes: &[graph::GroupBox], group_ids: &[String]) -> Vec<GroupFrame> {
    boxes
        .iter()
        .map(|b| {
            let id = &group_ids[b.group];
            GroupFrame {
                left: b.left,
                top: b.top,
                width: b.width,
                height: b.height,
                label: fitted(id.rsplit('.').next().unwrap_or(id), 28),
                group_id: id.clone(),
                options: false,
            }
        })
        .collect()
}

/// The users no other user follows: one search from each user over the lines (`O(users ×
/// lines)`), each line read once per search.
pub(super) fn last_users(edges: &[Joined], users: &[usize]) -> Vec<usize> {
    let size = edges
        .iter()
        .map(|(f, t, _, _)| f.max(t) + 1)
        .max()
        .unwrap_or(0);
    let mut next: Vec<Vec<usize>> = vec![Vec::new(); size];
    for (f, t, _, _) in edges {
        next[*f].push(*t);
    }
    let is_user: Vec<bool> = (0..size).map(|i| users.contains(&i)).collect();
    users
        .iter()
        .copied()
        .filter(|&user| {
            let mut seen = vec![false; size];
            let mut stack = next.get(user).cloned().unwrap_or_default();
            while let Some(at) = stack.pop() {
                if std::mem::replace(&mut seen[at], true) {
                    continue;
                }
                if at != user && is_user[at] {
                    return false;
                }
                stack.extend(&next[at]);
            }
            true
        })
        .collect()
}

/// A node's cap, the band across its rounded side, and its resource, for the task at `at` in
/// `ids`, placed at `(left, top)`: none for a task that is neither a setup nor a cleanup.
pub(super) fn cap_of(
    resources: &[GraphResource],
    ids: &[String],
    at: Option<usize>,
    left: f64,
    top: f64,
) -> (String, (f64, f64, f64), String) {
    let (from, to) = (left + CAP_RADIUS, left + NODE_WIDTH - CAP_RADIUS);
    if let Some(r) = resources.iter().find(|r| Some(r.setup) == at) {
        return (
            cap_path(left, top, Cap::Setup),
            (from, to, top + 1.5),
            ids[r.setup].clone(),
        );
    }
    if let Some(r) = resources.iter().find(|r| Some(r.cleanup) == at) {
        let band = (from, to, top + NODE_HEIGHT - 1.5);
        return (
            cap_path(left, top, Cap::Cleanup),
            band,
            ids[r.setup].clone(),
        );
    }
    (String::new(), (0.0, 0.0, 0.0), String::new())
}

/// The resources' rails: from each setup's left side out into the gutter, down, and into its
/// cleanup's left side.
pub(super) fn rails_of(
    resources: &[GraphResource],
    ids: &[String],
    nodes: &[graph::Placed],
) -> Vec<Rail> {
    resources
        .iter()
        .filter_map(|r| {
            let (setup, cleanup) = (nodes.get(r.setup)?, nodes.get(r.cleanup)?);
            let gutter = setup.x.min(cleanup.x) - NODE_WIDTH / 2.0 - RAIL_GUTTER;
            let (from, to) = (setup.x - NODE_WIDTH / 2.0, cleanup.x - NODE_WIDTH / 2.0);
            Some(Rail {
                resource: ids[r.setup].clone(),
                path: format!(
                    "M{from:.1},{:.1} H{gutter:.1} V{:.1} H{to:.1}",
                    setup.y, cleanup.y
                ),
            })
        })
        .collect()
}

/// How far left of its tasks a resource's rail runs (within the graph's margin).
pub(super) const RAIL_GUTTER: f64 = 8.0;

/// The radius of a cap's rounded side.
pub(super) const CAP_RADIUS: f64 = 14.0;

/// Which of a resource's two caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Cap {
    Setup,
    Cleanup,
}

/// A cap's outline at `(left, top)`: rounded on top (a setup) or at the bottom (a cleanup).
pub(super) fn cap_path(left: f64, top: f64, side: Cap) -> String {
    let (w, h, r, k) = (NODE_WIDTH, NODE_HEIGHT, CAP_RADIUS, 3.0);
    let (right, bottom) = (left + w, top + h);
    // The other side's corners stay slightly rounded, like the other boxes.
    match side {
        Cap::Setup => format!(
            "M{left:.1},{:.1} A{r},{r} 0 0 1 {:.1},{top:.1} H{:.1} A{r},{r} 0 0 1 {right:.1},{:.1} \
             V{:.1} A{k},{k} 0 0 1 {:.1},{bottom:.1} H{:.1} A{k},{k} 0 0 1 {left:.1},{:.1} Z",
            top + r,
            left + r,
            right - r,
            top + r,
            bottom - k,
            right - k,
            left + k,
            bottom - k,
        ),
        Cap::Cleanup => format!(
            "M{left:.1},{:.1} A{k},{k} 0 0 1 {:.1},{top:.1} H{:.1} A{k},{k} 0 0 1 {right:.1},{:.1} \
             V{:.1} A{r},{r} 0 0 1 {:.1},{bottom:.1} H{:.1} A{r},{r} 0 0 1 {left:.1},{:.1} Z",
            top + k,
            left + k,
            right - k,
            top + k,
            bottom - r,
            right - r,
            left + r,
            bottom - r,
        ),
    }
}

/// A resource on the graph: its setup, cleanup and users by their position among the tasks.
#[derive(Debug)]
pub(super) struct GraphResource {
    pub(super) setup: usize,
    pub(super) cleanup: usize,
    pub(super) users: Vec<usize>,
    pub(super) blocking: bool,
}

/// The DAG's resources whose setup and cleanup it has (`index` gives a task ID's position).
pub(super) fn resources_of(
    dag: &serde_json::Value,
    index: impl Fn(&str) -> Option<usize>,
) -> Vec<GraphResource> {
    dag["resources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| {
            Some(GraphResource {
                setup: index(r["setup"].as_str()?)?,
                cleanup: index(r["cleanup"].as_str()?)?,
                users: r["users"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|u| index(u.as_str()?))
                    .collect(),
                blocking: r["blocking"].as_bool().unwrap_or(true),
            })
        })
        .collect()
}

/// The lines around resources as the graph draws them: the users' requirement on the cleanup,
/// from the last users only (decision 262), instead of the setup's own link to it; with
/// `blocking`, what follows the group drawn from the cleanup alone, the users' edges to it left
/// out (decision 272); without, the link to the cleanup dashed (`released`).
pub(super) fn resource_edges(edges: &mut Vec<Joined>, resources: &[GraphResource]) {
    for resource in resources {
        let (setup, cleanup) = (resource.setup, resource.cleanup);
        let kind = if resource.blocking {
            "requirement"
        } else {
            "requirement released"
        };
        if resource.users.is_empty() {
            // The setup's own link is the cleanup's only one: dashed when nothing waits for it.
            for edge in edges.iter_mut() {
                if (edge.0, edge.1) == (setup, cleanup) && edge.2 == "requirement" {
                    kind.clone_into(&mut edge.2);
                }
            }
            continue;
        }
        let last = last_users(edges, &resource.users);
        edges.retain(|(f, t, kind, _)| !((*f, *t) == (setup, cleanup) && kind != "data"));
        if resource.blocking {
            let held: Vec<usize> = edges
                .iter()
                .filter(|(f, _, _, _)| *f == cleanup)
                .map(|(_, t, _, _)| *t)
                .collect();
            // A data edge stays: it says where the input comes from, not only the order.
            edges.retain(|(f, t, kind, _)| {
                kind == "data" || !(resource.users.contains(f) && held.contains(t))
            });
        }
        for user in last {
            if !edges.iter().any(|(f, t, _, _)| (*f, *t) == (user, cleanup)) {
                edges.push((user, cleanup, kind.to_owned(), None));
            }
        }
    }
}

/// How far a mapped task's `n` instances are: `2/3 done`, with how many failed.
pub(super) fn counts(task_id: &str, n: usize, tasks: &[TaskView]) -> String {
    use schedr_model::TaskInstanceState as Task;
    let instances = || {
        tasks
            .iter()
            .filter(move |t| t.task_id == task_id && t.map_index >= 0)
    };
    let finished = |s: &str| Task::named(s).is_some_and(Task::is_final);
    let done = instances().filter(|t| finished(&t.state)).count();
    let failed = instances()
        .filter(|t| {
            matches!(
                Task::named(&t.state),
                Some(Task::Failed | Task::UpstreamFailed)
            )
        })
        .count();
    let mut line = format!("{done}/{n} done");
    if failed > 0 {
        let _ = write!(line, " · {failed} failed");
    }
    line
}

/// The DAG's groups (decision 64): their IDs, their nesting, and each task's innermost group
/// (`ids` is the tasks' order). A group or parent the DAG doesn't declare is left out.
pub(super) fn groups_of(
    dag: &serde_json::Value,
    ids: &[String],
) -> (Vec<String>, Vec<graph::GroupSpec>, Vec<Option<usize>>) {
    let declared: Vec<(String, Option<String>)> = dag["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|g| {
            let id = g["id"].as_str()?.to_owned();
            Some((id, g["parent"].as_str().map(str::to_owned)))
        })
        .collect();
    let index = |id: &str| declared.iter().position(|(g, _)| g == id);
    let specs = declared
        .iter()
        .map(|(_, parent)| graph::GroupSpec {
            parent: parent.as_deref().and_then(index),
        })
        .collect();
    let tasks = dag["tasks"].as_array().cloned().unwrap_or_default();
    let node_group = ids
        .iter()
        .map(|id| {
            tasks
                .iter()
                .find(|t| t["id"].as_str() == Some(id))
                .and_then(|t| t["group"].as_str())
                .and_then(index)
        })
        .collect();
    (
        declared.into_iter().map(|(g, _)| g).collect(),
        specs,
        node_group,
    )
}

/// A line of the graph: the pair's upstream and downstream tasks (by index), `data` or
/// `order`, and the outcomes it is taken on (`None`: any).
pub(super) type Joined = (usize, usize, String, Option<Vec<String>>);

/// The DAG's edges, one per pair of tasks (`index` gives a task ID's position).
pub(super) fn joined_edges(
    dag: &serde_json::Value,
    index: impl Fn(&str) -> Option<usize>,
) -> Vec<Joined> {
    // One line per pair of tasks: a pair joined both ways (data and order) is drawn as data,
    // which already orders them; its outcomes those of all its edges (none: any outcome, as
    // soon as one edge takes any).
    let mut edges: Vec<Joined> = Vec::new();
    for edge in dag["edges"].as_array().into_iter().flatten() {
        let (Some(from), Some(to)) = (
            edge["from"].as_str().and_then(&index),
            edge["to"].as_str().and_then(&index),
        ) else {
            continue;
        };
        let kind = edge["kind"].as_str().unwrap_or("data").to_owned();
        let on: Vec<String> = edge["on"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|o| o.as_str().map(str::to_owned))
            .collect();
        let on = (!on.is_empty()).then_some(on);
        match edges.iter_mut().find(|(f, t, _, _)| (*f, *t) == (from, to)) {
            Some(known) => {
                if kind == "data" {
                    known.2 = kind;
                }
                known.3 = match (known.3.take(), on) {
                    (Some(mut all), Some(more)) => {
                        all.extend(
                            more.into_iter()
                                .filter(|o| !all.contains(o))
                                .collect::<Vec<_>>(),
                        );
                        Some(all)
                    }
                    _ => None,
                };
            }
            None => edges.push((from, to, kind, on)),
        }
    }
    edges
}

/// Whether `edge` wasn't taken: its upstream task ended with an outcome it isn't taken on or
/// was skipped, or it is a selection edge to a target its branch didn't choose (`chose`, when
/// known).
pub(super) fn not_taken(
    edge: &Joined,
    upstream: Option<&TaskView>,
    chose: Option<&Vec<String>>,
    to: &str,
) -> bool {
    let (_, _, kind, on) = edge;
    let skipped =
        upstream.is_some_and(|t| t.state == schedr_model::TaskInstanceState::Skipped.as_str());
    if kind == "selection" {
        return skipped || chose.is_some_and(|targets| !targets.iter().any(|t| t == to));
    }
    on.as_ref().is_some_and(|on| {
        skipped
            || upstream.is_some_and(|t| {
                t.state == schedr_model::TaskInstanceState::Success.as_str()
                    && !on.contains(t.outcome.as_ref().unwrap_or(&"SUCCESS".to_owned()))
            })
    })
}

/// An SVG path through `points`: straight down from each point, then a curve to the next.
pub(super) fn path_of(points: &[(f64, f64)]) -> String {
    let mut path = String::new();
    for (i, (x, y)) in points.iter().enumerate() {
        if i == 0 {
            let _ = write!(path, "M{x:.1},{y:.1}");
        } else {
            let (px, py) = points[i - 1];
            let mid = f64::midpoint(py, *y);
            let _ = write!(path, " C{px:.1},{mid:.1} {x:.1},{mid:.1} {x:.1},{y:.1}");
        }
    }
    path
}

/// `text` cut to `chars` characters, an ellipsis marking the cut.
pub(super) fn fitted(text: &str, chars: usize) -> String {
    if text.chars().count() <= chars {
        text.to_owned()
    } else {
        let mut cut: String = text.chars().take(chars.saturating_sub(1)).collect();
        cut.push('…');
        cut
    }
}

#[cfg(test)]
mod resource_tests {
    use super::*;

    #[test]
    fn the_last_users_are_those_no_other_user_follows_and_many_are_quick() {
        // 0 -> 1 -> 2, and 3 alone: 2 and 3 are last.
        let edge = |f: usize, t: usize| (f, t, "data".to_owned(), None);
        let edges = vec![edge(0, 1), edge(1, 2), edge(5, 3)];
        assert_eq!(last_users(&edges, &[0, 1, 2, 3]), [2, 3]);
        // Thousands of independent users: one search each, not one per pair (Codex's review).
        let n = 3_000;
        let wide: Vec<Joined> = (1..=n).map(|u| edge(0, u)).collect();
        let users: Vec<usize> = (1..=n).collect();
        let started = std::time::Instant::now();
        assert_eq!(last_users(&wide, &users).len(), n);
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
    }
}
