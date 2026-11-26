// XM.03 sequences for behavior_tree.ecore, generated side (see common.rs). Root
// only (the interpreter's model holds one root object): main and the list of
// behaviortrees; a tree's ID, child and blackboard; every node class (the three
// actions, the condition, the inverter, sequence and fallback, the subtree) at
// every depth to five, through Decorator.child, ControlNode.children and
// SubTree.tree; the out and in ports; the port's entry reference, linked and
// unlinked on replica a only, to an entry of main's blackboard, which no
// sequence deletes. A node class differing from the one in place is written now
// and then, so concurrent edits leave conflicts of different subclasses.

use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::option::Optional::Set;
use moirai_macros::typed_graph::Arc as GraphArc;
use bt_crdt::classifiers::*;
use bt_crdt::package::{Behaviortree as Op, BehaviortreeLog as Log, BehaviortreeValue as Value};
use bt_crdt::read_as_ecore::ReadAsEcore;
use bt_crdt::references::{InFlowPortEntryEdge, Instance, OutFlowPortEntryEdge, Refs, instance_path};

const MODEL: &str = "bt";
const NODES: [&str; 8] = ["OpenDoor", "EnterRoom", "CloseDoor", "IsDoorOpen", "Inverter", "Sequence", "Fallback", "SubTree"];

/// What a step found to link or unlink: the port's path, its class, the entry's
/// path and index in main's blackboard, link or unlink.
struct Linking {
    port: String,
    out: bool,
    entry: String,
    index: usize,
    link: bool,
}

struct Ctx<'a> {
    rng: &'a mut Rng,
    seat: usize,
    /// main's blackboard entries, as replica seat serves them.
    entries: Vec<(String, String)>,
    linking: Option<Linking>,
}

fn exec(cls: &str, op: ExecutionNode) -> TreeNodeKind {
    match cls {
        "OpenDoor" => TreeNodeKind::ExecutionNode(ExecutionNodeKind::Action(ActionKind::OpenDoor(OpenDoor::ActionSuper(Action::ExecutionNodeSuper(op))))),
        "EnterRoom" => TreeNodeKind::ExecutionNode(ExecutionNodeKind::Action(ActionKind::EnterRoom(EnterRoom::ActionSuper(Action::ExecutionNodeSuper(op))))),
        "CloseDoor" => TreeNodeKind::ExecutionNode(ExecutionNodeKind::Action(ActionKind::CloseDoor(CloseDoor::ActionSuper(Action::ExecutionNodeSuper(op))))),
        _ => TreeNodeKind::ExecutionNode(ExecutionNodeKind::Condition(ConditionKind::IsDoorOpen(IsDoorOpen::ConditionSuper(Condition::ExecutionNodeSuper(op))))),
    }
}

fn control(cls: &str, op: ControlNode) -> TreeNodeKind {
    if cls == "Sequence" {
        TreeNodeKind::ControlNode(ControlNodeKind::Sequence(Sequence::ControlNodeSuper(op)))
    } else {
        TreeNodeKind::ControlNode(ControlNodeKind::Fallback(Fallback::ControlNodeSuper(op)))
    }
}

/// A TreeNode edit (ID or name) on a node of class cls.
fn tree_node(cls: &str, op: TreeNode) -> TreeNodeKind {
    match cls {
        "Inverter" => TreeNodeKind::Decorator(DecoratorKind::Inverter(Inverter::DecoratorSuper(Decorator::TreeNodeSuper(op)))),
        "Sequence" | "Fallback" => control(cls, ControlNode::TreeNodeSuper(op)),
        "SubTree" => TreeNodeKind::SubTree(SubTree::TreeNodeSuper(op)),
        _ => exec(cls, ExecutionNode::TreeNodeSuper(op)),
    }
}

/// An insert into a text that only grows (it sits inside a nested-list child).
fn grow(rng: &mut Rng, len: usize) -> (ListUpdate<char>, String) {
    text_edit(rng, len, false)
}

/// An edit of the node in one slot; el is one element written there (a conflict
/// writes several), or none for a new node.
fn node_op(cx: &mut Ctx, el: Option<&El>, depth: usize) -> (TreeNodeKind, String) {
    let kinds: &[&str] = if depth >= 5 { &NODES[..4] } else { &NODES };
    let cls = match el {
        Some(e) if cx.rng.chance(85) => e.class().to_string(),
        _ => cx.rng.pick(kinds).to_string(),
    };
    let el = el.filter(|e| e.class() == cls);
    let cls = cls.as_str();
    let structural = el.is_some() && cx.rng.chance(60) && depth < 5;
    if !structural {
        if cx.rng.chance(50) {
            let (t, ti) = grow(cx.rng, chars(el, "ID"));
            return (tree_node(cls, TreeNode::Id(t)), on(cls, "ID", ti));
        }
        let (t, ti) = grow(cx.rng, chars(el, "name"));
        return (tree_node(cls, TreeNode::Name(Set(t))), on(cls, "name", set(ti)));
    }
    match cls {
        "Inverter" => {
            let kids = el.map(|e| e.all("child")).unwrap_or_default();
            let kid = if kids.is_empty() { None } else { Some(kids[cx.rng.below(kids.len())]) };
            let (op, i) = node_op(cx, kid, depth + 1);
            (TreeNodeKind::Decorator(DecoratorKind::Inverter(Inverter::DecoratorSuper(Decorator::Child(Box::new(op))))), on(cls, "child", i))
        }
        "Sequence" | "Fallback" => {
            let kids = el.map(|e| e.all("children")).unwrap_or_default();
            let n = kids.len();
            let (op, i) = if n > 0 && cx.rng.chance(50) {
                let pos = cx.rng.below(n);
                let (op, i) = node_op(cx, Some(kids[pos]), depth + 1);
                (Seq::Update { pos, op: Box::new(op) }, at(pos, i))
            } else if deletes() && n > 1 && cx.rng.chance(35) {
                let pos = cx.rng.below(n);
                (Seq::Delete { pos }, del(pos))
            } else {
                let pos = cx.rng.below(n + 1);
                let (op, i) = node_op(cx, None, depth + 1);
                (Seq::Insert { pos, op: Box::new(op) }, ins(pos, i))
            };
            (control(cls, ControlNode::Children(op)), on(cls, "children", i))
        }
        "SubTree" => {
            let tree = el.and_then(|e| e.all("tree").first().copied());
            let (op, i) = tree_op(cx, tree, depth + 1, false);
            (TreeNodeKind::SubTree(SubTree::Tree(op)), on(cls, "tree", i))
        }
        _ => {
            let out = cx.rng.chance(50);
            let tag = if out { "outflowports" } else { "inflowports" };
            let port_cls = if out { "OutFlowPort" } else { "InFlowPort" };
            let ports = el.map(|e| e.all(tag)).unwrap_or_default();
            let n = ports.len();
            let (op, i) = if n > 0 && cx.seat == 0 && !cx.entries.is_empty() && cx.rng.chance(50) {
                // Link or unlink the port's entry; the operation itself is a top-level AddReference.
                let pos = cx.rng.below(n);
                let (index, linking) = match ports[pos].attr("entry") {
                    Some(target) => {
                        let id = target.trim_start_matches('#');
                        (cx.entries.iter().position(|(eid, _)| eid == id).expect("the linked entry is one of main's"), false)
                    }
                    None => (cx.rng.below(cx.entries.len()), true),
                };
                cx.linking = Some(Linking { port: ports[pos].path(), out, entry: cx.entries[index].1.clone(), index, link: linking });
                let leaf_op = link(if linking { "link" } else { "unlink" }, &[q("main"), q("blackboard"), q("entries"), p_at(index)]);
                (Seq::Delete { pos: usize::MAX }, at(pos, on(port_cls, "entry", leaf_op)))
            } else if deletes() && n > 0 && cx.rng.chance(30) {
                let pos = cx.rng.below(n);
                (Seq::Delete { pos }, del(pos))
            } else {
                let pos = cx.rng.below(n + 1);
                (Seq::Insert { pos, op: () }, ins(pos, is(port_cls, new_())))
            };
            let op = match (out, op) {
                (true, Seq::Insert { pos, .. }) => ExecutionNode::Outflowports(Seq::Insert { pos, op: OutFlowPort::New }),
                (true, Seq::Delete { pos }) => ExecutionNode::Outflowports(Seq::Delete { pos }),
                (false, Seq::Insert { pos, .. }) => ExecutionNode::Inflowports(Seq::Insert { pos, op: InFlowPort::New }),
                (false, Seq::Delete { pos }) => ExecutionNode::Inflowports(Seq::Delete { pos }),
                _ => unreachable!(),
            };
            (exec(cls, op), on(cls, tag, i))
        }
    }
}

/// An edit of one BehaviorTree; main is true for Root.main (whose entries are never deleted).
fn tree_op(cx: &mut Ctx, el: Option<&El>, depth: usize, main: bool) -> (BehaviorTree, String) {
    match cx.rng.below(3) {
        0 => {
            let (t, ti) = grow(cx.rng, chars(el, "ID"));
            (BehaviorTree::Id(t), on("BehaviorTree", "ID", ti))
        }
        1 => {
            let kids = el.map(|e| e.all("child")).unwrap_or_default();
            let kid = if kids.is_empty() { None } else { Some(kids[cx.rng.below(kids.len())]) };
            let (op, i) = node_op(cx, kid, depth + 1);
            (BehaviorTree::Child(Box::new(op)), on("BehaviorTree", "child", i))
        }
        _ => {
            let entries = el.and_then(|e| e.all("blackboard").first().copied()).map(|b| b.all("entries")).unwrap_or_default();
            let n = entries.len();
            let (op, i) = if n > 0 && cx.rng.chance(50) {
                let pos = cx.rng.below(n);
                let (op, i) = if cx.rng.chance(50) {
                    let (t, ti) = grow(cx.rng, chars(Some(entries[pos]), "key"));
                    (BlackboardEntry::Key(t), on("BlackboardEntry", "key", ti))
                } else {
                    let (t, ti) = grow(cx.rng, chars(Some(entries[pos]), "value"));
                    (BlackboardEntry::Value(t), on("BlackboardEntry", "value", ti))
                };
                (Seq::Update { pos, op }, at(pos, i))
            } else if deletes() && !main && n > 1 && cx.rng.chance(35) {
                let pos = cx.rng.below(n);
                (Seq::Delete { pos }, del(pos))
            } else {
                let pos = cx.rng.below(n + 1);
                let (t, ti) = grow(cx.rng, 0);
                (Seq::Insert { pos, op: BlackboardEntry::Key(t) }, ins(pos, on("BlackboardEntry", "key", ti)))
            };
            (BehaviorTree::Blackboard(Blackboard::Entries(op)), on("BehaviorTree", "blackboard", on("Blackboard", "entries", i)))
        }
    }
}

fn vertex(p: &Play, seat: usize, path: &str) -> Instance {
    p.value(seat).refs.node_weights().find(|v| instance_path(v).to_string() == path).cloned().unwrap_or_else(|| panic!("no vertex at {path}"))
}

fn step(p: &Play, rng: &mut Rng, seat: usize) -> (Op, String) {
    let doc = p.doc(seat);
    let root = doc.all("behaviortree:Root").first().copied();
    let main = root.and_then(|r| r.all("main").first().copied());
    let entries = main
        .and_then(|m| m.all("blackboard").first().copied())
        .map(|b| b.all("entries").iter().map(|e| (e.attr("xmi:id").unwrap_or_default().to_string(), e.path())).collect())
        .unwrap_or_default();
    let mut cx = Ctx { rng, seat, entries, linking: None };
    let (op, i) = if cx.rng.chance(65) {
        let (op, i) = tree_op(&mut cx, main, 0, true);
        (Op::Root(Root::Main(op)), on("Root", "main", i))
    } else {
        let trees = root.map(|r| r.all("behaviortrees")).unwrap_or_default();
        let n = trees.len();
        let (op, i) = if n > 0 && cx.rng.chance(60) {
            let pos = cx.rng.below(n);
            let (op, i) = tree_op(&mut cx, Some(trees[pos]), 0, false);
            (Seq::Update { pos, op }, at(pos, i))
        } else if deletes() && n > 1 && cx.rng.chance(35) {
            let pos = cx.rng.below(n);
            (Seq::Delete { pos }, del(pos))
        } else {
            let pos = cx.rng.below(n + 1);
            let (t, ti) = grow(cx.rng, 0);
            (Seq::Insert { pos, op: BehaviorTree::Id(t) }, ins(pos, on("BehaviorTree", "ID", ti)))
        };
        (Op::Root(Root::Behaviortrees(op)), on("Root", "behaviortrees", i))
    };
    let op = match cx.linking.take() {
        None => op,
        Some(l) => {
            let Instance::BlackboardEntryId(target) = vertex(p, seat, &l.entry) else { panic!("not an entry") };
            let _ = l.index;
            let refs = if l.out {
                let Instance::OutFlowPortId(source) = vertex(p, seat, &l.port) else { panic!("not an out port") };
                Refs::OutFlowPortToBlackboardEntry(GraphArc { source, target, kind: OutFlowPortEntryEdge })
            } else {
                let Instance::InFlowPortId(source) = vertex(p, seat, &l.port) else { panic!("not an in port") };
                Refs::InFlowPortToBlackboardEntry(GraphArc { source, target, kind: InFlowPortEntryEdge })
            };
            if l.link { Op::AddReference(refs) } else { Op::RemoveReference(refs) }
        }
    };
    (op, i)
}

fn fixed(_: &mut Play) {
    panic!("bt has no fixed sequence");
}

include!("common.rs");
