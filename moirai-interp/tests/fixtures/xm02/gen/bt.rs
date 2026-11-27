// XM.02 golden scenarios for behavior_tree.ecore, generated side. The same
// scenarios, in the interpreter's operations, are in ../../../xm02_read_xmi.rs.

use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::option::Optional::Set;
use moirai_macros::typed_graph::Arc as GraphArc;
use bt_crdt::classifiers::*;
use bt_crdt::package::{Behaviortree as Op, BehaviortreeLog as Log, BehaviortreeValue as Value};
use bt_crdt::read_as_ecore::ReadAsEcore;
use bt_crdt::references::{Instance, OutFlowPortEntryEdge, Refs};

fn ch(pos: usize, c: char) -> ListUpdate<char> {
    ListUpdate::Insert { content: c, pos }
}

/// An operation on `Root.main`.
fn main_(op: BehaviorTree) -> Op {
    Op::Root(Root::Main(op))
}

/// `main.child` as a Sequence, through ControlNode.
fn sequence(op: ControlNode) -> BehaviorTree {
    BehaviorTree::Child(Box::new(TreeNodeKind::ControlNode(ControlNodeKind::Sequence(Sequence::ControlNodeSuper(op)))))
}

/// An OpenDoor, through ExecutionNode and Action.
fn open_door(op: ExecutionNode) -> Box<TreeNodeKind> {
    Box::new(TreeNodeKind::ExecutionNode(ExecutionNodeKind::Action(ActionKind::OpenDoor(OpenDoor::ActionSuper(
        Action::ExecutionNodeSuper(op),
    )))))
}

/// An IsDoorOpen, through ExecutionNode and Condition.
fn is_door_open(op: ExecutionNode) -> Box<TreeNodeKind> {
    Box::new(TreeNodeKind::ExecutionNode(ExecutionNodeKind::Condition(ConditionKind::IsDoorOpen(IsDoorOpen::ConditionSuper(
        Condition::ExecutionNodeSuper(op),
    )))))
}

/// The empty model.
fn empty(_: &mut Play) {}

/// One tree on `a`: main's id, main's child a Sequence named `s` whose
/// children are an OpenDoor (with an out port) and an Inverter of an
/// IsDoorOpen, a blackboard entry the port's `entry` links to, and a second
/// tree in `behaviortrees`.
fn edits(p: &mut Play) {
    p.a(main_(BehaviorTree::Id(ch(0, 'm'))));
    p.a(main_(sequence(ControlNode::TreeNodeSuper(TreeNode::Name(Set(ch(0, 's')))))));
    p.a(main_(sequence(ControlNode::Children(Seq::Insert { pos: 0, op: open_door(ExecutionNode::TreeNodeSuper(TreeNode::Id(ch(0, 'o')))) }))));
    p.a(main_(sequence(ControlNode::Children(Seq::Insert {
        pos: 1,
        op: Box::new(TreeNodeKind::Decorator(DecoratorKind::Inverter(Inverter::DecoratorSuper(Decorator::Child(is_door_open(
            ExecutionNode::TreeNodeSuper(TreeNode::Id(ch(0, 'c'))),
        )))))),
    }))));
    p.a(main_(sequence(ControlNode::Children(Seq::Update { pos: 0, op: open_door(ExecutionNode::Outflowports(Seq::Insert { pos: 0, op: OutFlowPort::New })) }))));
    p.a(main_(BehaviorTree::Blackboard(Blackboard::Entries(Seq::Insert { pos: 0, op: BlackboardEntry::Key(ch(0, 'k')) }))));
    p.a(main_(BehaviorTree::Blackboard(Blackboard::Entries(Seq::Update { pos: 0, op: BlackboardEntry::Value(ch(0, 'v')) }))));
    p.a(Op::Root(Root::Behaviortrees(Seq::Insert { pos: 0, op: BehaviorTree::Id(ch(0, 't')) })));
    let refs = p.value(0).refs;
    let port = refs.node_weights().find_map(|v| match v {
        Instance::OutFlowPortId(id) => Some(id.clone()),
        _ => None,
    });
    let entry = refs.node_weights().find_map(|v| match v {
        Instance::BlackboardEntryId(id) => Some(id.clone()),
        _ => None,
    });
    p.a(Op::AddReference(Refs::OutFlowPortToBlackboardEntry(GraphArc {
        source: port.expect("the port's vertex"),
        target: entry.expect("the entry's vertex"),
        kind: OutFlowPortEntryEdge,
    })));
}

/// `a` makes main's child a Sequence while `b` concurrently makes it an
/// OpenDoor: the child holds both, written in TreeNode's variant rank
/// (ExecutionNode before ControlNode).
fn conflict(p: &mut Play) {
    p.a(main_(sequence(ControlNode::TreeNodeSuper(TreeNode::Name(Set(ch(0, 's')))))));
    p.b(main_(BehaviorTree::Child(open_door(ExecutionNode::TreeNodeSuper(TreeNode::Id(ch(0, 'o')))))));
}

const SCENARIOS: [(&str, fn(&mut Play)); 3] = [("empty", empty), ("edits", edits), ("conflict", conflict)];

include!("common.rs");
