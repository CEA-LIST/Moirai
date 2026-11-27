// XM.02 golden scenarios for kitchen_sink.ecore, generated side. The same
// scenarios, in the interpreter's operations, are in ../../../xm02_read_xmi.rs.

use moirai_crdt::bag::aw_bag::AWBag as BagUpdate;
use moirai_crdt::counter::resettable_counter::Counter::Inc;
use moirai_crdt::flag::ew_flag::EWFlag as FlagUpdate;
use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::option::Optional::Set;
use moirai_crdt::register::mv_register::MVRegister::Write;
use moirai_crdt::set::aw_set::AWSet as SetUpdate;
use kitchen_crdt::classifiers::*;
use kitchen_crdt::package::{Test as Op, TestLog as Log, TestValue as Value};
use kitchen_crdt::read_as_ecore::ReadAsEcore;

fn short(pos: usize, v: i16) -> ListUpdate<i16> {
    ListUpdate::Insert { content: v, pos }
}

/// The empty model: the three roots, untouched.
fn empty(_: &mut Play) {}

/// Every attribute of Foo written once on `a`: each Ecore builtin type,
/// the four multi-valued shapes, the bounds. Only Foo: the interpreter's model
/// holds one root object, so Bar and Baz stay as an untouched model has them.
fn edits(p: &mut Play) {
    for (pos, c) in "a<b".chars().enumerate() {
        p.a(Op::Foo(Foo::MyString(Set(ListUpdate::Insert { content: c, pos }))));
    }
    p.a(Op::Foo(Foo::MyInt(Set(Inc(-3)))));
    p.a(Op::Foo(Foo::MyBoolean(Set(FlagUpdate::Enable))));
    p.a(Op::Foo(Foo::MyChar(Set(Write('z')))));
    p.a(Op::Foo(Foo::MyLong(Set(Inc(5_000_000_000)))));
    p.a(Op::Foo(Foo::MyFloat(Set(Inc(0.1f32)))));
    p.a(Op::Foo(Foo::MyDouble(Set(Inc(0.1)))));
    p.a(Op::Foo(Foo::MyByte(Set(Inc(-1)))));
    p.a(Op::Foo(Foo::MyShort(Set(Inc(2)))));
    p.a(Op::Foo(Foo::Bounds0inf(short(0, 5))));
    p.a(Op::Foo(Foo::Bounds0inf(short(0, 4))));
    p.a(Op::Foo(Foo::Bounds11(Inc(1))));
    p.a(Op::Foo(Foo::SimpleList(Seq::Insert { pos: 0, op: FlagUpdate::Enable })));
    // Enable twice: Moirai v0.8.2's nested list hides a child whose value is the default.
    p.a(Op::Foo(Foo::SimpleList(Seq::Insert { pos: 1, op: FlagUpdate::Enable })));
    p.a(Op::Foo(Foo::UniqueList(short(0, 7))));
    p.a(Op::Foo(Foo::Bag(BagUpdate::Add(3))));
    p.a(Op::Foo(Foo::Bag(BagUpdate::Add(3))));
    p.a(Op::Foo(Foo::Bag(BagUpdate::Add(-2))));
    p.a(Op::Foo(Foo::Set(SetUpdate::Add(9))));
    p.a(Op::Foo(Foo::Set(SetUpdate::Add(10))));
}

const SCENARIOS: [(&str, fn(&mut Play)); 2] = [("empty", empty), ("edits", edits)];

include!("common.rs");
