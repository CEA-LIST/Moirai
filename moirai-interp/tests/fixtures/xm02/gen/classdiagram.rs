// XM.02 golden scenarios for class_diagram.ecore, generated side. The same
// scenarios, in the interpreter's operations, are in ../../../xm02_read_xmi.rs.

use moirai_crdt::flag::dw_flag::DWFlag;
use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::option::Optional::Set;
use moirai_crdt::register::mv_register::MVRegister;
use moirai_crdt::register::po_register::PORegister;
use moirai_crdt::register::to_register::TORegister;
use moirai_crdt::register::unique_register::Register;
use moirai_crdt::set::rw_set::RWSet;
use moirai_crdt::set::aw_set::AWSet as SetUpdate;
use classdiagram_crdt::classifiers::*;
use classdiagram_crdt::package::{Classdiagram as Op, ClassdiagramLog as Log, ClassdiagramValue as Value};
use classdiagram_crdt::read_as_ecore::ReadAsEcore;

fn ch(pos: usize, c: char) -> ListUpdate<char> {
    ListUpdate::Insert { content: c, pos }
}

/// The empty model: the three roots, untouched.
fn empty(_: &mut Play) {}

/// Every feature of Class written once on `a`: each register kind, the
/// flag, the enumeration, both sets. Only Class: the interpreter's model holds
/// one root object, so Feature and Relation stay as an untouched model has them.
fn edits(p: &mut Play) {
    p.a(Op::Class(Class::Name(Set(ch(0, 'C')))));
    p.a(Op::Class(Class::QualifiedName(Set(Register::Write("p.C".to_string())))));
    p.a(Op::Class(Class::Author(Set(Register::Write("ann".to_string())))));
    p.a(Op::Class(Class::Stereotype(Set(PORegister::Write("s".to_string())))));
    p.a(Op::Class(Class::Layer(Set(TORegister::Write("L1".to_string())))));
    p.a(Op::Class(Class::IsAbstract(Set(DWFlag::Enable))));
    p.a(Op::Class(Class::Visibility(Set(MVRegister::Write(Visibility::Private)))));
    p.a(Op::Class(Class::Tags(SetUpdate::Add("t2".to_string()))));
    p.a(Op::Class(Class::Tags(SetUpdate::Add("t1".to_string()))));
    p.a(Op::Class(Class::Invariants(RWSet::Add("i".to_string()))));
}

/// `a` writes Class's name (seen by both); then `a` and `b` concurrently
/// write the multi-value `visibility` and add a tag each to the add-wins
/// `tags`: both values of each are read.
fn apart(p: &mut Play) {
    p.a(Op::Class(Class::Name(Set(ch(0, 'C')))));
    p.to_b();
    p.a(Op::Class(Class::Visibility(Set(MVRegister::Write(Visibility::Private)))));
    p.a(Op::Class(Class::Tags(SetUpdate::Add("b".to_string()))));
    p.b(Op::Class(Class::Visibility(Set(MVRegister::Write(Visibility::Protected)))));
    p.b(Op::Class(Class::Tags(SetUpdate::Add("a".to_string()))));
}

const SCENARIOS: [(&str, fn(&mut Play)); 3] = [("empty", empty), ("edits", edits), ("apart", apart)];

include!("common.rs");
