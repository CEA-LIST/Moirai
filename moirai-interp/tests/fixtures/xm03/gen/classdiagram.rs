// XM.03 sequences for class_diagram.ecore, generated side (see common.rs). Class
// only (the interpreter's model holds one root object): each register kind, the
// flag, the enumeration, both sets. The last-writer-wins, fair and total-order
// registers (qualifiedName, author, layer) are written on replica a only: a
// concurrent write there is decided by a tie-break the spec excludes.

use moirai_crdt::flag::dw_flag::DWFlag;
use moirai_crdt::option::Optional::Set;
use moirai_crdt::register::mv_register::MVRegister;
use moirai_crdt::register::po_register::PORegister;
use moirai_crdt::register::to_register::TORegister;
use moirai_crdt::register::unique_register::Register;
use moirai_crdt::set::aw_set::AWSet as SetUpdate;
use moirai_crdt::set::rw_set::RWSet;
use classdiagram_crdt::classifiers::*;
use classdiagram_crdt::package::{Classdiagram as Op, ClassdiagramLog as Log, ClassdiagramValue as Value};
use classdiagram_crdt::read_as_ecore::ReadAsEcore;

const MODEL: &str = "classdiagram";

fn class(op: Class, feature: &str, inner: String) -> (Op, String) {
    (Op::Class(op), on("Class", feature, inner))
}

fn words(el: Option<&El>, attr: &str) -> Vec<String> {
    el.and_then(|e| e.attr(attr)).map(|v| v.split_whitespace().map(str::to_string).collect()).unwrap_or_default()
}

fn step(p: &Play, rng: &mut Rng, seat: usize) -> (Op, String) {
    let doc = p.doc(seat);
    let c = doc.all("classdiagram:Class").first().copied();
    let word = rng.pick(&["p.C", "ann", "z", "a&b", "<s>"]).to_string();
    let pick = rng.below(9);
    let pick = if seat == 1 && matches!(pick, 1 | 2 | 4) { 0 } else { pick };
    let (op, i) = match pick {
        0 => {
            let (t, ti) = text_edit(rng, chars(c, "name"), true);
            class(Class::Name(Set(t)), "name", set(ti))
        }
        1 => class(Class::QualifiedName(Set(Register::Write(word.clone()))), "qualifiedName", set(leaf("write", s_text(&word)))),
        2 => class(Class::Author(Set(Register::Write(word.clone()))), "author", set(leaf("write", s_text(&word)))),
        3 => class(Class::Stereotype(Set(PORegister::Write(word.clone()))), "stereotype", set(leaf("write", s_text(&word)))),
        4 => class(Class::Layer(Set(TORegister::Write(word.clone()))), "layer", set(leaf("write", s_text(&word)))),
        5 => {
            if rng.chance(60) {
                class(Class::IsAbstract(Set(DWFlag::Enable)), "isAbstract", set(bare("enable")))
            } else {
                class(Class::IsAbstract(Set(DWFlag::Disable)), "isAbstract", set(bare("disable")))
            }
        }
        6 => {
            let (v, lit) = rng.pick(&[(Visibility::Public, "Public"), (Visibility::Protected, "Protected"), (Visibility::Package, "Package"), (Visibility::Private, "Private")]).clone();
            class(Class::Visibility(Set(MVRegister::Write(v))), "visibility", set(leaf("write", s_enum("Visibility", lit))))
        }
        7 => {
            let present = words(c, "tags");
            if !present.is_empty() && rng.chance(35) {
                let w = rng.pick(&present).clone();
                class(Class::Tags(SetUpdate::Remove(w.clone())), "tags", leaf("remove", s_text(&w)))
            } else {
                let w = rng.pick(&["t1", "t2", "b", "a", "z9"]).to_string();
                class(Class::Tags(SetUpdate::Add(w.clone())), "tags", leaf("add", s_text(&w)))
            }
        }
        _ => {
            let present = words(c, "invariants");
            if !present.is_empty() && rng.chance(35) {
                let w = rng.pick(&present).clone();
                class(Class::Invariants(RWSet::Remove(w.clone())), "invariants", leaf("remove", s_text(&w)))
            } else {
                let w = rng.pick(&["i", "j", "k2"]).to_string();
                class(Class::Invariants(RWSet::Add(w.clone())), "invariants", leaf("add", s_text(&w)))
            }
        }
    };
    (op, i)
}

fn fixed(_: &mut Play) {
    panic!("classdiagram has no fixed sequence");
}

include!("common.rs");
