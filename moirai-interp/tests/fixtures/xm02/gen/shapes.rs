// XM.02 golden scenarios for XM.01's shapes.ecore, generated side. The same
// scenarios, in the interpreter's operations, are in ../../../xm02_read_xmi.rs.

use moirai_crdt::counter::resettable_counter::Counter::Inc;
use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::map::uw_map::UWMap as MapUpdate;
use moirai_crdt::option::Optional::Set;
use moirai_crdt::register::mv_register::MVRegister::Write;
use moirai_macros::typed_graph::Arc as GraphArc;
use shapes_crdt::classifiers::*;
use shapes_crdt::package::{Shapes as Op, ShapesLog as Log, ShapesValue as Value};
use shapes_crdt::read_as_ecore::ReadAsEcore;
use shapes_crdt::references::{DrawingActiveLayerEdge, Instance, Refs};

fn d(op: Drawing) -> Op {
    Op::Drawing(op)
}

fn ch(pos: usize, c: char) -> ListUpdate<char> {
    ListUpdate::Insert { content: c, pos }
}

fn title(p: &mut Play, text: &str) {
    for (at, c) in text.chars().enumerate() {
        p.a(d(Drawing::Title(Set(ch(at, c)))));
    }
}

fn label(p: &mut Play, key: &str, text: &str) {
    for (at, c) in text.chars().enumerate() {
        p.a(d(Drawing::Labels(MapUpdate::Update(key.to_string(), ch(at, c)))));
    }
}

/// The empty model.
fn empty(_: &mut Play) {}

/// Every feature of the fixture written once on `a`: text with characters
/// XML escapes, an enum, an EFloat counter, a list of three subclasses in an
/// order that is neither declaration nor name order (Circle, Square, ShapeKind),
/// a deleted element, the inherited `self` and `notes`, a layer holding a
/// shape, a text uw-map (three keys put in an order that is not key order), a
/// containment uw-map, and `activeLayer` linked to the owned layer. No key is
/// removed (see json.rs: Moirai v0.8.2 serves a removed key with a default).
fn edits(p: &mut Play) {
    title(p, "R&D <\"x\">");
    p.a(d(Drawing::Color(Set(Write(Color::Green)))));
    p.a(d(Drawing::Scale(Set(Inc(1.5f32)))));
    p.a(d(Drawing::TypeField(Seq::Insert { pos: 0, op: ShapeKind::Square(Square::Side(Set(Inc(2.5)))) })));
    p.a(d(Drawing::TypeField(Seq::Update { pos: 0, op: ShapeKind::Square(Square::ShapeSuper(Shape::SelfField(Set(Inc(3))))) })));
    p.a(d(Drawing::TypeField(Seq::Update {
        pos: 0,
        op: ShapeKind::Square(Square::ShapeSuper(Shape::Notes(Seq::Insert { pos: 0, op: Note::Body(Set(ch(0, 'n'))) }))),
    })));
    p.a(d(Drawing::TypeField(Seq::Insert { pos: 1, op: ShapeKind::ShapeKindModel(ShapeKindModel::MatchField(Set(ch(0, 'm')))) })));
    p.a(d(Drawing::TypeField(Seq::Insert { pos: 2, op: ShapeKind::Circle(Circle::Radius(Set(Inc(9.0)))) })));
    p.a(d(Drawing::TypeField(Seq::Delete { pos: 2 })));
    p.a(d(Drawing::TypeField(Seq::Insert { pos: 0, op: ShapeKind::Circle(Circle::Radius(Set(Inc(1.25)))) })));
    p.a(d(Drawing::OwnedLayers(Seq::Insert { pos: 0, op: Layer::Depth(Set(Inc(7))) })));
    p.a(d(Drawing::OwnedLayers(Seq::Update {
        pos: 0,
        op: Layer::Shapes(Seq::Insert { pos: 0, op: ShapeKind::Circle(Circle::Radius(Set(Inc(0.5)))) }),
    })));
    label(p, "b", "B");
    label(p, "a", "A");
    label(p, "c", "C");
    p.a(d(Drawing::LayersByName(MapUpdate::Update("top".to_string(), Layer::Depth(Set(Inc(1)))))));
    let refs = p.value(0).refs;
    let drawing = refs.node_weights().find_map(|v| match v {
        Instance::DrawingId(id) => Some(id.clone()),
        _ => None,
    });
    let layer = refs.node_weights().find_map(|v| match v {
        Instance::LayerId(id) if id.0.to_string().contains("owned_layers") => Some(id.clone()),
        _ => None,
    });
    p.a(Op::AddReference(Refs::DrawingToLayer(GraphArc {
        source: drawing.expect("the drawing's vertex"),
        target: layer.expect("the owned layer's vertex"),
        kind: DrawingActiveLayerEdge,
    })));
}

const SCENARIOS: [(&str, fn(&mut Play)); 2] = [("empty", empty), ("edits", edits)];

include!("common.rs");
