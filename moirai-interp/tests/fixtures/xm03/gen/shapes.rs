// XM.03 sequences for XM.01's shapes.ecore, generated side (see common.rs).
// Drawing only (the interpreter's model holds one root object). Every depth:
// title, color, scale; type and ownedLayers (nested lists); a shape's notes;
// a layer's shapes and their notes; the labels and layersByName uw-maps; the
// activeLayer reference, linked and unlinked on replica a only, to an element of
// ownedLayers, which no sequence deletes.

use moirai_crdt::counter::resettable_counter::Counter::{Dec, Inc};
use moirai_crdt::list::nested_list::NestedList as Seq;
use moirai_crdt::map::uw_map::UWMap as MapUpdate;
use moirai_crdt::option::Optional::Set;
use moirai_crdt::register::mv_register::MVRegister::Write;
use moirai_macros::typed_graph::Arc as GraphArc;
use shapes_crdt::classifiers::*;
use shapes_crdt::package::{Shapes as Op, ShapesLog as Log, ShapesValue as Value};
use shapes_crdt::read_as_ecore::ReadAsEcore;
use shapes_crdt::references::{DrawingActiveLayerEdge, Instance, Refs, instance_path};

const MODEL: &str = "shapes";
const DYADIC: [f64; 4] = [0.5, 1.25, 2.5, 4.0];

fn d(op: Drawing) -> Op {
    Op::Drawing(op)
}

/// A note's body edit (inserts only: a note is a nested-list child).
fn note_op(rng: &mut Rng, el: Option<&El>) -> (Note, String) {
    let (t, ti) = text_edit(rng, chars(el, "body"), false);
    (Note::Body(Set(t)), on("Note", "body", set(ti)))
}

/// An edit of a list of notes: insert, update, delete.
fn notes_op(rng: &mut Rng, owner: Option<&El>) -> (Seq<Note>, String) {
    let notes = owner.map(|o| o.all("notes")).unwrap_or_default();
    let n = notes.len();
    if n > 0 && rng.chance(40) {
        let pos = rng.below(n);
        let (op, i) = note_op(rng, Some(notes[pos]));
        (Seq::Update { pos, op }, at(pos, i))
    } else if deletes() && n > 1 && rng.chance(35) {
        let pos = rng.below(n);
        (Seq::Delete { pos }, del(pos))
    } else {
        let pos = rng.below(n + 1);
        let (op, i) = note_op(rng, None);
        (Seq::Insert { pos, op }, ins(pos, i))
    }
}

/// An edit of one shape of class cls (Square, Circle, ShapeKind); never a default value.
fn shape_op(rng: &mut Rng, cls: &str, el: Option<&El>) -> (ShapeKind, String) {
    let interp_cls = cls;
    match rng.below(3) {
        0 => {
            let v = *rng.pick(&DYADIC);
            let op = match cls {
                "Square" => ShapeKind::Square(Square::Side(Set(Inc(v)))),
                "Circle" => ShapeKind::Circle(Circle::Radius(Set(Inc(v)))),
                _ => {
                    let (t, ti) = text_edit(rng, chars(el, "match"), false);
                    return (ShapeKind::ShapeKindModel(ShapeKindModel::MatchField(Set(t))), on("ShapeKind", "match", set(ti)));
                }
            };
            let feature = if cls == "Square" { "side" } else { "radius" };
            (op, on(interp_cls, feature, set(leaf("inc", s_float(v)))))
        }
        1 => {
            let v = rng.below(5) as i32 + 1;
            (wrap(cls, Shape::SelfField(Set(Inc(v)))), on(interp_cls, "self", set(leaf("inc", s_int(v as i64)))))
        }
        _ => {
            let (op, i) = notes_op(rng, el);
            (wrap(cls, Shape::Notes(op)), on(interp_cls, "notes", i))
        }
    }
}

fn wrap(cls: &str, op: Shape) -> ShapeKind {
    match cls {
        "Square" => ShapeKind::Square(Square::ShapeSuper(op)),
        "Circle" => ShapeKind::Circle(Circle::ShapeSuper(op)),
        _ => ShapeKind::ShapeKindModel(ShapeKindModel::ShapeSuper(op)),
    }
}

/// An edit of a list of shapes (Drawing.type or Layer.shapes), tag its element name.
fn shapes_op(rng: &mut Rng, owner: Option<&El>, tag: &str) -> (Seq<ShapeKind>, String) {
    let shapes = owner.map(|o| o.all(tag)).unwrap_or_default();
    let n = shapes.len();
    if n > 0 && rng.chance(45) {
        let pos = rng.below(n);
        let cls = if rng.chance(90) { shapes[pos].class().to_string() } else { rng.pick(&["Square", "Circle", "ShapeKind"]).to_string() };
        let same = cls == shapes[pos].class();
        let (op, i) = shape_op(rng, &cls, if same { Some(shapes[pos]) } else { None });
        (Seq::Update { pos, op }, at(pos, i))
    } else if deletes() && n > 1 && rng.chance(35) {
        let pos = rng.below(n);
        (Seq::Delete { pos }, del(pos))
    } else {
        let pos = rng.below(n + 1);
        let cls = *rng.pick(&["Square", "Circle", "ShapeKind"]);
        let (op, i) = shape_op(rng, cls, None);
        (Seq::Insert { pos, op }, ins(pos, i))
    }
}

/// An edit of one layer.
fn layer_op(rng: &mut Rng, el: Option<&El>) -> (Layer, String) {
    if el.is_none() || rng.chance(40) {
        let v = rng.below(9) as i64 + 1;
        (Layer::Depth(Set(Inc(v))), on("Layer", "depth", set(leaf("inc", s_int(v)))))
    } else {
        let (op, i) = shapes_op(rng, el, "shapes");
        (Layer::Shapes(op), on("Layer", "shapes", i))
    }
}

fn vertex(p: &Play, seat: usize, path: &str) -> Option<Instance> {
    p.value(seat).refs.node_weights().find(|v| instance_path(v).to_string() == path).cloned()
}

fn step(p: &Play, rng: &mut Rng, seat: usize) -> (Op, String) {
    let doc = p.doc(seat);
    let drawing = doc.all("shp:Drawing").first().copied();
    let layers = drawing.map(|x| x.all("ownedLayers")).unwrap_or_default();
    let (op, i) = match rng.below(9) {
        0 => {
            let (t, ti) = text_edit(rng, chars(drawing, "title"), true);
            (d(Drawing::Title(Set(t))), on("Drawing", "title", set(ti)))
        }
        1 => {
            let (c, lit) = rng.pick(&[(Color::Red, "red"), (Color::Green, "green")]).clone();
            (d(Drawing::Color(Set(Write(c)))), on("Drawing", "color", set(leaf("write", s_enum("Color", lit)))))
        }
        2 => {
            let v = *rng.pick(&[0.5f32, 1.25, -0.25, 2.5]);
            if rng.chance(20) {
                (d(Drawing::Scale(Set(Dec(v)))), on("Drawing", "scale", set(leaf("dec", s_float(f64::from(v))))))
            } else {
                (d(Drawing::Scale(Set(Inc(v)))), on("Drawing", "scale", set(leaf("inc", s_float(f64::from(v))))))
            }
        }
        3 | 4 => {
            let (op, i) = shapes_op(rng, drawing, "type");
            (d(Drawing::TypeField(op)), on("Drawing", "type", i))
        }
        5 => {
            let n = layers.len();
            if n > 0 && rng.chance(60) {
                let pos = rng.below(n);
                let (op, i) = layer_op(rng, Some(layers[pos]));
                (d(Drawing::OwnedLayers(Seq::Update { pos, op })), on("Drawing", "ownedLayers", at(pos, i)))
            } else {
                let pos = rng.below(n + 1);
                let (op, i) = layer_op(rng, None);
                (d(Drawing::OwnedLayers(Seq::Insert { pos, op })), on("Drawing", "ownedLayers", ins(pos, i)))
            }
        }
        6 => {
            let k = *rng.pick(&["a", "b", "B", "z&", "\u{e9}"]);
            let entry = drawing.and_then(|x| x.all("labels").into_iter().find(|e| e.attr("key") == Some(k)));
            let (t, ti) = text_edit(rng, chars(entry, "text"), false);
            (d(Drawing::Labels(MapUpdate::Update(k.to_string(), t))), on("Drawing", "labels", key(s_text(k), ti)))
        }
        7 => {
            let k = *rng.pick(&["top", "Base", "mid"]);
            let layer = drawing
                .and_then(|x| x.all("layersByName").into_iter().find(|e| e.attr("name") == Some(k)))
                .and_then(|e| e.all("layer").first().copied());
            let (op, i) = layer_op(rng, layer);
            (d(Drawing::LayersByName(MapUpdate::Update(k.to_string(), op))), on("Drawing", "layersByName", key(s_text(k), i)))
        }
        _ => {
            // activeLayer, on replica a only: unlink the current target, or link an owned layer.
            let linked = drawing.and_then(|x| x.attr("activeLayer")).map(|t| t.trim_start_matches('#').to_string());
            let source = drawing.and_then(|x| vertex(p, seat, &x.path()));
            if seat == 0 && !layers.is_empty() && source.is_some() {
                let (name, pos) = match &linked {
                    Some(id) => ("unlink", layers.iter().position(|l| l.attr("xmi:id") == Some(id.as_str())).expect("the linked layer is an owned layer")),
                    None => ("link", rng.below(layers.len())),
                };
                let Some(Instance::LayerId(target)) = vertex(p, seat, &layers[pos].path()) else { panic!("no vertex for the owned layer") };
                let Some(Instance::DrawingId(source)) = source else { panic!("no vertex for the drawing") };
                let arc = Refs::DrawingToLayer(GraphArc { source, target, kind: DrawingActiveLayerEdge });
                let op = if name == "link" { Op::AddReference(arc) } else { Op::RemoveReference(arc) };
                (op, on("Drawing", "activeLayer", link(name, &[q("ownedLayers"), p_at(pos)])))
            } else {
                let (t, ti) = text_edit(rng, chars(drawing, "title"), false);
                (d(Drawing::Title(Set(t))), on("Drawing", "title", set(ti)))
            }
        }
    };
    (op, i)
}

fn fixed(_: &mut Play) {
    panic!("shapes has no fixed sequence");
}

include!("common.rs");
