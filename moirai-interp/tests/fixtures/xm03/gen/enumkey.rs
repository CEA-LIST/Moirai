// XM.03 sequences for enumkey.ecore (this item's fixture: the smallest metamodel
// with an enum-keyed uw-map, none of XM.02's five models has one), generated side
// (see common.rs). Holder's byColor, text values keyed by Color, whose literals
// red, Green, blue, b_Lack sort differently by literal name and by the generated
// enum's Debug name (Red, Green, Blue, BLack). The fixed sequence puts every key in
// literal order. No map with object values: on such a map, when the value class is
// not referenceable, Arachne f3f94bb writes the entry's and the value's xmi:id
// alike (a first draft of this fixture, Holder.parts, showed it).

use moirai_crdt::list::eg_walker::List as ListUpdate;
use moirai_crdt::map::uw_map::UWMap as MapUpdate;
use enumkey_crdt::classifiers::*;
use enumkey_crdt::package::{Enumkey as Op, EnumkeyLog as Log, EnumkeyValue as Value};
use enumkey_crdt::read_as_ecore::ReadAsEcore;

const MODEL: &str = "enumkey";
const COLORS: [(Color, &str); 4] = [(Color::Red, "red"), (Color::Green, "Green"), (Color::Blue, "blue"), (Color::BLack, "b_Lack")];

fn label(c: Color, lit: &str, t: ListUpdate<char>, ti: String) -> (Op, String) {
    (Op::Holder(Holder::ByColor(MapUpdate::Update(c, t))), on("Holder", "byColor", key(s_enum("Color", lit), ti)))
}

fn step(p: &Play, rng: &mut Rng, seat: usize) -> (Op, String) {
    let doc = p.doc(seat);
    let h = doc.all("ek:Holder").first().copied();
    let (c, lit) = rng.pick(&COLORS).clone();
    let entry = h.and_then(|h| h.all("byColor").into_iter().find(|e| e.attr("color") == Some(lit)));
    let (t, ti) = text_edit(rng, chars(entry, "text"), false);
    label(c, lit, t, ti)
}

fn fixed(p: &mut Play) {
    for (n, (c, lit)) in COLORS.iter().enumerate() {
        let (op, i) = label(c.clone(), lit, ListUpdate::Insert { content: char::from(b'p' + n as u8), pos: 0 }, chr(0, char::from(b'p' + n as u8)));
        p.send(0, op, i);
    }
}

include!("common.rs");
