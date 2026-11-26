//! The generated path's XMI read: one model state as `ReadAsEcore` writes it.
//!
//! The writer is a port of Arachne f3f94bb's `arachne-xmi/src/runtime.rs`
//! (Apache-2.0) and of the visitors `arachne-codegen/src/codegen/read_as_ecore/`
//! generates: the same `quick-xml` writer, the same attribute sorting and
//! escaping, the same element names and the same order of children. The facts
//! the generated code decides at compile time -- class order, root order,
//! variant rank, feature names and type names -- are read from the profile
//! `describe --xmi-profile` writes; the descriptor in force supplies the
//! multiplicities, which the profile does not carry.
//!
//! The model itself is read through [`read_identified`], so the XMI writer
//! never walks the node tree: it walks the same document `eval` serves, with
//! each element's store identity beside it, and writes references as links to
//! the identities of the elements in the same document. Ids are therefore free
//! to differ from the generated path's path ids: the comparison renumbers
//! every document by document order.
//!
//! Known gap, as in XM.01: a non-containment reference of descriptor kind
//! `reference` (an `eOpposite`, carried as a string) is skipped; nothing here
//! writes it.

use std::collections::{HashMap, HashSet};

use moirai_semantics::{
    ClassSemantics, FeatureSlot, KeyKind, LeafRule, MergeRule, MetamodelSemantics, Shape,
};
use quick_xml::{
    Writer as XmlWriter,
    events::{BytesDecl, BytesEnd, BytesStart, Event},
};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::eval::{CONFLICT, ECLASS, ID, identities, read_identified};
use crate::log::ModelLog;
use crate::node::{LeafSite, Node, ObjectNode, Shaped, Site, Target, shaped};
use crate::refs::is_foreign;

/// The XMI facts `arachne describe --xmi-profile` wrote for one metamodel.
///
/// XM.01's profile, version 1. Only the parts `ReadAsEcore` uses are kept;
/// every name and order the generated code compiles in comes from here.
#[derive(Debug, Clone, Deserialize)]
pub struct XmiProfile {
    #[serde(rename = "nsPrefix")]
    ns_prefix: String,
    #[serde(rename = "nsURI")]
    ns_uri: String,
    roots: Vec<Root>,
    classes: std::collections::BTreeMap<String, Class>,
}

#[derive(Debug, Clone, Deserialize)]
struct Root {
    class: String,
}

#[derive(Debug, Clone, Deserialize)]
struct Class {
    #[serde(rename = "xsiType")]
    xsi_type: String,
    #[serde(default)]
    supers: Vec<Super>,
    #[serde(default)]
    variants: Vec<String>,
    #[serde(default)]
    features: Vec<Feature>,
}

#[derive(Debug, Clone, Deserialize)]
struct Super {
    class: String,
}

#[derive(Debug, Clone, Deserialize)]
struct Feature {
    name: String,
    #[serde(rename = "ecoreType", default)]
    ecore_type: Option<String>,
    #[serde(default)]
    map: Option<MapFeature>,
}

#[derive(Debug, Clone, Deserialize)]
struct MapFeature {
    entry: String,
    key: String,
    value: String,
}

/// One model state as the generated `ReadAsEcore` query writes it, or why this
/// state cannot be written.
pub fn read_xmi(log: &ModelLog, profile: &XmiProfile) -> Result<String, String> {
    let sem = log
        .semantics()
        .ok_or_else(|| "the model holds no metamodel".to_string())?;
    let sem: &MetamodelSemantics = sem;
    let descriptor = log
        .descriptor()
        .ok_or_else(|| "the model holds no descriptor".to_string())?;
    let descriptor: Value = serde_json::from_str(descriptor)
        .map_err(|why| format!("the model's descriptor is not JSON: {why}"))?;
    let document = read_identified(sem, log.root());
    let mut served = HashSet::new();
    identities(&document, &mut served);
    if let Some((feature, identity)) = dangling_link(sem, log.root(), &served) {
        return Err(format!(
            "`{feature}` links to `{identity}`, an object outside the model"
        ));
    }
    let mut xmi = Xmi {
        profile,
        sem,
        bounds: lower_bounds(&descriptor),
        served: &served,
        writer: Writer::new(&profile.ns_prefix, &profile.ns_uri),
        next: 0,
    };
    xmi.roots(&document)?;
    let bytes = xmi.writer.finish();
    String::from_utf8(bytes).map_err(|why| format!("the XMI document is not UTF-8: {why}"))
}

/// Every attribute's lower bound, by declaring class and feature name: the
/// one fact `attributes.rs` takes from the descriptor and not from the plan.
fn lower_bounds(descriptor: &Value) -> HashMap<String, i64> {
    let mut bounds = HashMap::new();
    let Some(classes) = descriptor.get("classes").and_then(Value::as_object) else {
        return bounds;
    };
    for (class, body) in classes {
        for kind in ["attributes", "containments"] {
            let Some(features) = body.get(kind).and_then(Value::as_array) else {
                continue;
            };
            for feature in features {
                let (Some(name), Some(lower)) = (
                    feature.get("name").and_then(Value::as_str),
                    feature.get("lowerBound").and_then(Value::as_i64),
                ) else {
                    continue;
                };
                bounds.insert(format!("{class}\u{0}{name}"), lower);
            }
        }
    }
    bounds
}

struct Xmi<'a> {
    profile: &'a XmiProfile,
    sem: &'a MetamodelSemantics,
    bounds: HashMap<String, i64>,
    /// Every identity an element of the document carries; a reference must
    /// name one of them (F2).
    served: &'a HashSet<String>,
    writer: Writer,
    next: u64,
}

impl Xmi<'_> {
    fn roots(&mut self, document: &Value) -> Result<(), String> {
        for root in &self.profile.roots {
            let class = self.class(&root.class)?.clone();
            if class.variants.is_empty() {
                let members = members(document);
                let found = members
                    .into_iter()
                    .find(|value| class_of(value) == Some(root.class.as_str()));
                match found {
                    Some(value) => {
                        self.write_class(&root.class, Some(value), &class.xsi_type, None)?
                    }
                    None => self.write_class(&root.class, None, &class.xsi_type, None)?,
                }
            } else {
                let mut members: Vec<&Value> = members(document)
                    .into_iter()
                    .filter(|value| {
                        class_of(value).is_some_and(|class| self.descends(class, &root.class))
                    })
                    .collect();
                members.sort_by(|left, right| {
                    let left = self.rank(&root.class, class_of(left).unwrap_or(""));
                    let right = self.rank(&root.class, class_of(right).unwrap_or(""));
                    left.cmp(&right)
                });
                for value in members {
                    let class =
                        class_of(value).ok_or_else(|| "an element without eClass".to_string())?;
                    let xsi_type = self.class(class)?.xsi_type.clone();
                    self.write_class(class, Some(value), &xsi_type, None)?;
                }
            }
        }
        for value in members(document) {
            let class = class_of(value).ok_or_else(|| "an element without eClass".to_string())?;
            if !self.root_writes(class) {
                return Err(format!(
                    "a root object of class `{class}` falls under no profile root"
                ));
            }
        }
        Ok(())
    }

    fn root_writes(&self, class: &str) -> bool {
        self.profile
            .roots
            .iter()
            .any(|root| match self.profile.classes.get(&root.class) {
                Some(root_class) if root_class.variants.is_empty() => class == root.class,
                Some(_) => self.descends(class, &root.class),
                None => false,
            })
    }

    fn write_class(
        &mut self,
        class_name: &str,
        fields: Option<&Value>,
        element: &str,
        xmi_type: Option<&str>,
    ) -> Result<(), String> {
        let id = fields
            .and_then(|fields| fields.get(ID))
            .and_then(Value::as_str)
            .map(|identity| format!("arachne_{}", hex(identity)))
            .unwrap_or_else(|| self.id());
        let mut attrs = Attributes::default();
        attrs.push_value("xmi:id", id);
        if let Some(xmi_type) = xmi_type {
            attrs.push_value("xsi:type", xmi_type);
        }
        self.attributes(class_name, fields, &mut attrs)?;
        self.writer.start(element, &attrs);
        self.children(class_name, fields)?;
        self.writer.end(element);
        Ok(())
    }

    /// One value at a containment: an object, or the members of a conflict in
    /// the profile's variant rank.
    fn write_slot(&mut self, element: &str, target: Target, value: &Value) -> Result<(), String> {
        let Target::Class(target) = target else {
            return Err("a root has no containing feature".to_string());
        };
        let family = self
            .sem
            .classes
            .get(target.index())
            .ok_or_else(|| format!("no class at slot {}", target.0))?
            .name
            .to_string();
        if let Some(conflict) = value.get(CONFLICT).and_then(Value::as_array) {
            let mut values: Vec<&Value> = conflict.iter().collect();
            values.sort_by(|left, right| {
                let left = self.rank(&family, class_of(left).unwrap_or(""));
                let right = self.rank(&family, class_of(right).unwrap_or(""));
                left.cmp(&right)
            });
            for value in values {
                self.write_member(element, value)?;
            }
            return Ok(());
        }
        self.write_member(element, value)
    }

    fn write_member(&mut self, element: &str, value: &Value) -> Result<(), String> {
        let class = class_of(value).ok_or_else(|| "an element without eClass".to_string())?;
        let xsi_type = self.class(class)?.xsi_type.clone();
        self.write_class(class, Some(value), element, Some(&xsi_type))
    }

    fn attributes(
        &self,
        class_name: &str,
        fields: Option<&Value>,
        attrs: &mut Attributes,
    ) -> Result<(), String> {
        let class = self.class(class_name)?.clone();
        for sup in &class.supers {
            self.attributes(&sup.class, fields, attrs)?;
        }
        for feature in &class.features {
            let Some(ecore_type) = &feature.ecore_type else {
                continue;
            };
            let shape = {
                let rule = self.rule(class_name, &feature.name)?;
                shaped(rule).map_err(|reason| {
                    format!(
                        "`{class_name}.{}` is unsupported: {}",
                        feature.name,
                        reason.as_str()
                    )
                })?
            };
            let value = fields.and_then(|fields| fields.get(&feature.name));
            let scalar = matches!(shape, Shaped::Bare(Site::Leaf(LeafSite::Scalar(_))));
            let values = if value.is_none() && scalar {
                let leaf = self.leaf(class_name, &feature.name)?;
                vec![default_scalar(leaf).to_string()]
            } else {
                self.attribute_values(shape, ecore_type, value)?
            };
            let force = scalar
                || matches!(shape, Shaped::Optional(_)) && value.is_some()
                || self.lower(class_name, &feature.name) > 0;
            attrs.push_values(&feature.name, values, force);
        }
        self.references(class_name, fields, attrs)?;
        Ok(())
    }

    /// The links of every identity reference visible on `class_name`, as the
    /// generated reference index writes them.
    fn references(
        &self,
        class_name: &str,
        fields: Option<&Value>,
        attrs: &mut Attributes,
    ) -> Result<(), String> {
        let Some(class) = self.sem_class(class_name) else {
            return Ok(());
        };
        for feature in &class.declared {
            match feature.merge {
                MergeRule::IdentityReference { .. } => {}
                MergeRule::Reference { .. } => {
                    // XM.01's known gap: a descriptor `reference` (an eOpposite)
                    // is skipped here, though the generated path writes every
                    // non-containment EReference through its reference index.
                    continue;
                }
                _ => continue,
            }
            let Some(value) = fields.and_then(|fields| fields.get(&*feature.name)) else {
                continue;
            };
            let mut targets = Vec::new();
            match value {
                Value::String(identity) => {
                    targets.push(self.reference(class_name, &feature.name, identity)?)
                }
                Value::Array(items) => {
                    for item in items {
                        let identity = item.as_str().ok_or_else(|| {
                            format!(
                                "`{class_name}.{}` holds a non-string reference",
                                feature.name
                            )
                        })?;
                        targets.push(self.reference(class_name, &feature.name, identity)?);
                    }
                }
                Value::Null => {}
                _ => {
                    return Err(format!(
                        "`{class_name}.{}` holds a reference value the profile does not describe",
                        feature.name
                    ));
                }
            }
            attrs.push_values(&*feature.name, targets, false);
        }
        Ok(())
    }

    /// A reference target's `#` token, or a refusal naming the feature and the
    /// identity when no element of the document carries it (F2). The backstop:
    /// whatever the walk above misses, no `#` token names an unwritten element.
    fn reference(&self, class_name: &str, feature: &str, identity: &str) -> Result<String, String> {
        if !self.served.contains(identity) {
            return Err(format!(
                "`{class_name}.{feature}` links to `{identity}`, an object outside the model"
            ));
        }
        Ok(format!("#arachne_{}", hex(identity)))
    }

    fn children(&mut self, class_name: &str, fields: Option<&Value>) -> Result<(), String> {
        let class = self.class(class_name)?.clone();
        for sup in &class.supers {
            self.children(&sup.class, fields)?;
        }
        for feature in &class.features {
            if feature.ecore_type.is_some() {
                continue;
            }
            if let Some(map) = feature.map.clone() {
                self.map(class_name, feature, &map, fields)?;
                continue;
            }
            let rule = self.rule(class_name, &feature.name)?;
            if matches!(
                rule,
                MergeRule::Reference { .. } | MergeRule::IdentityReference { .. }
            ) {
                continue;
            }
            let shape = shaped(rule).map_err(|reason| {
                format!(
                    "`{class_name}.{}` is unsupported: {}",
                    feature.name,
                    reason.as_str()
                )
            })?;
            let value = fields.and_then(|fields| fields.get(&feature.name));
            match (shape, value) {
                (Shaped::Bare(Site::Object(target)), Some(value)) => {
                    self.write_slot(&feature.name, target, value)?;
                }
                // A single containment of a record is eager on the generated
                // path: an untouched parent still holds the child. A union is
                // `Unset`, which writes nothing.
                (Shaped::Bare(Site::Object(target)), None) => {
                    if let Target::Class(slot) = target
                        && !target.is_family(self.sem)
                    {
                        let child = self
                            .sem
                            .classes
                            .get(slot.index())
                            .ok_or_else(|| format!("no class at slot {}", slot.0))?
                            .name
                            .to_string();
                        let xsi_type = self.class(&child)?.xsi_type.clone();
                        self.write_class(&child, None, &feature.name, Some(&xsi_type))?;
                    }
                }
                (Shaped::Optional(Site::Object(target)), Some(value)) => {
                    self.write_slot(&feature.name, target, value)?;
                }
                (Shaped::Optional(Site::Object(_)), None) => {}
                (Shaped::Sequence(Site::Object(target)), Some(Value::Array(items))) => {
                    for item in items {
                        self.write_slot(&feature.name, target, item)?;
                    }
                }
                (Shaped::Sequence(Site::Object(_)), None) => {}
                (Shaped::Sequence(Site::Object(_)), Some(_)) => {
                    return Err(format!(
                        "`{class_name}.{}` is a sequence whose value is not an array",
                        feature.name
                    ));
                }
                _ => {
                    return Err(format!(
                        "`{class_name}.{}` is not a containment the profile describes",
                        feature.name
                    ));
                }
            }
        }
        Ok(())
    }

    fn map(
        &mut self,
        class_name: &str,
        feature: &Feature,
        map: &MapFeature,
        fields: Option<&Value>,
    ) -> Result<(), String> {
        let entry = self.class(&map.entry)?.clone();
        let value_feature = entry
            .features
            .iter()
            .find(|feature| feature.name == map.value)
            .cloned();
        let key = match self.rule(class_name, &feature.name)? {
            MergeRule::Containment {
                shape: Shape::Keyed { key },
                ..
            }
            | MergeRule::Attribute {
                shape: Shape::Keyed { key },
                ..
            } => *key,
            _ => {
                return Err(format!(
                    "`{class_name}.{}` is not a keyed collection",
                    feature.name
                ));
            }
        };
        let empty = Map::new();
        let entries = fields
            .and_then(|fields| fields.get(&feature.name))
            .and_then(Value::as_object)
            .unwrap_or(&empty);
        let mut entries: Vec<(&String, &Value)> = entries.iter().collect();
        entries.sort_by_key(|(left, _)| self.key_order(key, left));
        for (entry_key, value) in entries {
            let mut attrs = Attributes::default();
            attrs.push_value("xmi:id", self.id());
            attrs.push_value("xsi:type", entry.xsi_type.clone());
            attrs.push_value(&map.key, entry_key.clone());
            if let Some(feature) = &value_feature
                && let Some(ecore_type) = &feature.ecore_type
            {
                let shape = {
                    let rule = self.rule(&map.entry, &map.value)?;
                    shaped(rule).map_err(|reason| {
                        format!(
                            "`{}.{}` is unsupported: {}",
                            map.entry,
                            map.value,
                            reason.as_str()
                        )
                    })?
                };
                let values = self.attribute_values(shape, ecore_type, Some(value))?;
                let force = matches!(shape, Shaped::Bare(Site::Leaf(LeafSite::Scalar(_))))
                    || matches!(shape, Shaped::Optional(_))
                    || self.lower(&map.entry, &map.value) > 0;
                attrs.push_values(&map.value, values, force);
            }
            self.writer.start(&feature.name, &attrs);
            if let Some(feature) = &value_feature
                && feature.ecore_type.is_none()
                && feature.map.is_none()
            {
                let target = match self.rule(&map.entry, &map.value)? {
                    MergeRule::Containment { target, .. } => *target,
                    _ => {
                        return Err(format!(
                            "`{}.{}` is not a containment",
                            map.entry, map.value
                        ));
                    }
                };
                self.write_slot(&map.value, Target::Class(target), value)?;
            }
            self.writer.end(&feature.name);
        }
        Ok(())
    }

    /// The values of one attribute, formatted as `attributes.rs` formats them:
    /// a sequence and an ordered set keep their order, a set, a bag and a
    /// multi-valued register are sorted by their rendered strings.
    fn attribute_values(
        &self,
        shape: Shaped,
        ecore_type: &str,
        value: Option<&Value>,
    ) -> Result<Vec<String>, String> {
        let Some(value) = value else {
            return Ok(Vec::new());
        };
        match shape {
            Shaped::Sequence(_) => match value {
                Value::Array(items) => {
                    let mut values = Vec::new();
                    for item in items {
                        values.extend(self.one_value(item, ecore_type)?);
                    }
                    Ok(values)
                }
                _ => Err(format!("a sequence attribute holds {value}, not an array")),
            },
            Shaped::Bare(Site::Leaf(LeafSite::OrderedSet)) => match value {
                Value::Array(items) => Ok(items
                    .iter()
                    .map(|item| self.scalar(item, ecore_type))
                    .collect()),
                _ => Err(format!(
                    "an ordered set attribute holds {value}, not an array"
                )),
            },
            Shaped::Bare(Site::Leaf(LeafSite::Set(_)))
            | Shaped::Bare(Site::Leaf(LeafSite::Bag)) => {
                let mut values: Vec<String> = match value {
                    Value::Array(items) => items
                        .iter()
                        .map(|item| self.scalar(item, ecore_type))
                        .collect(),
                    _ => vec![self.scalar(value, ecore_type)],
                };
                values.sort();
                Ok(values)
            }
            // A keyed optional attribute reads as an array; the generated path
            // writes its value, not the array.
            Shaped::Optional(_) => match value {
                Value::Array(items) => {
                    let mut values: Vec<String> = items
                        .iter()
                        .filter(|item| !item.is_null())
                        .map(|item| self.scalar(item, ecore_type))
                        .collect();
                    values.sort();
                    Ok(values)
                }
                _ => self.one_value(value, ecore_type),
            },
            _ => self.one_value(value, ecore_type),
        }
    }

    /// One value as `primitive_value_to_values` reads it: a conflict's members
    /// flattened and sorted, a null absent, an array refused, anything else a
    /// single scalar.
    fn one_value(&self, value: &Value, ecore_type: &str) -> Result<Vec<String>, String> {
        if let Some(conflict) = value.get(CONFLICT).and_then(Value::as_array) {
            let mut values: Vec<String> = conflict
                .iter()
                .map(|item| self.scalar(item, ecore_type))
                .collect();
            values.sort();
            Ok(values)
        } else if value.is_null() {
            Ok(Vec::new())
        } else if value.is_array() {
            Err(
                "an attribute holds an array where the profile describes a single value"
                    .to_string(),
            )
        } else {
            Ok(vec![self.scalar(value, ecore_type)])
        }
    }

    /// One scalar as `ReadAsEcore`'s `scalar_to_string` renders it. `EFloat`
    /// is narrowed back to `f32` before Display, because the read widened it
    /// to `f64`.
    fn scalar(&self, value: &Value, ecore_type: &str) -> String {
        match ecore_type {
            "EFloat" => value
                .as_f64()
                .map(|value| (value as f32).to_string())
                .unwrap_or_else(|| text(value)),
            "EDouble" => value
                .as_f64()
                .map(|value| value.to_string())
                .unwrap_or_else(|| text(value)),
            "EBoolean" => value
                .as_bool()
                .map(|value| value.to_string())
                .unwrap_or_else(|| text(value)),
            "EByte" | "EShort" | "EInt" | "ELong" => value
                .as_i64()
                .map(|value| value.to_string())
                .unwrap_or_else(|| text(value)),
            _ => text(value),
        }
    }

    fn leaf(&self, class_name: &str, feature: &str) -> Result<LeafRule, String> {
        match self.rule(class_name, feature)? {
            MergeRule::Attribute { leaf, .. } => Ok(*leaf),
            _ => Err(format!("`{class_name}.{feature}` is not an attribute")),
        }
    }

    fn rule(&self, class_name: &str, feature: &str) -> Result<&MergeRule, String> {
        let class = self
            .sem_class(class_name)
            .ok_or_else(|| format!("no class `{class_name}` in the table"))?;
        let slot = class
            .visible
            .iter()
            .position(|(name, _, _)| &**name == feature)
            .ok_or_else(|| format!("`{class_name}` has no feature `{feature}`"))?;
        let (_, owner, declared) = &class.visible[slot];
        self.sem
            .rule(*owner, *declared)
            .ok_or_else(|| format!("`{class_name}.{feature}` has no rule"))
    }

    fn sem_class(&self, name: &str) -> Option<&ClassSemantics> {
        self.sem.classes.iter().find(|class| &*class.name == name)
    }

    fn lower(&self, class_name: &str, feature: &str) -> i64 {
        self.bounds
            .get(&format!("{class_name}\u{0}{feature}"))
            .copied()
            .unwrap_or(0)
    }

    fn class(&self, name: &str) -> Result<&Class, String> {
        self.profile
            .classes
            .get(name)
            .ok_or_else(|| format!("no class `{name}` in the profile"))
    }

    fn id(&mut self) -> String {
        self.next += 1;
        format!("arachne_{}", hex(&format!("id{}", self.next)))
    }

    /// `format!("{:?}", key)` as the generated map sorts its children, from the
    /// key string the read-out carries. An enum key is sorted by its generated
    /// variant's Debug name, not by the literal.
    fn key_order(&self, key: KeyKind, value: &str) -> String {
        match key {
            KeyKind::Str => format!("{value:?}"),
            KeyKind::Char => format!("{:?}", value.chars().next().unwrap_or('\0')),
            KeyKind::Enum { class } => self
                .sem
                .enums
                .get(class.index())
                .and_then(|entry| {
                    entry
                        .literals
                        .iter()
                        .find(|literal| &***literal == value)
                        .map(|literal| type_ident(literal))
                })
                .unwrap_or_else(|| value.to_string()),
            KeyKind::Bool | KeyKind::Num { .. } => value.to_string(),
        }
    }

    fn descends(&self, class: &str, ancestor: &str) -> bool {
        if class == ancestor {
            return true;
        }
        self.profile.classes.get(class).is_some_and(|class| {
            class
                .supers
                .iter()
                .any(|sup| self.descends(&sup.class, ancestor))
        })
    }

    /// A class's rank in a union's variant tree: the index of the direct
    /// variant it falls under, then the index inside that variant, and so on.
    /// The generated union visitor sorts a conflict by exactly this order.
    fn rank(&self, family: &str, class: &str) -> Vec<usize> {
        let mut path = Vec::new();
        let mut current = family;
        while let Some(union) = self.profile.classes.get(current) {
            if union.variants.is_empty() {
                break;
            }
            let Some((index, variant)) =
                union
                    .variants
                    .iter()
                    .enumerate()
                    .find(|(_, variant)| *variant == class)
                    .or_else(|| {
                        union.variants.iter().enumerate().find(|(_, variant)| {
                            *variant != current && self.descends(class, variant)
                        })
                    })
            else {
                break;
            };
            path.push(index);
            if variant == class {
                break;
            }
            current = variant;
        }
        path
    }
}

fn class_of(value: &Value) -> Option<&str> {
    value.get(ECLASS).and_then(Value::as_str)
}

/// Every element a document names: a conflict's members, or the object itself.
fn members(document: &Value) -> Vec<&Value> {
    match document.get(CONFLICT).and_then(Value::as_array) {
        Some(conflict) => conflict.iter().collect(),
        None if class_of(document).is_some() => vec![document],
        None => Vec::new(),
    }
}

/// A store identity as hex bytes, the spelling this writer puts after
/// `arachne_` or `#`.
fn hex(value: &str) -> String {
    value.bytes().map(|byte| format!("{byte:02x}")).collect()
}

/// A link an object of the document holds whose target no element of the
/// document has (F2): the feature's `class.feature` name and the identity as
/// linked. The walk follows the read's orders where it has one -- a sequence's
/// positions, a conflict's class names -- but a map's children in `BTreeMap`
/// `Scalar` order, not the generated path's key order; the order only chooses
/// which refusal is reported. A present object's superseded link on a
/// single-valued reference whose target is gone is refused too, although the
/// read-out does not show it: every link the reference holds counts, not only
/// the one it reads.
fn dangling_link(
    sem: &MetamodelSemantics,
    node: &Node,
    served: &HashSet<String>,
) -> Option<(String, String)> {
    match node {
        Node::Slot(slot) => {
            let mut objects = slot.objects();
            objects.sort_by_key(|object| {
                sem.classes
                    .get(object.class().index())
                    .map_or("", |class| &*class.name)
            });
            objects
                .into_iter()
                .find_map(|object| object_dangling(sem, object, served))
        }
        Node::Seq(seq) => seq
            .order()
            .into_iter()
            .filter(|id| !seq.hides(id))
            .find_map(|id| {
                seq.children()
                    .get(&id)
                    .and_then(|child| dangling_link(sem, child, served))
            }),
        Node::Opt(opt) => opt
            .child()
            .and_then(|child| dangling_link(sem, child, served)),
        Node::Map(map) => map
            .children()
            .values()
            .find_map(|child| dangling_link(sem, child, served)),
        _ => None,
    }
}

fn object_dangling(
    sem: &MetamodelSemantics,
    object: &ObjectNode,
    served: &HashSet<String>,
) -> Option<(String, String)> {
    // Only what the document reads is a reference of the document: an object
    // the read leaves out holds none. An object a removal emptied is served
    // but `eval` reads only its foreign links (`read_object`'s `links`), so
    // only those can dangle there.
    let class = sem.classes.get(object.class().index())?;
    if served.contains(&object.identity()) {
        let present = object.is_present();
        for (slot, (name, _, _)) in class.visible.iter().enumerate() {
            let Some(Node::Refs(refs)) = object.fields().get(&FeatureSlot(slot as u16)) else {
                continue;
            };
            for target in refs.targets() {
                if !present && !is_foreign(target) {
                    continue;
                }
                if !served.contains(target) {
                    return Some((format!("{}.{}", class.name, name), target.to_string()));
                }
            }
        }
    }
    object
        .fields()
        .values()
        .find_map(|child| dangling_link(sem, child, served))
}

fn text(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// What an untouched single attribute holds on the generated path, before any
/// write: a counter zero, a flag false, every other leaf empty.
fn default_scalar(leaf: LeafRule) -> &'static str {
    match leaf {
        LeafRule::Counter { .. } => "0",
        LeafRule::Flag { .. } => "false",
        LeafRule::Text
        | LeafRule::Register { .. }
        | LeafRule::Enum { .. }
        | LeafRule::OptionalRegister { .. } => "",
    }
}

/// Arachne f3f94bb's `type_ident` on an enum literal: the generated variant
/// whose `Debug` names the key. The two functions are copied rather than
/// depended on: `heck` 0.5.0's `to_upper_camel_case` (MIT OR Apache-2.0) and
/// Arachne's `rust_ident`/`sanitize_ident` (Apache-2.0).
fn type_ident(name: &str) -> String {
    let name = upper_camel(name);
    let name = if name.is_empty() {
        "Unnamed".to_string()
    } else {
        name
    };
    rust_ident(&name)
}

/// `heck` 0.5.0's `to_upper_camel_case`: a word ends at a non-alphanumeric,
/// before an upper that follows a lower, and before the last upper of a run
/// followed by a lower; every word is capitalized, the rest lowercased. A digit
/// ends a word only when the last cased character was lowercase.
fn upper_camel(name: &str) -> String {
    /// The case of the last cased character of the current word.
    #[derive(Clone, Copy, PartialEq)]
    enum Mode {
        Boundary,
        Lowercase,
        Uppercase,
    }
    let mut out = String::new();
    for word in name.split(|c: char| !c.is_alphanumeric()) {
        let chars: Vec<(usize, char)> = word.char_indices().collect();
        let mut init = 0;
        let mut mode = Mode::Boundary;
        for (at, &(i, c)) in chars.iter().enumerate() {
            let Some(&(next_i, next)) = chars.get(at + 1) else {
                capitalize_into(&mut out, &word[init..]);
                break;
            };
            let next_mode = if c.is_lowercase() {
                Mode::Lowercase
            } else if c.is_uppercase() {
                Mode::Uppercase
            } else {
                mode
            };
            if next_mode == Mode::Lowercase && next.is_uppercase() {
                capitalize_into(&mut out, &word[init..next_i]);
                init = next_i;
                mode = Mode::Boundary;
            } else if mode == Mode::Uppercase && c.is_uppercase() && next.is_lowercase() {
                capitalize_into(&mut out, &word[init..i]);
                init = i;
                mode = Mode::Boundary;
            } else {
                mode = next_mode;
            }
        }
    }
    out
}

/// `heck` 0.5.0's `capitalize`: the first character uppercased, the rest
/// lowercased, a final capital sigma as `ς`.
fn capitalize_into(out: &mut String, word: &str) {
    let mut chars = word.char_indices();
    let Some((_, first)) = chars.next() else {
        return;
    };
    out.extend(first.to_uppercase());
    if let Some((rest, _)) = chars.next() {
        let mut chars = word[rest..].chars().peekable();
        while let Some(c) = chars.next() {
            if c == 'Σ' && chars.peek().is_none() {
                out.push('ς');
            } else {
                out.extend(c.to_lowercase());
            }
        }
    }
}

/// Arachne f3f94bb's `rust_ident`: a valid Rust identifier, `_` appended when
/// the name is a keyword.
fn rust_ident(name: &str) -> String {
    let mut name = sanitize_ident(name);
    if RUST_KEYWORDS.contains(&name.as_str()) {
        name.push('_');
    }
    name
}

/// Arachne f3f94bb's `sanitize_ident`: ASCII alphanumerics and `_` kept, any
/// other run replaced by one `_`, trimmed, an empty name spelled `unnamed`, a
/// leading digit given a `_`.
fn sanitize_ident(name: &str) -> String {
    let mut out = String::new();
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    let mut out = if trimmed.is_empty() {
        "unnamed".to_string()
    } else {
        trimmed.to_string()
    };
    if out.chars().next().is_some_and(|ch| ch.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

/// Arachne f3f94bb's `RUST_KEYWORDS`, the names `rust_ident` suffixes.
const RUST_KEYWORDS: &[&str] = &[
    "as", "async", "await", "abstract", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "Self", "static", "struct", "super", "trait", "true", "try", "type",
    "typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];

// --- the writer, ported from arachne-xmi/src/runtime.rs (Apache-2.0) ---

#[derive(Clone, Debug, Default)]
struct Attributes(Vec<(String, String)>);

impl Attributes {
    fn push_value(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.push_values(name, [value.into()], true);
    }

    fn push_values<I, S>(&mut self, name: impl Into<String>, values: I, force: bool)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut values = values.into_iter().map(Into::into).collect::<Vec<_>>();
        values.retain(|value| force || !value.is_empty());
        if values.is_empty() && !force {
            return;
        }
        let name = name.into();
        let value = values.join(" ");
        if let Some((_, existing)) = self
            .0
            .iter_mut()
            .find(|(existing_name, _)| *existing_name == name)
        {
            if !existing.is_empty() && !value.is_empty() {
                existing.push(' ');
            }
            existing.push_str(&value);
        } else {
            self.0.push((name, value));
        }
    }

    fn sorted(&self) -> Vec<(&str, &str)> {
        let mut attributes = self
            .0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect::<Vec<_>>();
        attributes.sort_unstable_by_key(|(name, _)| *name);
        attributes
    }
}

struct Writer {
    inner: XmlWriter<Vec<u8>>,
}

impl Writer {
    fn new(namespace_prefix: &str, namespace_uri: &str) -> Self {
        let mut writer = Self {
            inner: XmlWriter::new_with_indent(Vec::new(), b' ', 2),
        };
        writer.write(Event::Decl(BytesDecl::new("1.0", Some("UTF-8"), None)));
        let mut attributes = Attributes::default();
        attributes.push_value("xmi:version", "2.0");
        attributes.push_value("xmlns:xmi", "http://www.omg.org/XMI");
        attributes.push_value("xmlns:xsi", "http://www.w3.org/2001/XMLSchema-instance");
        attributes.push_value(format!("xmlns:{namespace_prefix}"), namespace_uri);
        writer.start("xmi:XMI", &attributes);
        writer
    }

    fn start(&mut self, name: &str, attributes: &Attributes) {
        let mut start = BytesStart::new(name);
        for attribute in attributes.sorted() {
            start.push_attribute(attribute);
        }
        self.write(Event::Start(start));
    }

    fn end(&mut self, name: &str) {
        self.write(Event::End(BytesEnd::new(name)));
    }

    fn finish(mut self) -> Vec<u8> {
        self.write(Event::End(BytesEnd::new("xmi:XMI")));
        let mut bytes = self.inner.into_inner();
        bytes.push(b'\n');
        bytes
    }

    fn write(&mut self, event: Event<'_>) {
        self.inner
            .write_event(event)
            .expect("writing XMI to an in-memory buffer cannot fail");
    }
}
