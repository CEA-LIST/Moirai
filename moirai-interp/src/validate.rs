//! A read over a model's merged state that lists the violations of Ecore's
//! structural constraints (bounds, iD, eKeys) and never repairs: it reads
//! the identified read and the descriptor the log holds, and writes nothing.
//!
//! The report is a JSON array of entries, ordered by `object`, then
//! `feature`, then `rule`, then the entry's serialized bytes:
//!
//! - `{"rule": "lowerBound" | "upperBound", "object", "class", "feature",
//!   "bound", "count"}`;
//! - `{"rule": "iD", "object", "class", "feature", "value", "objects"}`, one
//!   per holder of an iD value another element of the model also holds;
//! - `{"rule": "eKeys", "object", "class", "feature", "keys", "value",
//!   "objects"}`, one per containing element, many-valued containment and
//!   key tuple two or more of its elements hold.

use std::collections::BTreeMap;

use moirai_semantics::{MergeRule, MetamodelSemantics, Shape};
use serde_json::{Value, json};

use crate::eval::{CONFLICT, ECLASS, ID, read_identified};
use crate::log::ModelLog;

/// The violations of the model `log` holds; `[]` for a log with no table.
pub fn violations(log: &ModelLog) -> Value {
    let (Some(sem), Some(descriptor)) = (log.semantics(), log.descriptor()) else {
        return json!([]);
    };
    let Ok(descriptor) = serde_json::from_str::<Value>(descriptor) else {
        return json!([]);
    };
    let doc = read_identified(sem, log.root());
    let mut elements = Vec::new();
    elements_of(&doc, &mut elements);
    let mut entries = Vec::new();
    let mut ids: BTreeMap<String, Vec<(&str, &str, &str, &Value)>> = BTreeMap::new();
    for element in &elements {
        let (Some(class), Some(object)) = (element[ECLASS].as_str(), element[ID].as_str()) else {
            continue;
        };
        for (feature, rule, facts) in features(sem, &descriptor, class) {
            let value = element.get(feature);
            let count = count(value, rule);
            if let Some(bound) = facts["lowerBound"].as_i64().filter(|b| count < *b) {
                entries.push(bounded("lowerBound", object, class, feature, bound, count));
            }
            if let Some(bound) = facts["upperBound"]
                .as_i64()
                .filter(|b| *b != -1 && count > *b)
            {
                entries.push(bounded("upperBound", object, class, feature, bound, count));
            }
            if facts["isId"] == true
                && matches!(rule, MergeRule::Attribute { .. })
                && let Some(value) = value
            {
                ids.entry(value.to_string())
                    .or_default()
                    .push((object, class, feature, value));
            }
            if let (Some(keys), Some(members), MergeRule::Containment { .. }) = (
                facts["eKeys"].as_array(),
                value.and_then(Value::as_array),
                rule,
            ) && facts["many"] == true
                && !keys.is_empty()
            {
                entries.extend(ekeys(object, class, feature, keys, members));
            }
        }
    }
    for holders in ids.values().filter(|holders| holders.len() > 1) {
        let mut objects: Vec<&str> = holders.iter().map(|holder| holder.0).collect();
        objects.sort();
        for (object, class, feature, value) in holders {
            entries.push(json!({"rule": "iD", "object": object, "class": class,
                                "feature": feature, "value": value, "objects": objects}));
        }
    }
    entries.sort_by_cached_key(|entry| {
        let field = |key: &str| entry[key].as_str().unwrap_or_default().to_string();
        (
            field("object"),
            field("feature"),
            field("rule"),
            entry.to_string(),
        )
    });
    Value::Array(entries)
}

/// Every JSON object of `value` that carries `eClass` and `__id`, wherever it sits.
fn elements_of<'a>(value: &'a Value, out: &mut Vec<&'a Value>) {
    match value {
        Value::Object(map) => {
            if map.contains_key(ECLASS) && map.contains_key(ID) {
                out.push(value);
            }
            map.values().for_each(|inner| elements_of(inner, out));
        }
        Value::Array(items) => items.iter().for_each(|inner| elements_of(inner, out)),
        _ => {}
    }
}

/// The features `class` sees whose rule is supported: name, rule and the
/// descriptor entry of the class that declares it.
fn features<'a>(
    sem: &'a MetamodelSemantics,
    descriptor: &'a Value,
    class: &str,
) -> Vec<(&'a str, &'a MergeRule, &'a Value)> {
    let Some(seen) = sem.classes.iter().find(|seen| &*seen.name == class) else {
        return Vec::new();
    };
    seen.visible
        .iter()
        .filter_map(|(name, owner, slot)| {
            let rule = sem.rule(*owner, *slot)?;
            if matches!(rule, MergeRule::Unsupported { .. }) {
                return None;
            }
            let declared = &descriptor["classes"][&*sem.classes[owner.index()].name];
            let facts = ["attributes", "containments", "references"]
                .iter()
                .filter_map(|kind| declared[kind].as_array())
                .flatten()
                .find(|entry| entry["name"] == **name)?;
            Some((&**name, rule, facts))
        })
        .collect()
}

/// How many values the read serves under a feature.
fn count(value: Option<&Value>, rule: &MergeRule) -> i64 {
    let keyed = matches!(
        rule,
        MergeRule::Attribute {
            shape: Shape::Keyed { .. },
            ..
        } | MergeRule::Containment {
            shape: Shape::Keyed { .. },
            ..
        }
    );
    let n = match value {
        None | Some(Value::Null) => 0,
        Some(Value::Object(map)) if map.len() == 1 && map.contains_key(CONFLICT) => {
            map[CONFLICT].as_array().map_or(1, Vec::len)
        }
        Some(Value::Object(map)) if keyed => map.len(),
        Some(Value::Array(items)) => items.len(),
        Some(_) => 1,
    };
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn bounded(rule: &str, object: &str, class: &str, feature: &str, bound: i64, count: i64) -> Value {
    json!({"rule": rule, "object": object, "class": class, "feature": feature,
           "bound": bound, "count": count})
}

/// One entry per key tuple two or more of `members` hold.
fn ekeys(
    object: &str,
    class: &str,
    feature: &str,
    keys: &[Value],
    members: &[Value],
) -> Vec<Value> {
    // An eKeys token is `#//Class/attribute`; the key is its last segment.
    let names: Vec<&str> = keys
        .iter()
        .filter_map(Value::as_str)
        .map(|token| token.rsplit('/').next().unwrap_or(token))
        .collect();
    let mut tuples: BTreeMap<String, (Value, Vec<&str>)> = BTreeMap::new();
    for member in members {
        let Some(id) = member[ID].as_str() else {
            continue;
        };
        let tuple = Value::Array(names.iter().map(|name| member[*name].clone()).collect());
        tuples
            .entry(tuple.to_string())
            .or_insert_with(|| (tuple, Vec::new()))
            .1
            .push(id);
    }
    tuples
        .into_values()
        .filter(|(_, holders)| holders.len() > 1)
        .map(|(tuple, mut holders)| {
            holders.sort();
            json!({"rule": "eKeys", "object": object, "class": class, "feature": feature,
                   "keys": names, "value": tuple, "objects": holders})
        })
        .collect()
}
