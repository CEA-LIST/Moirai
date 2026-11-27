/////////////////////////////////////////////////////////////////////////////
//  Copyright (c) 2025, 2026 CEA LIST.
//  
//  This program and the accompanying materials
//  are made available under the terms of the Apache License, Version 2.0
//  which accompanies this distribution, and is available at
//  https://www.apache.org/licenses/LICENSE-2.0
// 
//  SPDX-License-Identifier: Apache-2.0
//  
//  Contributors:
// Léo Olivier -  (CEA LIST) - Initial implementation
//
/////////////////////////////////////////////////////////////////////////////

use std::{
    fmt::{Debug, Display, Formatter},
    hash::Hash,
};

#[cfg(feature = "fuzz")]
use deepsize::DeepSizeOf;
#[cfg(feature = "fuzz")]
use moirai_fuzz::{
    generator::{command_generator::CommandGenerator, value_generator::ValueGenerator},
    observers::footprint::{FootprintNode, LogFootprint},
};
use moirai_protocol::{
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    data_type::query::{Get, QueryOperation, Read},
    event::Event,
    state::{
        effect_context::EffectContext,
        log::{EvalNested, IsLog},
    },
};
#[cfg(feature = "fuzz")]
use rand::Rng;
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use crate::{FxHashMap, map::update::MapUpdate};

#[derive(Clone, Debug)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "K: Serialize, L: Serialize",
        deserialize = "K: Deserialize<'de>, L: Deserialize<'de>"
    ))
)]
pub struct UWMapLog<K, L>
where
    K: Clone + Eq + Hash,
    L: IsLog,
{
    #[cfg_attr(feature = "serde", serde(with = "crate::serde_entries"))]
    children: FxHashMap<K, L>,
}

impl<K, L> Default for UWMapLog<K, L>
where
    K: Clone + Debug + Eq + Hash,
    L: IsLog,
{
    fn default() -> Self {
        Self {
            children: Default::default(),
        }
    }
}

impl<K, L> UWMapLog<K, L>
where
    K: Clone + Debug + Eq + Hash,
    L: IsLog,
{
    pub fn new() -> Self {
        Self::default()
    }

    pub const fn children(&self) -> &FxHashMap<K, L> {
        &self.children
    }

    pub fn get_child(&self, key: &K) -> Option<&L> {
        self.children.get(key)
    }
}

impl<K, L> IsLog for UWMapLog<K, L>
where
    L: IsLog,
    K: Clone + Debug + Hash + Eq,
{
    type Command = MapUpdate<K, L::Update>;
    type Update = MapUpdate<K, L::Update>;
    type Rejection = Box<L::Rejection>;

    fn adopted_from(&mut self, donor: &Version) {
        for child in self.children.values_mut() {
            child.adopted_from(donor);
        }
    }

    fn new() -> Self {
        Self::default()
    }

    fn prepare(&self, cmd: Self::Command) -> Self::Update {
        cmd
    }

    fn effect(&mut self, event: Event<Self::Update>, ctx: &mut EffectContext<'_>) {
        match event.op().clone() {
            MapUpdate::Update(k, v) => {
                let owns_path = ctx.is_owned();
                let existed = self.children.contains_key(&k);
                let child_op = Event::unfold(event, v);

                if owns_path {
                    ctx.with_map_entry(
                        || format!("{:?}", k),
                        |ctx| {
                            if existed {
                                ctx.update();
                            } else {
                                ctx.create();
                            }

                            self.children
                                .entry(k.clone())
                                .or_default()
                                .effect(child_op, ctx);
                        },
                    );
                } else {
                    ctx.with_owned(|ctx| {
                        self.children
                            .entry(k.clone())
                            .or_default()
                            .effect(child_op, ctx);
                    });
                }
            }
            MapUpdate::Remove(k) => {
                if ctx.is_owned() {
                    ctx.with_map_entry(|| format!("{:?}", k), |ctx| ctx.delete());
                }

                if let Some(child) = self.children.get_mut(&k) {
                    child.redundant_by_parent(event.version(), true);
                }
            }
            MapUpdate::Clear => {
                if ctx.is_owned() {
                    ctx.delete();
                }
                for child in self.children.values_mut() {
                    child.redundant_by_parent(event.version(), true);
                }
            }
        }
    }

    fn stabilize(&mut self, frontier: &CausalFrontier) {
        for child in self.children.values_mut() {
            child.stabilize(frontier);
        }
    }

    fn redundant_by_parent(&mut self, version: &Version, conservative: bool) {
        for child in self.children.values_mut() {
            child.redundant_by_parent(version, conservative);
        }
    }

    fn is_default(&self) -> bool {
        self.children.is_empty()
    }

    fn is_enabled(&self, op: &Self::Update) -> Result<(), Self::Rejection> {
        match op {
            MapUpdate::Update(k, v) => self
                .children
                .get(k)
                .map_or_else(|| Ok(()), |child| child.is_enabled(v).map_err(Box::new)),
            MapUpdate::Remove(_) | MapUpdate::Clear => Ok(()),
        }
    }
}

impl<K, L, V> EvalNested<Read<FxHashMap<K, V>>> for UWMapLog<K, L>
where
    L: IsLog + EvalNested<Read<V>>,
    K: Clone + Debug + Hash + Eq + PartialEq,
    V: Default + PartialEq,
{
    fn execute_query(
        &self,
        _q: &Read<FxHashMap<K, V>>,
    ) -> <Read<FxHashMap<K, V>> as QueryOperation>::Response {
        let mut map: FxHashMap<K, V> = FxHashMap::default();
        for (k, v) in &self.children {
            let val: V = v.execute_query(&Read::new());
            if val != V::default() {
                map.insert(k.clone(), val);
            }
        }
        map
    }
}

impl<K, Q, L> EvalNested<Get<K, Q>> for UWMapLog<K, L>
where
    Q: QueryOperation,
    L: IsLog + EvalNested<Q>,
    K: Clone + Debug + Hash + Eq + PartialEq,
{
    fn execute_query(&self, q: &Get<K, Q>) -> <Get<K, Q> as QueryOperation>::Response {
        self.children
            .get(&q.key)
            .map_or_else(|| None, |child| Some(child.execute_query(&q.nested_query)))
    }
}

#[cfg(feature = "fuzz")]
impl<K, L> CommandGenerator for UWMapLog<K, L>
where
    L: IsLog<Command = <L as IsLog>::Update> + CommandGenerator,
    K: Clone + Debug + Hash + Eq + PartialEq + ValueGenerator,
{
    fn generate_command(&self, rng: &mut impl Rng) -> Self::Command {
        use moirai_fuzz::generator::value_generator::ValueGenerator;
        use rand::distr::{Distribution, weighted::WeightedIndex};

        enum Choice {
            Update,
            Remove,
            Clear,
        }
        let dist = WeightedIndex::new([5, 2, 1]).unwrap();

        let choice = &[Choice::Update, Choice::Remove, Choice::Clear][dist.sample(rng)];
        let key = K::generate(rng, &<K as ValueGenerator>::Config::default());
        match choice {
            Choice::Update => {
                let child_op = if let Some(child) = self.children.get(&key) {
                    child.generate_command(rng)
                } else {
                    L::new().generate_command(rng)
                };
                MapUpdate::Update(key, child_op)
            }
            Choice::Remove => MapUpdate::Remove(key),
            Choice::Clear => MapUpdate::Clear,
        }
    }
}

#[cfg(feature = "fuzz")]
impl<K, L> LogFootprint for UWMapLog<K, L>
where
    K: Clone + Debug + Eq + Hash + DeepSizeOf,
    L: IsLog + LogFootprint + DeepSizeOf,
{
    fn footprint(&self) -> FootprintNode {
        let children = self
            .children
            .values()
            .map(|v| v.footprint())
            .collect::<Vec<FootprintNode>>();
        FootprintNode::parent(self, children)
    }
}

impl<K, L> Display for UWMapLog<K, L>
where
    K: Display + Clone + PartialEq + Eq + Hash,
    L: IsLog + Display,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for (k, v) in &self.children {
            write!(f, "{} => {}", k, v)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use moirai_macros::record;
    use moirai_protocol::{
        data_type::query::{Contains, Get, Read},
        replica::IsReplica,
        state::po_log::{GraphLog, VecLog},
    };

    use crate::{
        FxHashMap,
        counter::{Counter, update::CounterUpdate},
        list::{
            eg_walker::List,
            nested_list::NestedListLog,
            update::{ListUpdate, NestedListUpdate},
        },
        map::{update::MapUpdate, uw_map::UWMapLog},
        set::{aw_set::AWSet, update::SetUpdate},
        utils::bootstrap::{triplet_log, twins_log},
    };

    record!(Duet {
        first: VecLog<Counter<i32>>,
        second: VecLog<Counter<i32>>,
    });

    #[test]
    fn nested_query() {
        let (mut replica_a, mut _replica_b) = twins_log::<UWMapLog<String, VecLog<AWSet<i32>>>>();

        let _ = replica_a
            .send(MapUpdate::Update("a".to_string(), SetUpdate::Add(10)))
            .unwrap();
        assert_eq!(
            Some(true),
            replica_a.query(&Get::new(&"a".to_string(), Contains::<i32>(10)))
        );
    }

    #[test]
    fn simple_uw_map() {
        let (mut replica_a, mut replica_b) = twins_log::<UWMapLog<String, VecLog<Counter<i32>>>>();

        let event = replica_a
            .send(MapUpdate::Update("a".to_string(), CounterUpdate::Dec(5)))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a
            .send(MapUpdate::Update("b".to_string(), CounterUpdate::Inc(5)))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a
            .send(MapUpdate::Update("a".to_string(), CounterUpdate::Inc(15)))
            .unwrap();
        replica_b.receive(event);

        let mut map = FxHashMap::default();
        map.insert(String::from("a"), 10);
        map.insert(String::from("b"), 5);
        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));
    }

    #[test]
    fn concurrent_uw_map() {
        let (mut replica_a, mut replica_b) = twins_log::<UWMapLog<String, VecLog<Counter<i32>>>>();

        let event_a = replica_a.send(MapUpdate::Remove("a".to_string())).unwrap();
        let event_b = replica_b
            .send(MapUpdate::Update("a".to_string(), CounterUpdate::Inc(10)))
            .unwrap();

        replica_a.receive(event_b);
        replica_b.receive(event_a);

        let mut map = FxHashMap::default();
        map.insert(String::from("a"), 10);
        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));
        assert_eq!(
            Some(10),
            replica_a.query(&Get::new(&"a".to_string(), Read::new()))
        );
    }

    #[test]
    fn uw_map_duet_counter() {
        let (mut replica_a, mut replica_b) = twins_log::<UWMapLog<String, DuetLog>>();

        let event = replica_a
            .send(MapUpdate::Update(
                "a".to_string(),
                Duet::First(CounterUpdate::Inc(15)),
            ))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a
            .send(MapUpdate::Update(
                "b".to_string(),
                Duet::First(CounterUpdate::Inc(5)),
            ))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a
            .send(MapUpdate::Update(
                "a".to_string(),
                Duet::First(CounterUpdate::Inc(10)),
            ))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a
            .send(MapUpdate::Update(
                "b".to_string(),
                Duet::Second(CounterUpdate::Dec(7)),
            ))
            .unwrap();
        replica_b.receive(event);

        let mut map = FxHashMap::default();
        map.insert(
            String::from("a"),
            DuetValue {
                first: 25,
                second: 0,
            },
        );
        map.insert(
            String::from("b"),
            DuetValue {
                first: 5,
                second: -7,
            },
        );
        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));
    }

    #[test]
    fn uw_map_concurrent_duet_counter() {
        let (mut replica_a, mut replica_b) = twins_log::<UWMapLog<String, DuetLog>>();

        let event = replica_a
            .send(MapUpdate::Update(
                "a".to_string(),
                Duet::First(CounterUpdate::Inc(15)),
            ))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a
            .send(MapUpdate::Update(
                "b".to_string(),
                Duet::First(CounterUpdate::Inc(5)),
            ))
            .unwrap();
        replica_b.receive(event);

        let mut map = FxHashMap::default();
        map.insert(
            String::from("a"),
            DuetValue {
                first: 15,
                second: 0,
            },
        );
        map.insert(
            String::from("b"),
            DuetValue {
                first: 5,
                second: 0,
            },
        );
        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));

        let event_a = replica_a
            .send(MapUpdate::Update(
                "a".to_string(),
                Duet::First(CounterUpdate::Inc(10)),
            ))
            .unwrap();
        let event_b = replica_b.send(MapUpdate::Remove("a".to_string())).unwrap();
        replica_b.receive(event_a);
        replica_a.receive(event_b);

        let mut map = FxHashMap::default();
        map.insert(
            String::from("a"),
            DuetValue {
                first: 10,
                second: 0,
            },
        );
        map.insert(
            String::from("b"),
            DuetValue {
                first: 5,
                second: 0,
            },
        );
        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));

        let event = replica_a
            .send(MapUpdate::Update(
                "b".to_string(),
                Duet::Second(CounterUpdate::Dec(7)),
            ))
            .unwrap();
        replica_b.receive(event);

        let event = replica_a.send(MapUpdate::Remove("b".to_string())).unwrap();
        replica_b.receive(event);

        let mut map = FxHashMap::default();
        map.insert(
            String::from("a"),
            DuetValue {
                first: 10,
                second: 0,
            },
        );
        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));
    }

    #[test]
    fn uw_map_deeply_nested() {
        let (mut replica_a, mut replica_b, mut replica_c) = triplet_log::<
            UWMapLog<String, UWMapLog<i32, UWMapLog<String, VecLog<Counter<i32>>>>>,
        >();

        let event_a_1 = replica_a
            .send(MapUpdate::Update(
                "a".to_string(),
                MapUpdate::Update(1, MapUpdate::Update("z".to_string(), CounterUpdate::Inc(2))),
            ))
            .unwrap();

        let event_a_2 = replica_a
            .send(MapUpdate::Update(
                "b".to_string(),
                MapUpdate::Update(
                    2,
                    MapUpdate::Update("f".to_string(), CounterUpdate::Dec(20)),
                ),
            ))
            .unwrap();

        let event_a_3 = replica_a
            .send(MapUpdate::Update(
                "a".to_string(),
                MapUpdate::Update(1, MapUpdate::Update("z".to_string(), CounterUpdate::Inc(8))),
            ))
            .unwrap();

        let event_b_1 = replica_b
            .send(MapUpdate::Update(
                "a".to_string(),
                MapUpdate::Update(1, MapUpdate::Update("z".to_string(), CounterUpdate::Inc(8))),
            ))
            .unwrap();

        let event_b_2 = replica_b
            .send(MapUpdate::Update(
                "a".to_string(),
                MapUpdate::Update(2, MapUpdate::Remove("f".to_string())),
            ))
            .unwrap();

        let event_c_1 = replica_c
            .send(MapUpdate::Update(
                "a".to_string(),
                MapUpdate::Update(1, MapUpdate::Remove("z".to_string())),
            ))
            .unwrap();

        replica_a.receive(event_b_1.clone());
        replica_a.receive(event_b_2.clone());
        replica_a.receive(event_c_1.clone());

        replica_b.receive(event_a_1.clone());
        replica_b.receive(event_c_1);
        replica_b.receive(event_a_2.clone());
        replica_b.receive(event_a_3.clone());

        replica_c.receive(event_b_2);
        replica_c.receive(event_a_3);
        replica_c.receive(event_b_1);
        replica_c.receive(event_a_2);
        replica_c.receive(event_a_1);

        assert_eq!(replica_a.query(&Read::new()), replica_b.query(&Read::new()));
        assert_eq!(replica_c.query(&Read::new()), replica_b.query(&Read::new()));
    }

    #[test]
    fn uw_map_nested_list_duet() {
        let (mut replica_a, mut replica_b, mut replica_c) =
            triplet_log::<UWMapLog<String, NestedListLog<DuetLog>>>();

        let event_a_1 = replica_a
            .send(MapUpdate::Update(
                "scores".to_string(),
                NestedListUpdate::insert(0, Duet::First(CounterUpdate::Inc(10))),
            ))
            .unwrap();
        replica_b.receive(event_a_1.clone());
        replica_c.receive(event_a_1);

        let event_a_2 = replica_a
            .send(MapUpdate::Update(
                "scores".to_string(),
                NestedListUpdate::update(0, Duet::Second(CounterUpdate::Inc(3))),
            ))
            .unwrap();
        let event_b_1 = replica_b
            .send(MapUpdate::Update(
                "scores".to_string(),
                NestedListUpdate::insert(1, Duet::Second(CounterUpdate::Dec(4))),
            ))
            .unwrap();
        let event_c_1 = replica_c
            .send(MapUpdate::Remove("scores".to_string()))
            .unwrap();

        replica_a.receive(event_b_1.clone());
        replica_a.receive(event_c_1.clone());

        replica_b.receive(event_a_2.clone());
        replica_b.receive(event_c_1);

        replica_c.receive(event_b_1);
        replica_c.receive(event_a_2);

        let mut map = FxHashMap::default();
        map.insert(
            "scores".to_string(),
            vec![
                DuetValue {
                    first: 0,
                    second: 3,
                },
                DuetValue {
                    first: 0,
                    second: -4,
                },
            ],
        );

        assert_eq!(map, replica_a.query(&Read::new()));
        assert_eq!(map, replica_b.query(&Read::new()));
        assert_eq!(map, replica_c.query(&Read::new()));
    }

    #[test]
    fn map_nested_eg_walker() {
        let (mut replica_a, mut replica_b) = twins_log::<UWMapLog<String, GraphLog<List<char>>>>();

        let event_a = replica_a
            .send(MapUpdate::Update(
                "doc".to_string(),
                ListUpdate::Insert {
                    content: 'A',
                    pos: 0,
                },
            ))
            .unwrap();
        replica_b.receive(event_a);

        let event_b = replica_b
            .send(MapUpdate::Remove("doc".to_string()))
            .unwrap();
        replica_a.receive(event_b);

        let result: FxHashMap<String, Vec<char>> = FxHashMap::default();
        assert_eq!(replica_a.query(&Read::new()), result);
        assert_eq!(replica_b.query(&Read::new()), result);
    }

    #[test]
    fn map_nested_eg_walker_2() {
        let (mut replica_a, _) = twins_log::<UWMapLog<String, GraphLog<List<char>>>>();

        let _ = replica_a
            .send(MapUpdate::Update(
                "doc".to_string(),
                ListUpdate::Insert {
                    content: 'A',
                    pos: 0,
                },
            ))
            .unwrap();
        let _ = replica_a
            .send(MapUpdate::Remove("patate".to_string()))
            .unwrap();
        let _ = replica_a.send(MapUpdate::Clear).unwrap();

        assert_eq!(
            replica_a.query(&Read::<FxHashMap<String, Vec<char>>>::new()),
            FxHashMap::default()
        );
    }

    #[test]
    fn map_nested_eg_walker_3() {
        let (mut replica_a, mut replica_b, mut replica_c) =
            triplet_log::<UWMapLog<String, GraphLog<List<char>>>>();

        let event_a = replica_a.send(MapUpdate::Clear).unwrap();
        let event_b = replica_b
            .send(MapUpdate::Update(
                "doc".to_string(),
                ListUpdate::Insert {
                    content: 'A',
                    pos: 0,
                },
            ))
            .unwrap();
        let event_c = replica_c.send(MapUpdate::Clear).unwrap();

        replica_c.receive(event_a.clone());
        replica_c.receive(event_b.clone());

        replica_a.receive(event_b);
        replica_a.receive(event_c.clone());

        replica_b.receive(event_a);
        replica_b.receive(event_c);

        let mut result = FxHashMap::default();
        result.insert("doc".to_string(), vec!['A']);

        assert_eq!(replica_a.query(&Read::new()), result);
        assert_eq!(replica_b.query(&Read::new()), result);
        assert_eq!(replica_c.query(&Read::new()), result);
    }

    #[test]
    fn map_nested_eg_walker_4() {
        let (mut replica_a, mut replica_b, mut replica_c) =
            triplet_log::<UWMapLog<String, GraphLog<List<char>>>>();

        let event_a_1 = replica_a
            .send(MapUpdate::Update(
                "foo".to_string(),
                ListUpdate::Insert {
                    content: 'a',
                    pos: 0,
                },
            ))
            .unwrap();

        let event_a_2 = replica_a
            .send(MapUpdate::Update(
                "bar".to_string(),
                ListUpdate::Insert {
                    content: 'b',
                    pos: 0,
                },
            ))
            .unwrap();

        replica_c.receive(event_a_1.clone());
        replica_c.receive(event_a_2.clone());
        replica_b.receive(event_a_1);
        replica_b.receive(event_a_2);

        let event_c_1 = replica_c
            .send(MapUpdate::Remove("alice".to_string()))
            .unwrap();
        let event_c_2 = replica_c.send(MapUpdate::Clear).unwrap();

        replica_a.receive(event_c_1.clone());
        replica_a.receive(event_c_2.clone());
        replica_b.receive(event_c_1);
        replica_b.receive(event_c_2);

        let result: FxHashMap<String, Vec<char>> = FxHashMap::default();

        assert_eq!(replica_a.query(&Read::new()), result);
        assert_eq!(replica_c.query(&Read::new()), result);
        assert_eq!(replica_b.query(&Read::new()), result);
    }

    #[cfg(feature = "fuzz")]
    #[test]
    #[ignore]
    fn fuzz_uw_map_list() {
        use moirai_fuzz::{
            config::{ChurnConfig, FuzzerConfig, Predicate, RunConfig},
            fuzzer::fuzzer,
        };

        type UWMapNested = UWMapLog<String, GraphLog<List<char>>>;

        let run = RunConfig::new(ChurnConfig::new(0.4, 0.6), 8, 1_000, None, None);
        let runs = vec![run; 1];

        let config = FuzzerConfig::<UWMapNested, Read<FxHashMap<String, String>>>::new(
            "uw_map",
            runs,
            Predicate::new(Read::new(), |a, b| a == b),
        );

        fuzzer::<UWMapNested, Read<FxHashMap<String, String>>>(config);
    }

    #[cfg(feature = "fuzz")]
    #[test]
    #[ignore]
    fn fuzz_uw_map_rw_set() {
        use moirai_fuzz::{
            config::{
                CallSampling, ChurnConfig, FuzzerConfig, MetricsSampling, Predicate,
                ReplicaSampling, RunConfig,
            },
            fuzzer::fuzzer,
        };

        use crate::{FxHashSet, set::rw_set::RWSet};

        type UWMapNested = UWMapLog<String, VecLog<RWSet<i32>>>;
        type Value = Read<FxHashMap<String, FxHashSet<i32>>>;

        let replica_zero =
            MetricsSampling::new(CallSampling::All, ReplicaSampling::Indices(vec![0]));

        let run = RunConfig::new(ChurnConfig::new(0.4, 0.6), 4, 1_000, None, None)
            .with_response_time(replica_zero.clone())
            .with_effect_time(replica_zero.clone())
            .with_query_time(replica_zero.clone())
            .with_log_size(replica_zero.clone())
            .with_replica_size(replica_zero)
            .with_track_stability(ReplicaSampling::Indices(vec![0]));
        let runs = vec![run; 1];

        // let run = RunConfig::new(ChurnConfig::new(0.4, 0.6), 8, 50, None, None);
        // let runs = vec![run.clone(); 1_000];

        let config = FuzzerConfig::<UWMapNested, Value>::new(
            "uw_map_rw_set",
            runs,
            Predicate::new(Read::new(), |a, b| a == b),
        )
        .save(moirai_fuzz::config::SaveMode::Summary);

        fuzzer::<UWMapNested, Value>(config);
    }
}
