//! GV.03 oracle harness (vault spec/items/GV.03.md), shared by gv03_mask.rs and gv03_no_mask.rs.
//! Drives model-store's Tcsb directly through IsTcsb, as Replica does: receive, deliver every
//! causally ready event, recompute stability after each delivery. Every recomputation checks that
//! no column of the stable frontier moved back.
#![allow(dead_code)]

use std::collections::BTreeMap;

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        message::EventMessage,
        tcsb::{IsTcsb, Tcsb},
    },
    replica::ReplicaId,
};

/// The stable frontier by member id, as `Tcsb::stability` reports it.
pub type Frontier = BTreeMap<String, usize>;

pub fn frontier(pairs: &[(&str, usize)]) -> Frontier {
    pairs.iter().map(|(m, s)| (m.to_string(), *s)).collect()
}

pub struct Node {
    pub id: String,
    pub t: Tcsb<i64>,
    /// Every delivered event, in delivery order, as (origin id, seq).
    pub delivered: Vec<(String, usize)>,
    last: Frontier,
}

impl Node {
    /// A member bootstrapped as `Replica::bootstrap` does: its own id first, then the list.
    pub fn new(id: &str, members: &[&str]) -> Self {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(&ReplicaId::from(id));
        for m in members {
            interner.intern(&ReplicaId::from(*m));
        }
        let t = Tcsb::new(idx, interner);
        let last = read(&t);
        Self {
            id: id.to_string(),
            t,
            delivered: Vec::new(),
            last,
        }
    }

    pub fn frontier(&self) -> Frontier {
        read(&self.t)
    }

    /// Recompute stability, as a node does after a delivery, and check monotonicity.
    pub fn settle(&mut self, at: &str) {
        let _ = self.t.is_stable();
        let now = self.frontier();
        for (m, before) in &self.last {
            let after = now.get(m).copied().unwrap_or(0);
            assert!(
                after >= *before,
                "{at}: on {}, the stable frontier moved back on {m}: {before} then {after}",
                self.id
            );
        }
        self.last = now;
    }

    pub fn take(&mut self, m: &EventMessage<i64>, at: &str) {
        self.t.receive(m.clone());
        self.drain(at);
    }

    pub fn drain(&mut self, at: &str) {
        while let Some(e) = self.t.next_causally_ready() {
            self.delivered
                .push((e.id().origin_id().to_string(), e.id().seq()));
            self.settle(at);
        }
    }
}

fn read(t: &Tcsb<i64>) -> Frontier {
    t.stability().stable_version.into_iter().collect()
}

/// One round: each live node sends one op, then every other live node takes it.
pub fn round(nodes: &mut [Node], live: &[usize], at: &str) {
    let sent: Vec<_> = live.iter().map(|&i| (i, nodes[i].t.send(1))).collect();
    for (i, m) in &sent {
        for &j in live {
            if j != *i {
                nodes[j].take(m, at);
            }
        }
    }
}

pub const MEMBERS: [&str; 3] = ["a", "b", "c"];
pub const A: usize = 0;
pub const B: usize = 1;
pub const C: usize = 2;

pub fn three() -> Vec<Node> {
    MEMBERS.iter().map(|id| Node::new(id, &MEMBERS)).collect()
}
