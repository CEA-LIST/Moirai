//! Deterministic scaffolding for the governance tests.
//!
//! Compiled only under `cfg(test)`. Nothing here ships.
//!
//! # Why the generator is here and not in a test file
//!
//! Because three tests in three different modules need the same governance
//! workload, and a workload copied three times is three workloads that drift.
//!
//! # Why a hand-rolled generator rather than a property-testing crate
//!
//! No manifest in this workspace carries `proptest`, `quickcheck` or
//! `arbitrary`, and the one thing these tests actually need from randomness is
//! reproducibility: a failing case has to come back from its printed seed. The
//! SplitMix64 below is the same generator `moirai-network/src/workload.rs`
//! already uses for exactly that purpose, copied rather than depended on so the
//! governance crate does not gain a dependency on the network crate.

use std::collections::{BTreeMap, BTreeSet};

use moirai_protocol::governance::hash::Hash;

#[cfg(feature = "crypto")]
use crate::policy::TieBreak;
use crate::{
    dag::GovDag,
    key::{PublicKey, ReplicaKeypair, SEED_LENGTH},
    op::{GovOp, SignedGovOp},
    policy::{Credential, Policy, Role},
    session::GenesisCertificate,
};

/// SplitMix64. Deterministic, seedable, and thirty lines shorter than taking a
/// dependency on `rand` for a generator that does not need statistical quality
/// — only reproducibility, which is the whole point of printing the seed.
#[derive(Clone, Debug)]
pub(crate) struct Rng {
    state: u64,
}

impl Rng {
    /// Start from a seed. Print it; a failure that cannot be replayed is a
    /// failure that has to be debugged twice.
    pub(crate) const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// The next value in the stream.
    pub(crate) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n`. `n` must not be zero.
    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

/// A keypair named by a small number, so a test can talk about its principals.
pub(crate) fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

/// A public key named by a small number.
pub(crate) fn key(seed: u8) -> PublicKey {
    keypair(seed).public()
}

/// A governance workload: the genesis, and a suffix in one valid topological
/// order.
pub(crate) struct Generated {
    /// The cluster's root.
    pub(crate) genesis: GenesisCertificate,
    /// Every other operation, in an order that can be inserted as it stands.
    pub(crate) ops: Vec<SignedGovOp>,
    /// The seed it came from, for the failure message.
    pub(crate) seed: u64,
}

impl Generated {
    /// Build a DAG by inserting the suffix in a given order.
    ///
    /// The order must be topological; [`Generated::topological_orders`]
    /// produces such orders and nothing else.
    pub(crate) fn assemble(&self, order: &[usize]) -> GovDag {
        let mut dag = GovDag::from_genesis(self.genesis.clone());
        for index in order {
            if let Some(op) = self.ops.get(*index) {
                dag.insert(op.clone())
                    .expect("a generated suffix inserts in any topological order");
            }
        }
        dag
    }

    /// Distinct topological orders of the suffix, drawn at random.
    ///
    /// Randomised Kahn: repeatedly pick, uniformly, one of the operations whose
    /// predecessors have all been placed. Duplicates are dropped, so a caller
    /// asking for a hundred orders and receiving fewer learns that the DAG it
    /// generated has less concurrency than it thought — which is a finding, not
    /// a flake, and the caller asserts on the count.
    pub(crate) fn topological_orders(&self, rng: &mut Rng, wanted: usize) -> Vec<Vec<usize>> {
        let position: BTreeMap<Hash, usize> = self
            .ops
            .iter()
            .enumerate()
            .map(|(index, op)| (*op.hash(), index))
            .collect();
        let dependencies: Vec<Vec<usize>> = self
            .ops
            .iter()
            .map(|op| {
                op.predecessors()
                    .iter()
                    .filter_map(|pred| position.get(pred).copied())
                    .collect()
            })
            .collect();

        let mut distinct: BTreeSet<Vec<usize>> = BTreeSet::new();
        // Enough attempts to find `wanted` distinct orders in a DAG with real
        // concurrency, and a bounded loop so a DAG with none terminates.
        for _ in 0..wanted * 20 {
            if distinct.len() >= wanted {
                break;
            }
            let mut placed = vec![false; self.ops.len()];
            let mut order = Vec::with_capacity(self.ops.len());
            while order.len() < self.ops.len() {
                let ready: Vec<usize> = (0..self.ops.len())
                    .filter(|index| !placed[*index])
                    .filter(|index| {
                        dependencies[*index]
                            .iter()
                            .all(|dependency| placed[*dependency])
                    })
                    .collect();
                let Some(pick) = ready.get(rng.below(ready.len().max(1))).copied() else {
                    break;
                };
                placed[pick] = true;
                order.push(pick);
            }
            distinct.insert(order);
        }
        distinct.into_iter().collect()
    }
}

/// One writer's state while a workload is being generated.
struct Writer {
    keypair: ReplicaKeypair,
    /// The writer's own last operation.
    ///
    /// Always included in the next operation's predecessors, which is what
    /// keeps an honest writer's history a chain. Without it the generator would
    /// manufacture equivocators by accident, and every generated fold would be
    /// a fold of a DAG full of void operations.
    last: Hash,
}

/// Generate a governance workload with controlled concurrency.
///
/// `cluster_size` writers are admitted as administrators along a single chain,
/// then `rounds` rounds run. In each round *every* writer writes, arranged into
/// `concurrency` independent lanes: the writer that opens a lane extends the
/// previous round's head set, and each writer after it in the same lane extends
/// its lane's tip. So a round of `cluster_size` operations leaves `concurrency`
/// tips, and one merge afterwards leaves one — which is the model `gu10` puts
/// under test, and which is now a property of the graph rather than of how many
/// operations this function chose to emit.
///
/// The generated operations deliberately include conflicts: the first two
/// writers of every round act on the same principal, one granting and one
/// revoking, so a generated fold really does arbitrate rather than accumulate.
pub(crate) fn generate(
    seed: u64,
    cluster_size: usize,
    rounds: usize,
    concurrency: usize,
) -> Generated {
    let mut rng = Rng::new(seed);
    let founder = keypair(1);
    // Quorums of one throughout, and only the tie-break and the policy-change
    // quorum ever move. A generated workload that raised the admission quorum
    // would spend most of its operations failing to carry, and a fold with
    // nothing in it asserts nothing.
    let genesis = GenesisCertificate::create(&founder, "generated", Policy::default());
    let root = *genesis.signed().hash();

    let mut ops: Vec<SignedGovOp> = Vec::new();
    let mut writers: Vec<Writer> = vec![Writer {
        keypair: founder.clone(),
        last: root,
    }];

    // Admit the rest as administrators along a chain, so every writer has
    // authority before any concurrency starts.
    let mut head = root;
    for index in 1..cluster_size {
        let member = keypair(u8::try_from(index + 1).unwrap_or(u8::MAX));
        let signed = SignedGovOp::sign(
            GovOp::Approve {
                principal: member.public(),
                role: Role::Admin,
                credential: Credential::Human,
            },
            vec![head],
            &founder,
        );
        head = *signed.hash();
        ops.push(signed);
        writers.push(Writer {
            keypair: member,
            last: head,
        });
        if let Some(first) = writers.first_mut() {
            first.last = head;
        }
    }

    // The pool of principals the workload writes about: the writers themselves
    // plus a few strangers, so that grants and revocations are not all about
    // administrators.
    let subjects: Vec<PublicKey> = (0..cluster_size + 3)
        .map(|index| key(u8::try_from(index + 1).unwrap_or(u8::MAX)))
        .collect();

    let mut heads = vec![head];
    let lanes = concurrency.min(writers.len()).max(1);
    for _ in 0..rounds {
        let contested = subjects[rng.below(subjects.len())].to_owned();
        // One draw per round, then consecutive slots, so a round's writers are
        // provably distinct. Drawing per slot would let two slots land on one
        // writer, which would fork that writer's history and turn a
        // concurrency workload into an equivocation workload by accident.
        let first = rng.below(writers.len());
        // The tip of each lane as the round builds it. `None` until the lane's
        // first writer has produced something.
        let mut tips: Vec<Option<Hash>> = vec![None; lanes];

        for slot in 0..writers.len() {
            let Some(writer) = writers.get((first + slot) % writers.len()) else {
                continue;
            };
            let lane = slot % lanes;
            // Every writer in the cluster writes every round, and the lane it
            // lands in decides what it extends: the previous round's heads if it
            // opens the lane, otherwise the lane's own tip. So a round of
            // `cluster_size` operations leaves exactly `lanes` tips, and the
            // head count is a statement about the *shape* of the DAG rather
            // than about how many operations the generator chose to emit.
            //
            // That distinction is the whole of `gu10`. The generator used to
            // emit exactly `concurrency` operations per round, none of them a
            // predecessor of another, which made `head_count() == concurrency`
            // true by construction and the sweep over cluster size vacuous: the
            // falsifier the validation plan names — head count rising with
            // cluster size — was unreachable for any implementation at all.
            let mut predecessors = match tips[lane] {
                Some(tip) => vec![tip],
                None => heads.clone(),
            };
            predecessors.push(writer.last);
            let op = match slot {
                // The writers that open the first two lanes contest one
                // principal, so a conflict set genuinely exists to arbitrate and
                // the two halves of it are genuinely concurrent.
                0 => GovOp::Approve {
                    principal: contested.to_owned(),
                    role: if rng.below(2) == 0 {
                        Role::Member
                    } else {
                        Role::Admin
                    },
                    credential: Credential::Human,
                },
                1 => GovOp::Revoke {
                    principal: contested.to_owned(),
                },
                _ => random_op(&mut rng, &subjects),
            };

            let keypair = writer.keypair.clone();
            let signed = SignedGovOp::sign(op, predecessors, &keypair);
            let hash = *signed.hash();
            tips[lane] = Some(hash);
            let author = keypair.public();
            // The author's own chain advances immediately, because a writer
            // appears at most once per round and its next operation is in the
            // next round: leaving it until the end of the round would be the
            // same value written later, and doing it here keeps the chain
            // invariant in one place.
            for writer in &mut writers {
                if writer.keypair.public() == author {
                    writer.last = hash;
                }
            }
            ops.push(signed);
        }

        let next_heads: Vec<Hash> = tips.into_iter().flatten().collect();
        if !next_heads.is_empty() {
            heads = next_heads;
        }
    }

    Generated { genesis, ops, seed }
}

/// One of the workload's non-contesting operations.
fn random_op(rng: &mut Rng, subjects: &[PublicKey]) -> GovOp {
    let subject = subjects[rng.below(subjects.len())].to_owned();
    match rng.below(4) {
        0 => GovOp::Approve {
            principal: subject,
            role: Role::Member,
            credential: Credential::Human,
        },
        1 => GovOp::Revoke { principal: subject },
        2 => GovOp::Invite {
            invitee: subject,
            role: Role::Member,
            credential: Credential::Human,
        },
        // Only the tie-break and the policy-change quorum move, for the reason
        // the genesis policy above gives.
        #[cfg(feature = "crypto")]
        _ => GovOp::PolicyChange {
            policy: Policy::new(
                1,
                1,
                if rng.below(2) == 0 { 1 } else { 2 },
                if rng.below(2) == 0 {
                    TieBreak::DenyPrecedence
                } else {
                    TieBreak::GrantPrecedence
                },
            ),
        },
        // The lite build has no policy operation, so its workloads spend the
        // fourth arm on the one variant the others do not cover.
        #[cfg(not(feature = "crypto"))]
        _ => GovOp::Approve {
            principal: subject,
            role: Role::Observer,
            credential: Credential::Human,
        },
    }
}
