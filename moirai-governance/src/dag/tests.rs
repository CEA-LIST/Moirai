use super::*;
use crate::{
    key::{ReplicaKeypair, SEED_LENGTH},
    op::GovOp,
    policy::{Credential, Policy, Role},
};

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn founded() -> (ReplicaKeypair, GovDag) {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    (founder, GovDag::from_genesis(genesis))
}

fn approve(principal: u8) -> GovOp {
    GovOp::Approve {
        principal: keypair(principal).public(),
        role: Role::Member,
        credential: Credential::Human,
    }
}

#[test]
fn a_fresh_log_is_its_genesis_and_nothing_else() {
    let (_, dag) = founded();
    assert_eq!(dag.operation_count(), 1);
    assert_eq!(dag.heads().len(), 1);
    assert_eq!(dag.heads().heads()[0], *dag.session_id().as_hash());
}

#[test]
fn appending_moves_the_head_from_the_predecessor_to_the_operation() {
    let (founder, mut dag) = founded();
    let root = dag.heads();
    let signed = SignedGovOp::sign(approve(2), root.heads().to_vec(), &founder);
    let hash = dag.insert(signed).expect("a well-formed operation appends");

    assert_eq!(dag.heads().len(), 1);
    assert_eq!(dag.heads().heads()[0], hash);
    assert!(dag.contains(&root.heads()[0]) && dag.contains(&hash));
}

#[test]
fn two_concurrent_operations_leave_two_heads() {
    // The gref length claim is about exactly this: heads track governance
    // concurrency, not cluster size.
    let (founder, mut dag) = founded();
    let root = dag.heads();
    let one = SignedGovOp::sign(approve(2), root.heads().to_vec(), &founder);
    let other = SignedGovOp::sign(approve(3), root.heads().to_vec(), &founder);
    dag.insert(one).expect("the first branch appends");
    dag.insert(other).expect("the second branch appends");
    assert_eq!(dag.heads().len(), 2);

    // And a merge collapses them back to one.
    let merge = SignedGovOp::sign(approve(4), dag.heads().heads().to_vec(), &founder);
    dag.insert(merge).expect("a merge appends");
    assert_eq!(dag.heads().len(), 1);
}

#[test]
fn redelivery_of_a_held_operation_is_not_a_failure() {
    let (founder, mut dag) = founded();
    let signed = SignedGovOp::sign(approve(2), dag.heads().heads().to_vec(), &founder);
    let first = dag
        .insert(signed.clone())
        .expect("the first delivery appends");
    let second = dag.insert(signed).expect("a redelivery is a no-op");
    assert_eq!(first, second);
    assert_eq!(dag.operation_count(), 2);
}

#[test]
fn an_operation_ahead_of_this_log_names_the_hash_it_is_waiting_on() {
    // Not a rejection: the caller's remedy is to fetch what is named.
    let (founder, mut dag) = founded();
    let unknown = Hash::from_bytes([0xaa; 32]);
    let signed = SignedGovOp::sign(approve(2), vec![unknown], &founder);
    let refused = dag.insert(signed);
    assert!(matches!(
        refused,
        Err(GovernanceError::UnknownPredecessor { missing, .. }) if missing == unknown
    ));
    assert_eq!(dag.operation_count(), 1);
}

#[test]
fn a_second_root_is_refused_in_both_of_its_forms() {
    let (founder, mut dag) = founded();

    let second_genesis =
        GenesisCertificate::create(&keypair(9), "another-cluster", Policy::default());
    assert!(matches!(
        dag.insert(second_genesis.signed().clone()),
        Err(GovernanceError::MisplacedGenesis(_))
    ));

    let rootless = SignedGovOp::sign(approve(2), Vec::new(), &founder);
    assert!(matches!(
        dag.insert(rootless),
        Err(GovernanceError::RootlessOperation { .. })
    ));
    assert_eq!(dag.operation_count(), 1);
}

/// gu10, from the D2 validation plan.
///
/// Setup: seeded workloads sweeping governance concurrency and cluster size
/// independently. Asserted: the head list is length one after any quiet
/// period, and its length tracks the number of concurrent governance
/// branches. Falsified by head count rising with cluster size at fixed
/// concurrency.
///
/// This is the model behind the whole per-operation cost argument. A gref is
/// one hash per governance head, so if the head count tracked the cluster
/// the gref would too, and the evaluation's mean-64-byte budget would be
/// blown by cluster size alone. The test runs in milliseconds and settles
/// the model long before a rig is booked.
///
/// # The falsifier has to be reachable, and once it was not
///
/// An adversarial review found this test passing by construction: the
/// generator emitted exactly `concurrency` operations per round, none of
/// them a predecessor of another, so `head_count() == concurrency` was a
/// statement about the generator and the cluster-size sweep compared three
/// numbers that could not have differed. The generator now has every writer
/// in the cluster write every round, arranged into `concurrency` lanes — so
/// the assertion below reads `concurrency` tips out of `cluster_size`
/// operations, and a `GovDag` that failed to retire a head when it is named
/// as a predecessor reports `cluster_size` instead. The operation count is
/// asserted alongside, because that is what separates the two situations
/// from outside.
#[test]
fn head_count_tracks_governance_concurrency_not_cluster_size() {
    use crate::testkit::{generate, keypair};

    let seed = 0x5EED_0000_0000_0002;
    for concurrency in [1usize, 2, 3] {
        let mut across_cluster_sizes = Vec::new();
        for cluster_size in [3usize, 8, 16] {
            let generated = generate(seed, cluster_size, 6, concurrency);
            let order: Vec<usize> = (0..generated.ops.len()).collect();
            let mut dag = generated.assemble(&order);
            let seed = generated.seed;

            // The round produced one operation per writer, so the head count
            // below is being read out of a DAG whose last round is
            // `cluster_size` operations wide. Without this the assertion
            // that follows cannot tell a correct head count from a generator
            // that simply emitted `concurrency` operations.
            assert_eq!(
                dag.operation_count(),
                1 + (cluster_size - 1) + 6 * cluster_size,
                "seed {seed:#x}, cluster {cluster_size}: genesis, the admission \
                 chain, and one operation per writer per round"
            );
            assert_eq!(
                dag.head_count(),
                concurrency,
                "seed {seed:#x}, cluster {cluster_size}, concurrency {concurrency}: \
                 head count follows the number of concurrent branches and not \
                 the number of operations in the last round"
            );
            // The gref a writer would stamp on its next model operation is
            // this same list, which is where the byte budget is spent.
            assert_eq!(dag.heads().len(), dag.head_count());
            across_cluster_sizes.push(dag.head_count());

            // A quiet period is one operation that names every head. After
            // it the list is length one, whatever the cluster size and
            // whatever the concurrency was a moment earlier.
            let heads = dag.heads().heads().to_vec();
            let merge = SignedGovOp::sign(approve(2), heads, &keypair(1));
            dag.insert(merge).expect("a merge appends");
            assert_eq!(
                dag.head_count(),
                1,
                "seed {seed:#x}, cluster {cluster_size}: a quiet period leaves one head"
            );
            assert_eq!(dag.heads().len(), 1);
        }
        // The falsifier, stated directly: at fixed concurrency, growing the
        // cluster more than fivefold must not move the head count at all.
        assert!(
            across_cluster_sizes
                .windows(2)
                .all(|pair| pair[0] == pair[1]),
            "seed {seed:#x}, concurrency {concurrency}: head count moved with cluster \
             size: {across_cluster_sizes:?}"
        );
    }
}

#[test]
fn a_cut_is_everything_reachable_and_a_frontier_regenerates_it() {
    let (founder, mut dag) = founded();
    let root = dag.heads();
    let one = SignedGovOp::sign(approve(2), root.heads().to_vec(), &founder);
    let one_hash = *one.hash();
    dag.insert(one).expect("appends");
    let two = SignedGovOp::sign(approve(3), vec![one_hash], &founder);
    let two_hash = *two.hash();
    dag.insert(two).expect("appends");

    let cut = dag.cut(&[two_hash]).expect("the cut resolves");
    assert_eq!(cut.len(), 3, "the head, its predecessor, and the genesis");
    assert_eq!(dag.frontier(&cut), vec![two_hash]);
    // And the frontier really does regenerate the cut it came from, which
    // is what makes it safe to name a cut by its frontier.
    assert_eq!(dag.cut(&dag.frontier(&cut)).expect("refolds"), cut);
}

#[test]
fn the_greatest_common_prefix_of_a_conflict_set_excludes_the_conflict() {
    // The property arbitration rests on: the cut a conflict is judged at
    // contains none of the conflicting operations, so none of them can
    // influence the policy that judges them.
    let (founder, mut dag) = founded();
    let root = dag.heads().heads()[0];
    let mut branches = Vec::new();
    for principal in 2..5u8 {
        let signed = SignedGovOp::sign(approve(principal), vec![root], &founder);
        branches.push(*signed.hash());
        dag.insert(signed).expect("a branch appends");
    }
    let prefix = dag
        .greatest_common_prefix(&branches)
        .expect("the branches share a prefix");
    assert_eq!(prefix, vec![root]);
    let cut = dag.cut(&prefix).expect("the prefix resolves");
    assert!(branches.iter().all(|branch| !cut.contains(branch)));
}

#[test]
fn a_cut_at_a_head_this_log_does_not_hold_is_refused() {
    let (_, dag) = founded();
    let stranger = Hash::from_bytes([0x11; 32]);
    assert!(matches!(
        dag.cut(&[stranger]),
        Err(GovernanceError::UnknownHead { head }) if head == stranger
    ));
}

#[test]
fn a_stored_operation_comes_back_as_it_went_in() {
    let (founder, mut dag) = founded();
    let signed = SignedGovOp::sign(approve(2), dag.heads().heads().to_vec(), &founder);
    let hash = dag.insert(signed.clone()).expect("it appends");
    assert_eq!(dag.get(&hash), Some(&signed));
    assert_eq!(dag.get(&Hash::from_bytes([0u8; 32])), None);
}
