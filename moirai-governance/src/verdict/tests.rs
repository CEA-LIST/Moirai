use super::*;

#[test]
fn every_verdict_that_is_not_admit_holds_rather_than_drops() {
    assert_eq!(Verdict::Admit.admission(), Admission::Admit);
    assert_eq!(Verdict::Survived.admission(), Admission::Admit);
    assert_eq!(Verdict::Unauthorized.admission(), Admission::Hold);
    assert_eq!(Verdict::Fenced.admission(), Admission::Hold);
    assert_eq!(
        Verdict::AwaitingGovernance {
            missing: vec![Hash::from_bytes([1u8; 32])]
        }
        .admission(),
        Admission::Hold
    );
}

#[test]
fn a_lagging_verdict_names_the_operations_to_fetch() {
    let head = Hash::from_bytes([7u8; 32]);
    let verdict = Verdict::AwaitingGovernance {
        missing: vec![head],
    };
    assert_eq!(verdict.missing(), &[head]);
    // Neither a fence nor an unadmitted writer is repaired by fetching
    // governance, so neither names anything.
    assert!(Verdict::Fenced.missing().is_empty());
    assert!(Verdict::Unauthorized.missing().is_empty());
    assert!(Verdict::Admit.missing().is_empty());
    assert!(Verdict::Survived.missing().is_empty());
}

/// The record is written for a revocation race and for nothing else, which
/// is what keeps the write lock off every other operation's path.
#[test]
fn only_the_two_fence_answers_are_written_to_the_record() {
    assert!(Verdict::Fenced.is_fence_outcome());
    assert!(Verdict::Survived.is_fence_outcome());
    assert!(!Verdict::Admit.is_fence_outcome());
    assert!(!Verdict::Unauthorized.is_fence_outcome());
    assert!(
        !Verdict::AwaitingGovernance {
            missing: vec![Hash::from_bytes([1u8; 32])]
        }
        .is_fence_outcome()
    );
}
