use super::*;

#[test]
fn the_empty_string_is_not_a_principal() {
    assert!(Principal::new("").is_none());
    assert!(Principal::from_display_id("").is_none());
    assert!(serde_json::from_str::<Principal>("\"\"").is_err());
}

#[test]
fn a_lite_principal_round_trips_by_its_own_string() {
    let principal = Principal::new("replica-a").expect("non-empty");
    assert_eq!(principal.display_id(), "replica-a");
    let json = serde_json::to_string(&principal).expect("serializes");
    assert_eq!(
        serde_json::from_str::<Principal>(&json).expect("comes back"),
        principal
    );
}
