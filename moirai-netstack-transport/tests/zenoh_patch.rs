//! The check a launcher calls at start-up reports the Zenoh linked into this
//! build as the vendored, patched copy (vendor/zenoh-1.10.1).
#![cfg(feature = "zenoh")]

#[test]
fn the_linked_zenoh_is_the_vendored_patched_copy() {
    if let Err(why) = moirai_netstack_transport::zenoh_patch::check() {
        panic!("PATCH: this workspace patches zenoh, yet the check reports: {why}");
    }
}
