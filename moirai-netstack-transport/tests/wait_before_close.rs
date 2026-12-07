//! Every Zenoh configuration Moirai builds sets wait_before_close explicitly, to
//! a value long enough to carry a large state transfer.

#![cfg(feature = "zenoh")]

use moirai_netstack_transport::{HashMap, transport_config::TransportConfig};

/// The key in Zenoh 1.10.1's configuration (zenoh-config `src/lib.rs`,
/// `transport.link.tx.queue.congestion_control.block.wait_before_close`).
const KEY: &str = "transport/link/tx/queue/congestion_control/block/wait_before_close";

/// The value every configuration must set, in microseconds.
const REGISTERED_US: i64 = 30_000_000;

/// Zenoh 1.10.1's own default, for the messages only.
const ZENOH_DEFAULT_US: i64 = 5_000_000;

fn built(vars: &[(&str, &str)]) -> zenoh::Config {
    let vars: HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let config = TransportConfig::from_lookup(|name| vars.get(name).cloned())
        .unwrap_or_else(|e| panic!("set-up: the variables {vars:?} are refused: {e}"));
    let mut peers: HashMap<String, String> = HashMap::default();
    peers.insert("b".to_string(), "127.0.0.1:47001".to_string());
    config
        .zenoh_config(0, &peers)
        .unwrap_or_else(|e| panic!("set-up: no configuration for {vars:?}: {e}"))
}

#[test]
fn c1_every_configuration_moirai_builds_sets_wait_before_close() {
    let router = ("ZENOH_ROUTER", "tcp/127.0.0.1:47447");
    let cases: [(&str, Vec<(&str, &str)>); 4] = [
        ("peer mode", vec![("MOIRAI_TRANSPORT", "zenoh")]),
        (
            "peer mode with multicast scouting",
            vec![
                ("MOIRAI_TRANSPORT", "zenoh"),
                ("ZENOH_SCOUTING", "multicast"),
            ],
        ),
        (
            "peer mode introduced by a router",
            vec![("MOIRAI_TRANSPORT", "zenoh"), router],
        ),
        (
            "client mode",
            vec![
                ("MOIRAI_TRANSPORT", "zenoh"),
                router,
                ("ZENOH_MODE", "client"),
            ],
        ),
    ];
    for (mode, vars) in cases {
        let config = built(&vars);
        let read = config
            .get_json(KEY)
            .unwrap_or_else(|e| panic!("set-up: {KEY} is not a key of Zenoh 1.10.1: {e}"));
        assert_eq!(
            read,
            REGISTERED_US.to_string(),
            "C1, {mode}: the configuration Moirai builds reads {KEY} = {read}; the test expects \
             {REGISTERED_US} µs, set explicitly (unset, the key reads Zenoh's default, \
             {ZENOH_DEFAULT_US} µs)"
        );
    }
}
