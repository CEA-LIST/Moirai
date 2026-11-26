//! Moirai Network Module
//!
//! This module provides the network infrastructure for distributed Moirai CRDT replicas.
//! It enables replicas to communicate over TCP using JSON serialization and provides
//! an HTTP API for external clients.
//!
//! # Architecture
//!
//! The network module is designed with transport abstraction:
//! - `transport.rs` - Transport-agnostic trait for CRDT replication
//! - `direct_transport.rs` - one TCP stream per peer; the transport for peers
//!   that can be dialled. Formerly `tcp_transport::TcpTransport`
//! - `composite.rs` - what a node is built with: routes each peer to the
//!   provider that can reach it, and realizes the same trait
//! - `http_api.rs` - HTTP adapter built on generic node channels
//! - `discovery.rs` - optional bootnode peer discovery; off unless configured
//! - `dashboard.rs` - optional outbound reporting to a monitoring dashboard; off unless configured
//! - `workload.rs` - the operation shapes the rig drives, and a seeded generator over them
//! - `state_transfer.rs` - handing a compacted log to a replica that joins late
//! - `relay_transport.rs` - one multiplexed session to a relay, for peers that
//!   cannot be dialled at all
//! - `tcp_transport.rs` - deprecated shim for the old name of `DirectTransport`
//! - `zenoh_transport.rs` - one Zenoh session per node (a second,
//!   listening-less one when it holds a kernel's port before it knows its
//!   peers, NW.30), keys and presence of the NW.14 note (feature `zenoh`, on
//!   by default)
//! - `any_transport.rs` - TCP or Zenoh, what a `Node` is built with
//! - `transport_config.rs` - `MOIRAI_TRANSPORT` and the Zenoh session's
//!   configuration
//!
//! Future transports (WebRTC, WebSocket) can implement the same trait.

// --- Generic layer (always available) ---
pub mod any_transport;
pub mod composite;
pub mod dashboard;
pub mod direct_transport;
pub mod discovery;
pub mod generic;
mod governance_api;
#[cfg(feature = "crypto")]
pub mod history;
pub mod http_api;
mod json_decode;
pub mod query;
pub mod relay_transport;
pub mod state_transfer;
pub mod tcp_transport;
pub mod transport;
pub mod transport_config;
/// The Detune version payload v1, its attestation and the verifier of both
/// (DT.16; note 27 sections 4 to 6 and 10). Signed build only: an
/// attestation is an Ed25519 signature by the node's governance key.
#[cfg(feature = "crypto")]
pub mod version;
pub mod workload;
#[cfg(feature = "zenoh")]
pub mod zenoh_transport;

/// The governance crate a governed node is configured with (`model_node`'s
/// `GOV_GENESIS`, `GOV_OPS` and `MOIRAI_GOV_SEED`), re-exported so that a node
/// binary names the plane, the keys and the operations through this crate.
pub use moirai_governance as governance;

pub type HashMap<K, V> = rustc_hash::FxHashMap<K, V>;
pub type HashSet<V> = rustc_hash::FxHashSet<V>;

pub mod log_id;
mod log_replica;
pub mod message;
