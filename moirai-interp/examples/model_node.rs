//! Network node for the interpreted model plane: **one** binary, hosting a
//! model of any metamodel it holds a descriptor for.
//!
//! Runs one replica with peer-to-peer sync (Zenoh by default, TCP under
//! `MOIRAI_TRANSPORT=tcp`) and an HTTP API, hosting one
//! [`ModelLog`] per model it is asked to. It runs on the netstack library
//! (NW.31x): `moirai-netstack-node`'s node over `moirai-netstack-interp`'s
//! replicas, netstack's transports and HTTP API, and the model plane below
//! (registration, descriptors, migration) as moirai-network's `GenericNode`
//! ran it at b35602e. Its generated twin,
//! `arachne/generated/json_crdt/examples/network_node.rs`, still runs on
//! `GenericNode`; the differences from it are named where they are.
//!
//! # Usage
//!
//! ```bash
//! # Single node
//! REPLICA_ID=a LISTEN_PORT=9001 HTTP_PORT=8081 \
//!     cargo run -p moirai-interp --features network --example model_node
//!
//! # Two-node cluster
//! REPLICA_ID=a LISTEN_PORT=9001 HTTP_PORT=8081 PEERS=b:127.0.0.1:9002 \
//!     cargo run -p moirai-interp --features network --example model_node &
//! REPLICA_ID=b LISTEN_PORT=9002 HTTP_PORT=8082 PEERS=a:127.0.0.1:9001 \
//!     cargo run -p moirai-interp --features network --example model_node &
//! ```
//!
//! # Ports chosen by the kernel, for test harnesses
//!
//! `LISTEN_PORT=0` and `HTTP_PORT=0` bind whatever port the kernel gives, in
//! the bind that keeps it, so no other process can take it in between (NW.02,
//! and NW.30 under Zenoh too). Two variables let a harness learn those ports
//! and mesh the nodes; the docker stack sets neither, and a node with fixed
//! ports and neither set behaves exactly as it always has.
//!
//! - `PORTS_FILE` — once the replication listener and, with `HTTP_PORT`, the
//!   HTTP API are bound, and under TCP before any peer is read or dialled, the
//!   node writes `{"replica_id", "pid", "listen_port", "http_port"}` there
//!   (the ports it holds; `http_port` null without `HTTP_PORT`), beside the
//!   path and renamed onto it so it appears whole. Under Zenoh with `PEERS`
//!   it is written once the session is open, the peers dialled in that open
//! - `PEERS_FILE` — the node takes its peers from that file instead of
//!   `PEERS`, which it then ignores: the same `id:host:port,...` text,
//!   surrounding whitespace ignored. It waits up to 60 s for the file to
//!   appear and exits non-zero naming the path if it does not
//!
//! Under `MOIRAI_TRANSPORT=zenoh` the Zenoh session binds the replication
//! port itself. With `PEERS` the session binds `LISTEN_PORT` and dials the
//! peers in one open, and `PORTS_FILE` reports the port it listens on. With a
//! fixed `LISTEN_PORT` and `PEERS_FILE`, the port is reported as configured
//! and bound by the session once the peers are read. With `LISTEN_PORT=0`
//! and `PEERS_FILE` the session binds the kernel's port at start, holds it,
//! and is reported; once the peers are read a second, listening-less session
//! of the node dials them and carries every frame, because Zenoh 1.10.1 dials
//! no peer after a session opens. A fixed `LISTEN_PORT` with `PEERS_FILE` and
//! `LISTEN_PORT=0` with `ZENOH_MODE=client` still report and bind as at
//! 15f96db. The port after a bind to 0 is read from the session's locators;
//! in a namespace whose only address is loopback the session lists none, and
//! the node then exits non-zero if it must report the port (`PORTS_FILE`),
//! and runs otherwise.
//!
//! `ZENOH_ROUTER` names a router (`moirai-router`) that introduces the node
//! to its peers; `PEERS` may then be empty. With `ZENOH_MODE=client` beside
//! it the node listens on no replication port, whatever `LISTEN_PORT` says,
//! sends everything through the router, and waits for the router to answer
//! before it opens; its `PORTS_FILE` names `LISTEN_PORT` as given, which it
//! does not hold, so a client with `PORTS_FILE` needs a non-zero
//! `LISTEN_PORT`.
//!
//! `ZENOH_REGION` names the Zenoh region the node claims, beside
//! `ZENOH_ROUTER` in peer mode, for a router given `ROUTER_REGIONS`: the
//! router introduces the peers of one region to each other, who then link
//! directly, and forwards between regions; a node of a region the router does
//! not list, or of none, lands in its catch-all. The claim is taken on trust.
//! The node exits non-zero naming the variables when `ZENOH_REGION` is set
//! beside a non-empty `PEERS` (or `PEERS_FILE` naming peers), beside
//! `ZENOH_MODE=client`, beside `ZENOH_CONFIG`, without `ZENOH_ROUTER`, set but
//! empty, or over 32 bytes.
//!
//! # Where the HTTP API listens, and whom it answers (NW.11)
//!
//! - `HTTP_BIND_ADDR` — the IP address the HTTP listener binds, on both the
//!   ports-file path and the fixed-port path; unset or empty, `0.0.0.0` as
//!   always (a container needs that, or its published port stops answering).
//!   An address that does not parse is a configuration error: the node exits
//!   non-zero naming the variable and binds nothing. The replication listener
//!   is not affected
//! - `HTTP_ALLOWED_ORIGINS` — the browser origins the API answers, read by
//!   `moirai-network`'s HTTP API; see its documentation for the default list,
//!   the entry forms and the trust given to a request with no `Origin`
//!
//! # Peer discovery
//!
//! Under TCP (`MOIRAI_TRANSPORT=tcp`), set `BOOTNODE_URL` to have the replica
//! register with a bootnode session directory every `RECONCILE_SECS` and dial
//! whatever the roster returns. When it is unset the replica behaves exactly
//! as it always has: `PEERS` only, dialled once. `PEERS` keeps working when
//! both are set, as a static override. Under Zenoh, the default, a node finds
//! its peers without a bootnode and refuses `BOOTNODE_URL` at start, naming
//! `MOIRAI_TRANSPORT=tcp`.
//!
//! A TCP node with `BOOTNODE_URL` and neither `PEERS` nor `PEERS_FILE` starts
//! unjoined: it refuses every local write (create, op, ops, migrate) with a
//! message naming the join and its session, until its first three rosters name
//! no other peer, or it adopts a peer's state or has one of its history on any
//! hosted log. Joining a model by id writes nothing and is accepted meanwhile.
//!
//! - `BOOTNODE_URL`   — unset means no discovery at all
//! - `SESSION_ID`     — session to join, default `default`
//! - `ADVERTISE_ADDR` — `host:port` peers dial, default `$HOSTNAME:<the port
//!   the replication listener holds>`, which is `LISTEN_PORT` unless that is 0
//! - `RECONCILE_SECS` — re-register interval, default `5`
//!
//! # Governance
//!
//! `MOIRAI_GOVERNANCE` is `off` (unset or empty), `lite` or `signed`, chosen
//! at run time by the one build (GV.08); the genesis must be of the same mode
//! (gov_bootstrap `--mode`), else the process ends naming both.
//! Under `signed` the node's key is `MOIRAI_GOV_SEED_FILE`'s (the file `gov-mint
//! keygen` writes: 64 lowercase hex characters and at most one newline, the
//! 32 bytes being the seed; read into buffers wiped on drop, the file left as
//! it is) or `MOIRAI_GOV_SEED`'s (a phrase), never both; the file is refused
//! under off and lite. `REPLICA_ID` must be
//! its display id, G ops and model ops are signed with it and every remote one
//! is verified, and invite, admit and revoke name a principal by its display id.
//! Under `lite` or `signed`,
//! `MOIRAI_GOVERNANCE_GENESIS` names a genesis minted by gov_bootstrap (its
//! bare certificate, or its whole printed document, whose `ops` G takes before
//! the node serves), the session is its hash (an explicit `SESSION_ID` must
//! equal it), and the node hosts the governance log G beside its model logs: `GET /api/governance`,
//! `POST /api/governance/invite` and `/admit` `{principal, role}` and `/revoke` `{principal}`.
//! `POST /api/governance` `{ops}` imports operations signed elsewhere (`gov-mint`;
//! 409 under lite) and answers one result per operation, `GET /api/governance/export`
//! is every operation G holds, predecessors first and then lowest hash, and
//! `GET /api/governance/ops/<hash>` is one of them.
//! Under `signed`, `MOIRAI_GOV_ADMIN_SEED_FILE` (a seed file of the same form, owner-only)
//! names the key that signs invite, admit and revoke in place of the node's own;
//! whoever reaches the HTTP port then decides with it, so `HTTP_BIND_ADDR` must be
//! a loopback address. Anything else about it wrong ends the process at start.
//! Model logs do not read the fold yet. A genesis set while off is refused,
//! and so is a `LOG_ID` equal to G's. G is not a model: `GET /api/models`
//! leaves it out, `/api/model/<G>/...` answers 404, and `/api/metrics` names
//! it as `governance_log` (its `hosted_logs` counts it).
//!
//! # What is saved
//!
//! With `MOIRAI_DATA_DIR` set, the node saves every model operation it delivered and every
//! governance operation it placed in one SQLite file there, from a thread of its own; no
//! edit waits for the disk. The node makes the directory, for its owner only. Nothing is
//! read back yet, so a directory that holds rows is refused at start, as is one that another
//! node has open or owns, one that others can enter and one that cannot be written.
//! `GET /api/metrics` then has `store`: the rows `saved`, the rows `queued`, the node's own
//! operations not sent yet (`unsent`), and `error` while the last commit failed.
//!
//! The node sends its own model operations only once they are saved, and gives its state to
//! a joiner only once everything is. In a log it did not make itself it sends none of its own
//! before a peer has shown that it holds none under the node's name; one that holds some
//! means that the node lost its data, and then none is sent in that log. Past a limit of
//! unsaved rows (`full` in `store`) it takes no model operations of others.
//!
//! - `MOIRAI_DATA_DIR` — the directory; unset or empty means nothing is saved
//! - `MOIRAI_SAVE_INTERVAL_MS` — gap between two commits, default `1000`
//! - `MOIRAI_UNSAVED_ROWS`, `MOIRAI_UNSAVED_BYTES` — the limits, default `100000` and
//!   `268435456` (of the rows' bodies)
//!
//! # The signed history
//!
//! With `MOIRAI_HISTORY_DIR` set, under `signed` only, the node writes the history of each log
//! it made (its own default log, a created model, a migration's successor) in
//! `<dir>/<log id>/`: `records.jsonl`, a line per saved operation, and signed checkpoints
//! `checkpoint-<n>.bin` and `.sig`, after 64 records, after 10 s and at SIGTERM. Without
//! `MOIRAI_DATA_DIR` the rows are kept in memory, nothing is held back, and a directory that
//! holds records is refused. A history that cannot be written stops, and the model goes on:
//! `capture_invariant_broken` and its cause are in that model's metrics and in the health answer.
//!
//! - `MOIRAI_HISTORY_DIR` — the directory, for its owner only; unset or empty means no history
//!
//! With either variable set, SIGTERM saves what is queued, sends what is then free to go, writes
//! the last checkpoints and ends the node with 0, or with 1 when something is not saved. After
//! 20 s the node ends as it is, with 0 when everything is saved.
//!
//! # Monitoring
//!
//! Set `DASHBOARD_URL` to have the replica post what it delivers, and what the
//! CRDT did with it, to a `moirai-dashboard`. Outbound only, so it works from
//! behind NAT; unset means no thread and no request.
//!
//! - `DASHBOARD_URL`         — unset means no reporting at all
//! - `DASHBOARD_INTERVAL_MS` — gap between state snapshots, default `1000`
//!
//! # Metamodel discovery, and a metamodel arriving later
//!
//! The node serves metamodel descriptors, so a metamodel-agnostic client can
//! shape itself to whatever node it connects to. `METAMODEL_PATH` names one
//! descriptor file, served on `GET /api/metamodel`; unset, the node tries
//! `metamodel.json` in the working directory. `METAMODEL_DIR` names a
//! directory whose `.json` files are all served, listed on
//! `GET /api/metamodels` as `{nsURI, package, digest}` and offered at model
//! registration. Every descriptor is keyed by its digest, which is what a
//! registration's `metamodel_id` names. Both variables read exactly as they do
//! on the generated node, so a rig configured for one runs the other.
//!
//! `POST /api/metamodels` adds one **while the node runs**: the body is a
//! descriptor's text, and a model registers under it on the next request, with
//! nothing restarted and nothing regenerated. That is decision D8 and
//! criterion I-A6, and it is the half of the claim a generated binary cannot
//! answer at all — there, a new metamodel is a new Rust crate.
//!
//! A descriptor this node cannot read is not served: `json.metamodel.json`
//! needs the keyed and transparent containments v1 refuses (decision D6), and
//! it is skipped at start-up with the sentence the parser gave, or answered
//! 422 with it when it is posted.
//!
//! - `METAMODEL_PATH` — descriptor file, default `metamodel.json`
//! - `METAMODEL_DIR`  — directory of descriptors, unset means none
//!
//! # Model identity and the header
//!
//! A model is its log: the log id is the model id. A metamodel is its
//! descriptor: the digest is SHA-256 over the compact serialization of the
//! parsed descriptor, so formatting never changes an identity and an edit
//! always does. `POST /api/models` names a metamodel by that digest (or by
//! `{nsURI, digest}`); a create writes the log's **first and only opening
//! operation**, one [`ModelOp::Install`] carrying the model id, the digest and
//! the descriptor text, and a join writes nothing and receives it by transfer.
//!
//! This is the first difference from the generated node, and it is decision
//! D2. There, the header is a JSON document written one character at a time —
//! about a hundred and fifty `String.Insert` operations under `Object.Update`
//! keys. Here it is one operation, and it carries the metamodel itself rather
//! than a name for it, because what a joiner replaying a delta needs is the
//! bytes: causal delivery puts `Install` before everything else its creator
//! wrote, and a joiner by state transfer gets the parsed table inside the
//! serialized log.
//!
//! A created model's id is `<32 hex>_<package>`, the package being the
//! descriptor's top-level `package` with everything but ASCII letters and
//! digits dropped (`<hex>_simpleuml`), or the bare `<32 hex>` when nothing is
//! left; the whole string is the model's identity.
//!
//! # Migration (SI.12)
//!
//! `POST /api/model/{id}/migrate` with `{"metamodel_id": <digest>}` copies the
//! model into a new one under that descriptor, a revision of the model's own
//! metamodel, through [`moirai_interp::migrate::migrate`]: the source is cut
//! (read-only, frozen at the cut on every replica that delivers it) and the
//! new model's id is answered under `model_id`. `GET /api/model/{id}/migration`
//! answers `ModelLog::migration`. A cut, or a link target in the plan's
//! own-event form `@<seq>.<step>`, posted on any op route is refused
//! (`moirai_interp::migrate::adapter_refusal`): a migration writes them, and
//! nothing else does.
//!
//! With `"strategy": "rebase"` (SI.14) the model is put under the revision in
//! place instead, through [`moirai_interp::migrate::rebase`], and `drops`
//! names what the revision removes: the answer names the model itself, the
//! rebase travels on the model's own log carrying the revision's text, and
//! every node, one that held no copy of the revision included, lists the
//! model under the revision once it has delivered it and serves the revision
//! on the model's metamodel route (`ModelLog::descriptor_generation` says
//! when to look again). A rebase posted on an op route is refused as a cut
//! is.
//!
//! # Conformance: there is no guard here
//!
//! The second difference. The generated node installs an intake guard
//! (`enable_op_guard`) that checks every local operation against a `Schema`
//! parsed from the descriptor and held in a process-wide `SCHEMAS` static,
//! because its log type is a JSON document that would accept anything.
//!
//! This node installs none, and holds no such static, because
//! `ModelLog::is_enabled` **is** that check (criterion I-A9): the table
//! arrived with the log's first operation, so an operation naming a feature
//! its class does not declare, or writing a leaf with the wrong kind of
//! operation, is refused at the local intake by the log itself, and the
//! caller is answered `success: false`. Two replicas holding the same table
//! give the same verdict, and a remote operation is never refused — it is
//! applied, or counted in `unresolved`, which is the log's business and not
//! this file's.
//!
//! # Log identity
//!
//! Every replica of a session must host the same default log, and `LOG_ID`
//! names it: 32 lowercase hex characters, the same value on every replica.
//! Unset, the replica mints a fresh id and prints it — right for the replica
//! that creates a session, wrong for one joining it. This is the node's
//! *default* log, the one the unscoped routes serve; every model it hosts is
//! registered through `POST /api/models`.
//!
//! - `LOG_ID` — the default log this replica hosts; unset mints a fresh one
//!
//! # HTTP API
//!
//! - `GET  /api/models`               — the hosted models
//! - `POST /api/models`               — register a model: create, or join by id,
//!   with a digest or with none (the model's own history then names it)
//! - `GET  /api/metamodels`           — the descriptors this node holds
//! - `POST /api/metamodels`           — serve one more, now
//! - `GET  /api/model/<id>/state`     — that model's state, in canonical form
//! - `POST /api/model/<id>/op`        — submit an operation to that model
//! - `GET  /api/model/<id>/metamodel` — that model's descriptor
//! - `GET  /api/model/<id>/metrics`   — that model's counters
//! - `GET  /api/model/<id>/version`   — that model's delivered frontier, as
//!   JCS bytes: replica id to delivered count, zero entries omitted
//! - `GET  /api/model/<id>/capture`   — under governance, one signed version of
//!   that model (501 under lite, 409 with no rules digest): `export`, the state
//!   route's bytes, `payload` and `attestation` in base64, `version_digest`,
//!   `signer` and `model_id`
//! - `POST /api/op`        — submit an operation to the default log
//! - `GET  /api/state`     — query the default log's state
//! - `GET  /api/metamodel` — the first metamodel descriptor, when configured
//! - `GET  /api/metrics`   — causal-stability and log-size counters
//! - `GET  /api/health`    — health check; `data_lost` names each log with that warning, and
//!   `capture_invariant_broken` each log whose history stopped
//! - `GET  /api/peers`     — list connected peers
//! - `POST /api/leave`     — deregister from the bootnode session
//! - `POST /api/pause/<id>`  — simulate disconnection from a peer
//! - `POST /api/resume/<id>` — resume and auto-sync with a peer
//! - `POST /api/pause-all`   — pause all peers
//! - `POST /api/resume-all`  — resume all peers

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::env;
use std::ffi::OsString;
use std::io::{ErrorKind, Read as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use moirai_audit::history::{CheckpointContext, checkpoint_bytes};
use moirai_audit::version::{VersionError, attestation, payload_v1, rules_digest, version_digest};
use moirai_governance::key::{SEED_ENV, SEED_LENGTH, unhex};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::seam::hash::Hash;
use moirai_governance::{GenesisCertificate, GovOp, Principal, SharedPlane, SignedGovOp};
use moirai_governance::{GovernanceError, PublicKey, ReplicaKeypair, Signature};
use moirai_interp::ModelOp;
use moirai_interp::migrate::{adapter_refusal, migrate, rebase};
use moirai_netstack::{LogId, ReplicaPort, decode_json};
use moirai_netstack_governed::{Governed, GovernedFactory, governed};
use moirai_netstack_http::{
    Answer, HttpApi, Routes, Takeover, batch_answer, error, json_answer, not_found, op_answer,
    state_answer,
};
use moirai_netstack_interp::{Factory, InterpReplica, Model, factory, fold_writers, history_entry};
use moirai_netstack_node::{BatchOutcome, BatchResult, OpResult};
use moirai_netstack_start::dashboard::{DashboardConfig, DashboardSink, SnapshotRecord, now_ms};
use moirai_netstack_store::{Store, UNSAVED_BYTES, UNSAVED_ROWS, Unsaved, Watch};
use moirai_netstack_transport::HashMap;
use moirai_netstack_transport::any_transport::AnyTransport;
use moirai_netstack_transport::discovery::{Discovery, DiscoveryConfig};
use moirai_netstack_transport::transport::{CrdtTransport, PeerStatus, TransportError};
use moirai_netstack_transport::transport_config::{TransportConfig, TransportKind};
use moirai_protocol::replica::with_network_id_validation;
use moirai_semantics::{from_descriptor, metamodel_digest};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// How other replicas reach this one's replication listener.
///
/// Not the same as what the process binds: in a container the bind is
/// `0.0.0.0:9001` while the reachable address is the container's name on the
/// user-defined network. Docker sets `HOSTNAME` to the container id, and
/// Compose registers that as a DNS alias, so it is the right default; override
/// with `ADVERTISE_ADDR` when a stable service name is wanted instead.
fn advertise_addr(listen_port: u16) -> String {
    env::var("ADVERTISE_ADDR").unwrap_or_else(|_| {
        let host = env::var("HOSTNAME")
            .ok()
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "127.0.0.1".to_string());
        format!("{host}:{listen_port}")
    })
}

/// A descriptor as the node serves it: keyed by its digest, which is what a
/// registration's `metamodel_id` names, and listed as
/// `{nsURI, package, digest}`.
///
/// The parse is not decoration. A descriptor this node serves is one a
/// [`ModelLog`] will accept from `Install`, so refusing it here — with the
/// parser's own sentence — is what keeps a model from being registered under
/// a metamodel whose first operation would then be refused by every replica.
/// It is also the whole of what the node layer means by *describing* a
/// descriptor: `moirai-network` calls this and reads nothing itself.
fn describe_descriptor(text: &str) -> Result<ServedDescriptor, String> {
    let parsed: Value = serde_json::from_str(text).map_err(|err| format!("not JSON: {err}"))?;
    let ns_uri = parsed
        .get("nsURI")
        .and_then(Value::as_str)
        .ok_or_else(|| "no `nsURI`".to_string())?;
    let package = parsed
        .get("package")
        .and_then(Value::as_str)
        .unwrap_or_default();
    from_descriptor(&parsed).map_err(|why| format!("no merge table: {why}"))?;
    let digest = metamodel_digest(&parsed);
    Ok(ServedDescriptor {
        listing: json!({ "nsURI": ns_uri, "package": package, "digest": digest }),
        key: digest,
        text: text.to_string(),
    })
}

/// The descriptor files of `dir`, in name order.
fn descriptor_files(dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    paths.sort();
    Ok(paths)
}

/// The key a registration's `metamodel_id` names: the digest, given either as
/// `{"nsURI": ..., "digest": ...}` or as a bare string. An `nsURI` beside it
/// is not checked: the log is opened from the descriptor the digest names,
/// never from what the caller said.
fn descriptor_key(metamodel_id: &Value) -> Option<String> {
    match metamodel_id {
        Value::String(digest) => Some(digest.clone()),
        Value::Object(fields) => fields
            .get("digest")
            .and_then(Value::as_str)
            .map(str::to_string),
        _ => None,
    }
}

/// The operations that open a newly created model's log: exactly one, the
/// [`ModelOp::Install`] that installs the merge table and names what the model
/// is (decision D2). Written by the creating node and by nobody else — a
/// joiner receives it by transfer, or replays it first because causal delivery
/// puts it before everything else.
/// The descriptor a hosted log turned out to carry, for a log joined under a
/// metamodel this node holds no descriptor for.
///
/// This is the whole of the in-band half of metamodel distribution, and it is
/// three lines because everything under it was already built: the creator's
/// [`ModelOp::Install`] carries the descriptor's text, the log keeps it, and
/// state transfer and delta replay both bring it. `moirai-network` calls this
/// on a pending binding, hands what comes back to its own `add_metamodel`,
/// and so re-describes it through [`describe_descriptor`] above — which
/// recomputes the digest from the bytes, so a peer cannot make this node
/// serve a descriptor under a digest it does not hash to.
///
/// The descriptor the log was opened with, which is what a key names: a
/// rebase since (SI.14) is followed through [`descriptor_in_force`].
fn adopt_descriptor(replica: &Model) -> Option<String> {
    replica.state().opened_descriptor().map(str::to_string)
}

/// The descriptor a hosted model is under now, which a rebase changes
/// (SI.14): what the node lists the model under and serves on its metamodel
/// route.
fn descriptor_in_force(replica: &Model) -> Option<String> {
    replica.state().descriptor().map(str::to_string)
}

/// The name a created model's id carries: the top-level `package` of the
/// descriptor text it is created under, as the descriptor declares it (the
/// field the listing shows). `moirai-network` keeps its ASCII letters and
/// digits, the first thirty-two, and mints the bare id when none is kept.
/// Never read from the caller's `metamodel_id`.
fn model_name(descriptor: &ServedDescriptor) -> Option<String> {
    let parsed: Value = serde_json::from_str(&descriptor.text).ok()?;
    parsed
        .get("package")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn install_ops(model_id: &LogId, descriptor: &ServedDescriptor) -> Vec<ModelOp> {
    vec![ModelOp::Install {
        model_id: model_id.to_string(),
        metamodel_id: descriptor.key.clone(),
        descriptor: descriptor.text.clone(),
    }]
}

/// The migration hook: the cut and the successor's operations, planned on
/// this node's replica of the model; see [`moirai_interp::migrate`].
fn migrate_model(
    replica: &Model,
    successor: &LogId,
    descriptor: &ServedDescriptor,
) -> Result<(ModelOp, Vec<ModelOp>), String> {
    migrate(replica.state(), successor.as_str(), &descriptor.text)
        .map(|migration| (migration.cut, migration.ops))
        .map_err(|why| why.to_string())
}

/// The rebase of a hosted model onto `descriptor`, removing what `drops`
/// names, planned against this node's replica of the model (SI.14); see
/// [`moirai_interp::migrate::rebase`].
fn rebase_model(
    replica: &Model,
    descriptor: &ServedDescriptor,
    drops: &[String],
) -> Result<ModelOp, String> {
    rebase(replica.state(), &descriptor.text, drops).map_err(|why| why.to_string())
}

/// How many times the descriptor a hosted model is under has changed:
/// [`ModelLog::descriptor_generation`].
fn descriptor_generation(replica: &Model) -> u64 {
    replica.state().descriptor_generation()
}

/// The migration status a hosted model reads: [`ModelLog::migration`].
fn migration_status(replica: &Model) -> Value {
    replica.state().migration()
}

/// How long a request waits for the event loop, model_node's as before.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// How long one pass of the event loop spends on the copies still being
/// written; the rest of the loop is served between two steps.
const COPY_STEP: Duration = Duration::from_millis(50);

/// How long one pass of the event loop sends what was saved.
const SEND_STEP: Duration = Duration::from_millis(50);

/// After making a checkpoint, which reads the whole model, the event loop makes none for so many
/// times as long.
const CHECKPOINT_REST: u32 = 10;

/// How long a node may take to end once SIGTERM came.
const END_WITHIN: Duration = Duration::from_secs(20);

/// How long a peer an ask for G could not reach waits before it is asked again.
const GOV_RETRY: Duration = Duration::from_secs(1);

/// How long until a log whose own operations wait for a peer's answer is asked for again.
const ASK_AGAIN: Duration = Duration::from_secs(30);

/// How many events of a copy go out in one frame.
const COPY_BROADCAST_EVERY: usize = 512;

/// The deepest one operation an HTTP route takes: the transport frame and the
/// state transfer wrap it, and must stay under the shared 1024.
const MAX_OPERATION_DEPTH: usize = 768;

/// The node: the library's, over the interp adapter and the transport
/// `MOIRAI_TRANSPORT` names.
type Node = moirai_netstack_node::Node<GovernedFactory<Factory>, AnyTransport>;

/// A metamodel descriptor the node serves: the key a registration's
/// `metamodel_id` resolves to, what `GET /api/metamodels` lists for it
/// (`Null` keeps it off the list), and the text, served verbatim.
#[derive(Debug, Clone)]
struct ServedDescriptor {
    key: String,
    listing: Value,
    text: String,
}

/// What [`Plane::add_metamodel`] answers.
struct Served {
    key: String,
    listing: Value,
    added: bool,
}

/// The metamodel a hosted model was registered under. A join by id alone has
/// no key until its own history names one.
#[derive(Debug, Clone)]
struct Binding {
    key: Option<String>,
    metamodel_id: Value,
    state: BindingState,
    /// Whether the model's own history has been read against `key` yet.
    confirmed: bool,
    /// The descriptor generation the binding follows (SI.14).
    generation: u64,
}

/// Whether a bound model's metamodel is one this node can serve: held, not
/// arrived yet, or contradicted by the model's own history (terminal).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindingState {
    Held,
    Pending,
    Foreign,
}

/// A copy this node planned (SI.13 D1), kept once finished so the source's
/// status goes on reporting it.
struct CopyJob {
    successor: LogId,
    applied: usize,
    of: usize,
    failed: Option<String>,
    /// The operations still to apply and when the migration began; `None`
    /// once the copy is finished.
    writing: Option<(std::vec::IntoIter<ModelOp>, Instant)>,
}

impl CopyJob {
    fn finished(&self) -> bool {
        self.applied == self.of || self.failed.is_some()
    }

    fn progress(&self) -> Value {
        let mut progress = json!({ "applied": self.applied, "of": self.of });
        if let Some(failed) = &self.failed {
            progress["failed"] = json!(failed);
        }
        progress
    }
}

/// A migration planned against this node's replica of a model, nothing of it
/// written yet.
struct MigrationPlan {
    successor: LogId,
    key: String,
    metamodel_id: Value,
    cut: ModelOp,
    ops: Vec<ModelOp>,
    started: Instant,
    planned: Duration,
}

/// Reporting to a `moirai-dashboard`, when `DASHBOARD_URL` is set.
struct Dashboard {
    sink: DashboardSink<EventRecord>,
    /// The operations submitted here and not yet reported, in order: each is
    /// one local delivery of the trace, in the same order.
    local: VecDeque<ModelOp>,
    last_report: Option<Instant>,
    last_state_render: Option<Instant>,
}

/// One delivery as model_node reports it: the fork's delivery trace in full,
/// wider than netstack's own record, so the dashboard sees what it saw before.
#[derive(Serialize)]
struct EventRecord {
    id: String,
    origin: String,
    seq: usize,
    lamport: usize,
    /// The replica's own clock at delivery.
    ts_ms: u64,
    local: bool,
    applied: bool,
    redundant_on_arrival: bool,
    reset: bool,
    /// The operations this delivery removed.
    superseded: Vec<Superseded>,
    op: Option<ModelOp>,
}

#[derive(Serialize)]
struct Superseded {
    id: String,
    concurrent: bool,
}

/// A refusal answered with its status and sentence.
type Refused = (u16, String);

fn unknown_metamodel(metamodel_id: &Value) -> Refused {
    (
        422,
        format!("this node holds no descriptor for metamodel {metamodel_id}"),
    )
}

fn not_hosted(log_id: &LogId) -> Refused {
    (404, format!("model {log_id} is not hosted here"))
}

/// One operation of an HTTP body, its own text checked against
/// [`MAX_OPERATION_DEPTH`] before it is decoded.
struct AdmittedOp(ModelOp);

impl<'de> Deserialize<'de> for AdmittedOp {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;

        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        let input = raw.get().as_bytes();
        let depth = text_depth(input);
        if depth > MAX_OPERATION_DEPTH {
            return Err(D::Error::custom(format!(
                "JSON depth {depth} exceeds limit {MAX_OPERATION_DEPTH}"
            )));
        }
        decode_json(input).map(Self).map_err(D::Error::custom)
    }
}

/// The deepest container nesting of a JSON text, quoted brackets aside.
fn text_depth(input: &[u8]) -> usize {
    let (mut current, mut maximum, mut quoted, mut escaped) = (0usize, 0, false, false);
    for &byte in input {
        if quoted {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                quoted = false;
            }
        } else {
            match byte {
                b'"' => quoted = true,
                b'[' | b'{' => {
                    current += 1;
                    maximum = maximum.max(current);
                }
                b']' | b'}' => current = current.saturating_sub(1),
                _ => (),
            }
        }
    }
    maximum
}

/// A batch body: the operations and the version they were computed against.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchBody {
    ops: Vec<AdmittedOp>,
    #[serde(default)]
    base: Option<String>,
}

/// An HTTP body decoded under the shared depth rule and the network id
/// grammar.
fn parse_lifted<T: DeserializeOwned>(body: &str) -> Result<T, serde_json::Error> {
    with_network_id_validation(|| decode_json(body.as_bytes()))
        .inspect_err(|e| eprintln!("Refusing an unreadable operation body: {e}"))
}

/// Whether a log of this node warned that its data was lost, or that its history stopped.
static WARNED: AtomicBool = AtomicBool::new(false);

/// Whether SIGTERM asked the node to end.
static STOP: AtomicBool = AtomicBool::new(false);

/// Lets SIGTERM set [`STOP`], for the event loop to see.
fn stop_on_sigterm() -> std::io::Result<()> {
    extern "C" fn stop(_: std::ffi::c_int) {
        STOP.store(true, Ordering::Relaxed);
    }
    unsafe extern "C" {
        fn signal(signum: std::ffi::c_int, handler: extern "C" fn(std::ffi::c_int)) -> usize;
    }
    const SIGTERM: std::ffi::c_int = 15;
    // SAFETY: the handler lives as long as the process and only stores to an atomic.
    match unsafe { signal(SIGTERM, stop) } {
        usize::MAX => Err(std::io::Error::last_os_error()),
        _ => Ok(()),
    }
}

/// This node's name and store, for [`end_in_time`].
static ENDING: OnceLock<(String, Watch)> = OnceLock::new();

/// Once SIGTERM came, ends the node [`END_WITHIN`] later if it still runs: a peer that takes
/// nothing, or a long save, can keep the event loop. The store's writer calls it too, so that one
/// of them is there to see SIGTERM.
fn end_in_time() {
    static STARTED: AtomicBool = AtomicBool::new(false);
    if !STOP.load(Ordering::Relaxed) || STARTED.swap(true, Ordering::Relaxed) {
        return;
    }
    let Some((replica_id, store)) = ENDING.get() else {
        return;
    };
    thread::spawn(move || {
        // The event loop may never ask for it.
        store.hurry();
        thread::sleep(END_WITHIN);
        store.unsaved(|left| {
            let code = exit_code(&left);
            let (said, wait) = mpsc::channel();
            thread::spawn(move || {
                eprintln!("[{replica_id}] still not ended after SIGTERM, ends now");
                say_unsaved(replica_id, &left);
                let _ = said.send(());
            });
            // Nobody may read what is said.
            let _ = wait.recv_timeout(Duration::from_secs(1));
            std::process::exit(code)
        })
    });
}

/// What a node that ends with this much unsaved answers.
fn exit_code(left: &Unsaved) -> i32 {
    i32::from(left.rows > 0)
}

fn say_unsaved(replica_id: &str, left: &Unsaved) {
    let Unsaved { rows, edits, lines } = left;
    if rows + lines > 0 {
        eprintln!(
            "[{replica_id}] stopped with {edits} edits not saved, {lines} records missing in the history"
        );
    }
}

/// The routes model_node answers itself; the library answers health until a log
/// warns, log-id, state, peers, pause and resume.
fn claims(method: &str, path: &str) -> Option<Takeover> {
    let segments: Vec<&str> = path.strip_prefix('/')?.split('/').collect();
    match (method, segments.as_slice()) {
        ("POST", ["api", "op"]) | ("POST", ["api", "model", _, "op"]) => Some(Takeover::Op),
        ("POST", ["api", "ops"]) | ("POST", ["api", "model", _, "ops"]) => Some(Takeover::Batch),
        ("POST", ["api", "leave"]) => Some(Takeover::Control),
        ("GET", ["api", "health"]) if WARNED.load(Ordering::Relaxed) => Some(Takeover::Read),
        ("GET", ["api", "metrics" | "models"]) | (_, ["api", "model", ..]) => Some(Takeover::Read),
        _ => None,
    }
}

/// What model_node keeps beside the library's node: the descriptors it
/// serves, what each hosted model is bound to, its migrations' copies, and
/// discovery and the dashboard.
struct Plane {
    replica_id: String,
    descriptors: Vec<ServedDescriptor>,
    bindings: BTreeMap<LogId, Binding>,
    /// Operations originated here and accepted, per log.
    local_ops: BTreeMap<LogId, usize>,
    copies: BTreeMap<LogId, CopyJob>,
    discovery: Option<Discovery>,
    dashboard: Option<Dashboard>,
    started_at: Instant,
    /// G's log id when governance is on.
    governance: Option<LogId>,
    /// When to ask every peer for G again while an op here is held unfenced.
    gov_retry: Option<Instant>,
    /// J1 counts this node's first rosters while they name no other peer; None once one
    /// does (NW.37's rule, as moirai_netstack_start::run).
    self_only_rosters: Option<u32>,
    /// While the node awaits its join (NW.39): the ops G held when it last grew from this node
    /// alone, so G growing past it means a peer's ops arrived.
    awaiting_join: Option<u64>,
    /// What the node delivered, saved in the background when MOIRAI_DATA_DIR is set, and
    /// exported when MOIRAI_HISTORY_DIR is.
    store: Option<Store>,
    /// When the next checkpoint may be made.
    checkpoint_after: Option<Instant>,
    /// Model events still to be sent, in row order.
    unsent: VecDeque<Unsent>,
    /// How many events will never be sent: those of logs that lost their data.
    kept_back: usize,
    /// The logs whose events wait for a peer's answer, with when the peers were asked.
    asked: BTreeMap<LogId, Instant>,
}

/// The events of one frame, which may go once every row up to `row` is saved.
struct Unsent {
    row: u64,
    log_id: LogId,
    events: Vec<Value>,
}

fn replica<'a>(node: &'a Node, log_id: &LogId) -> Option<std::cell::Ref<'a, InterpReplica>> {
    node.hosted(log_id).and_then(Governed::model)
}

/// The delivered frontier: replica id to delivered count, zero entries left out.
fn frontier(hosted: &InterpReplica) -> Vec<(String, u64)> {
    let version = hosted.model().tcsb().matrix_clock().origin_version();
    let resolver = version.resolver();
    version
        .iter()
        .filter(|(_, seq)| *seq > 0)
        .filter_map(|(idx, seq)| Some((resolver.resolve(idx)?.0.clone(), seq as u64)))
        .collect()
}

/// A checkpoint's bytes and their signature.
type Signed = (Vec<u8>, [u8; 64]);

/// The state a model is served in, and its version's payload.
fn version(
    hosted: &InterpReplica,
    log_id: &LogId,
    rules: &str,
    session: &str,
) -> Result<(String, Vec<u8>), VersionError> {
    let export = hosted.read_state().to_string();
    let frontier = frontier(hosted);
    let payload = payload_v1(
        log_id.as_str(),
        rules,
        export.as_bytes(),
        &frontier,
        session,
    )?;
    Ok((export, payload))
}

/// `GET /api/model/{id}/version`: the frontier as RFC 8785 (JCS) bytes, keys in
/// UTF-16 code-unit order.
fn frontier_answer(hosted: &InterpReplica) -> Answer {
    let mut entries = frontier(hosted);
    entries.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
    let body: Vec<String> = entries
        .iter()
        .map(|(id, seq)| format!("{}:{seq}", Value::from(id.as_str())))
        .collect();
    Answer {
        status: 200,
        headers: Vec::new(),
        body: format!("{{{}}}", body.join(",")),
    }
}

impl Plane {
    fn new(replica_id: &str, descriptors: Vec<ServedDescriptor>) -> Self {
        Self {
            replica_id: replica_id.to_string(),
            descriptors,
            bindings: BTreeMap::new(),
            local_ops: BTreeMap::new(),
            copies: BTreeMap::new(),
            discovery: None,
            dashboard: None,
            started_at: Instant::now(),
            governance: None,
            gov_retry: None,
            self_only_rosters: Some(0),
            awaiting_join: None,
            store: None,
            checkpoint_after: None,
            unsent: VecDeque::new(),
            kept_back: 0,
            asked: BTreeMap::new(),
        }
    }

    /// The ops G holds, 0 when governance is off.
    fn gov_ops(&self, node: &Node) -> u64 {
        self.governance
            .as_ref()
            .and_then(|gov| node.hosted(gov))
            .map_or(0, |g| g.progress().delivered)
    }

    /// J2 on any hosted log (NW.39): Node joins only on its default log's adoption or answer,
    /// so a model log holding another member's history, or G holding a peer's ops, joins it too.
    fn join_on_peer_history(&mut self, node: &mut Node) {
        let Some(seen) = self.awaiting_join else {
            return;
        };
        let default = node.log_id().clone();
        let how = node
            .hosted_logs()
            .filter(|id| **id != default)
            .find_map(|id| {
                let log = node.hosted(id)?;
                let peer = log
                    .members()
                    .into_iter()
                    .find(|m| *m != self.replica_id && log.has_history_from(m))?;
                Some(format!("log {id} holds {peer}'s history"))
            })
            .or_else(|| (self.gov_ops(node) > seen).then(|| "G holds a peer's ops".to_string()));
        if let Some(how) = how {
            node.join(&how);
            self.awaiting_join = None;
        }
    }

    /// Node refuses a local write on its default log until it has joined (NW.35); an empty
    /// batch there asks it without writing, so writes on every hosted log wait for that join.
    fn join_refusal(node: &mut Node) -> Option<String> {
        let probe = node.submit_batch(None, Vec::new(), None);
        (probe.outcome == BatchOutcome::Refused).then_some(probe.message)
    }

    /// Asks every connected peer for G once an op is held for governance ops this
    /// node lacks, so the hold lifts without more model traffic even when the relaying
    /// peer is gone. A send to an absent peer can succeed (Zenoh client mode), so the
    /// ask is repeated every GOV_RETRY while an op here is still held unfenced.
    fn sync_governance(&mut self, node: &mut Node) {
        let Some(gov) = &self.governance else {
            return;
        };
        let Some(log) = node.hosted(gov) else {
            return;
        };
        let Some(g) = log.gov() else {
            return;
        };
        let wanted = !g.take_wanted().is_empty();
        let now = Instant::now();
        let due = g.awaiting() && self.gov_retry.is_none_or(|at| at <= now);
        if !wanted && !due {
            return;
        }
        self.gov_retry = Some(now + GOV_RETRY);
        let since = log.sync_body(gov);
        let peers = node.transport().peers();
        let connected = peers
            .into_iter()
            .filter(|p| p.status == PeerStatus::Connected);
        for peer in connected.map(|p| p.id) {
            let ask = moirai_netstack::TransportMessage::SyncRequest {
                since: since.clone(),
            };
            if let Err(e) = node.transport_mut().send(&peer, ask) {
                eprintln!("[{}] could not ask {peer} for G: {e}", self.replica_id);
            }
        }
    }

    /// Whether G is a signed session (its genesis is signed).
    fn signed(node: &Node, gov: &LogId) -> bool {
        node.hosted(gov)
            .and_then(Governed::gov)
            .is_some_and(|log| log.plane().read().dag().is_signed())
    }

    /// `GET /api/governance`: G as this node holds it.
    fn governance_view(node: &Node, gov: &LogId) -> Answer {
        match node.hosted(gov).and_then(Governed::gov) {
            Some(log) => {
                let mut view = log.describe();
                let signed = log.plane().read().dag().is_signed();
                view["mode"] = json!(if signed { "signed" } else { "lite" });
                view["pinning"] = Self::pinning(node, gov, log.plane());
                json_answer(200, &view)
            }
            None => not_found(),
        }
    }

    /// Per hosted model log, the writers of the fold besides this node whose
    /// matrix-clock row lags this node's delivered version for some origin (a
    /// row never heard from is all zero): whom the stable frontier waits for.
    fn pinning(node: &Node, gov: &LogId, plane: &SharedPlane) -> Value {
        let writers = fold_writers(plane);
        let logs: serde_json::Map<String, Value> = node
            .hosted_logs()
            .filter(|log_id| *log_id != gov)
            .filter_map(|log_id| {
                let hosted = replica(node, log_id)?;
                let clock = hosted.model().tcsb().matrix_clock();
                let own = clock.origin_version();
                let lagging: Vec<&str> = writers
                    .iter()
                    .filter(|writer| *writer != own.origin_id())
                    .filter(|writer| {
                        let row = own
                            .resolver()
                            .get(writer)
                            .and_then(|idx| clock.version_by_idx(idx));
                        own.iter()
                            .any(|(idx, seq)| row.map_or(0, |row| row.seq_by_idx(idx)) < seq)
                    })
                    .map(|writer| writer.0.as_str())
                    .collect();
                Some((log_id.as_str().to_string(), json!(lagging)))
            })
            .collect();
        Value::Object(logs)
    }

    /// `POST /api/governance/invite`, `/admit` or `/revoke`: an op on this replica's
    /// heads, by the admin key if it has one, else its own.
    fn governance_op(node: &mut Node, gov: &LogId, verb: &str, body: &str) -> Answer {
        #[derive(Deserialize)]
        struct Body {
            principal: String,
            role: Option<String>,
        }
        let Body { principal, role } = match serde_json::from_str(body) {
            Ok(body) => body,
            Err(e) => return error(400, format!("expected {{principal, role}}: {e}")),
        };
        if Self::signed(node, gov) && PublicKey::from_display_id(&principal).is_none() {
            return error(
                400,
                format!(
                    "principal `{principal}` is not a key: a key is written as its 64-character \
                     lowercase hex display id"
                ),
            );
        }
        let Some(principal) = Principal::new(principal) else {
            return error(400, "an empty principal");
        };
        let op = match (
            verb,
            role.as_deref().map(str::to_ascii_lowercase).as_deref(),
        ) {
            ("revoke", _) => GovOp::Revoke { principal },
            (verb, Some(role @ ("admin" | "member" | "observer"))) => {
                let role = match role {
                    "admin" => Role::Admin,
                    "member" => Role::Member,
                    _ => Role::Observer,
                };
                let credential = Credential::Human;
                if verb == "invite" {
                    GovOp::Invite {
                        invitee: principal,
                        role,
                        credential,
                    }
                } else {
                    GovOp::Approve {
                        principal,
                        role,
                        credential,
                    }
                }
            }
            (_, role) => {
                return error(
                    400,
                    format!("role {role:?} is not admin, member or observer"),
                );
            }
        };
        let op = serde_json::to_value(op).expect("a governance op serializes");
        op_answer(&node.apply_op_to(gov, op))
    }

    /// Broadcasts the operations the governance door took that G has placed: after
    /// each write here, and in the loop for those a peer's operation released.
    fn broadcast_imported(&self, node: &mut Node) {
        let Some(gov) = &self.governance else {
            return;
        };
        let Some(log) = node.hosted(gov).and_then(Governed::gov) else {
            return;
        };
        let events: Vec<Value> = log
            .take_unsent()
            .into_iter()
            .map(|op| json!({ "log_id": gov.as_str(), "ops": [op] }))
            .collect();
        node.broadcast_events(gov, events);
    }

    /// `POST /api/governance`: merges operations signed elsewhere and answers one
    /// result per operation; [`Self::broadcast_imported`] sends them.
    fn governance_import(node: &Node, gov: &LogId, body: &str) -> Answer {
        if !Self::signed(node, gov) {
            return error(
                409,
                "a lite session imports no operation: a lite operation carries no signature",
            );
        }
        let ops = match serde_json::from_str(body) {
            Ok(Value::Object(mut body)) => body.remove("ops"),
            _ => None,
        };
        let Some(Value::Array(ops)) = ops else {
            return error(400, "expected {ops: [operation, ...]}");
        };
        let Some(log) = node.hosted(gov).and_then(Governed::gov) else {
            return not_found();
        };
        let mut results = Vec::with_capacity(ops.len());
        for op in ops {
            results.push(match decode_op(op) {
                Ok(op) => log.import(op),
                Err((step, cause, hash)) => {
                    let mut result = json!({ "receipt": "refused", "step": step, "cause": cause });
                    if let Some(hash) = hash {
                        result["hash"] = json!(hash.to_string());
                    }
                    result
                }
            });
        }
        json_answer(200, &json!({ "results": results }))
    }

    /// `GET /api/governance/export`: the operations G holds in their one order,
    /// each in its own encoding (serialized straight: a `Value` sorts the fields).
    fn governance_export(node: &Node, gov: &LogId) -> Answer {
        let Some(log) = node.hosted(gov).and_then(Governed::gov) else {
            return not_found();
        };
        match serde_json::to_string(&log.plane().read().dag().ordered()) {
            Ok(ops) => Answer {
                status: 200,
                headers: Vec::new(),
                body: format!("{{\"ops\":{ops}}}"),
            },
            Err(e) => error(500, e),
        }
    }

    /// `GET /api/governance/ops/{hash}`: an operation G holds.
    fn governance_lookup(node: &Node, gov: &LogId, hash: &str) -> Answer {
        let op = unhex(hash).map(Hash::from_bytes).and_then(|hash| {
            let log = node.hosted(gov)?.gov()?;
            log.plane().read().get(&hash).cloned()
        });
        match op {
            Some(op) => json_answer(200, &json!({ "receipt": "present", "op": op })),
            None => error(
                404,
                format!("no governance operation {hash} is stored here"),
            ),
        }
    }

    /// `GET /api/model/{id}/capture`: one signed version of a model, read whole in
    /// this call. The node's own key signs it, never the admin key.
    fn capture(&mut self, node: &Node, gov: &LogId, log_id: &LogId) -> Result<Value, Refused> {
        let hosted = replica(node, log_id)
            .ok_or_else(|| (404, format!("model {log_id} is not hosted here")))?;
        let Some(key) = node_key(&self.replica_id).filter(|_| Self::signed(node, gov)) else {
            return Err((501, "a capture needs a signed governance session".into()));
        };
        // A rebase delivered since the loop last looked moved the state's rules.
        self.resolve_bindings(node);
        let rules = self
            .bindings
            .get(log_id)
            .filter(|binding| binding.state != BindingState::Foreign)
            .and_then(|binding| binding.key.as_deref())
            .ok_or_else(|| (409, format!("model {log_id} has no rules digest here")))?;
        let log = node.hosted(gov).and_then(Governed::gov);
        let plane = log
            .ok_or_else(|| (404, format!("{gov} is not hosted here")))?
            .plane()
            .read();
        let session = plane.session_id().as_hash().to_string();
        let heads: Vec<String> = plane
            .gref()
            .heads()
            .iter()
            .map(ToString::to_string)
            .collect();
        let failed = |e: VersionError| (500, e.to_string());
        let (export, payload) = version(&hosted, log_id, rules, &session).map_err(failed)?;
        let digest = version_digest(&payload);
        let attested = attestation(&key, &digest, &session, &heads).map_err(failed)?;
        Ok(json!({
            "export": STANDARD.encode(export),
            "payload": STANDARD.encode(payload),
            "attestation": STANDARD.encode(attested),
            "version_digest": digest,
            "signer": key.key().display_id(),
            "model_id": log_id.as_str(),
        }))
    }

    /// Lets the own operations of a log this node makes go, and captures its history.
    fn made(&self, node: &Node, log_id: &LogId) {
        if let Some(hosted) = replica(node, log_id) {
            hosted.let_go();
        }
        if let Some(store) = &self.store {
            store.capture(log_id.as_str());
        }
    }

    /// Signs and queues one checkpoint that is due, or, at the end, all there are to make.
    fn checkpoint(&mut self, node: &Node, all: bool) {
        let Some(store) = &self.store else { return };
        let start = Instant::now();
        if !all && self.checkpoint_after.is_some_and(|after| start < after) {
            return;
        }
        for (log, last, head) in store.due(all) {
            match self.checkpoint_of(node, &log, last, &head) {
                Ok(Some((bin, sig))) => {
                    store.checkpoint(&log, last, bin, sig);
                    if !all {
                        break;
                    }
                }
                Ok(None) => {}
                Err(why) => store.break_off(&log, &format!("no checkpoint can be made: {why}")),
            }
        }
        self.checkpoint_after = Some(Instant::now() + start.elapsed() * CHECKPOINT_REST);
    }

    /// The checkpoint over the `last` records of a log, and its signature by the node's own key;
    /// `None` while the log has no descriptor.
    fn checkpoint_of(
        &self,
        node: &Node,
        log: &str,
        last: u64,
        head: &[u8; 32],
    ) -> Result<Option<Signed>, String> {
        let log_id = LogId::parse(log).map_err(|e| e.to_string())?;
        let hosted = replica(node, &log_id).ok_or("it is not hosted")?;
        let Some(descriptor) = descriptor_in_force(hosted.model()) else {
            return Ok(None);
        };
        let rules = rules_digest(descriptor.as_bytes()).ok_or("its descriptor does not read")?;
        let key = node_key(&self.replica_id).ok_or("the node has no key")?;
        let gov = self.governance.as_ref().and_then(|gov| node.hosted(gov));
        let gov = gov
            .and_then(Governed::gov)
            .ok_or("there is no governance")?;
        let plane = gov.plane().read();
        let session = plane.session_id();
        let (_, payload) = version(&hosted, &log_id, &rules, &session.as_hash().to_string())
            .map_err(|e| e.to_string())?;
        let frontier = frontier(&hosted)
            .into_iter()
            .map(|(id, count)| Some((unhex(&id)?, count)))
            .collect::<Option<Vec<([u8; 32], u64)>>>()
            .ok_or("a writer is no key")?;
        let delivered: u64 = frontier.iter().map(|(_, count)| count).sum();
        if delivered != last {
            return Err(format!(
                "{delivered} operations are delivered, and {last} recorded"
            ));
        }
        let heads = plane.gref();
        let context = CheckpointContext {
            frontier,
            version_digest: unhex(&version_digest(&payload)).ok_or("a digest is not hex")?,
            rules_digest: unhex(&rules).ok_or("a digest is not hex")?,
            session: *session.as_hash().as_bytes(),
            gov_heads: heads.heads().iter().map(|head| *head.as_bytes()).collect(),
        };
        let bin = checkpoint_bytes(log, key.key().as_bytes(), last, head, &context)
            .map_err(|e| e.to_string())?;
        let sig = key.sign(&bin).to_bytes();
        Ok(Some((bin, sig)))
    }

    /// Ends the node: saves and exports what is queued, and sends what is then free to go.
    /// Answers the exit code.
    fn stop(&mut self, node: &mut Node) -> i32 {
        end_in_time();
        self.checkpoint(node, true);
        if let Some(store) = &mut self.store {
            store.close();
        }
        self.send_saved(node, None);
        self.store.as_mut().map_or(0, |store| {
            let left = store.finish();
            say_unsaved(&self.replica_id, &left);
            exit_code(&left)
        })
    }

    /// Serve one more descriptor, now: `added: false` when this key is held.
    fn add_metamodel(&mut self, text: String) -> Result<Served, String> {
        let descriptor = describe_descriptor(&text)
            .map_err(|why| format!("not a descriptor this node can serve: {why}"))?;
        if self
            .descriptors
            .iter()
            .any(|held| held.key == descriptor.key)
        {
            return Ok(Served {
                key: descriptor.key,
                listing: descriptor.listing,
                added: false,
            });
        }
        let served = Served {
            key: descriptor.key.clone(),
            listing: descriptor.listing.clone(),
            added: true,
        };
        self.descriptors.push(descriptor);
        eprintln!(
            "[{}] now serving metamodel descriptor {}",
            self.replica_id, served.key
        );
        Ok(served)
    }

    fn held(&self, key: &str) -> Option<ServedDescriptor> {
        self.descriptors
            .iter()
            .find(|held| held.key == key)
            .cloned()
    }

    fn listing_entries(&self) -> Vec<Value> {
        self.descriptors
            .iter()
            .filter(|descriptor| !descriptor.listing.is_null())
            .map(|descriptor| descriptor.listing.clone())
            .collect()
    }

    /// The descriptor a key names, or the first one for a model with no
    /// binding (the default log), as `/api/metamodel` serves it.
    fn descriptor_for(&self, key: Option<&str>) -> Answer {
        let found = match key {
            Some(key) => self.descriptors.iter().find(|d| d.key == key),
            None => self.descriptors.first(),
        };
        match found {
            Some(descriptor) => Answer {
                status: 200,
                headers: Vec::new(),
                body: descriptor.text.clone(),
            },
            None => not_found(),
        }
    }

    /// Check every unconfirmed binding against the descriptor the model's own
    /// history carries, once it carries one, then follow rebases.
    fn resolve_bindings(&mut self, node: &Node) {
        let arrived: Vec<(LogId, Option<String>, BindingState, String)> = self
            .bindings
            .iter()
            .filter(|(_, binding)| binding.state != BindingState::Foreign && !binding.confirmed)
            .filter_map(|(log_id, binding)| {
                let text = adopt_descriptor(replica(node, log_id)?.model())?;
                Some((log_id.clone(), binding.key.clone(), binding.state, text))
            })
            .collect();
        for (log_id, key, was, text) in arrived {
            let outcome = self.add_metamodel(text);
            let Some(key) = key else {
                self.bind_to_history(&log_id, outcome);
                continue;
            };
            let state = match &outcome {
                Ok(served) if served.key == key => BindingState::Held,
                _ => BindingState::Foreign,
            };
            if let Some(binding) = self.bindings.get_mut(&log_id) {
                binding.state = state;
                binding.confirmed = true;
            }
            match outcome {
                Ok(_) if state == BindingState::Held && was == BindingState::Held => {}
                Ok(served) if state == BindingState::Held => eprintln!(
                    "[{}] model {} brought its own metamodel {}: now served here",
                    self.replica_id, log_id, served.key
                ),
                Ok(served) if was == BindingState::Held => eprintln!(
                    "[{}] model {} was joined under metamodel {}, which this node holds, but \
                     the model is written in {}: the binding is wrong and this node serves no \
                     descriptor for the model",
                    self.replica_id, log_id, key, served.key
                ),
                Ok(served) => eprintln!(
                    "[{}] model {} was joined under metamodel {} and carries {} instead; \
                     its descriptor is not served for it",
                    self.replica_id, log_id, key, served.key
                ),
                Err(refused) => eprintln!(
                    "[{}] the descriptor model {} carries cannot be served here: {}",
                    self.replica_id, log_id, refused
                ),
            }
        }
        self.follow_descriptors(node);
    }

    /// Bind a model joined by id alone to the descriptor its history brought.
    fn bind_to_history(&mut self, log_id: &LogId, outcome: Result<Served, String>) {
        let Some(binding) = self.bindings.get_mut(log_id) else {
            return;
        };
        binding.confirmed = true;
        match outcome {
            Ok(served) => {
                binding.key = Some(served.key.clone());
                binding.metamodel_id = served.listing;
                binding.state = BindingState::Held;
                eprintln!(
                    "[{}] model {} was joined by its id alone and brought its own metamodel {}: \
                     bound to it{}",
                    self.replica_id,
                    log_id,
                    served.key,
                    if served.added {
                        ", now served here"
                    } else {
                        ""
                    }
                );
            }
            Err(refused) => eprintln!(
                "[{}] model {} was joined by its id alone and carries a descriptor that cannot \
                 be served here, so it stays unbound: {}",
                self.replica_id, log_id, refused
            ),
        }
    }

    /// Let every confirmed, held binding follow the descriptor its model has
    /// in force once a rebase changed it (SI.14, M21).
    fn follow_descriptors(&mut self, node: &Node) {
        let moved: Vec<(LogId, u64, Option<String>)> = self
            .bindings
            .iter()
            .filter(|(_, binding)| binding.confirmed && binding.state == BindingState::Held)
            .filter_map(|(log_id, binding)| {
                let hosted = replica(node, log_id)?;
                let model = hosted.model();
                let now = descriptor_generation(model);
                (now != binding.generation)
                    .then(|| (log_id.clone(), now, descriptor_in_force(model)))
            })
            .collect();
        for (log_id, now, text) in moved {
            let outcome = text.map(|text| self.add_metamodel(text));
            let Some(binding) = self.bindings.get_mut(&log_id) else {
                continue;
            };
            binding.generation = now;
            match outcome {
                Some(Ok(served)) => {
                    eprintln!(
                        "[{}] model {} is now under metamodel {}{}",
                        self.replica_id,
                        log_id,
                        served.key,
                        if served.added {
                            ", now served here"
                        } else {
                            ""
                        }
                    );
                    binding.key = Some(served.key);
                    binding.metamodel_id = served.listing;
                }
                Some(Err(refused)) => eprintln!(
                    "[{}] model {} is now under a descriptor that cannot be served here: {}",
                    self.replica_id, log_id, refused
                ),
                None => {}
            }
        }
    }

    /// A fresh id for a model created under `descriptor`, named after its
    /// package when it has one.
    fn mint_model_id(descriptor: &ServedDescriptor) -> LogId {
        match model_name(descriptor) {
            Some(name) => LogId::generate_named(&name),
            None => LogId::generate(),
        }
    }

    /// Register a model: create one under a held descriptor, join one by id
    /// (hosted with a pending binding when the descriptor is not held), or
    /// join by id alone.
    fn register(
        &mut self,
        node: &mut Node,
        model_id: Option<LogId>,
        metamodel_id: Value,
    ) -> Result<(LogId, bool), Refused> {
        let gov = self.governance.clone();
        let already = |log_id: &LogId| match &gov {
            Some(gov) if gov == log_id => {
                (409, format!("{log_id} is the governance log, not a model"))
            }
            _ => (409, format!("model {log_id} is already hosted here")),
        };
        if let (Some(log_id), Value::Null) = (&model_id, &metamodel_id) {
            let log_id = log_id.clone();
            node.host_log(log_id.clone())
                .map_err(|_| already(&log_id))?;
            self.bindings.insert(
                log_id.clone(),
                Binding {
                    key: None,
                    metamodel_id: Value::Null,
                    state: BindingState::Pending,
                    confirmed: false,
                    generation: 0,
                },
            );
            eprintln!(
                "[{}] joined model {} by its id alone: waiting for its own history to name its \
                 metamodel",
                self.replica_id, log_id
            );
            return Ok((log_id, false));
        }
        if model_id.is_none()
            && let Some(why) = Self::join_refusal(node)
        {
            return Err((503, why));
        }
        let key = descriptor_key(&metamodel_id).ok_or_else(|| unknown_metamodel(&metamodel_id))?;
        let held = self.held(&key);
        let (log_id, created) = match (model_id, &held) {
            (Some(log_id), _) => (log_id, false),
            (None, Some(held)) => (Self::mint_model_id(held), true),
            (None, None) => return Err(unknown_metamodel(&metamodel_id)),
        };
        node.host_log(log_id.clone())
            .map_err(|_| already(&log_id))?;
        if let Some(hosted) = node.hosted(&log_id) {
            hosted.expect_rules_digest(&key);
        }
        if created {
            self.made(node, &log_id);
        }
        self.bindings.insert(
            log_id.clone(),
            Binding {
                key: Some(key),
                metamodel_id: metamodel_id.clone(),
                state: if held.is_some() {
                    BindingState::Held
                } else {
                    BindingState::Pending
                },
                confirmed: false,
                generation: 0,
            },
        );
        if let (true, Some(descriptor)) = (created, &held) {
            for op in install_ops(&log_id, descriptor) {
                let result = self.apply_op_to(node, &log_id, op);
                if !result.success {
                    eprintln!(
                        "[{}] an opening operation of model {} was refused: {}",
                        self.replica_id, log_id, result.message
                    );
                }
            }
        }
        eprintln!(
            "[{}] {} model {} under metamodel {}{}",
            self.replica_id,
            if created { "created" } else { "joined" },
            log_id,
            metamodel_id,
            if held.is_some() {
                ""
            } else {
                ", whose descriptor this node does not hold: waiting for it to arrive with the model"
            }
        );
        Ok((log_id, created))
    }

    /// Apply one operation to `log_id` here, broadcasting nothing: the event,
    /// or the refusal, said for a model whose metamodel has not arrived.
    fn apply_local(
        &mut self,
        node: &mut Node,
        log_id: &LogId,
        op: ModelOp,
    ) -> Result<Value, String> {
        let value = serde_json::to_value(&op).map_err(|e| format!("op refused: {e}"))?;
        match node.apply_local(log_id, value) {
            Ok(event) => {
                *self.local_ops.entry(log_id.clone()).or_default() += 1;
                if let Some(dashboard) = &mut self.dashboard {
                    dashboard.local.push_back(op);
                }
                Ok(event)
            }
            Err(reason) if !node.hosts(log_id) => Err(reason),
            Err(reason) => Err(
                match self
                    .bindings
                    .get(log_id)
                    .filter(|binding| binding.state != BindingState::Held)
                    .map(|binding| binding.key.clone())
                {
                    Some(None) => format!(
                        "model {log_id} was joined by its id alone and its metamodel has not \
                         arrived yet: a local write waits for it"
                    ),
                    Some(Some(key)) => format!(
                        "model {log_id} was joined under metamodel {key}, which this node \
                         holds no descriptor for: the model's metamodel has not arrived yet, \
                         and a local write waits for it"
                    ),
                    None => reason,
                },
            ),
        }
    }

    /// The store, when what is unsaved is held back.
    fn saving(&self) -> Option<&Store> {
        self.store.as_ref().filter(|store| store.on_disk())
    }

    /// Queues the events applied to `log_id` since the last call, and sends them when they may
    /// go and none waits before them; else the event loop does.
    fn send_events(&mut self, node: &mut Node, log_id: &LogId, events: Vec<Value>) {
        if events.is_empty() {
            return;
        }
        let saving = self.saving().map(Store::saving);
        let first = self.unsent.is_empty();
        self.unsent.push_back(Unsent {
            row: saving.map_or(0, |saving| saving.recorded),
            log_id: log_id.clone(),
            events,
        });
        if first {
            self.send_saved(node, None);
        }
    }

    /// Sends the queued events that are saved, but for those of logs that hold theirs back:
    /// one frame at least, and no more once `until` has passed.
    fn send_saved(&mut self, node: &mut Node, until: Option<Instant>) {
        let saving = self.saving().map(Store::saving);
        let saved = saving.map_or(u64::MAX, |saving| saving.saved);
        let ready = self.unsent.partition_point(|unsent| unsent.row <= saved);
        let mut ready: VecDeque<Unsent> = self.unsent.drain(..ready).collect();
        let mut waiting = Vec::new();
        while let Some(unsent) = ready.pop_front() {
            let (lost, held) = replica(node, &unsent.log_id).map_or((false, false), |log| {
                (!log.data_lost().is_null(), log.holds_back())
            });
            if held && lost {
                self.kept_back += unsent.events.len();
            } else if held {
                waiting.push(unsent);
            } else {
                self.asked.remove(&unsent.log_id);
                node.broadcast_events(&unsent.log_id, unsent.events);
                if until.is_some_and(|until| Instant::now() >= until) {
                    break;
                }
            }
        }
        for unsent in ready.into_iter().rev() {
            self.unsent.push_front(unsent);
        }
        for unsent in waiting.into_iter().rev() {
            let asked = self.asked.get(&unsent.log_id);
            if asked.is_none_or(|asked| asked.elapsed() >= ASK_AGAIN) {
                self.ask_peers(node, &unsent.log_id);
                self.asked.insert(unsent.log_id.clone(), Instant::now());
            }
            self.unsent.push_front(unsent);
        }
    }

    /// Asks every peer for what this node lacks of `log_id`.
    fn ask_peers(&self, node: &mut Node, log_id: &LogId) {
        let Some(hosted) = node.hosted(log_id) else {
            return;
        };
        let since = hosted.sync_body(log_id);
        let ask = moirai_netstack::TransportMessage::SyncRequest { since };
        if let Err(e) = node.transport_mut().broadcast(ask) {
            eprintln!("[{}] could not ask for log {log_id}: {e}", self.replica_id);
        }
    }

    /// Asks for the operations of others that were not taken past a limit, once they would be.
    fn take_skipped(&self, node: &mut Node) {
        let logs = node.hosted_logs();
        let skipped: Vec<LogId> = logs
            .filter(|log_id| replica(node, log_id).is_some_and(|log| log.ask_again()))
            .cloned()
            .collect();
        for log_id in skipped {
            self.ask_peers(node, &log_id);
        }
    }

    /// Apply one operation to `log_id` and broadcast it.
    fn apply_op_to(&mut self, node: &mut Node, log_id: &LogId, op: ModelOp) -> OpResult {
        match self.apply_local(node, log_id, op) {
            Ok(event) => {
                self.send_events(node, log_id, vec![event]);
                OpResult {
                    success: true,
                    message: "Applied and broadcasted".to_string(),
                }
            }
            Err(message) => OpResult {
                success: false,
                message,
            },
        }
    }

    /// The intake for one operation an HTTP route submits; `None` names the
    /// default log.
    fn submit_op(&mut self, node: &mut Node, log_id: Option<LogId>, op: ModelOp) -> OpResult {
        let log_id = log_id.unwrap_or_else(|| node.log_id().clone());
        let refused = Self::join_refusal(node)
            .or_else(|| adapter_refusal(&op).err())
            .or_else(|| self.copy_in_progress(&log_id));
        if let Some(message) = refused {
            return OpResult {
                success: false,
                message,
            };
        }
        self.apply_op_to(node, &log_id, op)
    }

    /// The intake for a batch: applied in one step against `base`, stopping
    /// at the first refusal, and broadcast as one frame when it fits.
    fn submit_batch(
        &mut self,
        node: &mut Node,
        log_id: Option<LogId>,
        ops: Vec<ModelOp>,
        base: Option<&str>,
    ) -> BatchResult {
        let log_id = log_id.unwrap_or_else(|| node.log_id().clone());
        let of = ops.len();
        let answer = |outcome, applied, refused_at, message: String, version| BatchResult {
            outcome,
            applied,
            of,
            refused_at,
            message,
            version,
        };
        let Some(version) = node.version_of(&log_id) else {
            return answer(
                BatchOutcome::NotHosted,
                0,
                None,
                format!("log {log_id} is not hosted here"),
                None,
            );
        };
        if let Some(base) = base
            && base != version
        {
            return answer(
                BatchOutcome::Stale,
                0,
                None,
                format!(
                    "the model moved since the read this batch was computed against: it \
                     was at {base} and is at {version}; nothing was applied"
                ),
                Some(version),
            );
        }
        if let Some(reason) = Self::join_refusal(node) {
            return answer(BatchOutcome::Refused, 0, Some(0), reason, Some(version));
        }
        for (index, op) in ops.iter().enumerate() {
            if let Err(reason) = adapter_refusal(op) {
                return answer(
                    BatchOutcome::Refused,
                    0,
                    Some(index),
                    format!(
                        "operation {} of {of} refused, so none was applied: {reason}",
                        index + 1
                    ),
                    Some(version),
                );
            }
        }
        if let Some(reason) = self.copy_in_progress(&log_id) {
            return answer(BatchOutcome::Refused, 0, Some(0), reason, Some(version));
        }
        let mut events = Vec::with_capacity(of);
        for (index, op) in ops.into_iter().enumerate() {
            match self.apply_local(node, &log_id, op) {
                Ok(event) => events.push(event),
                Err(reason) => {
                    self.send_events(node, &log_id, events);
                    return answer(
                        BatchOutcome::Refused,
                        index,
                        Some(index),
                        format!(
                            "operation {} of {of} refused after {index} applied: {reason}",
                            index + 1
                        ),
                        node.version_of(&log_id),
                    );
                }
            }
        }
        self.send_events(node, &log_id, events);
        answer(
            BatchOutcome::Applied,
            of,
            None,
            format!("{of} operations applied in one step"),
            node.version_of(&log_id),
        )
    }

    /// The copy this node is still writing into `log_id`.
    fn copy_writing(&self, log_id: &LogId) -> Option<&CopyJob> {
        self.copies
            .values()
            .find(|job| job.successor == *log_id && !job.finished())
    }

    fn copy_in_progress(&self, log_id: &LogId) -> Option<String> {
        self.copy_writing(log_id).map(|job| {
            format!(
                "model {log_id} is a migration's copy still being written here ({} of {} \
                 operations): a local write waits until it is whole",
                job.applied, job.of
            )
        })
    }

    fn copy_refusal(&self, log_id: &LogId) -> Option<Refused> {
        self.copy_writing(log_id).map(|job| {
            (
                409,
                format!(
                    "the migration was refused: model {log_id} is a migration's copy still \
                     being written here ({} of {} operations): it can be migrated once its \
                     copy is whole",
                    job.applied, job.of
                ),
            )
        })
    }

    /// Rebase a hosted model in place onto the revision `metamodel_id` names.
    fn rebase(
        &mut self,
        node: &mut Node,
        log_id: &LogId,
        metamodel_id: &Value,
        drops: &[String],
    ) -> Result<(), Refused> {
        let Some(hosted) = replica(node, log_id) else {
            return Err(not_hosted(log_id));
        };
        if let Some(refused) = self.copy_refusal(log_id) {
            return Err(refused);
        }
        let key = descriptor_key(metamodel_id).ok_or_else(|| unknown_metamodel(metamodel_id))?;
        let held = self
            .held(&key)
            .ok_or_else(|| unknown_metamodel(metamodel_id))?;
        let op = rebase_model(hosted.model(), &held, drops)
            .map_err(|why| (422, format!("the migration was refused: {why}")))?;
        drop(hosted);
        let event = self.apply_local(node, log_id, op).map_err(|reason| {
            (
                422,
                format!(
                    "the migration was refused: the rebase was refused, so nothing was \
                     written: {reason}"
                ),
            )
        })?;
        self.send_events(node, log_id, vec![event]);
        self.follow_descriptors(node);
        eprintln!(
            "[{}] rebased model {} in place onto metamodel {}",
            self.replica_id, log_id, held.key
        );
        Ok(())
    }

    /// Plan a migration against this node's replica of the model, writing
    /// nothing.
    fn plan_migration(
        &self,
        node: &Node,
        log_id: &LogId,
        metamodel_id: Value,
    ) -> Result<MigrationPlan, Refused> {
        let Some(hosted) = replica(node, log_id) else {
            return Err(not_hosted(log_id));
        };
        if let Some(refused) = self.copy_refusal(log_id) {
            return Err(refused);
        }
        let key = descriptor_key(&metamodel_id).ok_or_else(|| unknown_metamodel(&metamodel_id))?;
        let held = self
            .held(&key)
            .ok_or_else(|| unknown_metamodel(&metamodel_id))?;
        let successor = Self::mint_model_id(&held);
        let started = Instant::now();
        let (cut, ops) = migrate_model(hosted.model(), &successor, &held)
            .map_err(|why| (422, format!("the migration was refused: {why}")))?;
        Ok(MigrationPlan {
            successor,
            key,
            metamodel_id,
            cut,
            ops,
            started,
            planned: started.elapsed(),
        })
    }

    /// Write the cut and host the successor, keeping its operations as a copy
    /// to apply.
    fn begin_migration(
        &mut self,
        node: &mut Node,
        log_id: &LogId,
        plan: MigrationPlan,
    ) -> Result<LogId, Refused> {
        let MigrationPlan {
            successor,
            key,
            metamodel_id,
            cut,
            ops,
            started,
            planned,
        } = plan;
        if node.hosts(&successor) {
            return Err((
                422,
                format!("the migration was refused: log {successor} is already hosted here"),
            ));
        }
        // The cut first: refused, nothing was written and nothing is hosted.
        let cut = self.apply_local(node, log_id, cut).map_err(|reason| {
            (
                422,
                format!(
                    "the migration was refused: the cut was refused, so nothing was written: \
                     {reason}"
                ),
            )
        })?;
        node.host_log(successor.clone())
            .expect("the successor's id was checked free");
        self.made(node, &successor);
        self.bindings.insert(
            successor.clone(),
            Binding {
                key: Some(key),
                metamodel_id: metamodel_id.clone(),
                state: BindingState::Held,
                confirmed: false,
                generation: 0,
            },
        );
        self.send_events(node, log_id, vec![cut]);
        eprintln!(
            "[{}] migrated model {} to {} under metamodel {}: the cut is written, {} operations \
             to copy (planned in {} ms, cut in {} ms)",
            self.replica_id,
            log_id,
            successor,
            metamodel_id,
            ops.len(),
            planned.as_millis(),
            (started.elapsed() - planned).as_millis()
        );
        self.copies.insert(
            log_id.clone(),
            CopyJob {
                successor: successor.clone(),
                of: ops.len(),
                applied: 0,
                failed: None,
                writing: Some((ops.into_iter(), started)),
            },
        );
        Ok(successor)
    }

    /// Apply the copy of `source`'s migration until it is whole or `until`
    /// passes, at least one operation when any is left; whether it is whole.
    fn advance_copy(&mut self, node: &mut Node, source: &LogId, until: Option<Instant>) -> bool {
        let Some(mut job) = self.copies.remove(source) else {
            return true;
        };
        let Some((mut pending, started)) = job.writing.take() else {
            let whole = job.applied == job.of;
            self.copies.insert(source.clone(), job);
            return whole;
        };
        let mut events = Vec::new();
        while !job.finished() {
            let Some(op) = pending.next() else {
                break;
            };
            match self.apply_local(node, &job.successor, op) {
                Ok(event) => {
                    events.push(event);
                    job.applied += 1;
                }
                Err(reason) => {
                    eprintln!(
                        "[{}] the copy of model {} into {} stopped at operation {} of {}: {}",
                        self.replica_id,
                        source,
                        job.successor,
                        job.applied + 1,
                        job.of,
                        reason
                    );
                    job.failed = Some(format!(
                        "operation {} of {} was refused: {reason}",
                        job.applied + 1,
                        job.of
                    ));
                }
            }
            if events.len() >= COPY_BROADCAST_EVERY {
                self.send_events(node, &job.successor, std::mem::take(&mut events));
            }
            if until.is_some_and(|until| Instant::now() >= until) {
                break;
            }
        }
        self.send_events(node, &job.successor, events);
        let whole = job.applied == job.of;
        if whole {
            eprintln!(
                "[{}] the copy of model {} into {} is whole: {} operations, {} ms after the \
                 migration began",
                self.replica_id,
                source,
                job.successor,
                job.of,
                started.elapsed().as_millis()
            );
        }
        if !job.finished() {
            job.writing = Some((pending, started));
        }
        self.copies.insert(source.clone(), job);
        whole
    }

    /// One step of every copy still being applied, [`COPY_STEP`] at most.
    fn advance_copies(&mut self, node: &mut Node) {
        let open: Vec<LogId> = self
            .copies
            .iter()
            .filter(|(_, job)| !job.finished())
            .map(|(source, _)| source.clone())
            .collect();
        let until = Instant::now() + COPY_STEP;
        for source in open {
            self.advance_copy(node, &source, Some(until));
            if Instant::now() >= until {
                break;
            }
        }
    }

    /// Migrate a hosted model by copy, answered once the cut is written: 201
    /// when the copy is whole by the deadline, 202 otherwise.
    fn migrate(&mut self, node: &mut Node, log_id: &LogId, metamodel_id: Value) -> Answer {
        let from = log_id.as_str().to_string();
        let deadline = Instant::now() + REPLY_TIMEOUT;
        let plan = match self.plan_migration(node, log_id, metamodel_id.clone()) {
            Ok(plan) => plan,
            Err((status, message)) => return error(status, message),
        };
        if Instant::now() + plan.planned > deadline {
            eprintln!(
                "[{}] not taking the migration of model {}: planning it took {} ms, more than is \
                 left of its deadline",
                self.replica_id,
                log_id,
                plan.planned.as_millis()
            );
            return error(504, "timeout");
        }
        let model_id = match self.begin_migration(node, log_id, plan) {
            Ok(model_id) => model_id,
            Err((status, message)) => return error(status, message),
        };
        let whole = self.advance_copy(node, log_id, Some(deadline));
        let job = self.copies.get(log_id);
        if let Some((job, (_, started))) = job.and_then(|job| Some((job, job.writing.as_ref()?))) {
            eprintln!(
                "[{}] answering the migration of model {} at its deadline: {} of {} operations \
                 copied, {} ms after it began",
                self.replica_id,
                log_id,
                job.applied,
                job.of,
                started.elapsed().as_millis()
            );
        }
        let stopped = job.and_then(|job| job.failed.clone());
        let mut body = json!({
            "model_id": model_id.as_str(),
            "metamodel_id": metamodel_id,
            "migrated_from": from,
            "copy": match (whole, &stopped) {
                (true, _) => "whole",
                (false, None) => "in progress",
                (false, Some(_)) => "stopped",
            },
        });
        if let Some(failed) = stopped {
            body["failed"] = json!(failed);
        }
        json_answer(if whole { 201 } else { 202 }, &body)
    }

    /// A hosted model's migration status, with its copy's progress on the
    /// node that planned it.
    fn migration_status(&self, node: &Node, log_id: &LogId) -> Result<Value, Refused> {
        let hosted = replica(node, log_id).ok_or_else(|| not_hosted(log_id))?;
        let mut answer = migration_status(hosted.model());
        if let (Some(job), Some(fields)) = (self.copies.get(log_id), answer.as_object_mut()) {
            fields.insert("copy".to_string(), job.progress());
        }
        Ok(answer)
    }

    /// `GET /api/models`: every hosted model with what it was registered
    /// under, and the ids seen but not hosted.
    fn models(&self, node: &Node) -> Value {
        let models: Vec<Value> = node
            .hosted_logs()
            .filter(|log_id| self.governance.as_ref() != Some(*log_id))
            .map(|log_id| {
                json!({
                    "model_id": log_id.as_str(),
                    "metamodel_id": self
                        .bindings
                        .get(log_id)
                        .map(|binding| binding.metamodel_id.clone())
                        .unwrap_or(Value::Null),
                })
            })
            .collect();
        let seen: Vec<&str> = node.seen_not_hosted().map(LogId::as_str).collect();
        json!({ "models": models, "seen": seen })
    }

    /// One hosted log's counters.
    fn log_metrics(&self, node: &Node, log_id: &LogId) -> Option<Value> {
        let hosted = replica(node, log_id)?;
        let stability = hosted.model().tcsb().stability();
        let stable_version: serde_json::Map<String, Value> = stability
            .stable_version
            .iter()
            .map(|(id, seq)| (id.clone(), json!(seq)))
            .collect();
        let refusals = node.log_metrics(log_id)?["foreign_log_refusals"].clone();
        let mut metrics = json!({
            "replica_id": self.replica_id,
            "log_id": log_id.as_str(),
            "stable_prefix": stability.stable_prefix,
            "stable_version": stable_version,
            "delivered_ops": stability.delivered,
            "retained_ops": stability.retained,
            "pending_ops": stability.pending,
            "known_replicas": stability.known_replicas,
            "ops_applied": self.local_ops.get(log_id).copied().unwrap_or(0),
            "foreign_log_refusals": refusals,
        });
        let lost = hosted.lost_ops();
        if lost["total"] != 0 {
            metrics["lost_ops"] = lost;
        }
        let warning = hosted.data_lost();
        if !warning.is_null() {
            metrics["data_lost"] = warning;
        }
        let store = self.store.as_ref();
        if let Some(broken) = store.and_then(|store| store.captured(log_id.as_str())) {
            metrics["capture_invariant_broken"] = json!(broken.is_some());
            if let Some(why) = broken {
                metrics["capture_invariant_cause"] = json!(why);
            }
        }
        Some(metrics)
    }

    /// The warning of each hosted log that lost its data, by log id.
    fn data_lost(node: &Node) -> BTreeMap<&str, Value> {
        node.hosted_logs()
            .map(|log_id| (log_id, replica(node, log_id)))
            .filter_map(|(log_id, hosted)| Some((log_id.as_str(), hosted?.data_lost())))
            .filter(|(_, warning)| !warning.is_null())
            .collect()
    }

    /// The logs whose history stopped, and why.
    fn broken(&self) -> BTreeMap<String, String> {
        self.store
            .as_ref()
            .map_or_else(BTreeMap::new, Store::broken)
    }

    /// `GET /api/health`: the library's answer, and the warnings.
    fn health(&self, node: &Node) -> Value {
        let mut health = json!({
            "status": "ok",
            "replica_id": self.replica_id,
            "log_id": node.log_id().as_str(),
        });
        let lost = Self::data_lost(node);
        if !lost.is_empty() {
            health["data_lost"] = json!(lost);
        }
        let broken = self.broken();
        if !broken.is_empty() {
            health["capture_invariant_broken"] = json!(broken);
        }
        health
    }

    /// The default log's counters beside the node's.
    fn metrics(&self, node: &Node) -> Value {
        let mut metrics = self
            .log_metrics(node, node.log_id())
            .unwrap_or_else(|| json!({ "replica_id": self.replica_id }));
        let transport = node.transport();
        let peers = transport.peers();
        let routes: serde_json::Map<String, Value> = transport
            .routes()
            .into_iter()
            .map(|(peer, route)| (peer, json!(route)))
            .collect();
        if let Some(fields) = metrics.as_object_mut() {
            fields.insert(
                "peer_count".to_string(),
                json!(
                    peers
                        .iter()
                        .filter(|p| p.status == PeerStatus::Connected)
                        .count()
                ),
            );
            fields.insert("peers_known".to_string(), json!(peers.len()));
            fields.insert("routes".to_string(), json!(routes));
            fields.insert("hosted_logs".to_string(), json!(node.hosted_logs().count()));
            // Governance on (lite or signed): hosted_logs counts G, named here apart from the models.
            if let Some(gov) = &self.governance {
                fields.insert("governance_log".to_string(), json!(gov.as_str()));
            }
            fields.insert(
                "frames_not_hosted".to_string(),
                json!(node.frames_not_hosted()),
            );
            if let Some(store) = self.saving() {
                let saved = store.saved();
                let queued = store.last().saturating_sub(saved);
                let unsent: usize = self.unsent.iter().map(|unsent| unsent.events.len()).sum();
                let unsent = unsent + self.kept_back;
                let mut entry = json!({ "saved": saved, "queued": queued, "unsent": unsent });
                if let Some(full) = store.saving().full {
                    entry["full"] = json!(full);
                }
                if let Some(error) = store.error() {
                    entry["error"] = json!(error);
                }
                fields.insert("store".to_string(), entry);
            }
        }
        metrics
    }

    /// `GET /api/operations`: the default log's operations, display only.
    fn operations(node: &Node) -> Value {
        let operations: Vec<Value> = replica(node, node.log_id())
            .map(|hosted| {
                hosted
                    .operations()
                    .iter()
                    .filter_map(|op| serde_json::to_value(op).ok())
                    .collect()
            })
            .unwrap_or_default();
        json!({ "operations": operations, "count": operations.len() })
    }

    fn enable_discovery(&mut self, config: DiscoveryConfig) {
        eprintln!(
            "[{}] discovery on: {} session `{}` as {} every {:?}",
            self.replica_id,
            config.bootnode_url,
            config.session,
            config.advertise_addr,
            config.interval
        );
        self.discovery = Some(Discovery::spawn(config));
    }

    /// Fold the newest bootnode roster into the transport and dial it.
    fn reconcile_discovered_peers(&mut self, node: &mut Node) {
        let Some(discovery) = &self.discovery else {
            return;
        };
        let Some(roster) = discovery.latest_roster() else {
            return;
        };
        if let Some(seen) = self.self_only_rosters {
            let alone = roster.peers.iter().all(|peer| peer.id == self.replica_id);
            self.self_only_rosters = (alone && seen + 1 < 3).then_some(seen + 1);
            if alone && seen + 1 == 3 {
                node.join("its first three rosters name no other peer");
                self.awaiting_join = None;
            }
        }
        let session = discovery.session().to_string();
        if let Some(relay) = &roster.relay {
            node.transport_mut().set_relay(&session, relay);
        }
        for peer in roster.peers {
            node.transport_mut().add_peer(peer.id, peer.addr);
        }
        node.connect();
    }

    /// `POST /api/leave`: stop re-registering with the bootnode.
    fn leave(&mut self) -> OpResult {
        match self.discovery.take() {
            Some(discovery) => {
                discovery.leave();
                OpResult {
                    success: true,
                    message: "deregistered from the bootnode session".to_string(),
                }
            }
            None => OpResult {
                success: false,
                message: "discovery is not enabled; nothing to leave".to_string(),
            },
        }
    }

    fn enable_dashboard(&mut self, config: DashboardConfig) {
        self.dashboard = Some(Dashboard {
            sink: DashboardSink::spawn(config),
            local: VecDeque::new(),
            last_report: None,
            last_state_render: None,
        });
    }

    /// Hand every delivery since the last pass to the dashboard's sender.
    fn collect_deliveries(&mut self) {
        let Some(dashboard) = &mut self.dashboard else {
            return;
        };
        let deliveries = moirai_protocol::state::trace::drain();
        if deliveries.is_empty() {
            return;
        }
        let ts_ms = now_ms();
        for delivery in deliveries {
            let origin = delivery.id.origin_id().to_string();
            let seq = delivery.id.seq();
            let local = origin == self.replica_id;
            let op = if local {
                dashboard.local.pop_front()
            } else {
                None
            };
            dashboard.sink.offer_event(EventRecord {
                local,
                superseded: delivery
                    .superseded
                    .into_iter()
                    .map(|s| Superseded {
                        id: format!("{}:{}", s.id.origin_id(), s.id.seq()),
                        concurrent: s.concurrent,
                    })
                    .collect(),
                id: format!("{origin}:{seq}"),
                origin,
                seq,
                lamport: delivery.lamport,
                ts_ms,
                applied: delivery.applied,
                redundant_on_arrival: delivery.redundant_on_arrival,
                reset: delivery.reset,
                op,
            });
        }
    }

    /// A fresh view of the default log for the dashboard, when one is due.
    fn report_to_dashboard(&mut self, node: &Node) {
        let Some(dashboard) = &self.dashboard else {
            return;
        };
        let now = Instant::now();
        if dashboard
            .last_report
            .is_some_and(|last| now.duration_since(last) < dashboard.sink.interval())
        {
            return;
        }
        let render_due = dashboard
            .last_state_render
            .is_none_or(|last| now.duration_since(last) >= dashboard.sink.state_interval());
        let state = render_due
            .then(|| replica(node, node.log_id()).map(|hosted| hosted.read_state()))
            .flatten();
        let snapshot = SnapshotRecord {
            uptime_ms: now.duration_since(self.started_at).as_millis() as u64,
            metrics: self.metrics(node),
            state,
            peers: node
                .transport()
                .peers()
                .into_iter()
                .map(|p| (p.id, format!("{:?}", p.status)))
                .collect(),
        };
        if let Some(dashboard) = &mut self.dashboard {
            dashboard.last_report = Some(now);
            if render_due {
                dashboard.last_state_render = Some(now);
            }
            dashboard.sink.offer_snapshot(snapshot);
        }
    }

    /// `POST /api/models`.
    fn register_route(&mut self, node: &mut Node, body: &str) -> Answer {
        let body: Value = match serde_json::from_str(body) {
            Ok(body) => body,
            Err(e) => return error(400, format!("Invalid JSON: {e}")),
        };
        let model_id = match body.get("model_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) => match LogId::parse(id) {
                Ok(id) => Some(id),
                Err(e) => return error(400, format!("`model_id`: {e}")),
            },
            Some(_) => return error(400, "`model_id` must be a string"),
        };
        let metamodel_id = match (body.get("metamodel_id").cloned(), &model_id) {
            (Some(metamodel_id), _) => metamodel_id,
            (None, Some(_)) => Value::Null,
            (None, None) => return error(400, "`metamodel_id` is required"),
        };
        match self.register(node, model_id, metamodel_id.clone()) {
            Ok((model_id, created)) => json_answer(
                if created { 201 } else { 200 },
                &json!({
                    "model_id": model_id.as_str(),
                    "metamodel_id": metamodel_id,
                    "created": created,
                }),
            ),
            Err((status, message)) => error(status, message),
        }
    }

    /// `POST /api/metamodels`: the body is one descriptor's text.
    fn add_metamodel_route(&mut self, body: &str) -> Answer {
        match self.add_metamodel(body.to_string()) {
            Ok(served) => json_answer(
                if served.added { 201 } else { 200 },
                &json!({
                    "added": served.added,
                    "metamodel": served.listing,
                    "metamodels": self.listing_entries(),
                }),
            ),
            Err(refused) => error(422, refused),
        }
    }

    fn op_route(&mut self, node: &mut Node, log_id: Option<LogId>, body: &str) -> Answer {
        match parse_lifted::<AdmittedOp>(body) {
            Ok(AdmittedOp(op)) => op_answer(&self.submit_op(node, log_id, op)),
            Err(e) => error(400, format!("Invalid op JSON: {e}")),
        }
    }

    fn ops_route(&mut self, node: &mut Node, log_id: Option<LogId>, body: &str) -> Answer {
        match parse_lifted::<BatchBody>(body) {
            Ok(BatchBody { ops, base }) => {
                let ops = ops.into_iter().map(|AdmittedOp(op)| op).collect();
                batch_answer(&self.submit_batch(node, log_id, ops, base.as_deref()))
            }
            Err(e) => error(400, format!("Invalid batch JSON: {e}")),
        }
    }

    /// `POST /api/model/{id}/migrate`: copy, or rebase in place.
    fn migrate_route(&mut self, node: &mut Node, log_id: LogId, body: &str) -> Answer {
        if let Some(why) = Self::join_refusal(node) {
            return error(503, why);
        }
        let body: Value = match serde_json::from_str(body) {
            Ok(body) => body,
            Err(e) => return error(400, format!("Invalid JSON: {e}")),
        };
        let Some(metamodel_id) = body.get("metamodel_id").cloned() else {
            return error(400, "`metamodel_id` is required");
        };
        match body.get("strategy") {
            None | Some(Value::Null) => self.migrate(node, &log_id, metamodel_id),
            Some(Value::String(strategy)) if strategy == "copy" => {
                self.migrate(node, &log_id, metamodel_id)
            }
            Some(Value::String(strategy)) if strategy == "rebase" => {
                let drops = match body.get("drops") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(Value::Array(names)) => match names
                        .iter()
                        .map(|name| name.as_str().map(str::to_string))
                        .collect::<Option<Vec<String>>>()
                    {
                        Some(names) => names,
                        None => return error(400, "`drops` is an array of names"),
                    },
                    Some(_) => return error(400, "`drops` is an array of names"),
                };
                match self.rebase(node, &log_id, &metamodel_id, &drops) {
                    Ok(()) => json_answer(
                        200,
                        &json!({
                            "model_id": log_id.as_str(),
                            "strategy": "rebase",
                            "metamodel_id": metamodel_id,
                        }),
                    ),
                    Err((status, message)) => error(status, message),
                }
            }
            Some(_) => error(400, "`strategy` is `copy` or `rebase`"),
        }
    }

    /// `/api/model/{id}/...`; `None` for a leaf no route has.
    fn model_route(
        &mut self,
        node: &mut Node,
        method: &str,
        id: &str,
        leaf: &[&str],
        body: &str,
    ) -> Option<Answer> {
        let known = matches!(
            (method, leaf),
            (
                "GET",
                ["state"]
                    | ["state", "identified"]
                    | ["metamodel"]
                    | ["metrics"]
                    | ["migration"]
                    | ["version"]
            ) | ("POST", ["op"] | ["ops"] | ["migrate"])
        );
        // Off, capture falls through to the 404 it always had.
        let capture = (method, leaf) == ("GET", &["capture"]) && self.governance.is_some();
        if !known && !capture {
            return None;
        }
        let log_id = match LogId::parse(id) {
            Ok(log_id) => log_id,
            Err(e) => return Some(error(400, e)),
        };
        // G is no model: its routes answer as for an unknown one.
        if self.governance.as_ref() == Some(&log_id) {
            return Some(not_found());
        }
        Some(match (method, leaf) {
            ("GET", ["state"]) => match replica(node, &log_id) {
                Some(hosted) => state_answer(hosted.read_state(), node.version_of(&log_id)),
                None => not_found(),
            },
            ("GET", ["state", "identified"]) => match replica(node, &log_id) {
                Some(hosted) => state_answer(hosted.read_identified(), node.version_of(&log_id)),
                None => not_found(),
            },
            ("GET", ["metrics"]) => match self.log_metrics(node, &log_id) {
                Some(metrics) => json_answer(200, &metrics),
                None => not_found(),
            },
            ("GET", ["version"]) => match replica(node, &log_id) {
                Some(hosted) => frontier_answer(&hosted),
                None => error(404, format!("model {} is not hosted here", log_id.as_str())),
            },
            ("GET", ["capture"]) => {
                let gov = self.governance.clone()?;
                match self.capture(node, &gov, &log_id) {
                    Ok(capture) => json_answer(200, &capture),
                    Err((status, message)) => error(status, message),
                }
            }
            ("GET", ["metamodel"]) if !node.hosts(&log_id) => not_found(),
            ("GET", ["metamodel"]) => match self.bindings.get(&log_id) {
                None => self.descriptor_for(None),
                Some(binding) if binding.state == BindingState::Foreign => not_found(),
                Some(Binding { key: Some(key), .. }) => self.descriptor_for(Some(key.as_str())),
                Some(_) => not_found(),
            },
            ("GET", ["migration"]) => match self.migration_status(node, &log_id) {
                Ok(status) => json_answer(200, &status),
                Err((status, message)) => error(status, message),
            },
            ("POST", ["op"]) if !node.hosts(&log_id) => not_found(),
            ("POST", ["op"]) => self.op_route(node, Some(log_id), body),
            ("POST", ["ops"]) => self.ops_route(node, Some(log_id), body),
            _ => self.migrate_route(node, log_id, body),
        })
    }
}

impl Routes<GovernedFactory<Factory>, AnyTransport> for Plane {
    fn reply(&mut self, node: &mut Node, method: &str, path: &str, body: &str) -> Option<Answer> {
        let segments: Vec<&str> = path.strip_prefix('/')?.split('/').collect();
        // Off, the governance paths fall through to the 404 they always had.
        let gov = self.governance.clone();
        Some(match (method, segments.as_slice()) {
            ("GET", ["api", "governance"]) if gov.is_some() => {
                Self::governance_view(node, gov.as_ref()?)
            }
            ("GET", ["api", "governance", "export"]) if gov.is_some() => {
                Self::governance_export(node, gov.as_ref()?)
            }
            ("GET", ["api", "governance", "ops", hash]) if gov.is_some() => {
                Self::governance_lookup(node, gov.as_ref()?, hash)
            }
            (
                "POST",
                route @ (["api", "governance"]
                | ["api", "governance", "invite" | "admit" | "revoke"]),
            ) if gov.is_some() => {
                let answer = match route {
                    [_, _, verb] => Self::governance_op(node, gov.as_ref()?, verb, body),
                    _ => Self::governance_import(node, gov.as_ref()?, body),
                };
                self.broadcast_imported(node);
                // This node's own op, or one imported here, is no peer's history.
                if self.awaiting_join.is_some() {
                    self.awaiting_join = Some(self.gov_ops(node));
                }
                answer
            }
            ("GET", ["api", "metamodel"]) => self.descriptor_for(None),
            ("GET", ["api", "health"]) => json_answer(200, &self.health(node)),
            ("GET", ["api", "metrics"]) => json_answer(200, &self.metrics(node)),
            ("GET", ["api", "operations"]) => json_answer(200, &Self::operations(node)),
            ("GET", ["api", "models"]) => json_answer(200, &self.models(node)),
            ("POST", ["api", "models"]) => self.register_route(node, body),
            ("GET", ["api", "metamodels"]) => {
                json_answer(200, &json!({ "metamodels": self.listing_entries() }))
            }
            ("POST", ["api", "metamodels"]) => self.add_metamodel_route(body),
            ("POST", ["api", "op"]) => self.op_route(node, None, body),
            ("POST", ["api", "ops"]) => self.ops_route(node, None, body),
            ("POST", ["api", "leave"]) => op_answer(&self.leave()),
            (_, ["api", "model", id, leaf @ ..]) => {
                return self.model_route(node, method, id, leaf, body);
            }
            _ => return None,
        })
    }
}

/// How long a node told `PEERS_FILE` waits for the file to appear.
const PEERS_FILE_TIMEOUT: Duration = Duration::from_secs(60);

/// A path-valued variable, unset when absent or empty.
fn path_var(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// The address the HTTP listener binds: `HTTP_BIND_ADDR`, or `0.0.0.0` when
/// it is unset or empty. An address that does not parse ends the process,
/// naming the variable, rather than falling back to any address (NW.11).
fn http_bind_addr(replica_id: &str) -> IpAddr {
    match env::var("HTTP_BIND_ADDR") {
        Ok(raw) if raw.trim().is_empty() => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        Ok(raw) => raw.trim().parse().unwrap_or_else(|err| {
            eprintln!("[{replica_id}] invalid HTTP_BIND_ADDR `{raw}`: {err}");
            std::process::exit(1);
        }),
        Err(env::VarError::NotPresent) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        Err(err) => {
            eprintln!("[{replica_id}] invalid HTTP_BIND_ADDR: {err}");
            std::process::exit(1);
        }
    }
}

/// The HTTP listener on `addr:port`, or the end of the process when the bind
/// fails.
fn bind_http(replica_id: &str, addr: IpAddr, port: u16) -> TcpListener {
    TcpListener::bind(SocketAddr::new(addr, port)).unwrap_or_else(|err| {
        eprintln!("[{replica_id}] Failed to start HTTP server on {addr}:{port}: {err}");
        std::process::exit(1);
    })
}

/// The port a bound listener holds.
fn bound_port(listener: &TcpListener) -> u16 {
    listener
        .local_addr()
        .expect("a bound listener has a local address")
        .port()
}

/// Write the ports report to `path`, beside it first and renamed onto it,
/// so a reader never sees half of it.
fn write_ports_file(
    path: &Path,
    replica_id: &str,
    listen_port: u16,
    http_port: Option<u16>,
) -> std::io::Result<()> {
    let report = json!({
        "replica_id": replica_id,
        "pid": std::process::id(),
        "listen_port": listen_port,
        "http_port": http_port,
    });
    let mut staging = OsString::from(path.as_os_str());
    staging.push(".staging");
    std::fs::write(&staging, report.to_string())?;
    std::fs::rename(&staging, path)
}

/// The text of `PEERS_FILE`, once it has appeared; `None` after
/// [`PEERS_FILE_TIMEOUT`].
fn await_peers_file(path: &Path) -> Option<String> {
    let deadline = Instant::now() + PEERS_FILE_TIMEOUT;
    loop {
        if let Ok(text) = std::fs::read_to_string(path) {
            return Some(text);
        }
        if Instant::now() > deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// The HTTP listener, bound now when its port must be known before the API
/// serves (port 0, or a `PORTS_FILE` to write), with the port it holds; a
/// fixed HTTP port without `PORTS_FILE` is bound where the API is started.
fn bind_http_early(
    replica_id: &str,
    addr: IpAddr,
    http_port: Option<u16>,
    ports_file: Option<&Path>,
) -> (Option<TcpListener>, Option<u16>) {
    let listener = match http_port {
        Some(port) if port == 0 || ports_file.is_some() => Some(bind_http(replica_id, addr, port)),
        _ => None,
    };
    let port = listener.as_ref().map(bound_port).or(http_port);
    (listener, port)
}

/// Write `PORTS_FILE`, when there is one, or end the process naming it.
fn report_ports(
    ports_file: Option<&Path>,
    replica_id: &str,
    listen_port: u16,
    http_port: Option<u16>,
) {
    if let Some(path) = ports_file
        && let Err(err) = write_ports_file(path, replica_id, listen_port, http_port)
    {
        eprintln!(
            "[{replica_id}] cannot write PORTS_FILE `{}`: {err}",
            path.display()
        );
        std::process::exit(1);
    }
}

/// The peers a node is given: their addresses (`id → host:port`) and every
/// member of the log, this node first.
struct Peers {
    addresses: HashMap<String, String>,
    members: Vec<String>,
}

/// The members as the node constructors take them.
fn member_refs(members: &[String]) -> Vec<&str> {
    members.iter().map(String::as_str).collect()
}

/// Parse `PEERS=id:host:port,...`, or the same text from `PEERS_FILE`, which
/// the harness writes once every node of its session has reported.
fn read_peers(replica_id: &str, peers_file: Option<&Path>) -> Peers {
    let peers_str = match peers_file {
        Some(path) => match await_peers_file(path) {
            Some(text) => text.trim().to_string(),
            None => {
                eprintln!(
                    "[{replica_id}] PEERS_FILE `{}` did not appear within {} s",
                    path.display(),
                    PEERS_FILE_TIMEOUT.as_secs()
                );
                std::process::exit(1);
            }
        },
        None => env::var("PEERS").unwrap_or_default(),
    };
    let mut addresses: HashMap<String, String> = HashMap::default();
    let mut members: Vec<String> = vec![replica_id.to_string()];
    for spec in peers_str.split(',').filter(|s| !s.is_empty()) {
        let parts: Vec<&str> = spec.split(':').collect();
        if parts.len() >= 3 {
            let peer_id = parts[0].to_string();
            let addr = format!("{}:{}", parts[1], parts[2]);
            members.push(peer_id.clone());
            addresses.insert(peer_id, addr);
        }
    }
    Peers { addresses, members }
}

/// What the transport set-up hands the rest of `main`.
struct Started {
    node: Node,
    listen_port: u16,
    http_listener: Option<TcpListener>,
    http_port: Option<u16>,
}

/// The node over `transport`, hosting `log_id` with `members`, each of which
/// must be a valid replica id, and G with `gov_ops` merged when `genesis` is given. What it
/// delivers goes to `store`.
fn open_node(
    replica_id: String,
    members: &[String],
    transport: AnyTransport,
    log_id: LogId,
    genesis: Option<&GenesisCertificate>,
    gov_ops: &[SignedGovOp],
    store: Option<&Store>,
) -> Node {
    for member in members {
        if let Err(error) = moirai_protocol::replica::validate_replica_id(member) {
            panic!("{error}");
        }
    }
    // governance() refused a signed genesis without a key, so only lite and off reach governed().
    let mut inner = factory();
    if let Some(store) = store {
        inner.record_to(store.recorder());
    }
    let mut logs = match (genesis, node_key(&replica_id)) {
        (Some(genesis), Some(key)) if genesis.signed().is_signed() => {
            let mut logs = moirai_netstack_governed::signed(inner, genesis.clone(), key);
            if let Some(admin) = admin_key(&replica_id) {
                logs.decide_as(admin);
            }
            logs
        }
        (genesis, _) => governed(inner, genesis.cloned()),
    };
    if let Some(store) = store {
        logs.record_to(store.recorder());
    }
    if let Some(plane) = logs.plane() {
        // Before Node::new opens the model log, so its member table is the fold's.
        plane.merge(gov_ops.iter().cloned());
    }
    let mut node = Node::new(logs, replica_id, &member_refs(members), transport, log_id);
    if let Some(genesis) = genesis {
        node.host_log(moirai_netstack_governed::log_id(&genesis.session_id()))
            .expect("G is the only log hosted beside the default one");
    }
    node
}

/// The transport under `MOIRAI_TRANSPORT=zenoh`, or the end of the process
/// with a message naming the port the session could not open on.
fn zenoh_or_exit(
    replica_id: &str,
    listen_port: u16,
    opened: Result<AnyTransport, TransportError>,
) -> AnyTransport {
    opened.unwrap_or_else(|err| {
        eprintln!(
            "[{replica_id}] cannot open the Zenoh session listening on port {listen_port}: {err}"
        );
        std::process::exit(1);
    })
}

/// The node under Zenoh, whose session binds the replication port itself.
///
/// - Peers known at start (`PEERS`, any `LISTEN_PORT`): one session binds
///   `LISTEN_PORT` and dials every peer in the same open, and `PORTS_FILE`
///   reports the port that session listens on. Nothing else ever binds it.
/// - A fixed `LISTEN_PORT` with `PEERS_FILE`: the port is reported as
///   configured, nothing is bound on it, and the session binds it once the
///   peers are read.
/// - `LISTEN_PORT=0` with `PEERS_FILE` (NW.02's test launcher): the session
///   binds the kernel's port before the peers are known and keeps it, and
///   that session is reported. Once the peers are read, a second,
///   listening-less session of the node dials them and carries every frame,
///   because Zenoh 1.10.1 dials no peer after a session opens (NW.30).
/// - `ZENOH_MODE=client` listens on no port, so with `LISTEN_PORT=0` and
///   `PEERS_FILE` the port is reserved with a listener, reported, and
///   released, as before.
#[allow(clippy::too_many_arguments)] // main's start-up settings, each read once
fn start_zenoh(
    replica_id: &str,
    listen_port: u16,
    http_bind: IpAddr,
    http_port: Option<u16>,
    ports_file: Option<&Path>,
    peers_file: Option<&Path>,
    log_id: LogId,
    genesis: Option<&GenesisCertificate>,
    gov_ops: &[SignedGovOp],
    store: Option<&Store>,
) -> Started {
    let id = replica_id.to_string();
    let client = TransportConfig::from_env().is_ok_and(|config| config.is_client());
    let (transport, members, listen_port, http_listener, http_port) = match peers_file {
        None => {
            let Peers { addresses, members } = read_peers(replica_id, None);
            let opened = AnyTransport::from_env(id.clone(), listen_port, addresses);
            let transport = zenoh_or_exit(replica_id, listen_port, opened);
            // A session on 0.0.0.0 lists no locator in a namespace whose only
            // address is loopback. Without `PORTS_FILE` nobody reads the port,
            // so the node runs; with it, the port it must report is unknown.
            let listen_port = match transport.session_port() {
                Some(port) => port,
                None if listen_port != 0 || ports_file.is_none() => listen_port,
                None => {
                    eprintln!(
                        "[{replica_id}] the Zenoh session lists no locator, so the port the \
                         kernel chose for LISTEN_PORT=0 is unknown and cannot be written to \
                         PORTS_FILE; give a fixed LISTEN_PORT"
                    );
                    std::process::exit(1);
                }
            };
            let (http_listener, http_port) =
                bind_http_early(replica_id, http_bind, http_port, ports_file);
            report_ports(ports_file, replica_id, listen_port, http_port);
            (transport, members, listen_port, http_listener, http_port)
        }
        Some(path) if listen_port != 0 => {
            let (http_listener, http_port) =
                bind_http_early(replica_id, http_bind, http_port, ports_file);
            report_ports(ports_file, replica_id, listen_port, http_port);
            let Peers { addresses, members } = read_peers(replica_id, Some(path));
            let opened = AnyTransport::from_env(id.clone(), listen_port, addresses);
            let transport = zenoh_or_exit(replica_id, listen_port, opened);
            (transport, members, listen_port, http_listener, http_port)
        }
        Some(path) if !client => {
            // The session binds the kernel's port here and keeps it, so the
            // port it reports is never released; a second, listening-less
            // session dials the peers PEERS_FILE names, because Zenoh 1.10.1
            // dials no peer after a session opens.
            let opened = AnyTransport::from_env(id.clone(), listen_port, HashMap::default());
            let mut transport = zenoh_or_exit(replica_id, listen_port, opened);
            // A session on 0.0.0.0 lists no locator in a namespace whose only
            // address is loopback. Without `PORTS_FILE` nobody reads the port,
            // so the node runs; with it, the port it must report is unknown.
            let listen_port = match transport.session_port() {
                Some(port) => port,
                None if ports_file.is_none() => listen_port,
                None => {
                    eprintln!(
                        "[{replica_id}] the Zenoh session lists no locator, so the port the \
                         kernel chose for LISTEN_PORT=0 is unknown and cannot be written to \
                         PORTS_FILE; give a fixed LISTEN_PORT"
                    );
                    std::process::exit(1);
                }
            };
            let (http_listener, http_port) =
                bind_http_early(replica_id, http_bind, http_port, ports_file);
            report_ports(ports_file, replica_id, listen_port, http_port);
            let Peers { addresses, members } = read_peers(replica_id, Some(path));
            if let Err(err) = transport.dial_peers(addresses) {
                eprintln!(
                    "[{replica_id}] cannot dial the peers named in PEERS_FILE `{}`: {err}",
                    path.display()
                );
                std::process::exit(1);
            }
            (transport, members, listen_port, http_listener, http_port)
        }
        Some(path) => {
            let listener = TcpListener::bind("0.0.0.0:0").unwrap_or_else(|err| {
                eprintln!("[{replica_id}] cannot reserve a replication port: {err}");
                std::process::exit(1);
            });
            let listen_port = bound_port(&listener);
            let (http_listener, http_port) =
                bind_http_early(replica_id, http_bind, http_port, ports_file);
            report_ports(ports_file, replica_id, listen_port, http_port);
            let Peers { addresses, members } = read_peers(replica_id, Some(path));
            let opened = AnyTransport::from_env_with_listener(id.clone(), listener, addresses);
            let transport = zenoh_or_exit(replica_id, listen_port, opened);
            (transport, members, listen_port, http_listener, http_port)
        }
    };
    let node = open_node(id, &members, transport, log_id, genesis, gov_ops, store);
    Started {
        node,
        listen_port,
        http_listener,
        http_port,
    }
}

/// End the process at start, naming the configuration error.
fn refuse(replica_id: &str, why: impl std::fmt::Display) -> ! {
    eprintln!("[{replica_id}] {why}");
    std::process::exit(1);
}

/// The store in `MOIRAI_DATA_DIR`, or one in memory when only `MOIRAI_HISTORY_DIR` is set; with
/// its history when that is. One that cannot be used ends the process, naming the variable, the
/// path and why.
fn data_store(replica_id: &str, genesis: Option<&GenesisCertificate>) -> Option<Store> {
    let dir = path_var("MOIRAI_DATA_DIR");
    let history = path_var("MOIRAI_HISTORY_DIR").map(|history| {
        let signed = genesis.filter(|genesis| genesis.signed().is_signed());
        match signed.zip(node_key(replica_id)) {
            Some((genesis, key)) => (history, genesis.session_id(), key),
            None => {
                let mode = if genesis.is_some() { "lite" } else { "off" };
                let why = format!(
                    "MOIRAI_HISTORY_DIR is set ({}) while MOIRAI_GOVERNANCE is {mode}; a history is written only under signed",
                    history.display()
                );
                refuse(replica_id, why)
            }
        }
    });
    if dir.is_none() && history.is_none() {
        return None;
    }
    let number = |name: &str, unit: &str, default: u64| {
        let value = env::var_os(name).filter(|value| !value.is_empty());
        match value.map(|value| value.to_string_lossy().into_owned()) {
            None => default,
            Some(value) => value.parse().unwrap_or_else(|e| {
                let why = format!("{name} `{value}` is no number of {unit}: {e}");
                refuse(replica_id, why)
            }),
        }
    };
    let every = number("MOIRAI_SAVE_INTERVAL_MS", "milliseconds", 1000);
    let rows = number("MOIRAI_UNSAVED_ROWS", "rows", UNSAVED_ROWS);
    let bytes = number("MOIRAI_UNSAVED_BYTES", "bytes", UNSAVED_BYTES);
    let every = Duration::from_millis(every);
    let opened = match &dir {
        Some(dir) => Store::open(dir, replica_id, every),
        None => Store::in_memory(replica_id, every),
    };
    let mut store = opened.unwrap_or_else(|e| refuse(replica_id, format!("MOIRAI_DATA_DIR {e}")));
    // A node with rows is refused below: it makes no directory.
    if let Some((history, session, key)) = history
        && (store.last() == 0 || history.exists())
        && let Err(e) = store.export_to(&history, &key, session.as_hash().as_bytes(), history_entry)
    {
        refuse(replica_id, format!("MOIRAI_HISTORY_DIR {e}"))
    }
    let Some(dir) = dir else { return Some(store) };
    // An empty node would give its own saved numbers out again.
    if store.last() > 0 {
        let why = format!(
            "MOIRAI_DATA_DIR {}: it holds {} rows, and restart from them is not built yet; give an empty directory",
            dir.display(),
            store.last()
        );
        refuse(replica_id, why)
    }
    store.limit(rows, bytes);
    Some(store)
}

/// The seed file the Detune launcher mounts read-only (GV.12).
const SEED_FILE_ENV: &str = "MOIRAI_GOV_SEED_FILE";

/// This replica's key, read once: from the file `MOIRAI_GOV_SEED_FILE` names,
/// else derived from `MOIRAI_GOV_SEED`, empty counting as unset. Both set, or a
/// file that cannot be read or is malformed, ends the process naming the path,
/// never the content.
fn node_key(replica_id: &str) -> Option<ReplicaKeypair> {
    static KEY: OnceLock<Option<ReplicaKeypair>> = OnceLock::new();
    KEY.get_or_init(|| {
        let phrase = env::var(SEED_ENV).ok().filter(|seed| !seed.is_empty());
        let Some(path) = path_var(SEED_FILE_ENV) else {
            return phrase.map(|seed| ReplicaKeypair::from_phrase(&seed));
        };
        if phrase.is_some() {
            refuse(
                replica_id,
                format!(
                    "both {SEED_FILE_ENV} ({}) and {SEED_ENV} are set; a replica has one key",
                    path.display()
                ),
            );
        }
        let key = seed_file_key(&path, false).unwrap_or_else(|why| {
            refuse(
                replica_id,
                format!("{SEED_FILE_ENV} `{}` {why}", path.display()),
            )
        });
        Some(key)
    })
    .clone()
}

/// The seed file of the key that signs this node's governance decisions in place
/// of its own (GV.15).
const ADMIN_SEED_FILE_ENV: &str = "MOIRAI_GOV_ADMIN_SEED_FILE";

/// The admin key, read once from the file `MOIRAI_GOV_ADMIN_SEED_FILE` names, empty
/// counting as unset. A file that cannot be read, is malformed or is open to others
/// ends the process, and so does an HTTP address other hosts may reach.
fn admin_key(replica_id: &str) -> Option<ReplicaKeypair> {
    static KEY: OnceLock<Option<ReplicaKeypair>> = OnceLock::new();
    KEY.get_or_init(|| {
        let path = path_var(ADMIN_SEED_FILE_ENV)?;
        let loopback = env::var("HTTP_BIND_ADDR").is_ok_and(|raw| {
            raw.trim()
                .parse::<IpAddr>()
                .is_ok_and(|addr| addr.is_loopback())
        });
        if !loopback {
            refuse(
                replica_id,
                format!(
                    "{ADMIN_SEED_FILE_ENV} is set ({}) while HTTP_BIND_ADDR is not a loopback \
                     address (unset, it is 0.0.0.0): set HTTP_BIND_ADDR=127.0.0.1, or unset the \
                     admin seed file",
                    path.display()
                ),
            );
        }
        let key = seed_file_key(&path, true).unwrap_or_else(|why| {
            refuse(
                replica_id,
                format!("{ADMIN_SEED_FILE_ENV} `{}` {why}", path.display()),
            )
        });
        Some(key)
    })
    .clone()
}

/// The key of a seed file in `gov-mint keygen`'s form: 64 lowercase hex
/// characters and at most one newline, the 32 bytes being the seed itself. The
/// text is read into one buffer allocated at its full size and never grown, and
/// it and the decoded bytes are wiped when dropped, on every path (DT.53).
/// `owner_only` refuses a file its group or others can access.
fn seed_file_key(path: &Path, owner_only: bool) -> Result<ReplicaKeypair, String> {
    let unreadable = |e: std::io::Error| format!("cannot be read: {}", e.kind());
    let malformed = || "does not hold 64 lowercase hex characters and at most one newline";
    let mut file = std::fs::File::open(path).map_err(unreadable)?;
    if owner_only {
        let mode = file.metadata().map_err(unreadable)?.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "has mode {mode:04o}: group or others can access it, so make it 0600"
            ));
        }
    }
    // 64 characters, a newline, and one byte more to see a longer file is longer.
    let mut buffer = zeroize::Zeroizing::new(vec![0u8; 2 * SEED_LENGTH + 2]);
    let mut len = 0;
    while len < buffer.len() {
        match file.read(&mut buffer[len..]) {
            Ok(0) => break,
            Ok(read) => len += read,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(unreadable(e)),
        }
    }
    let text = buffer[..len].strip_suffix(b"\n").unwrap_or(&buffer[..len]);
    if text.len() != 2 * SEED_LENGTH {
        return Err(malformed().to_owned());
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut seed = zeroize::Zeroizing::new([0u8; SEED_LENGTH]);
    for (byte, pair) in seed.iter_mut().zip(text.chunks_exact(2)) {
        *byte = nibble(pair[0])
            .zip(nibble(pair[1]))
            .map(|(high, low)| (high << 4) | low)
            .ok_or_else(|| malformed().to_owned())?;
    }
    Ok(ReplicaKeypair::from_seed(&seed))
}

/// gov_bootstrap's printed document (`genesis` and `ops`; its other fields are
/// the rig's), or one genesis op alone: the genesis and ops, or why not. A
/// refusal names the failing operation by position (`genesis` or `ops[i]`)
/// and, past decoding, by its hash, and the step that refused it (decode,
/// signature, fold); only the genesis's is called foreign (GV.09).
fn minted(path: &Path, mode: &str) -> Result<(GenesisCertificate, Vec<SignedGovOp>), String> {
    let foreign = |why: String| format!("is not a {mode} genesis: {why}");
    let text = std::fs::read_to_string(path).map_err(|e| foreign(e.to_string()))?;
    let value: Value = serde_json::from_str(&text)
        .map_err(|e| foreign(format!("genesis fails at decode: {e}")))?;
    let (genesis, ops) = match value {
        Value::Object(mut doc) if doc.contains_key("genesis") => match doc.remove("ops") {
            Some(Value::Array(ops)) => (doc.remove("genesis").unwrap_or_default(), ops),
            _ => return Err(foreign("ops fails at decode: not a list".to_owned())),
        },
        op => (op, Vec::new()),
    };
    let op = decode_op(genesis)
        .map_err(|(step, why, _)| foreign(format!("genesis fails at {step}: {why}")))?;
    let hash = *op.hash();
    if op.is_signed() != (mode == "signed") {
        let other = if mode == "signed" { "lite" } else { "signed" };
        return Err(foreign(format!(
            "genesis {hash} fails at fold: it is a {other} genesis (gov_bootstrap --mode {mode} \
             mints a {mode} one)"
        )));
    }
    let genesis = GenesisCertificate::from_signed(op)
        .map_err(|e| foreign(format!("genesis {hash} fails at fold: {e}")))?;
    let in_ops = |why: String| format!("is refused under MOIRAI_GOVERNANCE={mode}: {why}");
    let ops = ops
        .into_iter()
        .enumerate()
        .map(|(at, op)| {
            decode_op(op)
                .map_err(|(step, why, _)| in_ops(format!("ops[{at}] fails at {step}: {why}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let merged = SharedPlane::from_genesis(genesis.clone()).merge(ops.clone());
    if merged.refused().is_empty() && merged.is_complete() {
        return Ok((genesis, ops));
    }
    let why = format!(
        "its ops do not all apply to its genesis ({} refused, {} missing)",
        merged.refused().len(),
        merged.missing().len()
    );
    // The first op refused, or parked on a predecessor nobody holds.
    let failing = ops.iter().enumerate().find(|(_, op)| {
        merged.refused().contains(op.hash())
            || op
                .predecessors()
                .iter()
                .any(|p| merged.missing().contains(p))
    });
    Err(in_ops(match failing {
        Some((at, op)) => format!("ops[{at}] {} fails at fold: {why}", op.hash()),
        None => why,
    }))
}

/// One governance op of a genesis file or the door, or the step that refused it,
/// why, and past decoding its hash.
fn decode_op(mut op: Value) -> Result<SignedGovOp, (&'static str, String, Option<Hash>)> {
    let decode = |e: &dyn std::fmt::Display| ("decode", e.to_string(), None);
    // The shape first, unsigned; then the signature, whose failure is typed.
    let signature = op
        .as_object_mut()
        .and_then(|fields| fields.remove("signature"))
        .filter(|signature| !signature.is_null());
    let shape: SignedGovOp = serde_json::from_value(op).map_err(|e| decode(&e))?;
    let Some(signature) = signature else {
        return Ok(shape);
    };
    let signature: Signature = serde_json::from_value(signature).map_err(|e| decode(&e))?;
    SignedGovOp::from_parts(
        shape.op().clone(),
        shape.predecessors().to_vec(),
        shape.author().clone(),
        signature,
    )
    .map_err(|e| match e {
        GovernanceError::InvalidSignature { hash } => ("signature", e.to_string(), Some(hash)),
        e => decode(&e),
    })
}

/// `MOIRAI_GOVERNANCE` and its genesis, read before anything binds: the
/// genesis and the ops minted with it when lite or signed (the genesis of the
/// same mode), `None` when off, and the end of the process on any configuration
/// error (plan D3 section 4).
fn governance(replica_id: &str) -> Option<(GenesisCertificate, Vec<SignedGovOp>)> {
    let genesis = env::var_os("MOIRAI_GOVERNANCE_GENESIS").filter(|path| !path.is_empty());
    let mode = env::var_os("MOIRAI_GOVERNANCE").map(|mode| mode.to_string_lossy().into_owned());
    // Only a signed node takes a key: a seed file elsewhere is a configuration error (Q.7).
    for name in [SEED_FILE_ENV, ADMIN_SEED_FILE_ENV] {
        if matches!(mode.as_deref(), None | Some("" | "off" | "lite"))
            && let Some(path) = path_var(name)
        {
            refuse(
                replica_id,
                format!(
                    "{name} is set ({}) while MOIRAI_GOVERNANCE is {}; only a signed \
                     replica takes a key, so unset it or set MOIRAI_GOVERNANCE=signed",
                    path.display(),
                    mode.as_deref().filter(|m| !m.is_empty()).unwrap_or("off")
                ),
            );
        }
    }
    match mode.as_deref() {
        None | Some("" | "off") => {
            if let Some(path) = genesis {
                refuse(
                    replica_id,
                    format!(
                        "MOIRAI_GOVERNANCE_GENESIS is set ({}) while MOIRAI_GOVERNANCE is off; \
                         set MOIRAI_GOVERNANCE=lite or signed to govern, or unset the genesis",
                        Path::new(&path).display()
                    ),
                );
            }
            None
        }
        Some(mode @ ("lite" | "signed")) => {
            let signed = mode == "signed";
            let Some(path) = genesis.map(PathBuf::from) else {
                let admin = path_var(ADMIN_SEED_FILE_ENV)
                    .map(|_| format!(" with {ADMIN_SEED_FILE_ENV} set"))
                    .unwrap_or_default();
                refuse(
                    replica_id,
                    format!(
                        "MOIRAI_GOVERNANCE={mode}{admin} needs MOIRAI_GOVERNANCE_GENESIS, the path of a \
                         genesis minted by gov_bootstrap"
                    ),
                );
            };
            let (genesis, ops) = minted(&path, mode).unwrap_or_else(|why| {
                refuse(
                    replica_id,
                    format!("MOIRAI_GOVERNANCE_GENESIS `{}` {why}", path.display()),
                )
            });
            let session = genesis.session_id().to_string();
            if let Ok(claimed) = env::var("SESSION_ID")
                && claimed != session
            {
                refuse(
                    replica_id,
                    format!(
                        "SESSION_ID `{claimed}` is not the session the genesis derives, \
                         {session}; leave SESSION_ID unset under governance"
                    ),
                );
            }
            // A signed node never runs without its key (GV.08, fail closed); a lite one ignores it.
            if signed {
                match node_key(replica_id).map(|key| key.public().display_id()) {
                    Some(id) if id == replica_id => {}
                    Some(id) => refuse(
                        replica_id,
                        format!(
                            "REPLICA_ID `{replica_id}` is not the id of the key {SEED_FILE_ENV} or \
                         {SEED_ENV} gives, {id}: under signed a replica answers to its key's id"
                        ),
                    ),
                    None => refuse(
                        replica_id,
                        "MOIRAI_GOVERNANCE=signed needs MOIRAI_GOV_SEED_FILE or MOIRAI_GOV_SEED, the \
                     seed of this replica's key, and REPLICA_ID its display id",
                    ),
                }
                admin_key(replica_id);
            }
            eprintln!("[{replica_id}] governance {mode}, session {session}");
            Some((genesis, ops))
        }
        Some(other) => refuse(
            replica_id,
            format!("MOIRAI_GOVERNANCE `{other}` is not one of off, lite, signed"),
        ),
    }
}

fn main() {
    let replica_id = env::var("REPLICA_ID").unwrap_or_else(|_| "replica-a".to_string());
    if let Err(error) = moirai_protocol::replica::validate_replica_id(&replica_id) {
        eprintln!("Invalid REPLICA_ID: {error}");
        std::process::exit(1);
    }
    let (genesis, gov_ops) = governance(&replica_id).unzip();
    let gov_ops = gov_ops.unwrap_or_default();
    let listen_port: u16 = env::var("LISTEN_PORT")
        .unwrap_or_else(|_| "9001".to_string())
        .parse()
        .expect("Invalid LISTEN_PORT");
    let http_port: Option<u16> = env::var("HTTP_PORT").ok().and_then(|p| p.parse().ok());
    let ports_file = path_var("PORTS_FILE");
    let peers_file = path_var("PEERS_FILE");
    let http_bind = http_bind_addr(&replica_id);

    // The default log this replica hosts. Set, `LOG_ID` means join that log;
    // unset, a fresh id is minted and printed, which is right only for the
    // replica that creates the session — peers hosting a different log refuse
    // each other's events.
    let (log_id, minted) = match env::var("LOG_ID") {
        Ok(raw) => {
            let id = LogId::parse(&raw).unwrap_or_else(|err| {
                eprintln!("[{replica_id}] invalid LOG_ID `{raw}`: {err}");
                std::process::exit(1);
            });
            (id, false)
        }
        Err(_) => {
            let id = LogId::generate();
            eprintln!("[{replica_id}] log id: {id}");
            (id, true)
        }
    };
    if let Some(genesis) = &genesis
        && log_id == moirai_netstack_governed::log_id(&genesis.session_id())
    {
        refuse(
            &replica_id,
            format!(
                "LOG_ID `{log_id}` is the governance log the genesis derives; give the model \
                 log another id"
            ),
        );
    }

    // Which transport the node runs on decides how its replication port is
    // bound; a variable the transport refuses ends the process here, naming
    // it, before anything is bound.
    let kind = TransportConfig::from_env()
        .unwrap_or_else(|err| {
            eprintln!("[{replica_id}] {err}");
            std::process::exit(1);
        })
        .kind();

    let store = data_store(&replica_id, genesis.as_ref());
    let mut awaiting_join = false;
    let Started {
        mut node,
        listen_port,
        http_listener,
        http_port,
    } = match kind {
        TransportKind::Tcp => {
            // The replication listener, and the HTTP one when its port must be
            // known before the API serves, are bound here, so that a port of 0
            // is chosen by the kernel in the bind that keeps it. A fixed HTTP
            // port without `PORTS_FILE` is bound where the API is started, as
            // it always was. Both bind `HTTP_BIND_ADDR`.
            let listener = TcpListener::bind(format!("0.0.0.0:{listen_port}"))
                .map_err(TransportError::from)
                .expect("Failed to create TCP transport");
            let listen_port = bound_port(&listener);
            let (http_listener, http_port) =
                bind_http_early(&replica_id, http_bind, http_port, ports_file.as_deref());
            report_ports(ports_file.as_deref(), &replica_id, listen_port, http_port);
            let Peers { addresses, members } = read_peers(&replica_id, peers_file.as_deref());
            let transport =
                AnyTransport::from_env_with_listener(replica_id.clone(), listener, addresses)
                    .expect("Failed to create the transport");
            let mut node = open_node(
                replica_id.clone(),
                &members,
                transport,
                log_id,
                genesis.as_ref(),
                &gov_ops,
                store.as_ref(),
            );
            // Discovery names no member, so a node with no PEERS writes only once joined (NW.39).
            if peers_file.is_none()
                && members.len() == 1
                && env::var("BOOTNODE_URL").is_ok_and(|url| !url.is_empty())
            {
                node.await_join();
                awaiting_join = true;
            }
            Started {
                node,
                listen_port,
                http_listener,
                http_port,
            }
        }
        TransportKind::Zenoh => start_zenoh(
            &replica_id,
            listen_port,
            http_bind,
            http_port,
            ports_file.as_deref(),
            peers_file.as_deref(),
            log_id,
            genesis.as_ref(),
            &gov_ops,
            store.as_ref(),
        ),
    };

    // Metamodel discovery, on the same terms as everything below: no readable
    // descriptor, no `/api/metamodel` — the endpoint answers 404 exactly as it
    // always has. `METAMODEL_PATH` comes first, so the unscoped
    // `/api/metamodel` keeps answering with it; `METAMODEL_DIR` adds the rest.
    let mut descriptors: Vec<ServedDescriptor> = Vec::new();
    let mut held: BTreeSet<String> = BTreeSet::new();
    let metamodel_path = env::var("METAMODEL_PATH").ok();
    let metamodel_explicit = metamodel_path.is_some();
    let metamodel_path = metamodel_path.unwrap_or_else(|| "metamodel.json".to_string());
    match std::fs::read_to_string(&metamodel_path) {
        Ok(text) => match describe_descriptor(&text) {
            Ok(descriptor) => {
                eprintln!("[{replica_id}] serving metamodel descriptor from `{metamodel_path}`");
                held.insert(descriptor.key.clone());
                descriptors.push(descriptor);
            }
            Err(why) => {
                eprintln!(
                    "[{replica_id}] METAMODEL_PATH `{metamodel_path}` is not a descriptor \
                     this node can serve ({why}); not served"
                );
            }
        },
        Err(err) if metamodel_explicit => {
            eprintln!(
                "[{replica_id}] cannot read METAMODEL_PATH `{metamodel_path}`: {err}; \
                 /api/metamodel stays 404"
            );
        }
        Err(_) => {}
    }
    if let Some(dir) = env::var("METAMODEL_DIR").ok().filter(|dir| !dir.is_empty()) {
        match descriptor_files(Path::new(&dir)) {
            Ok(paths) => {
                for path in paths {
                    let described = std::fs::read_to_string(&path)
                        .map_err(|err| err.to_string())
                        .and_then(|text| describe_descriptor(&text));
                    match described {
                        // Usually the METAMODEL_PATH file seen again through
                        // its directory; the first copy is the one served.
                        Ok(descriptor) if held.contains(&descriptor.key) => {}
                        Ok(descriptor) => {
                            eprintln!(
                                "[{replica_id}] serving metamodel descriptor from `{}`",
                                path.display()
                            );
                            held.insert(descriptor.key.clone());
                            descriptors.push(descriptor);
                        }
                        Err(why) => {
                            eprintln!(
                                "[{replica_id}] skipping `{}` in METAMODEL_DIR: {why}",
                                path.display()
                            );
                        }
                    }
                }
            }
            Err(err) => {
                eprintln!("[{replica_id}] cannot read METAMODEL_DIR `{dir}`: {err}");
            }
        }
    }
    let mut plane = Plane::new(&replica_id, descriptors);
    plane.store = store;
    if minted {
        plane.made(&node, node.log_id());
    }
    if let Some(store) = &plane.store {
        if let Err(e) = stop_on_sigterm() {
            refuse(&replica_id, format!("cannot wait for SIGTERM: {e}"));
        }
        let _ = ENDING.set((replica_id.clone(), store.watch()));
        store.each_tick(end_in_time);
    }
    plane.governance = genesis
        .as_ref()
        .map(|genesis| moirai_netstack_governed::log_id(&genesis.session_id()));
    if awaiting_join {
        plane.awaiting_join = Some(plane.gov_ops(&node));
    }
    // Registration, naming, upload, adoption, migration and rebase are the
    // plane's (see `Plane`). No intake guard: `ModelLog::is_enabled` is the
    // structural check. See the header.

    let listener = match (http_listener, http_port) {
        (Some(listener), _) => Some(listener),
        (None, Some(port)) => Some(bind_http(&replica_id, http_bind, port)),
        (None, None) => None,
    };
    let api = listener.map(|listener| {
        HttpApi::start_claiming(
            listener,
            &replica_id,
            node.log_id().clone(),
            REPLY_TIMEOUT,
            claims,
        )
    });

    // Discovery is opt-in. Unset `BOOTNODE_URL` and everything below behaves
    // exactly as it did before phase 1, which is what keeps the existing e2e
    // suite an honest guard rail.
    if let Ok(bootnode_url) = env::var("BOOTNODE_URL")
        && !bootnode_url.is_empty()
    {
        plane.enable_discovery(DiscoveryConfig {
            bootnode_url,
            session: match &genesis {
                Some(genesis) => genesis.session_id().to_string(),
                None => env::var("SESSION_ID").unwrap_or_else(|_| "default".to_string()),
            },
            replica_id: replica_id.clone(),
            advertise_addr: advertise_addr(listen_port),
            interval: Duration::from_secs(
                env::var("RECONCILE_SECS")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(5),
            ),
        });
    }

    // Monitoring is opt-in for the same reason and on the same terms: no
    // `DASHBOARD_URL`, no thread, no outbound request, no delivery trace.
    if let Some(config) = DashboardConfig::from_env(&replica_id) {
        plane.enable_dashboard(config);
        // The trace is thread-local, and delivery happens on this thread.
        moirai_protocol::state::trace::set_enabled(true);
    }

    // Give peers time to start, then connect
    thread::sleep(Duration::from_secs(2));
    node.connect();

    eprintln!(
        "[{}] Running. POST ops to http://localhost:{}/api/op",
        replica_id,
        http_port.unwrap_or(0)
    );

    eprintln!("[{replica_id}] Entering main event loop");
    let code = loop {
        if STOP.load(Ordering::Relaxed) {
            break plane.stop(&mut node);
        }
        if let Some(api) = &api {
            api.serve(&mut node, &mut plane);
        }
        plane.advance_copies(&mut node);
        plane.reconcile_discovered_peers(&mut node);
        plane.resolve_bindings(&node);
        node.poll();
        plane.send_saved(&mut node, Some(Instant::now() + SEND_STEP));
        plane.take_skipped(&mut node);
        plane.join_on_peer_history(&mut node);
        plane.sync_governance(&mut node);
        plane.broadcast_imported(&mut node);
        plane.collect_deliveries();
        plane.report_to_dashboard(&node);
        // The health answer is the library's until then.
        if !WARNED.load(Ordering::Relaxed)
            && !(Plane::data_lost(&node).is_empty() && plane.broken().is_empty())
        {
            WARNED.store(true, Ordering::Relaxed);
        }
        plane.checkpoint(&node, false);
        thread::sleep(Duration::from_millis(10));
    };
    // Closes the links: what was sent leaves first.
    drop(node);
    std::process::exit(code);
}
