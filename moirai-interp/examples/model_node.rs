//! Network node for the interpreted model plane: **one** binary, hosting a
//! model of any metamodel it holds a descriptor for.
//!
//! Runs one replica with peer-to-peer sync (Zenoh by default, TCP under
//! `MOIRAI_TRANSPORT=tcp`) and an HTTP API, hosting one
//! [`ModelLog`] per model it is asked to. Its generated twin,
//! `arachne/generated/json_crdt/examples/network_node.rs`, is the same file
//! for the same `GenericNode`; everything below is written against that one,
//! and the three differences are named where they are.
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
//! - `BOOTNODE_URL`   — unset means no discovery at all
//! - `SESSION_ID`     — session to join, default `default`
//! - `ADVERTISE_ADDR` — `host:port` peers dial, default `$HOSTNAME:<the port
//!   the replication listener holds>`, which is `LISTEN_PORT` unless that is 0
//! - `RECONCILE_SECS` — re-register interval, default `5`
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
//! # Governance
//!
//! Set `GOV_GENESIS` to run this replica under a governance plane (ported from
//! the generated `network_node` at Arachne `97b841a`). Unset or empty, the
//! replica is ungoverned exactly as before, and the governance routes answer
//! 501.
//!
//! - `GOV_GENESIS`     — the session's genesis, one signed operation in the
//!   governance wire shape; its presence is the whole of the switch
//! - `GOV_OPS`         — a JSON array of signed operations, applied at start in
//!   any order (merged, so one that names a later one's predecessor is parked
//!   until it arrives); the roster is pinned at the heads they leave
//! - `MOIRAI_GOV_SEED_FILE` — a file holding this replica's seed as
//!   `gov-mint keygen` writes it (64 lowercase hex characters, optionally one
//!   newline); the key is `ReplicaKeypair::from_seed` of those 32 bytes, so the
//!   principal is the one `keygen` printed. The deployment's way: the operator
//!   mounts the file read-only into this replica alone, and the seed is never
//!   in its environment. A file that cannot be read or is not of that form
//!   stops the process, and its content is never echoed. Set without
//!   `GOV_GENESIS` (unset or blank) it stops the process too, before the file
//!   is read: a replica handed a key is meant to run governed, and starting it
//!   ungoverned would leave its operator believing a gate is standing. The
//!   file's text is read into one buffer allocated at its full size and wiped
//!   when it is dropped, on every path
//! - `MOIRAI_GOV_SEED` — the phrase this replica's key is derived from
//!   (`ReplicaKeypair::from_phrase`); unset, a fresh key is drawn. For rigs and
//!   tests, which must name a principal before it exists; the phrase decides
//!   the private key outright, so it is never a deployment's secret. Setting
//!   both variables is refused
//!
//! A governed replica's id is its key's principal (64 lowercase hex), and
//! `REPLICA_ID` is then only a display name: peers name it by its principal in
//! `PEERS`, and its ports report carries the principal. Its default log starts
//! with itself alone as a bootstrap member: every remote writer signs (note 28
//! section 4.1). A configured governance that cannot be opened stops the
//! process rather than leaving it ungoverned.
//!
//! - `POST /api/governance`           — submit signed governance operations
//! - `GET  /api/governance`           — the read-only governance view
//! - `GET  /api/governance/ops/<hash>` — one operation: present, parked or unknown
//!
//! `MOIRAI_GOV_ADMIN_SEED_FILE` optionally names a private seed file in
//! `gov-mint keygen`'s form for the loopback-only
//! `POST /api/governance/invite|approve|revoke` routes. It is separate from
//! this replica's own key. Group or other permissions and invalid seeds stop
//! startup before ports are reported, as does a seed file configured without
//! `GOV_GENESIS`. Loopback callers are not otherwise authenticated.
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
//! - `POST /api/op`        — submit an operation to the default log
//! - `GET  /api/state`     — query the default log's state
//! - `GET  /api/metamodel` — the first metamodel descriptor, when configured
//! - `GET  /api/metrics`   — causal-stability and log-size counters
//! - `GET  /api/health`    — health check
//! - `GET  /api/peers`     — list connected peers
//! - `POST /api/leave`     — deregister from the bootnode session
//! - `POST /api/pause/<id>`  — simulate disconnection from a peer
//! - `POST /api/resume/<id>` — resume and auto-sync with a peer
//! - `POST /api/pause-all`   — pause all peers
//! - `POST /api/resume-all`  — resume all peers

use std::collections::BTreeSet;
use std::env;
use std::ffi::OsString;
use std::io::Read as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use moirai_interp::migrate::{adapter_refusal, migrate, rebase};
use moirai_interp::network::transfer_header;
use moirai_interp::{ModelLog, ModelOp};
use moirai_network::HashMap;
use moirai_network::any_transport::AnyTransport;
use moirai_network::dashboard::DashboardConfig;
use moirai_network::discovery::DiscoveryConfig;
use moirai_network::generic::{LogReplica, Node, ServedDescriptor};
use moirai_network::governance::key::{SEED_ENV, SEED_FILE_ENV};
use moirai_network::governance::{GenesisCertificate, ReplicaKeypair, SharedPlane, SignedGovOp};
use moirai_network::log_id::LogId;
use moirai_network::transport::TransportError;
use moirai_network::transport_config::{TransportConfig, TransportKind};
use moirai_semantics::{from_descriptor, metamodel_digest};
use serde_json::{Value, json};
use zeroize::Zeroizing;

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
fn adopt_descriptor(replica: &LogReplica<ModelLog>) -> Option<String> {
    replica.state().opened_descriptor().map(str::to_string)
}

/// The descriptor a hosted model is under now, which a rebase changes
/// (SI.14): what the node lists the model under and serves on its metamodel
/// route.
fn descriptor_in_force(replica: &LogReplica<ModelLog>) -> Option<String> {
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
    replica: &LogReplica<ModelLog>,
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
    replica: &LogReplica<ModelLog>,
    descriptor: &ServedDescriptor,
    drops: &[String],
) -> Result<ModelOp, String> {
    rebase(replica.state(), &descriptor.text, drops).map_err(|why| why.to_string())
}

/// How many times the descriptor a hosted model is under has changed:
/// [`ModelLog::descriptor_generation`].
fn descriptor_generation(replica: &LogReplica<ModelLog>) -> u64 {
    replica.state().descriptor_generation()
}

/// The migration status a hosted model reads: [`ModelLog::migration`].
fn migration_status(replica: &LogReplica<ModelLog>) -> Value {
    replica.state().migration()
}

/// This process's governance: the one plane every hosted log reads, and the
/// key this replica is.
struct Governance {
    plane: SharedPlane,
    identity: ReplicaKeypair,
    admin_identity: Option<ReplicaKeypair>,
}

const ADMIN_SEED_FILE_ENV: &str = "MOIRAI_GOV_ADMIN_SEED_FILE";

/// An environment variable set to something other than blanks: Compose passes
/// an unset variable through as `FOO=""`, which must mean ungoverned.
fn non_empty(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

/// Open this process's governance from `GOV_GENESIS`, `GOV_OPS` and
/// `MOIRAI_GOV_SEED`, or answer that it has none. `Err` is a configured
/// governance that could not be opened: the caller stops rather than run
/// ungoverned while its operator believes a gate is standing.
fn governance_from_env() -> Result<Option<Governance>, String> {
    let Some(certificate) = non_empty("GOV_GENESIS") else {
        for name in [SEED_FILE_ENV, ADMIN_SEED_FILE_ENV] {
            if let Some(path) = path_var(name) {
                return Err(format!(
                    "{name} names a seed file ({}) but GOV_GENESIS is unset or blank; \
                     a replica given a key does not start ungoverned",
                    path.display()
                ));
            }
        }
        return Ok(None);
    };
    let genesis: SignedGovOp = serde_json::from_str(&certificate)
        .map_err(|e| format!("GOV_GENESIS is not a signed governance operation: {e}"))?;
    let genesis = GenesisCertificate::from_signed(genesis)
        .map_err(|e| format!("GOV_GENESIS is not a genesis certificate: {e}"))?;
    let plane = SharedPlane::from_genesis(genesis);
    if let Some(ops) = non_empty("GOV_OPS") {
        let ops: Vec<SignedGovOp> = serde_json::from_str(&ops)
            .map_err(|e| format!("GOV_OPS is not a list of signed governance operations: {e}"))?;
        let offered = ops.len();
        let merged = plane.merge(ops);
        if !merged.refused().is_empty() {
            return Err(format!(
                "GOV_OPS carries {} operation(s) this plane refuses outright: a roster \
                 signed against another session, or a second root",
                merged.refused().len()
            ));
        }
        eprintln!(
            "governance: {} of {offered} operation(s) applied, {} parked awaiting predecessors",
            merged.applied().len(),
            plane.pending()
        );
    }
    // The roster this node starts from, pinned before it hosts any traffic.
    let heads = plane.gref().heads().to_vec();
    plane
        .write()
        .pin_roster(&heads)
        .map_err(|e| format!("the configured roster cannot be pinned: {e}"))?;
    let identity = identity_from_env()?;
    let admin_identity = admin_identity_from_env()?;
    Ok(Some(Governance {
        plane,
        identity,
        admin_identity,
    }))
}

/// Read the optional admin key without including seed contents in any error.
/// Check permissions on the same open file whose bytes are decoded.
fn admin_identity_from_env() -> Result<Option<ReplicaKeypair>, String> {
    use std::os::unix::fs::PermissionsExt as _;

    let Some(path) = path_var(ADMIN_SEED_FILE_ENV) else {
        return Ok(None);
    };
    let read = || -> std::io::Result<Zeroizing<Vec<u8>>> {
        let file = std::fs::File::open(&path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "admin seed must be a private regular file (mode 0600)",
            ));
        }
        read_seed(file)
    };
    let bytes = read().map_err(|e| {
        format!(
            "{ADMIN_SEED_FILE_ENV}: the seed file {} cannot be read: {e}",
            path.display()
        )
    })?;
    let seed = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
    std::str::from_utf8(seed)
        .ok()
        .and_then(ReplicaKeypair::from_seed_hex)
        .map(Some)
        .ok_or_else(|| {
            format!("{ADMIN_SEED_FILE_ENV}: expected 64 lowercase hex characters and at most one newline")
        })
}

/// This replica's key: from the seed file `MOIRAI_GOV_SEED_FILE` names, else
/// as `ReplicaKeypair::from_env_or_generate` draws it. No error names the
/// file's content, only its path.
fn identity_from_env() -> Result<ReplicaKeypair, String> {
    let Some(path) = path_var(SEED_FILE_ENV) else {
        return ReplicaKeypair::from_env_or_generate()
            .map_err(|e| format!("this replica has no signing identity: {e}"));
    };
    if non_empty(SEED_ENV).is_some() {
        return Err(format!(
            "both {SEED_FILE_ENV} and {SEED_ENV} are set; a replica has one key"
        ));
    }
    let bytes = read_seed_file(&path).map_err(|e| {
        format!(
            "{SEED_FILE_ENV}: the seed file {} cannot be read: {}",
            path.display(),
            e.kind()
        )
    })?;
    let seed = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
    std::str::from_utf8(seed)
        .ok()
        .and_then(ReplicaKeypair::from_seed_hex)
        .ok_or_else(|| {
            format!(
                "{SEED_FILE_ENV}: the seed file {} does not hold 64 lowercase hex characters \
             and at most one newline",
                path.display()
            )
        })
}

/// The most bytes read from a seed file: 64 characters and one newline, and
/// one more, so that a longer file is seen to be longer and refused.
const SEED_FILE_READ: usize = 67;

/// The first [`SEED_FILE_READ`] bytes of the seed file at `path`, read
/// straight into one heap buffer allocated at its full size and never grown,
/// so no reallocation hands a block holding part of the text back to the
/// allocator; the buffer is wiped when it is dropped, whatever the caller
/// makes of its content. `std::fs::read_to_string` would do neither: its
/// buffer grows, and on a file that is not UTF-8 it frees what it read.
fn read_seed_file(path: &Path) -> std::io::Result<Zeroizing<Vec<u8>>> {
    read_seed(std::fs::File::open(path)?)
}

fn read_seed(mut file: std::fs::File) -> std::io::Result<Zeroizing<Vec<u8>>> {
    let mut buffer = Zeroizing::new(vec![0u8; SEED_FILE_READ]);
    let mut len = 0;
    while len < buffer.len() {
        match file.read(&mut buffer[len..]) {
            Ok(0) => break,
            Ok(read) => len += read,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    // Shortening keeps the allocation, and the wipe covers its whole capacity.
    buffer.truncate(len);
    Ok(buffer)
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

/// The log's bootstrap members, this node first. A governed log's only
/// bootstrap member is this replica: every remote writer signs (note 28
/// section 4.1). The peers stay addresses of the transport, on TCP and on
/// Zenoh alike, and never become members of a governed log.
fn bootstrap_members(mut members: Vec<String>, governed: bool) -> Vec<String> {
    if governed {
        members.truncate(1);
    }
    members
}

/// What the transport set-up hands the rest of `main`.
struct Started {
    node: Node<ModelLog>,
    listen_port: u16,
    http_listener: Option<TcpListener>,
    http_port: Option<u16>,
}

/// The transport under `MOIRAI_TRANSPORT=zenoh`, or the end of the process
/// with a message naming the port the session could not open on.
fn zenoh_or_exit(
    replica_id: &str,
    listen_port: u16,
    opened: Result<AnyTransport<ModelOp>, TransportError>,
) -> AnyTransport<ModelOp> {
    opened.unwrap_or_else(|err| {
        eprintln!(
            "[{replica_id}] cannot open the Zenoh session listening on port {listen_port}: {err}"
        );
        std::process::exit(1);
    })
}

/// What the Zenoh set-up hands `main`: the open session, the members the
/// peers name (this node first), and the ports as for [`Started`].
struct ZenohStarted {
    transport: AnyTransport<ModelOp>,
    members: Vec<String>,
    listen_port: u16,
    http_listener: Option<TcpListener>,
    http_port: Option<u16>,
}

/// The Zenoh session, which binds the replication port itself, and the
/// members its peers name; `main` builds the node on it.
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
fn start_zenoh(
    replica_id: &str,
    listen_port: u16,
    http_bind: IpAddr,
    http_port: Option<u16>,
    ports_file: Option<&Path>,
    peers_file: Option<&Path>,
) -> ZenohStarted {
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
    ZenohStarted {
        transport,
        members,
        listen_port,
        http_listener,
        http_port,
    }
}

static HISTORY_STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(unix)]
fn history_stop_handler() -> std::io::Result<()> {
    use std::sync::atomic::Ordering;
    extern "C" fn stop(_: std::ffi::c_int) {
        HISTORY_STOP.store(true, Ordering::Relaxed);
    }
    unsafe extern "C" {
        fn signal(signum: std::ffi::c_int, handler: extern "C" fn(std::ffi::c_int)) -> usize;
    }
    // SAFETY: SIGTERM (15 on Unix) installs a process-lifetime C handler.
    // The handler performs only a lock-free atomic store; all file I/O is
    // done by the event loop after it observes the flag. No key is touched.
    if unsafe { signal(15, stop) } == usize::MAX {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(unix))]
fn history_stop_handler() -> std::io::Result<()> {
    Err(std::io::Error::other(
        "history SIGTERM capture requires Unix",
    ))
}

fn main() {
    let replica_id = env::var("REPLICA_ID").unwrap_or_else(|_| "replica-a".to_string());
    if let Err(error) = moirai_protocol::replica::validate_replica_id(&replica_id) {
        eprintln!("Invalid REPLICA_ID: {error}");
        std::process::exit(1);
    }
    let governance = governance_from_env().unwrap_or_else(|why| {
        eprintln!("[{replica_id}] {why}");
        std::process::exit(1);
    });
    // Under a plane the id is the key's principal, and `REPLICA_ID` a name.
    let replica_id = match &governance {
        Some(governance) => {
            let principal = governance.identity.public().display_id();
            eprintln!("[{replica_id}] governed: this replica is principal {principal}");
            principal
        }
        None => replica_id,
    };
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
    let minted_default = env::var("LOG_ID").is_err();
    let log_id = match env::var("LOG_ID") {
        Ok(raw) => LogId::parse(&raw).unwrap_or_else(|err| {
            eprintln!("[{replica_id}] invalid LOG_ID `{raw}`: {err}");
            std::process::exit(1);
        }),
        Err(_) => {
            let id = LogId::generate();
            eprintln!("[{replica_id}] log id: {id}");
            id
        }
    };

    // Which transport the node runs on decides how its replication port is
    // bound; a variable the transport refuses ends the process here, naming
    // it, before anything is bound.
    let kind = TransportConfig::from_env()
        .unwrap_or_else(|err| {
            eprintln!("[{replica_id}] {err}");
            std::process::exit(1);
        })
        .kind();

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
            let members = bootstrap_members(members, governance.is_some());
            let node = Node::<ModelLog>::with_listener_and_log_id(
                replica_id.clone(),
                &member_refs(&members),
                listener,
                addresses,
                log_id,
            );
            Started {
                node,
                listen_port,
                http_listener,
                http_port,
            }
        }
        TransportKind::Zenoh => {
            let ZenohStarted {
                transport,
                members,
                listen_port,
                http_listener,
                http_port,
            } = start_zenoh(
                &replica_id,
                listen_port,
                http_bind,
                http_port,
                ports_file.as_deref(),
                peers_file.as_deref(),
            );
            let members = bootstrap_members(members, governance.is_some());
            let node = Node::<ModelLog>::with_transport_and_log_id(
                replica_id.clone(),
                &member_refs(&members),
                transport,
                log_id,
            );
            Started {
                node,
                listen_port,
                http_listener,
                http_port,
            }
        }
    };

    node.enable_state_query();
    node.enable_state_transfer();
    // The JSON CRDT's own header hook (DT.14): a governed joiner reads a
    // transferred log's id, rules digest and table through it (note 28
    // section 3.6 step 9), and a governed donor names its rules digest by it.
    node.enable_transfer_header(transfer_header);

    // Before the HTTP port and the first connect, so that no request and no
    // frame is ever served ungoverned on a governed node.
    if let Some(governance) = &governance {
        node.subscribe_to_plane(governance.plane.clone(), Some(governance.identity.clone()));
        if let Some(admin) = &governance.admin_identity {
            node.set_governance_admin_key(admin.clone());
        }
    }
    let history_dir = env::var("MOIRAI_HISTORY_DIR")
        .ok()
        .filter(|dir| !dir.trim().is_empty());
    let capture_on = governance.is_some() && history_dir.is_some();
    if let (true, Some(dir)) = (capture_on, history_dir) {
        node.enable_history(PathBuf::from(dir), minted_default)
            .and_then(|()| history_stop_handler())
            .unwrap_or_else(|err| {
                eprintln!("[{replica_id}] cannot enable history capture: {err}");
                std::process::exit(1);
            });
    }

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
    node.serve_metamodels(descriptors);
    node.enable_registration(descriptor_key, install_ops);
    // A created model's id carries its metamodel's package: `<hex>_simpleuml`.
    node.enable_model_naming(model_name);
    // Decision D8: a descriptor this node was never started with is described
    // by the same function that read the ones on disk, and served from the
    // moment the event loop takes the command.
    node.enable_metamodel_upload(describe_descriptor);
    // The in-band half of the same decision: a model joined under a metamodel
    // this node holds no descriptor for is hosted anyway, and the descriptor
    // its first operation carries is served from the moment it lands. Needs
    // the upload hook above, because that is what re-derives the digest.
    node.enable_descriptor_adoption(adopt_descriptor);
    // SI.12: copy-migration to a revised descriptor this node serves.
    // A cut, or a link in the plan's own-event form, is refused from every
    // adapter: only `POST /api/model/{id}/migrate` writes them.
    node.enable_migration(migrate_model, migration_status, adapter_refusal);
    node.enable_rebase(rebase_model, descriptor_generation, descriptor_in_force);
    // No `enable_op_guard`: `ModelLog::is_enabled` is the structural check.
    // See the header.

    match (http_listener, http_port) {
        (Some(listener), _) => node.start_http_on(listener),
        (None, Some(port)) => node.start_http_on(bind_http(&replica_id, http_bind, port)),
        (None, None) => {}
    }

    // Discovery is opt-in. Unset `BOOTNODE_URL` and everything below behaves
    // exactly as it did before phase 1, which is what keeps the existing e2e
    // suite an honest guard rail.
    if let Ok(bootnode_url) = env::var("BOOTNODE_URL")
        && !bootnode_url.is_empty()
    {
        node.enable_discovery(DiscoveryConfig {
            bootnode_url,
            session: env::var("SESSION_ID").unwrap_or_else(|_| "default".to_string()),
            replica_id: replica_id.clone(),
            advertise_addr: advertise_addr(listen_port),
            interval: Duration::from_secs(
                env::var("RECONCILE_SECS")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(5),
            ),
            membership: node.membership_identity(),
        });
    }

    // Monitoring is opt-in for the same reason and on the same terms: no
    // `DASHBOARD_URL`, no thread, no outbound request, no delivery trace.
    if let Some(config) = DashboardConfig::from_env(&replica_id) {
        node.enable_dashboard(config);
    }

    // Give peers time to start, then connect
    thread::sleep(Duration::from_secs(2));
    node.connect();

    eprintln!(
        "[{}] Running. POST ops to http://localhost:{}/api/op",
        replica_id,
        http_port.unwrap_or(0)
    );

    if capture_on {
        node.run_until(&HISTORY_STOP);
    } else {
        node.run();
    }
}
