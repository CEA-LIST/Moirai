//! DT.15 oracle: dt-xavier's writer (vault `spec/items/DT.15.md`, F1).
//!
//! Not under test. Under R1m-f-p an honest dt-xavier `model_node` pins its
//! roster and refuses its own first write until an issue witness counts it,
//! and nothing ever counts dt-xavier (note 30 section 2.1, C3), so the
//! members' admission check is reached only by a writer without that guard.
//! This is that writer: the same `GenericNode<ModelLog>` hosting the same JSON
//! CRDT model, signing as K_xavier through a plane built from the session's
//! genesis and roster, with the roster not pinned, as DT.13's
//! `signing_stranger` and DT.14's stranger; started by the DT.15 scenario
//! inside a container of the governed image on `detune_stack`.
//!
//! A test target of its own with no harness and no process spawning, so the
//! binary needs nothing of the host's C library newer than the image's
//! (bookworm, glibc 2.36): a test harness links `std::process`, whose
//! `pidfd_spawnp` needs glibc 2.39. Without `DT15_XAVIER_WRITER` it exits 0 at
//! once, so `cargo test -p moirai-interp --features network` runs it as an
//! empty target.
//!
//! What it reads, as `model_node` does: `GOV_GENESIS` and `GOV_OPS` (a plane it
//! never pins); `DT15_SEED_FILE` (64 lowercase hex characters, as
//! `gov-mint keygen` writes; its key's principal is then the writer's id);
//! `LOG_ID` (the default log); `DT15_F1` (the model it hosts, taken by delta
//! sync, no state transfer); `BOOTNODE_URL`, `SESSION_ID` and `ADVERTISE_ADDR`
//! (discovery, so a member it cannot dial is reached through the relay).
//! HTTP on 0.0.0.0:8081, replication on 0.0.0.0:9001. Without `GOV_GENESIS`
//! it is ungoverned under `DT15_XAVIER_ID` (a control arm). It prints its
//! principal, never its seed.

#[cfg(feature = "network")]
fn main() {
    if std::env::var("DT15_XAVIER_WRITER").is_err() {
        return;
    }
    writer::run();
}

#[cfg(not(feature = "network"))]
fn main() {}

#[cfg(feature = "network")]
mod writer {
    use std::{fmt::Display, fs, net::TcpListener, thread, time::Duration};

    use moirai_interp::ModelLog;
    use moirai_network::discovery::DiscoveryConfig;
    use moirai_network::generic::Node;
    use moirai_network::governance::{
        GenesisCertificate, ReplicaKeypair, SharedPlane, SignedGovOp,
    };
    use moirai_protocol::log_id::LogId;

    fn bail(why: impl Display) -> ! {
        eprintln!("[dt15 writer] {why}");
        std::process::exit(2)
    }

    fn var(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    fn is_hex64(text: &str) -> bool {
        text.len() == 64
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }

    /// The key of a seed file as `gov-mint keygen` writes it; any other
    /// content ends the process without echoing it.
    fn key_from_seed_file(path: &str) -> ReplicaKeypair {
        let text =
            fs::read_to_string(path).unwrap_or_else(|_| bail("the seed file cannot be read"));
        let text = text.trim();
        if !is_hex64(text) {
            bail("the seed file does not hold 64 lowercase hex characters");
        }
        let mut seed = [0u8; 32];
        for (i, byte) in seed.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16)
                .unwrap_or_else(|_| bail("the seed file is not hex"));
        }
        ReplicaKeypair::from_seed(&seed)
    }

    pub fn run() -> ! {
        let governed = var("GOV_GENESIS").is_some();
        let mut plane_key: Option<(SharedPlane, ReplicaKeypair)> = None;
        let replica_id = if governed {
            let genesis: SignedGovOp = serde_json::from_str(&var("GOV_GENESIS").unwrap())
                .unwrap_or_else(|e| bail(format!("GOV_GENESIS: {e}")));
            let genesis = GenesisCertificate::from_signed(genesis)
                .unwrap_or_else(|e| bail(format!("GOV_GENESIS: {e}")));
            let plane = SharedPlane::from_genesis(genesis);
            let ops: Vec<SignedGovOp> =
                serde_json::from_str(&var("GOV_OPS").unwrap_or_else(|| "[]".into()))
                    .unwrap_or_else(|e| bail(format!("GOV_OPS: {e}")));
            let merged = plane.merge(ops);
            if !merged.refused().is_empty() {
                bail("GOV_OPS carries refused operations");
            }
            let path = var("DT15_SEED_FILE").unwrap_or_else(|| bail("no DT15_SEED_FILE"));
            let identity = key_from_seed_file(&path);
            let id = identity.public().display_id();
            plane_key = Some((plane, identity));
            id
        } else {
            var("DT15_XAVIER_ID").unwrap_or_else(|| bail("no DT15_XAVIER_ID"))
        };
        eprintln!("[dt15 writer] principal {replica_id}; governed {governed}; roster not pinned");
        let listener = TcpListener::bind("0.0.0.0:9001").unwrap_or_else(|e| bail(e));
        let http = TcpListener::bind("0.0.0.0:8081").unwrap_or_else(|e| bail(e));
        let log_id = LogId::parse(&var("LOG_ID").unwrap_or_else(|| bail("no LOG_ID")))
            .unwrap_or_else(|e| bail(format!("LOG_ID: {e}")));
        let members = [replica_id.as_str()];
        let mut node = Node::<ModelLog>::with_listener_and_log_id(
            replica_id.clone(),
            &members,
            listener,
            Default::default(),
            log_id,
        );
        node.enable_state_query();
        if let Some((plane, identity)) = plane_key {
            node.subscribe_to_plane(plane, Some(identity));
        }
        node.start_http_on(http);
        let f1 = LogId::parse(&var("DT15_F1").unwrap_or_else(|| bail("no DT15_F1")))
            .unwrap_or_else(|e| bail(format!("DT15_F1: {e}")));
        node.host_log(f1.clone())
            .unwrap_or_else(|e| bail(format!("hosting F1: {e}")));
        let bootnode_url = var("BOOTNODE_URL").unwrap_or_else(|| bail("no BOOTNODE_URL"));
        let membership = node.membership_identity();
        node.enable_discovery(DiscoveryConfig {
            bootnode_url,
            session: var("SESSION_ID").unwrap_or_else(|| "detune".into()),
            replica_id: replica_id.clone(),
            advertise_addr: var("ADVERTISE_ADDR").unwrap_or_else(|| "dt-xavier:9001".into()),
            interval: Duration::from_secs(5),
            membership,
        });
        eprintln!("[dt15 writer] {replica_id} hosts {f1}; registering and dialling");
        thread::sleep(Duration::from_secs(2));
        node.connect();
        node.run();
        bail("the event loop returned")
    }
}
