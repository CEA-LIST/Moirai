//! NW.20, P6 run Z (vault `spec/items/NW.20.md`, section 6): dt-xavier's
//! writer for DT.15's router twin, a copy of DT.15's writer
//! (`dt15_xavier_writer.rs`, not under test either) with its discovery taken
//! out: under Zenoh a node finds its peers through the router, not a
//! bootnode, and refuses `BOOTNODE_URL`. Everything else is DT.15's writer
//! line for line: the same `GenericNode<ModelLog>` hosting the same model,
//! signing as K_xavier through a plane it never pins, HTTP on 0.0.0.0:8081
//! and replication on 0.0.0.0:9001. Its transport is what its environment
//! says, read by the library as a node's constructor reads it: the twin
//! gives it `ZENOH_ROUTER` and `SESSION_ID` and leaves `MOIRAI_TRANSPORT`
//! unset, so it runs on the default.
//!
//! No harness, for DT.15's writer's reason (bookworm's glibc 2.36). Without
//! `NW20_XAVIER_WRITER` it exits 0 at once. It prints its principal, never
//! its seed.

#[cfg(feature = "network")]
fn main() {
    if std::env::var("NW20_XAVIER_WRITER").is_err() {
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
    use moirai_network::generic::Node;
    use moirai_network::governance::{
        GenesisCertificate, ReplicaKeypair, SharedPlane, SignedGovOp,
    };
    use moirai_protocol::log_id::LogId;

    fn bail(why: impl Display) -> ! {
        eprintln!("[nw20 writer] {why}");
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
        eprintln!("[nw20 writer] principal {replica_id}; governed {governed}; roster not pinned");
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
        if var("BOOTNODE_URL").is_some() {
            bail("BOOTNODE_URL is set; this writer has no bootnode discovery");
        }
        eprintln!("[nw20 writer] {replica_id} hosts {f1}; connecting");
        thread::sleep(Duration::from_secs(2));
        node.connect();
        node.run();
        bail("the event loop returned")
    }
}
