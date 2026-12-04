//! Offline receiver-attested history verification (note 28, revision 3, §5.7).
//! Reads only explicit CLI inputs; never starts a node or loads node configuration.

#[path = "audit_replay/format.rs"]
mod format;

use std::{collections::BTreeMap, fs, process::ExitCode};

use moirai_audit::{
    history::{chain_start, line},
    version::{hex, payload_v1, rules_digest, version_digest},
};
use moirai_governance::{
    GenesisCertificate, GovDag, Principal, PublicKey, Role, Signature, SignedGovOp,
    seam::hash::Hash,
};
use moirai_interp::{ModelLog, ModelOp, eval};
use moirai_protocol::{
    broadcast::internalizer::Interner,
    clock::version_vector::Version,
    event::{Event, id::EventId, lamport::Lamport},
    replica::ReplicaId,
    state::{effect_context::EffectContext, log::IsLog},
};
use serde::{Deserialize, Serialize};

use format::{Admission, Bytes32, Checkpoint, Issue, Preimage, Record, sha, unhex};

// The branch's R1m-f-p rule: remote work waits for approval and is judged
// at the receiver's cut when delivered. Local issue never asks the gate.
const ADMISSION_RULE: &str = "R1m-f-p: signed remote writer at receiver heads; local ungated";

enum Error {
    Check(u8, String),
    Input(String),
}
type Result<T> = std::result::Result<T, Error>;
fn check(step: u8, code: &str) -> Error {
    Error::Check(step, code.to_owned())
}
fn at(step: u8, code: &str, index: u64) -> Error {
    check(step, &format!("{code} at {index}"))
}

struct Args {
    values: BTreeMap<String, String>,
    pin: Bytes32,
    recorder: Bytes32,
    genesis: Bytes32,
}
impl Args {
    fn parse() -> Result<Self> {
        let mut values = BTreeMap::new();
        let mut args = std::env::args().skip(1);
        while let Some(key) = args.next() {
            if ![
                "--records",
                "--checkpoint",
                "--signature",
                "--pin",
                "--log-id",
                "--recorder",
                "--genesis",
                "--steps",
                "--governance",
                "--rules",
                "--served",
                "--producer-revision",
                "--replayer-revision",
                "--report",
            ]
            .contains(&key.as_str())
            {
                return Err(Error::Input(format!("unknown option {key}")));
            }
            let value = args
                .next()
                .filter(|s| !s.starts_with("--"))
                .ok_or_else(|| Error::Input(format!("missing value for {key}")))?;
            if values.insert(key.clone(), value).is_some() {
                return Err(Error::Input(format!("duplicate option {key}")));
            }
        }
        values
            .entry("--steps".to_owned())
            .or_insert_with(|| "1-13".to_owned());
        if !matches!(values["--steps"].as_str(), "1-13" | "1-9,12") {
            return Err(Error::Input("--steps must be 1-13 or 1-9,12".to_owned()));
        }
        let mut required = vec![
            "--records",
            "--checkpoint",
            "--signature",
            "--pin",
            "--log-id",
            "--recorder",
            "--genesis",
            "--producer-revision",
            "--replayer-revision",
            "--report",
        ];
        if values["--steps"] == "1-13" {
            required.extend(["--governance", "--rules", "--served"]);
        }
        for key in required {
            if !values.contains_key(key) {
                return Err(Error::Input(format!("missing {key}")));
            }
        }
        let pin =
            unhex(&values["--pin"]).map_err(|_| Error::Input("--pin must be 64 hex".to_owned()))?;
        let recorder = unhex(&values["--recorder"])
            .map_err(|_| Error::Input("--recorder must be 64 hex".to_owned()))?;
        let genesis = unhex(&values["--genesis"])
            .map_err(|_| Error::Input("--genesis must be 64 hex".to_owned()))?;
        Ok(Self {
            values,
            pin,
            recorder,
            genesis,
        })
    }
    fn get(&self, key: &str) -> &str {
        &self.values[key]
    }
    fn full(&self) -> bool {
        self.get("--steps") == "1-13"
    }
    fn read(&self, key: &str) -> Result<Vec<u8>> {
        fs::read(self.get(key))
            .map_err(|e| Error::Input(format!("cannot read {key} {}: {e}", self.get(key))))
    }
}

#[derive(Serialize)]
struct Local {
    index: u64,
    gate_asked: bool,
    author_writer_at_heads: bool,
}
#[derive(Serialize)]
struct Report<'a> {
    verdict: &'static str,
    step: Option<u8>,
    code: Option<String>,
    steps: &'a str,
    records: usize,
    producer_revision: &'a str,
    replayer_revision: &'a str,
    admission_rule: &'static str,
    local: Vec<Local>,
    checkpoint_sha256: Option<String>,
    replayed_export_sha256: Option<String>,
}

fn verifies(author: &Bytes32, bytes: &[u8], signature: &[u8]) -> bool {
    let Ok(signature) = <&[u8; 64]>::try_from(signature) else {
        return false;
    };
    PublicKey::from_bytes(author, "audit history")
        .is_ok_and(|key| key.verify(bytes, &Signature::from_bytes(signature)))
}
fn hashes(values: &[Bytes32]) -> Vec<Hash> {
    values.iter().copied().map(Hash::from_bytes).collect()
}

fn audit(args: &Args, report: &mut Report<'_>) -> Result<()> {
    // 1-5: select the checkpoint independently before interpreting its fields.
    let cp_bytes = args.read("--checkpoint")?;
    report.checkpoint_sha256 = Some(hex(&sha(&cp_bytes)));
    if sha(&cp_bytes) != args.pin {
        return Err(check(1, "checkpoint-not-selected"));
    }
    let cp = Checkpoint::parse(&cp_bytes).map_err(|_| check(2, "checkpoint-malformed"))?;
    if cp.log_id != args.get("--log-id") || cp.recorder != args.recorder {
        return Err(check(3, "checkpoint-context"));
    }
    if !verifies(&cp.recorder, &cp_bytes, &args.read("--signature")?) {
        return Err(check(4, "checkpoint-signature"));
    }
    if cp.context.session != args.genesis {
        return Err(check(5, "session-mismatch"));
    }

    // 6: decode the entire file before checking range or any chain link.
    let file = args.read("--records")?;
    if !file.is_empty() && !file.ends_with(b"\n") {
        return Err(check(6, "record-unreadable"));
    }
    let mut records = Vec::new();
    for (i, line) in file.split_inclusive(|b| *b == b'\n').enumerate() {
        let record = Record::parse(line).map_err(|_| at(6, "record-unreadable", i as u64 + 1))?;
        records.push(record);
        report.records = records.len();
    }

    // 7: no missing, duplicated, reordered or unverified tail indices.
    if records.len() as u64 != cp.last
        || records
            .iter()
            .enumerate()
            .any(|(i, r)| r.index != i as u64 + 1)
    {
        return Err(check(7, "range-mismatch"));
    }

    // 8: each link as the writer makes it, from the link before.
    let mut link = chain_start(&cp.log_id, &cp.recorder);
    for r in &records {
        // Note 28 hashes the stored op_digest into R(i); line() hashes the preimage, so a
        // stored digest that differs breaks the chain here, as it does in note 28's script.
        // shortcut: a re-chained wrong digest (H1s) reads chain-mismatch, not step 9's
        // digest-mismatch; exact once moirai_audit can encode R(i) from a given digest.
        if r.op_digest != sha(&r.preimage) {
            return Err(at(8, "chain-mismatch", r.index));
        }
        (_, link) = line(&r.log_id, r.index, &link, &r.entry())
            .map_err(|_| at(8, "chain-mismatch", r.index))?;
        if link != r.link {
            return Err(at(8, "chain-mismatch", r.index));
        }
    }
    if link != cp.head {
        return Err(check(8, "chain-mismatch at final head"));
    }

    // 9: verify exact signing bytes before interpreting the operation JSON.
    let mut preimages = Vec::new();
    for r in &records {
        let reject = |code| at(9, code, r.index);
        if !matches!(
            (r.issue, r.admission),
            (Issue::Remote, Admission::GateAdmit) | (Issue::Local, Admission::LocalUngated)
        ) {
            return Err(reject("unsupported-admission"));
        }
        if r.log_id != cp.log_id {
            return Err(reject("log-binding"));
        }
        let pre = Preimage::parse(&r.preimage).map_err(|_| reject("preimage-domain"))?;
        if pre.log_id != cp.log_id {
            return Err(reject("log-binding"));
        }
        if !verifies(&r.author, &r.preimage, &r.signature) {
            return Err(reject("signature"));
        }
        if pre.origin != hex(&r.author) {
            return Err(reject("origin-mismatch"));
        }
        if (r.issue == Issue::Local) != (r.author == cp.recorder) {
            return Err(reject("issue-origin-mismatch"));
        }
        preimages.push(pre);
    }

    if args.full() {
        // 10: checked SignedGovOp deserialization verifies EVERY signature;
        // topological insertion validates the whole export, in any file order.
        let dag = governance(
            &args.read("--governance")?,
            &args.genesis,
            &cp.context.gov_heads,
        )?;

        // 11: the final checkpoint heads must never substitute for this cut.
        for (r, pre) in records.iter().zip(&preimages) {
            let reject = |code| at(11, code, r.index);
            let heads = hashes(&r.receiver_heads);
            let cut = dag
                .cut(&heads)
                .map_err(|_| reject("receiver-head-unknown"))?;
            if r.issue == Issue::Remote
                && pre
                    .gref
                    .iter()
                    .any(|h| !cut.contains(&Hash::from_bytes(*h)))
            {
                return Err(reject("gref-not-in-cut"));
            }
            let view = dag.fold(&heads).map_err(|_| check(10, "dag-invalid"))?;
            let writer = Principal::from_display_id(&hex(&r.author)).is_some_and(|author| {
                matches!(view.role_of(&author), Some(Role::Admin | Role::Member))
            });
            if r.issue == Issue::Local {
                report.local.push(Local {
                    index: r.index,
                    gate_asked: false,
                    author_writer_at_heads: writer,
                });
                if !writer {
                    return Err(reject("local-author-not-writer"));
                }
            } else if !writer {
                return Err(reject("not-admitted"));
            }
        }
    }

    // 12: all three conjuncts are independent; only advance after checking.
    let mut delivered = BTreeMap::<String, u64>::new();
    for (r, pre) in records.iter().zip(&preimages) {
        let own = pre.version.get(&pre.origin).copied().unwrap_or(0);
        if pre.sequence != own {
            return Err(at(12, "sequence-mismatch", r.index));
        }
        if delivered
            .get(&pre.origin)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            != Some(own)
            || pre
                .version
                .iter()
                .any(|(id, n)| id != &pre.origin && *n > delivered.get(id).copied().unwrap_or(0))
        {
            return Err(at(12, "causal-gap", r.index));
        }
        delivered.insert(pre.origin.clone(), own);
    }

    // 13: build and hash the replayed export, independently of --served.
    if args.full() {
        let rules = args.read("--rules")?;
        let served = args.read("--served")?;
        let reject = || check(13, "replay-mismatch");
        let export = replay(&cp, &preimages, &rules).map_err(|_| reject())?;
        report.replayed_export_sha256 = Some(hex(&sha(&export)));
        let frontier: Vec<(String, u64)> = delivered.into_iter().collect();
        let expected: Vec<_> = cp
            .context
            .frontier
            .iter()
            .map(|(k, n)| (hex(k), *n))
            .collect();
        let payload = payload_v1(
            &cp.log_id,
            &hex(&cp.context.rules_digest),
            &export,
            &frontier,
            &hex(&cp.context.session),
        )
        .map_err(|_| reject())?;
        if export != served
            || frontier != expected
            || version_digest(&payload) != hex(&cp.context.version_digest)
        {
            return Err(reject());
        }
    }
    Ok(())
}

fn governance(bytes: &[u8], genesis: &Bytes32, heads: &[Bytes32]) -> Result<GovDag> {
    #[derive(Deserialize)]
    struct Export {
        ops: Vec<SignedGovOp>,
    }
    let export: Export = serde_json::from_slice(bytes).map_err(|_| check(10, "dag-invalid"))?;
    let mut ops: BTreeMap<_, _> = export.ops.into_iter().map(|op| (*op.hash(), op)).collect();
    let roots: Vec<_> = ops
        .values()
        .filter(|op| op.predecessors().is_empty())
        .collect();
    if roots.len() != 1 || roots[0].hash().as_bytes() != genesis || !roots[0].op().is_genesis() {
        return Err(check(10, "genesis-mismatch"));
    }
    let root =
        GenesisCertificate::from_signed(roots[0].clone()).map_err(|_| check(10, "dag-invalid"))?;
    let root_hash = *root.signed().hash();
    let mut dag = GovDag::from_genesis(root);
    ops.remove(&root_hash);
    while !ops.is_empty() {
        let ready: Vec<_> = ops
            .iter()
            .filter(|(_, op)| op.predecessors().iter().all(|h| dag.contains(h)))
            .map(|(h, _)| *h)
            .collect();
        if ready.is_empty() {
            return Err(check(10, "dag-invalid"));
        }
        for hash in ready {
            let op = ops.remove(&hash).ok_or_else(|| check(10, "dag-invalid"))?;
            dag.insert(op).map_err(|_| check(10, "dag-invalid"))?;
        }
    }
    if heads.iter().any(|h| !dag.contains(&Hash::from_bytes(*h))) {
        return Err(check(10, "head-unknown"));
    }
    Ok(dag)
}

fn replay(
    cp: &Checkpoint,
    preimages: &[Preimage],
    rules: &[u8],
) -> std::result::Result<Vec<u8>, ()> {
    if rules_digest(rules).as_deref() != Some(hex(&cp.context.rules_digest).as_str()) {
        return Err(());
    }
    let descriptor: serde_json::Value = serde_json::from_slice(rules).map_err(|_| ())?;
    let semantics = moirai_semantics::from_descriptor(&descriptor).map_err(|_| ())?;
    let mut interner = Interner::new();
    for pre in preimages {
        interner.intern(&ReplicaId::from(pre.origin.as_str()));
        for id in pre.version.keys() {
            interner.intern(&ReplicaId::from(id.as_str()));
        }
    }
    let mut log = ModelLog::default();
    for pre in preimages {
        let origin = interner
            .get(&ReplicaId::from(pre.origin.as_str()))
            .ok_or(())?;
        let mut version = Version::new(origin, interner.resolver());
        for (id, n) in &pre.version {
            version.set_by_idx(
                interner.get(&ReplicaId::from(id.as_str())).ok_or(())?,
                usize::try_from(*n).map_err(|_| ())?,
            );
        }
        let op: ModelOp = serde_json::from_slice(&pre.op).map_err(|_| ())?;
        if let ModelOp::Install {
            model_id,
            metamodel_id,
            descriptor: installed,
        } = &op
        {
            let installed: serde_json::Value = serde_json::from_str(installed).map_err(|_| ())?;
            if model_id != &cp.log_id
                || metamodel_id != &hex(&cp.context.rules_digest)
                || installed != descriptor
            {
                return Err(());
            }
        }
        let event = Event::new(
            EventId::new(
                origin,
                usize::try_from(pre.sequence).map_err(|_| ())?,
                interner.resolver(),
            ),
            Lamport::new(usize::try_from(pre.lamport).map_err(|_| ())?),
            op,
            version,
        );
        log.effect(event, &mut EffectContext::root("root", None));
        if log.unresolved() != 0 {
            return Err(());
        }
    }
    if log
        .semantics()
        .is_none_or(|installed| **installed != semantics)
    {
        return Err(());
    }
    Ok(eval::read(&semantics, log.root()).to_string().into_bytes())
}

fn run() -> Result<u8> {
    let args = Args::parse()?;
    let mut report = Report {
        verdict: "pass",
        step: None,
        code: None,
        steps: args.get("--steps"),
        records: 0,
        producer_revision: args.get("--producer-revision"),
        replayer_revision: args.get("--replayer-revision"),
        admission_rule: ADMISSION_RULE,
        local: Vec::new(),
        checkpoint_sha256: None,
        replayed_export_sha256: None,
    };
    let result = audit(&args, &mut report);
    match &result {
        Ok(()) => {}
        Err(Error::Check(step, code)) => {
            report.verdict = "fail";
            report.step = Some(*step);
            report.code = Some(code.clone());
        }
        Err(Error::Input(why)) => {
            report.verdict = "fail";
            report.code = Some(why.clone());
        }
    }
    let json = serde_json::to_vec_pretty(&report)
        .map_err(|e| Error::Input(format!("cannot encode report: {e}")))?;
    fs::write(args.get("--report"), json)
        .map_err(|e| Error::Input(format!("cannot write --report: {e}")))?;
    match result {
        Ok(()) => {
            println!("AUDIT-REPLAY: PASS steps {}", args.get("--steps"));
            Ok(0)
        }
        Err(error) => Err(error),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code),
        Err(Error::Check(step, code)) => {
            println!("AUDIT-REPLAY: FAIL step {step} {code}");
            ExitCode::from(1)
        }
        Err(Error::Input(why)) => {
            println!("AUDIT-REPLAY: ERROR {why}");
            ExitCode::from(2)
        }
    }
}
