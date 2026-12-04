//! DT.16 oracle harness: what the three DT.16 targets share (vault
//! `spec/items/DT.16.md`; note 25 v2 row DT.16; note 27 revision 3 sections 4
//! to 8, 10, 11 and 13).
//!
//! Oracle code, written by the validator before any implementation. Nothing
//! here calls the code under test except through its registered interfaces:
//! the verifier binary `verify-version` (a process), the TypeScript verifier
//! (`npm run verify-version` in json-editor-detune, a process) and the node's
//! HTTP routes. The expected bytes are built here: an RFC 8785 encoder for the
//! payload profile written below, SHA-256 from `sha2`, base64 from `base64`,
//! and Ed25519 from the governance crate's pre-existing `ReplicaKeypair` and
//! `PublicKey::verify` (`verify_strict`, `moirai-governance/src/key.rs`),
//! none of which DT.16 changes.
//!
//! Every check prints `DT.16 CHECK <case> <id> PASS|FAIL <detail>`. The set
//! of check ids per case is fixed in advance: a check that a failed step
//! keeps from running is failed by name (`not reached`), so the number of
//! CHECK lines never depends on what failed. A fault of the harness itself is
//! a `DT.16 HARNESS ERROR` panic, never a counted check.

#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use base64::Engine as _;
use moirai_governance::{ReplicaKeypair, SignedGovOp, key::PublicKey, key::Signature};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

pub const VERSION_TAG: &[u8] = b"cea-crdt/detune-version\n";
pub const ATTEST_TAG: &[u8] = b"cea-crdt/detune-attestation\n";
pub const FORMAT: &str = "cea-crdt/detune-version";
pub const ATTEST_FORMAT: &str = "cea-crdt/detune-attestation";

/// SHA-256 of the corpus manifest `tests/dt16/corpus/SHA256SUMS`, as
/// `tests/dt16/gen_corpus.py` wrote it from note 27's script (spec section 3).
pub const CORPUS_SUMS_SHA256: &str =
    "9c9f0a3f8a7076fe9687646e72382082a641428a72b661b825de1cdebe3c53cf";

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.16 HARNESS ERROR {context}: {detail}")
}

pub struct Checks {
    case: String,
    registered: Vec<String>,
    done: BTreeSet<String>,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str, registered: &[String]) -> Self {
        println!("DT.16 CASE {case}: begin ({} checks)", registered.len());
        Self {
            case: case.into(),
            registered: registered.to_vec(),
            done: BTreeSet::new(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if !self.registered.iter().any(|r| r == id) {
            harness_error("checks", format!("{id} is not registered in {}", self.case));
        }
        if !self.done.insert(id.to_owned()) {
            harness_error("checks", format!("{id} checked twice"));
        }
        let detail: String = detail
            .to_string()
            .replace('\n', " | ")
            .chars()
            .take(1200)
            .collect();
        if ok {
            self.passed += 1;
            println!("DT.16 CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.16 CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    pub fn report(&self, id: &str, detail: impl Display) {
        println!(
            "DT.16 REPORT {} {id} {}",
            self.case,
            detail.to_string().replace('\n', " | ")
        );
    }

    pub fn finish(mut self, blocked: Option<String>) {
        let why = blocked.unwrap_or_else(|| "the scenario ended before this step".to_owned());
        let missing: Vec<String> = self
            .registered
            .iter()
            .filter(|id| !self.done.contains(*id))
            .cloned()
            .collect();
        for id in missing {
            self.check(&id, false, format!("not reached: {why}"));
        }
        if self.failed.is_empty() {
            println!("DT.16 CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.16 CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.16 case {} failed", self.case);
        }
    }
}

pub fn ids(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

// -----------------------------------------------------------------------------
// Bytes: SHA-256, base64, RFC 8785
// -----------------------------------------------------------------------------

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0
        || !text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}

pub fn is_hex64(text: &str) -> bool {
    text.len() == 64 && unhex(text).is_some()
}

/// SHA-256("cea-crdt/detune-version\n" || payload), lowercase hex.
pub fn version_digest(payload: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(VERSION_TAG);
    h.update(payload);
    hex(&h.finalize())
}

/// RFC 4648 section 4, with padding, canonical; `None` on anything else.
pub fn b64(text: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::STANDARD.decode(text).ok()
}

fn jcs_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn jcs_into(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => match (n.as_u64(), n.as_i64()) {
            (Some(u), _) if u <= (1u64 << 53) - 1 => out.push_str(&u.to_string()),
            (None, Some(i)) if i.unsigned_abs() <= (1u64 << 53) - 1 => out.push_str(&i.to_string()),
            _ => harness_error("jcs", format!("{n} is outside the payload profile")),
        },
        Value::String(s) => jcs_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                jcs_into(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                jcs_string(key, out);
                out.push(':');
                jcs_into(&map[*key], out);
            }
            out.push('}');
        }
    }
}

/// RFC 8785 for note 27's profile: keys by UTF-16 code units, integers up to
/// 2^53 - 1, no whitespace.
pub fn jcs(v: &Value) -> Vec<u8> {
    let mut out = String::new();
    jcs_into(v, &mut out);
    out.into_bytes()
}

/// The v1 payload note 27 section 4 defines, as a value (encode with [`jcs`]).
pub fn payload_v1(
    model_id: &str,
    rules_digest: &str,
    export: &[u8],
    frontier: &BTreeMap<String, u64>,
    session: &str,
) -> Value {
    let frontier: serde_json::Map<String, Value> = frontier
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(k, n)| (k.clone(), json!(n)))
        .collect();
    json!({
        "content_length": export.len(),
        "content_sha256": sha256_hex(export),
        "format": FORMAT,
        "format_version": 1,
        "frontier": frontier,
        "governance_session": session,
        "model_id": model_id,
        "rules_digest": rules_digest,
        "selection": "whole-document",
    })
}

/// The attestation statement of note 27 section 6.
pub fn statement(digest: &str, session: &str, heads: &[String], signer: &str) -> Value {
    let mut heads: Vec<String> = heads.to_vec();
    heads.sort();
    heads.dedup();
    json!({
        "format": ATTEST_FORMAT,
        "format_version": 1,
        "governance_heads": heads,
        "governance_session": session,
        "signer": signer,
        "version_digest": digest,
    })
}

pub fn attest_message(statement: &Value) -> Vec<u8> {
    let mut m = ATTEST_TAG.to_vec();
    m.extend(jcs(statement));
    m
}

/// `JCS({"signature", "statement"})`, signed by the phrase's key through the
/// governance crate's `ReplicaKeypair` (Ed25519 is deterministic).
pub fn attestation_by(phrase: &str, statement: &Value) -> Vec<u8> {
    let key = ReplicaKeypair::from_phrase(phrase);
    let signature = key.sign(&attest_message(statement)).to_bytes();
    jcs(&json!({ "signature": hex(&signature), "statement": statement }))
}

/// `verify_strict` of a hex signature by a hex key over `message`, through
/// the governance crate's `PublicKey::verify`.
pub fn strict_ok(signer: &str, message: &[u8], signature_hex: &str) -> bool {
    let Some(key) = PublicKey::from_display_id(signer) else {
        return false;
    };
    let Some(sig) = unhex(signature_hex).filter(|s| s.len() == 64) else {
        return false;
    };
    let mut raw = [0u8; 64];
    raw.copy_from_slice(&sig);
    key.verify(message, &Signature::from_bytes(&raw))
}

pub fn principal(phrase: &str) -> String {
    ReplicaKeypair::from_phrase(phrase).public().display_id()
}

pub fn op_hash(op: &SignedGovOp) -> String {
    op.hash().to_string()
}

pub fn show(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).chars().take(500).collect()
}

// -----------------------------------------------------------------------------
// Version directories and the two verifiers
// -----------------------------------------------------------------------------

/// Write a version directory as note 27 section 8 lays it out.
pub fn write_bundle(
    dir: &Path,
    export: &[u8],
    payload: &[u8],
    descriptor: &[u8],
    attestations: &[(String, Vec<u8>)],
) {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).unwrap_or_else(|e| harness_error("bundle dir", e));
    let mut files: Vec<(String, &[u8])> = vec![
        ("export.json".into(), export),
        ("payload.json".into(), payload),
        ("descriptor.json".into(), descriptor),
    ];
    for (name, bytes) in attestations {
        files.push((name.clone(), bytes));
    }
    for (name, bytes) in files {
        fs::write(dir.join(name), bytes).unwrap_or_else(|e| harness_error("bundle write", e));
    }
}

pub fn attestation_name(signer: &str) -> String {
    format!("attestation-{signer}.json")
}

/// What one verifier run printed, read as both verifiers' registered output
/// contract (spec section 2): exactly one `result: <code>` line; on accept one
/// `version_digest: <hex>` line; one `authenticated: true|false` line; one
/// `signer: <hex>` line per accepted attestation; exit 0 on accept, 1 on a
/// rejection.
#[derive(Debug, Clone)]
pub struct VerifyOut {
    pub command: String,
    pub status: Option<i32>,
    pub results: Vec<String>,
    pub digests: Vec<String>,
    pub authenticated: Vec<String>,
    pub signers: Vec<String>,
    pub crashed: bool,
    pub output: String,
}

impl VerifyOut {
    pub fn result(&self) -> Option<&str> {
        (self.results.len() == 1).then(|| self.results[0].as_str())
    }

    pub fn summary(&self) -> String {
        format!(
            "exit {:?}; result {:?}; version_digest {:?}; authenticated {:?}; signers {:?}{}",
            self.status,
            self.results,
            self.digests,
            self.authenticated,
            self.signers,
            if self.crashed { "; CRASH SIGNS" } else { "" }
        )
    }

    /// Whether this run is the expected result, held to the whole output
    /// contract. `Err` says what differs.
    pub fn matches(
        &self,
        result: &str,
        digest: Option<&str>,
        authenticated: bool,
        signers: &[String],
    ) -> Result<(), String> {
        let mut why = Vec::new();
        if self.crashed {
            why.push("output shows a panic or an uncaught exception".to_string());
        }
        if self.results.len() != 1 {
            why.push(format!("{} result lines", self.results.len()));
        }
        if self.result() != Some(result) {
            why.push(format!("result {:?}, expected {result}", self.results));
        }
        let accept = result == "accept";
        if self.status != Some(if accept { 0 } else { 1 }) {
            why.push(format!(
                "exit {:?}, expected {}",
                self.status,
                if accept { 0 } else { 1 }
            ));
        }
        let want_auth = if accept && authenticated {
            "true"
        } else {
            "false"
        };
        if self.authenticated != vec![want_auth.to_string()] {
            why.push(format!(
                "authenticated lines {:?}, expected exactly [{want_auth}]",
                self.authenticated
            ));
        }
        if accept {
            if self.digests.len() != 1 || Some(self.digests[0].as_str()) != digest {
                why.push(format!(
                    "version_digest lines {:?}, expected [{digest:?}]",
                    self.digests
                ));
            }
            let mut got = self.signers.clone();
            got.sort();
            let mut want = signers.to_vec();
            want.sort();
            if got != want {
                why.push(format!("signer lines {got:?}, expected {want:?}"));
            }
        } else if !self.signers.is_empty() {
            why.push(format!("a rejection names signers {:?}", self.signers));
        }
        if why.is_empty() {
            Ok(())
        } else {
            Err(why.join("; "))
        }
    }
}

fn parse_out(command: String, status: Option<i32>, output: String) -> VerifyOut {
    let mut out = VerifyOut {
        command,
        status,
        results: Vec::new(),
        digests: Vec::new(),
        authenticated: Vec::new(),
        signers: Vec::new(),
        crashed: false,
        output: output.clone(),
    };
    for line in output.lines() {
        let line = line.trim_end();
        if let Some(v) = line.strip_prefix("result: ") {
            out.results.push(v.to_owned());
        } else if let Some(v) = line.strip_prefix("version_digest: ") {
            out.digests.push(v.to_owned());
        } else if let Some(v) = line.strip_prefix("authenticated: ") {
            out.authenticated.push(v.to_owned());
        } else if let Some(v) = line.strip_prefix("signer: ") {
            out.signers.push(v.to_owned());
        }
        if line.contains("panicked at")
            || line.starts_with("stack backtrace")
            || line.starts_with("Node.js v")
            || (line.starts_with("    at ") && line.contains('('))
        {
            out.crashed = true;
        }
    }
    out
}

fn run(mut command: Command, label: String, limit: Duration) -> VerifyOut {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match command.spawn() {
        Ok(c) => c,
        Err(e) => return parse_out(label, None, format!("<spawn failed: {e}>")),
    };
    let mut so = child.stdout.take().expect("piped");
    let mut se = child.stderr.take().expect("piped");
    let o = thread::spawn(move || {
        let mut s = String::new();
        let _ = so.read_to_string(&mut s);
        s
    });
    let e = thread::spawn(move || {
        let mut s = String::new();
        let _ = se.read_to_string(&mut s);
        s
    });
    let deadline = Instant::now() + limit;
    let status = loop {
        if let Ok(Some(status)) = child.try_wait() {
            break status.code();
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        thread::sleep(Duration::from_millis(10));
    };
    let text = format!(
        "{}{}",
        o.join().unwrap_or_default(),
        e.join().unwrap_or_default()
    );
    parse_out(label, status, text)
}

fn flags(expect: Option<&str>, trust: Option<&Path>) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(d) = expect {
        args.push("--expect-digest".to_string());
        args.push(d.to_string());
    }
    if let Some(t) = trust {
        args.push("--trust".to_string());
        args.push(t.to_string_lossy().to_string());
    }
    args
}

/// DT.171: the model store has no verify-version binary (GV.16, "No
/// verify-version binary"); its verifier is `moirai_audit::version::verify`,
/// called here in process on the bundle directory read as verify-version read
/// it, its outcome written as verify-version's output lines (`result:`,
/// `version_digest:`, `authenticated:`, `signer:`) with exit 0 for accept and
/// 1 for a rejection, so [`VerifyOut::matches`] holds it to the same contract.
pub fn verify_rust(dir: &Path, expect: Option<&str>, trust: Option<&Path>) -> VerifyOut {
    use moirai_audit::version::{Bundle, Outcome, Trust, verify};
    let label = format!(
        "moirai_audit::version::verify {} {}",
        dir.display(),
        flags(expect, trust).join(" ")
    );
    let read = |name: &str| fs::read(dir.join(name));
    let (Ok(export), Ok(payload)) = (read("export.json"), read("payload.json")) else {
        return parse_out(
            label,
            None,
            format!("<no export.json or payload.json in {}>", dir.display()),
        );
    };
    let mut names: Vec<String> = fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|e| e.ok()?.file_name().into_string().ok())
                .filter(|n| n.starts_with("attestation-") && n.ends_with(".json"))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    let bundle = Bundle {
        export,
        payload,
        descriptor: read("descriptor.json").ok(),
        attestations: names
            .into_iter()
            .map(|n| {
                let b = read(&n).ok();
                (n, b)
            })
            .collect(),
    };
    let trust = match trust {
        None => Trust::Nothing,
        Some(path) => {
            let Some(file) = fs::read(path)
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            else {
                return parse_out(
                    label,
                    None,
                    format!("<unreadable trust file {}>", path.display()),
                );
            };
            match file["pinned_keys"].as_array() {
                Some(keys) => Trust::Pinned(
                    keys.iter()
                        .filter_map(|k| k.as_str().map(str::to_owned))
                        .collect(),
                ),
                None => Trust::Governance {
                    genesis: file["genesis"].clone(),
                    operations: file["operations"].as_array().cloned().unwrap_or_default(),
                },
            }
        }
    };
    let outcome = verify(&bundle, expect, &trust);
    let authenticated = outcome.authenticated();
    let (status, text) = match outcome {
        Outcome::Accept {
            digest, signers, ..
        } => {
            let mut text = format!(
                "result: accept\nversion_digest: {digest}\nauthenticated: {authenticated}\n"
            );
            for s in signers {
                text.push_str(&format!("signer: {s}\n"));
            }
            (0, text)
        }
        Outcome::Reject { code, reason, .. } => (
            1,
            format!("result: {code}\nreason: {reason}\nauthenticated: false\n"),
        ),
    };
    parse_out(label, Some(status), text)
}

/// json-editor-detune: `DT16_TS_REPO`, or the sibling worktree. DT.171: also
/// the one beside `repos/moirai-lanes/<item>/` (a lane checkout), read only.
pub fn ts_repo() -> PathBuf {
    std::env::var("DT16_TS_REPO")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            ["../../json-editor-detune", "../../../../json-editor-detune"]
                .iter()
                .map(|rel| here.join(rel))
                .find(|p| p.join("package.json").is_file())
                .unwrap_or_else(|| here.join("../../json-editor-detune"))
        })
}

/// `npm run verify-version -- <dir> [--expect-digest <hex>] [--trust <file>]`
/// in json-editor-detune (DT.02's registered interface).
pub fn verify_ts(dir: &Path, expect: Option<&str>, trust: Option<&Path>) -> VerifyOut {
    let repo = ts_repo();
    let args = flags(expect, trust);
    let label = format!(
        "(cd {} && npm run verify-version -- {} {})",
        repo.display(),
        dir.display(),
        args.join(" ")
    );
    let mut command = Command::new("npm");
    command
        .current_dir(&repo)
        .env("NO_COLOR", "1")
        .env("FORCE_COLOR", "0")
        .args(["run", "--silent", "verify-version", "--"])
        .arg(dir)
        .args(&args);
    run(command, label, Duration::from_secs(120))
}

// -----------------------------------------------------------------------------
// The corpus
// -----------------------------------------------------------------------------

pub fn corpus_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../tests/gv16/corpus")
}

/// One entry of `cases.json`.
#[derive(Debug, Clone)]
pub struct CorpusCase {
    pub id: String,
    pub what: String,
    pub dir: PathBuf,
    pub expect_digest: Option<String>,
    pub trust: Option<PathBuf>,
    pub result: String,
    pub version_digest: Option<String>,
    pub authenticated: bool,
    pub signers: Vec<String>,
}

pub fn corpus_cases() -> Vec<CorpusCase> {
    let root = corpus_root();
    let text = fs::read_to_string(root.join("cases.json"))
        .unwrap_or_else(|e| harness_error("cases.json", e));
    let list: Vec<Value> =
        serde_json::from_str(&text).unwrap_or_else(|e| harness_error("cases.json", e));
    list.iter()
        .map(|c| CorpusCase {
            id: c["id"].as_str().expect("id").to_owned(),
            what: c["what"].as_str().unwrap_or("").to_owned(),
            dir: root.join(c["dir"].as_str().expect("dir")),
            expect_digest: c["expect_digest"].as_str().map(str::to_owned),
            trust: c["trust"].as_str().map(|t| root.join(t)),
            result: c["result"].as_str().expect("result").to_owned(),
            version_digest: c["version_digest"].as_str().map(str::to_owned),
            authenticated: c["authenticated"].as_bool().unwrap_or(false),
            signers: c["signers"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|s| s.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
        })
        .collect()
}

/// `Ok(n)` when every file `SHA256SUMS` lists has its digest, no other file
/// exists, and the manifest's own digest is the registered one.
pub fn corpus_intact() -> Result<usize, String> {
    let root = corpus_root();
    let sums = fs::read(root.join("SHA256SUMS")).map_err(|e| e.to_string())?;
    let manifest = sha256_hex(&sums);
    if manifest != CORPUS_SUMS_SHA256 {
        return Err(format!(
            "SHA256SUMS hashes to {manifest}, registered {CORPUS_SUMS_SHA256}"
        ));
    }
    let mut listed = BTreeSet::new();
    for line in String::from_utf8_lossy(&sums).lines() {
        let (digest, rel) = line
            .split_once("  ")
            .ok_or_else(|| format!("bad line {line}"))?;
        let bytes = fs::read(root.join(rel)).map_err(|e| format!("{rel}: {e}"))?;
        if sha256_hex(&bytes) != digest {
            return Err(format!("{rel} does not hash to {digest}"));
        }
        listed.insert(rel.to_owned());
    }
    let mut stack = vec![root.clone()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).map_err(|e| e.to_string())? {
            let path = entry.map_err(|e| e.to_string())?.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let rel = path
                    .strip_prefix(&root)
                    .expect("under root")
                    .to_string_lossy()
                    .to_string();
                if rel != "SHA256SUMS" && !listed.contains(&rel) {
                    return Err(format!("{rel} is not in SHA256SUMS"));
                }
            }
        }
    }
    Ok(listed.len())
}

// -----------------------------------------------------------------------------
// gov-mint, as DT.21's oracle runs it
// -----------------------------------------------------------------------------

/// One `gov-mint` signing command in `dir`; the operation it wrote, checked
/// against the hash it printed.
pub fn mint_op(dir: &Path, args: &[&str], out: &str) -> Result<SignedGovOp, String> {
    let ran = crate::dt14_common::mint(dir, args)?;
    if ran.code != Some(0) {
        return Err(format!(
            "gov-mint {args:?} exited {:?}: {}",
            ran.code,
            ran.stderr.trim()
        ));
    }
    let text = fs::read_to_string(dir.join(out)).map_err(|e| format!("{out}: {e}"))?;
    let op: SignedGovOp = serde_json::from_str(&text).map_err(|e| format!("{out}: {e}"))?;
    if ran.last_line() != op_hash(&op) {
        return Err(format!(
            "gov-mint printed `{}` for an operation hashing to {}",
            ran.last_line(),
            op_hash(&op)
        ));
    }
    Ok(op)
}

/// `{"heads": [...]}`, the file `gov-mint --after` reads.
pub fn heads_file(dir: &Path, name: &str, heads: &[String]) {
    fs::write(dir.join(name), json!({ "heads": heads }).to_string())
        .unwrap_or_else(|e| harness_error("heads file", e));
}

/// The governance trust configuration of spec section 2: the pinned genesis
/// and the operations up to the attested heads, as `gov-mint` writes them.
pub fn governance_trust(genesis: &SignedGovOp, operations: &[Value]) -> Value {
    json!({
        "genesis": serde_json::to_value(genesis).expect("a genesis serializes"),
        "operations": operations,
    })
}

pub fn pinned_trust(keys: &[String]) -> Value {
    json!({ "pinned_keys": keys })
}

pub fn write_file(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    fs::write(path, bytes).unwrap_or_else(|e| harness_error("write", e));
}

/// Where a run keeps the bundles it built, for the record: `DT16_EVIDENCE`,
/// else a directory under the case's scratch directory.
pub fn evidence_dir(scratch: &Path, name: &str) -> PathBuf {
    let base = std::env::var("DT16_EVIDENCE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| scratch.join("evidence"));
    let dir = base.join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("evidence dir", e));
    dir
}
