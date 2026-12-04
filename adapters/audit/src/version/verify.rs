//! Note 27 section 10's verifier, v0 and v1: one result for every input.
//!
//! The checks run in the section's order and stop at the first that fails:
//! (1) the payload is strict JSON and its own JCS encoding; (2) the schema of
//! its `format_version`; (3) the export's length, then its SHA-256; (4) the
//! rules digest recomputed from the retained descriptor; (5) the version
//! digest, against an expected one when given; (6) for v0, no attestation is
//! presented, and for v1, every presented attestation verifies (C4): its
//! closed shape and hex spellings, its digest, its session, its head set, its
//! signature under `verify_strict`, and its signer under the trust
//! configuration the caller chose, never one taken from the bundle.
//!
//! `accept` with `authenticated: false` is file consistency only;
//! `authenticated` is true only on a v1 accept with at least one attestation
//! accepted under the trust configuration (note 27 section 10).

use std::collections::BTreeSet;

use moirai_governance::seam::hash::Hash;
use moirai_governance::{GenesisCertificate, GovDag, Principal, Role, SignedGovOp};
use serde_json::Value;

use super::json::{Json, MAX_INTEGER, Refusal, parse_canonical};
use super::{
    ATTEST_FORMAT, FORMAT, SELECTION, attestation_message, is_hex64, is_lower_hex, is_model_id,
    rules_digest, sha256_hex, version_digest,
};

/// The files of one version directory, as read.
#[derive(Debug, Clone, Default)]
pub struct Bundle {
    /// `export.json`.
    pub export: Vec<u8>,
    /// `payload.json`.
    pub payload: Vec<u8>,
    /// `descriptor.json`, `None` when missing or unreadable (which fails
    /// step 4, like another descriptor).
    pub descriptor: Option<Vec<u8>>,
    /// Each `attestation-*.json` presented, by file name, with its bytes or
    /// `None` when it could not be read. A v0 payload never reads them.
    pub attestations: Vec<(String, Option<Vec<u8>>)>,
}

/// The trust configuration, chosen by whoever runs the verifier (note 27
/// section 6).
#[derive(Debug, Clone)]
pub enum Trust {
    /// No key is trusted: every attestation ends at `signer-not-trusted`.
    Nothing,
    /// These keys, 64 lowercase hex, may attest.
    Pinned(BTreeSet<String>),
    /// A pinned genesis and the governance operations up to the attested
    /// heads, as `gov-mint` writes them: the signer must be an Admin or a
    /// Member at exactly the heads its attestation names.
    Governance {
        /// The genesis certificate, a signed governance operation.
        genesis: Value,
        /// The operations, in any order.
        operations: Vec<Value>,
    },
}

/// What the verifier decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Every check passed.
    Accept {
        /// The payload's `format_version`.
        format_version: i64,
        /// The version digest.
        digest: String,
        /// The signer of each accepted attestation, in the order presented.
        signers: Vec<String>,
    },
    /// A check failed.
    Reject {
        /// The payload's `format_version`, when step 2 read one.
        format_version: Option<i64>,
        /// The code of note 27 section 10.
        code: &'static str,
        /// What failed, in words.
        reason: String,
    },
}

impl Outcome {
    /// `true` only for an accept with at least one accepted attestation.
    pub fn authenticated(&self) -> bool {
        matches!(self, Self::Accept { signers, .. } if !signers.is_empty())
    }
}

/// The bytes of `text`, which the caller has checked is `2 * N` lowercase
/// hexadecimal characters.
fn unhex<const N: usize>(text: &str) -> [u8; N] {
    let mut bytes = [0u8; N];
    for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().chunks_exact(2)) {
        let nibble = |c: u8| match c {
            b'0'..=b'9' => c - b'0',
            _ => c.wrapping_sub(b'a').wrapping_add(10) & 0x0f,
        };
        *byte = (nibble(pair[0]) << 4) | nibble(pair[1]);
    }
    bytes
}

fn reject<T>(code: &'static str, reason: impl Into<String>) -> Result<T, Refusal> {
    Err(Refusal::new(code, reason))
}

const V0_FIELDS: [&str; 7] = [
    "content_length",
    "content_sha256",
    "format",
    "format_version",
    "model_id",
    "rules_digest",
    "selection",
];
const V1_EXTRA: [&str; 2] = ["frontier", "governance_session"];

/// What step 2 keeps of a payload.
struct Payload {
    format_version: i64,
    content_length: i64,
    content_sha256: String,
    rules_digest: String,
    governance_session: Option<String>,
}

fn in_range(value: &Json) -> Option<i64> {
    match value {
        Json::Int(n) if (0..=MAX_INTEGER).contains(n) => Some(*n),
        _ => None,
    }
}

/// Step 2, the schema of the payload's `format_version`.
fn check_schema(value: &Json) -> Result<Payload, Refusal> {
    let Json::Object(_) = value else {
        return reject("not-an-object", "payload.json is not a JSON object");
    };
    let field = |name: &str| value.get(name);
    if !field("format").is_some_and(|f| f.is_text(FORMAT)) {
        return reject("unknown-format", format!("format is not {FORMAT}"));
    }
    let format_version = match field("format_version") {
        Some(Json::Int(v @ (0 | 1))) => *v,
        other => {
            return reject(
                "unsupported-format-version",
                format!("format_version {other:?} is not 0 or 1, the versions this verifier reads"),
            );
        }
    };
    let mut allowed: Vec<&str> = V0_FIELDS.to_vec();
    if format_version == 1 {
        allowed.extend(V1_EXTRA);
    }
    let keys = value.keys().unwrap_or_default();
    let unknown: Vec<&String> = keys
        .iter()
        .filter(|k| !allowed.contains(&k.as_str()))
        .collect();
    if !unknown.is_empty() {
        return reject("unknown-field", format!("unknown field {unknown:?}"));
    }
    let missing: Vec<&&str> = allowed.iter().filter(|k| field(k).is_none()).collect();
    if !missing.is_empty() {
        return reject("missing-field", format!("missing field {missing:?}"));
    }
    let text = |name: &str| field(name).and_then(Json::as_text);
    if !text("model_id").is_some_and(|m| is_model_id(&m)) {
        return reject("bad-model-id", "model_id is not a model id");
    }
    let Some(rules) = text("rules_digest").filter(|d| is_hex64(d)) else {
        return reject("bad-rules-digest", "rules_digest is not 64 lowercase hex");
    };
    let Some(content_sha256) = text("content_sha256").filter(|d| is_hex64(d)) else {
        return reject(
            "bad-content-sha256",
            "content_sha256 is not 64 lowercase hex",
        );
    };
    if !field("selection").is_some_and(|s| s.is_text(SELECTION)) {
        return reject(
            "unsupported-selection",
            format!("selection is not {SELECTION}"),
        );
    }
    let Some(content_length) = field("content_length").and_then(in_range) else {
        return reject(
            "integer-out-of-range",
            "content_length is not an integer from 0 to 2^53 - 1",
        );
    };
    let mut governance_session = None;
    if format_version == 1 {
        let Some(session) = text("governance_session").filter(|s| is_hex64(s)) else {
            return reject(
                "bad-governance-session",
                "governance_session is not 64 lowercase hex",
            );
        };
        governance_session = Some(session);
        let Some(Json::Object(entries)) = field("frontier") else {
            return reject("bad-frontier", "frontier is not an object");
        };
        for (key, count) in entries {
            let id = String::from_utf16(key).unwrap_or_default();
            if !is_hex64(&id) {
                return reject(
                    "bad-replica-id",
                    format!(
                        "the frontier key {:?} is not a principal's 64-lowercase-hex form",
                        String::from_utf16_lossy(key)
                    ),
                );
            }
            match in_range(count) {
                None => {
                    return reject(
                        "integer-out-of-range",
                        format!("the count of {id} is not an integer from 1 to 2^53 - 1"),
                    );
                }
                Some(0) => {
                    return reject(
                        "frontier-zero-count",
                        format!("{id} has a count of 0, which is spelled by absence"),
                    );
                }
                Some(_) => {}
            }
        }
    }
    Ok(Payload {
        format_version,
        content_length,
        content_sha256,
        rules_digest: rules,
        governance_session,
    })
}

/// Steps 1 to 5. The digest on success.
fn check_files(
    bundle: &Bundle,
    expect_digest: Option<&str>,
    format_version: &mut Option<i64>,
) -> Result<(Payload, String), Refusal> {
    let value = parse_canonical(&bundle.payload)
        .map_err(|r| Refusal::new(r.code, format!("payload.json: {}", r.reason)))?;
    let payload = check_schema(&value)?;
    *format_version = Some(payload.format_version);
    let length = i64::try_from(bundle.export.len()).unwrap_or(i64::MAX);
    if length != payload.content_length {
        return reject(
            "content-length-mismatch",
            format!(
                "export.json has {} bytes, the payload says {}",
                bundle.export.len(),
                payload.content_length
            ),
        );
    }
    if sha256_hex(&bundle.export) != payload.content_sha256 {
        return reject(
            "content-sha256-mismatch",
            "the SHA-256 of export.json is not the payload's content_sha256",
        );
    }
    let Some(descriptor) = &bundle.descriptor else {
        return reject(
            "rules-digest-mismatch",
            "descriptor.json is missing or unreadable, so the rules digest cannot be recomputed",
        );
    };
    match rules_digest(descriptor) {
        Some(recomputed) if recomputed == payload.rules_digest => {}
        Some(recomputed) => {
            return reject(
                "rules-digest-mismatch",
                format!(
                    "the rules digest recomputed from descriptor.json, {recomputed}, is not the payload's {}",
                    payload.rules_digest
                ),
            );
        }
        None => {
            return reject(
                "rules-digest-mismatch",
                "descriptor.json is not JSON, so it has no rules digest",
            );
        }
    }
    let digest = version_digest(&bundle.payload);
    if let Some(expected) = expect_digest
        && digest != expected
    {
        return reject(
            "digest-mismatch",
            format!("the version digest {digest} is not the expected {expected}"),
        );
    }
    Ok((payload, digest))
}

/// The governance trust configuration, its DAG built once, on first use.
struct GovernanceTrust<'a> {
    genesis: &'a Value,
    operations: &'a [Value],
    dag: Option<Result<GovDag, Refusal>>,
}

impl GovernanceTrust<'_> {
    /// The DAG of the pinned genesis and the operations: the genesis must
    /// hash to the payload's session (`genesis-mismatch`), and every
    /// operation must decode as a signed governance operation whose signature
    /// verifies and link to its parents under that one root (`dag-invalid`).
    fn build(&self, session: &str) -> Result<GovDag, Refusal> {
        let genesis = serde_json::from_value::<SignedGovOp>(self.genesis.clone()).map_err(|e| {
            Refusal::new(
                "dag-invalid",
                format!("the pinned genesis is not a signed governance operation: {e}"),
            )
        })?;
        let genesis = GenesisCertificate::from_signed(genesis).map_err(|e| {
            Refusal::new(
                "dag-invalid",
                format!("the pinned genesis is not a genesis: {e}"),
            )
        })?;
        // Here a lite genesis decodes too, and its operations prove nothing; the
        // DAG of a signed one takes signed operations only.
        if !genesis.signed().is_signed() {
            return reject("dag-invalid", "the pinned genesis is not signed");
        }
        let derived = genesis.session_id().as_hash().to_string();
        if derived != session {
            return reject(
                "genesis-mismatch",
                format!(
                    "the pinned genesis hashes to {derived}, not the payload's governance_session {session}"
                ),
            );
        }
        let mut dag = GovDag::from_genesis(genesis);
        let mut pending = Vec::with_capacity(self.operations.len());
        for (i, op) in self.operations.iter().enumerate() {
            let op = serde_json::from_value::<SignedGovOp>(op.clone()).map_err(|e| {
                Refusal::new(
                    "dag-invalid",
                    format!(
                        "operation {i} of the trust file is not a signed governance operation: {e}"
                    ),
                )
            })?;
            pending.push(op);
        }
        // Parents first, whatever order the file lists them in.
        while !pending.is_empty() {
            let before = pending.len();
            let mut later = Vec::new();
            for op in pending {
                if op.predecessors().iter().all(|p| dag.contains(p)) {
                    dag.insert(op).map_err(|e| {
                        Refusal::new(
                            "dag-invalid",
                            format!("an operation of the trust file does not link: {e}"),
                        )
                    })?;
                } else {
                    later.push(op);
                }
            }
            if later.len() == before {
                return reject(
                    "dag-invalid",
                    format!(
                        "{} operation(s) of the trust file name a parent that is neither the genesis nor another operation",
                        later.len()
                    ),
                );
            }
            pending = later;
        }
        Ok(dag)
    }

    /// The signer is an Admin or a Member at exactly `heads`.
    fn admit(&mut self, session: &str, heads: &[String], signer: &str) -> Result<(), Refusal> {
        if self.dag.is_none() {
            self.dag = Some(self.build(session));
        }
        let dag = match self.dag.as_ref() {
            Some(Ok(dag)) => dag,
            Some(Err(refused)) => return Err(refused.clone()),
            None => return reject("dag-invalid", "no governance DAG"),
        };
        let mut cut = Vec::with_capacity(heads.len());
        for head in heads {
            let hash = Hash::from_bytes(unhex(head));
            if !dag.contains(&hash) {
                return reject(
                    "head-unknown",
                    format!("the attested head {head} is not among the trust file's operations"),
                );
            }
            cut.push(hash);
        }
        let view = dag.fold(&cut).map_err(|e| {
            Refusal::new(
                "dag-invalid",
                format!("the governance DAG does not fold at the attested heads: {e}"),
            )
        })?;
        match Principal::from_display_id(signer).and_then(|signer| view.role_of(&signer)) {
            Some(Role::Admin | Role::Member) => Ok(()),
            Some(role) => reject(
                "signer-not-admitted",
                format!("{signer} is {role:?} at the attested heads, not an Admin or a Member"),
            ),
            None => reject(
                "signer-not-admitted",
                format!("{signer} is not a member at the attested heads"),
            ),
        }
    }
}

/// One attestation of a v1 bundle, against the payload's digest and session.
/// The signer on success.
fn check_attestation(
    bytes: Option<&[u8]>,
    digest: &str,
    session: &str,
    trust: &Trust,
    governance: &mut Option<GovernanceTrust<'_>>,
) -> Result<String, Refusal> {
    // The closed shape: any parse or shape failure is one code.
    let bad = |why: &str| Refusal::new("bad-attestation", why.to_owned());
    let bytes = bytes.ok_or_else(|| bad("the file cannot be read"))?;
    let file =
        parse_canonical(bytes).map_err(|r| bad(&format!("not a canonical JSON object: {r}")))?;
    let (Some(statement), Some(signature)) = (file.get("statement"), file.get("signature")) else {
        return Err(bad("not an object of exactly signature and statement"));
    };
    if file.keys().map(|k| k.len()) != Some(2) {
        return Err(bad("not an object of exactly signature and statement"));
    }
    const KEYS: [&str; 6] = [
        "format",
        "format_version",
        "governance_heads",
        "governance_session",
        "signer",
        "version_digest",
    ];
    let shaped = statement.keys().is_some_and(|keys| {
        keys.len() == KEYS.len() && KEYS.iter().all(|k| keys.iter().any(|have| have == k))
    }) && statement
        .get("format")
        .is_some_and(|f| f.is_text(ATTEST_FORMAT))
        && statement.get("format_version") == Some(&Json::Int(1));
    if !shaped {
        return Err(bad("the statement is not note 27's closed statement"));
    }
    let Some(signer) = statement
        .get("signer")
        .and_then(Json::as_text)
        .filter(|s| is_hex64(s))
    else {
        return Err(bad("signer is not 64 lowercase hex"));
    };
    let Some(signature) = signature.as_text().filter(|s| is_lower_hex(s, 128)) else {
        return Err(bad("signature is not 128 lowercase hex"));
    };
    if !statement
        .get("version_digest")
        .is_some_and(|d| d.is_text(digest))
    {
        return reject(
            "attestation-digest-mismatch",
            format!("the attestation by {signer} is not about the version digest {digest}"),
        );
    }
    if !statement
        .get("governance_session")
        .is_some_and(|s| s.is_text(session))
    {
        return reject(
            "session-mismatch",
            format!("the attestation by {signer} names another governance session"),
        );
    }
    let heads: Option<Vec<String>> = match statement.get("governance_heads") {
        Some(Json::Array(items)) => items
            .iter()
            .map(|h| h.as_text().filter(|t| is_hex64(t)))
            .collect(),
        _ => None,
    };
    let heads = match heads {
        Some(heads) if !heads.is_empty() && heads.windows(2).all(|w| w[0] < w[1]) => heads,
        _ => {
            return reject(
                "heads-not-canonical",
                format!(
                    "the heads attested by {signer} are not a sorted, duplicate-free, non-empty list of 64-hex hashes"
                ),
            );
        }
    };
    // The signature step: a key that is not a curve point, a small-order key
    // or R, and a non-canonical S all fail here, under `verify_strict`.
    let statement_jcs = super::json::canonicalize(statement)?;
    let message = attestation_message(&statement_jcs);
    let signature = ed25519_dalek::Signature::from_bytes(&unhex::<64>(&signature));
    let verified = ed25519_dalek::VerifyingKey::from_bytes(&unhex::<32>(&signer))
        .is_ok_and(|key| key.verify_strict(&message, &signature).is_ok());
    if !verified {
        return reject(
            "attestation-signature-invalid",
            format!("the signature does not verify (verify_strict) under {signer}"),
        );
    };
    match trust {
        Trust::Nothing => reject(
            "signer-not-trusted",
            format!("no key is trusted (no --trust given), and {signer} attests"),
        ),
        Trust::Pinned(keys) if keys.contains(&signer) => Ok(signer),
        Trust::Pinned(_) => reject(
            "signer-not-trusted",
            format!("{signer} is not among the pinned keys"),
        ),
        Trust::Governance { .. } => match governance {
            Some(gov) => gov.admit(session, &heads, &signer).map(|()| signer),
            None => reject("signer-not-admitted", "no governance trust"),
        },
    }
}

/// Note 27 section 10 on one version directory.
pub fn verify(bundle: &Bundle, expect_digest: Option<&str>, trust: &Trust) -> Outcome {
    let mut format_version = None;
    let rejected = |format_version: Option<i64>, refused: Refusal| Outcome::Reject {
        format_version,
        code: refused.code,
        reason: refused.reason,
    };
    let (payload, digest) = match check_files(bundle, expect_digest, &mut format_version) {
        Ok(checked) => checked,
        Err(refused) => return rejected(format_version, refused),
    };
    if payload.format_version == 0 {
        if !bundle.attestations.is_empty() {
            let names: Vec<&str> = bundle
                .attestations
                .iter()
                .map(|(n, _)| n.as_str())
                .collect();
            return rejected(
                Some(0),
                Refusal::new(
                    "v0-attestation-unsupported",
                    format!(
                        "a v0 payload carries no attestation, and {} was presented; it was not read",
                        names.join(", ")
                    ),
                ),
            );
        }
        return Outcome::Accept {
            format_version: 0,
            digest,
            signers: Vec::new(),
        };
    }
    let session = payload.governance_session.unwrap_or_default();
    let mut governance = match trust {
        Trust::Governance {
            genesis,
            operations,
        } => Some(GovernanceTrust {
            genesis,
            operations,
            dag: None,
        }),
        _ => None,
    };
    let mut signers = Vec::with_capacity(bundle.attestations.len());
    for (name, bytes) in &bundle.attestations {
        match check_attestation(bytes.as_deref(), &digest, &session, trust, &mut governance) {
            Ok(signer) => signers.push(signer),
            Err(refused) => {
                return rejected(
                    Some(1),
                    Refusal::new(refused.code, format!("{name}: {}", refused.reason)),
                );
            }
        }
    }
    Outcome::Accept {
        format_version: 1,
        digest,
        signers,
    }
}
