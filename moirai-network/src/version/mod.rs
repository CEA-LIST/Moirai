//! The Detune version payload, v1, and the attestation beside it (DT.16;
//! note 27 revision 3, sections 4 to 6 and 10).
//!
//! A version is four objects with four lifetimes (note 27 section 1): the
//! export, the exact bytes `GET /api/model/{id}/state` served; the payload,
//! the JCS bytes of nine fields that bind the export to its model, its rules,
//! the delivered frontier and the governance session; the version digest,
//! SHA-256 of a tag and the payload; and, outside the payload, one signed
//! attestation per replica that captured it, naming the governance heads that
//! replica held. Nothing that refers to the digest is inside what it hashes,
//! so two replicas that delivered the same events produce one payload and one
//! digest whatever their governance heads (note 27 section 4.1).
//!
//! [`payload_v1`], [`version_digest`] and [`attestation`] are the producer:
//! the node's capture route writes its bytes with them, and they reproduce
//! note 27's vectors V2 to V4, A1 and A2 from the same inputs. [`verify`] is
//! note 27 section 10's verifier, v0 and v1, which the `verify-version`
//! binary runs on a version directory.

pub mod json;
pub mod verify;

use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};

use moirai_governance::ReplicaKeypair;
use sha2::{Digest as _, Sha256};

use json::{canonicalize, Json, MAX_INTEGER};

pub use verify::{verify, Bundle, Outcome, Trust};

/// The tag the version digest hashes before the payload (note 27 section 5).
pub const VERSION_TAG: &[u8] = b"cea-crdt/detune-version\n";

/// The tag an attestation's signature covers before its statement (note 27
/// section 6).
pub const ATTEST_TAG: &[u8] = b"cea-crdt/detune-attestation\n";

/// The payload's `format`.
pub const FORMAT: &str = "cea-crdt/detune-version";

/// The attestation statement's `format`.
pub const ATTEST_FORMAT: &str = "cea-crdt/detune-attestation";

/// The payload's `selection`, the only one defined.
pub const SELECTION: &str = "whole-document";

/// Why the producer refuses its inputs: it writes only what the verifier
/// accepts, and never rounds, coerces or drops a value to get there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionError {
    /// A frontier count above 2^53 - 1 (note 27 section 5).
    CountOutOfRange {
        /// The replica id the count belongs to.
        replica: String,
        /// The count.
        count: u64,
    },
    /// A frontier key that is not a principal's 64-lowercase-hex form (note
    /// 27 section 4: v1 accepts only that form, never a display name).
    BadReplicaId(String),
    /// One replica id twice in the frontier.
    DuplicateReplicaId(String),
    /// A model id outside the node's log id grammar.
    BadModelId(String),
    /// A rules digest, content digest, session, version digest or head that
    /// is not 64 lowercase hex.
    BadHex {
        /// Which field.
        field: &'static str,
        /// Its value.
        value: String,
    },
    /// An export longer than 2^53 - 1 bytes.
    ExportTooLong(usize),
    /// An attestation with no governance head (note 27 section 5: a head set
    /// is not empty).
    NoHeads,
}

impl Display for VersionError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::CountOutOfRange { replica, count } => {
                write!(f, "the count {count} of {replica} is above 2^53 - 1")
            }
            Self::BadReplicaId(id) => write!(
                f,
                "the frontier key {id:?} is not a principal's 64-lowercase-hex form"
            ),
            Self::DuplicateReplicaId(id) => write!(f, "{id} appears twice in the frontier"),
            Self::BadModelId(id) => write!(f, "{id:?} is not a model id"),
            Self::BadHex { field, value } => {
                write!(f, "{field} {value:?} is not 64 lowercase hex")
            }
            Self::ExportTooLong(n) => write!(f, "an export of {n} bytes is above 2^53 - 1"),
            Self::NoHeads => f.write_str("an attestation names at least one governance head"),
        }
    }
}

impl std::error::Error for VersionError {}

/// Lowercase hexadecimal.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

/// SHA-256 of `bytes`, 64 lowercase hex.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// Whether `text` is exactly 64 lowercase hexadecimal characters.
pub fn is_hex64(text: &str) -> bool {
    is_lower_hex(text, 64)
}

/// Whether `text` is exactly `len` lowercase hexadecimal characters.
pub(crate) fn is_lower_hex(text: &str, len: usize) -> bool {
    text.len() == len && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The node's log id grammar (note 27 section 3): 32 lowercase hex, bare or
/// followed by `_` and 1 to 32 ASCII letters and digits.
pub fn is_model_id(text: &str) -> bool {
    let (base, name) = match text.split_once('_') {
        Some((base, name)) => (base, Some(name)),
        None => (text, None),
    };
    is_lower_hex(base, 32)
        && name.is_none_or(|n| {
            (1..=32).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_alphanumeric())
        })
}

fn hex_field(field: &'static str, value: &str) -> Result<(), VersionError> {
    if is_hex64(value) {
        Ok(())
    } else {
        Err(VersionError::BadHex {
            field,
            value: value.to_owned(),
        })
    }
}

fn int(value: u64) -> Json {
    // Every caller has checked `value` against 2^53 - 1, so it fits.
    Json::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

/// The v1 payload of note 27 section 4, as its JCS bytes.
///
/// `frontier` is the delivered frontier, each replica id with the number of
/// its events delivered, in any order: the encoding sorts it. A zero count is
/// omitted, since absence is the only spelling of zero. Refused: a count above
/// 2^53 - 1, a key that is not 64 lowercase hex, a key twice, a model id
/// outside the log id grammar, and a rules digest or session that is not 64
/// lowercase hex.
pub fn payload_v1(
    model_id: &str,
    rules_digest: &str,
    export: &[u8],
    frontier: &[(String, u64)],
    governance_session: &str,
) -> Result<Vec<u8>, VersionError> {
    if !is_model_id(model_id) {
        return Err(VersionError::BadModelId(model_id.to_owned()));
    }
    hex_field("rules_digest", rules_digest)?;
    hex_field("governance_session", governance_session)?;
    let length = u64::try_from(export.len()).unwrap_or(u64::MAX);
    if length > MAX_INTEGER.unsigned_abs() {
        return Err(VersionError::ExportTooLong(export.len()));
    }
    let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
    for (replica, count) in frontier {
        if !is_hex64(replica) {
            return Err(VersionError::BadReplicaId(replica.clone()));
        }
        if *count > MAX_INTEGER.unsigned_abs() {
            return Err(VersionError::CountOutOfRange {
                replica: replica.clone(),
                count: *count,
            });
        }
        if counts.insert(replica, *count).is_some() {
            return Err(VersionError::DuplicateReplicaId(replica.clone()));
        }
    }
    let frontier = Json::Object(
        counts
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .map(|(replica, count)| (replica.encode_utf16().collect(), int(count)))
            .collect(),
    );
    let payload = Json::object(vec![
        ("format", Json::str(FORMAT)),
        ("format_version", Json::Int(1)),
        ("model_id", Json::str(model_id)),
        ("rules_digest", Json::str(rules_digest)),
        ("selection", Json::str(SELECTION)),
        ("content_sha256", Json::str(&sha256_hex(export))),
        ("content_length", int(length)),
        ("frontier", frontier),
        ("governance_session", Json::str(governance_session)),
    ]);
    // Every string is ASCII by its grammar and every integer is in range, so
    // the encoder has nothing to refuse.
    canonicalize(&payload).map_err(|refused| VersionError::BadHex {
        field: "payload",
        value: refused.to_string(),
    })
}

/// `SHA-256("cea-crdt/detune-version\n" || payload)`, 64 lowercase hex (note
/// 27 section 5).
pub fn version_digest(payload: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(VERSION_TAG);
    hasher.update(payload);
    hex(&hasher.finalize())
}

/// The attestation statement of note 27 section 6, its heads sorted and
/// deduplicated.
fn statement(
    signer: &str,
    version_digest: &str,
    governance_session: &str,
    heads: &[String],
) -> Result<Json, VersionError> {
    hex_field("version_digest", version_digest)?;
    hex_field("governance_session", governance_session)?;
    let mut heads: Vec<&str> = heads.iter().map(String::as_str).collect();
    for head in &heads {
        hex_field("governance_heads", head)?;
    }
    heads.sort_unstable();
    heads.dedup();
    if heads.is_empty() {
        return Err(VersionError::NoHeads);
    }
    Ok(Json::object(vec![
        ("format", Json::str(ATTEST_FORMAT)),
        ("format_version", Json::Int(1)),
        (
            "governance_heads",
            Json::Array(heads.into_iter().map(Json::str).collect()),
        ),
        ("governance_session", Json::str(governance_session)),
        ("signer", Json::str(signer)),
        ("version_digest", Json::str(version_digest)),
    ]))
}

/// The message an attestation's signature covers: the tag, then the JCS bytes
/// of the statement.
pub(crate) fn attestation_message(statement_jcs: &[u8]) -> Vec<u8> {
    let mut message = ATTEST_TAG.to_vec();
    message.extend_from_slice(statement_jcs);
    message
}

/// The attestation file of note 27 section 6, `JCS({"signature",
/// "statement"})`: `signer` states that, holding `heads` of the session
/// `governance_session`, it captured in one pass the version whose digest is
/// `version_digest`. The heads may be given in any order, and repeated; the
/// statement holds them sorted and once. Refused: an empty head set, and a
/// digest, session or head that is not 64 lowercase hex.
pub fn attestation(
    signer: &ReplicaKeypair,
    version_digest: &str,
    governance_session: &str,
    heads: &[String],
) -> Result<Vec<u8>, VersionError> {
    let statement = statement(
        &signer.public().display_id(),
        version_digest,
        governance_session,
        heads,
    )?;
    let statement_jcs = canonicalize(&statement).map_err(|refused| VersionError::BadHex {
        field: "statement",
        value: refused.to_string(),
    })?;
    let signature = signer.sign(&attestation_message(&statement_jcs)).to_bytes();
    let file = Json::object(vec![
        ("signature", Json::str(&hex(&signature))),
        ("statement", statement),
    ]);
    canonicalize(&file).map_err(|refused| VersionError::BadHex {
        field: "attestation",
        value: refused.to_string(),
    })
}

/// The rules digest of a descriptor, by the node's rule: SHA-256 over the
/// compact serialization of the parsed descriptor, keys sorted
/// (`moirai-semantics`' digest, the key a model is registered under). `None`
/// when the bytes are not a JSON text.
///
/// A copy of that rule's one line rather than a call, because this crate
/// depends on nothing that reads descriptors (see the crate's layering test);
/// the verifier is held to the node's digest by the corpus and the live
/// bundles of DT.16's oracle.
pub fn rules_digest(descriptor: &[u8]) -> Option<String> {
    let parsed: serde_json::Value = serde_json::from_slice(descriptor).ok()?;
    Some(sha256_hex(parsed.to_string().as_bytes()))
}
