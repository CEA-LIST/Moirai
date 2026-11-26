//! Moving a CRDT log to a replica that was not there when it was built.
//!
//! `SyncRequest` is served from the TCSB outbox, and `prune_outbox` drops
//! everything at or below the causally stable version. So a joiner can replay
//! the unstable suffix and nothing else: the operations behind the stable
//! frontier have been folded into the compacted state and no longer exist as
//! operations anywhere. A pure operation-based CRDT has no snapshot by
//! construction — the PO-Log *is* the state — so the compacted state itself is
//! what has to travel.
//!
//! [`TransferableLog`] is how it travels. It is deliberately a *capability*
//! rather than a bound on [`GenericNode`]: a hand-written log — the
//! `awset_node` example, say — need not be serialisable to keep working, it
//! simply cannot serve or accept a transfer. That mirrors [`QueryableLog`],
//! which makes `GET /api/state` opt-in the same way and for the same reason.
//!
//! [`GenericNode`]: crate::generic::GenericNode
//! [`QueryableLog`]: crate::query::QueryableLog

use serde::{de::DeserializeOwned, Deserialize, Serialize, Serializer};

use moirai_protocol::broadcast::tcsb::StateSnapshot;
use moirai_protocol::state::log::IsLog;

use crate::log_id::LogId;

/// A log that can be handed to a replica joining an existing session.
///
/// Blanket-implemented for every serialisable log, so a generated crate gets it
/// for free the moment its log type derives `Serialize` and `Deserialize`.
///
/// JSON, rather than a compact binary format, because that is what the rest of
/// this transport already speaks — `TransportMessage` is serialised with
/// `serde_json` and framed by newline. Size is measured, not assumed: see the
/// phase-2 experiment under `experiments/`.
pub trait TransferableLog: IsLog {
    /// Serialise the log for transfer. Not the rendered *value*: a value can be
    /// read but not replayed onto.
    fn export_log(&self) -> serde_json::Value;

    /// Rebuild a log from [`TransferableLog::export_log`]'s output.
    ///
    /// `None` on a payload this replica cannot parse — a peer built from a
    /// different model, most plausibly. The joiner then falls back to a plain
    /// `SyncRequest` rather than installing half a state.
    fn import_log(value: serde_json::Value) -> Option<Self>
    where
        Self: Sized;
}

impl<L> TransferableLog for L
where
    L: IsLog + Serialize + DeserializeOwned,
{
    fn export_log(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or(serde_json::Value::Null)
    }

    fn import_log(value: serde_json::Value) -> Option<Self> {
        crate::json_decode::from_value(value)
            .map_err(|e| eprintln!("Refusing an unreadable transferred log: {e}"))
            .ok()
    }
}

/// The exported log as it travels: compressed, unless compressing it does not
/// help.
///
/// # Why the field and not the frame
///
/// The relay copies a frame's `msg` through as a `RawValue` without ever
/// parsing it (`moirai-relay/src/routing.rs`), and that opacity is a stated
/// property rather than an implementation detail — it is what keeps the relay
/// independent of the operation type and what makes per-recipient encryption
/// additive later. Compressing the frame would end it. Compressing one field
/// inside `msg` leaves it exactly as it was.
///
/// # Why it is worth doing here in particular
///
/// This is the payload that *cannot* be made smaller by compacting. A sequence
/// CRDT keeps its whole causal history, so a model containing text grows the
/// exported log with session age whatever else is fixed — and that log is
/// unusually compressible, because most of it is the same member-id list and
/// the same operation shape repeated once per retained operation. Measured, on
/// a 800-operation three-replica string workload: **218 482 B of JSON becomes
/// 29 720 B, 7.4x**, deflate plus base64 included.
///
/// # Why base64, and why `Plain` is not dead code
///
/// A `TransportMessage` is one line of JSON, so a binary payload has to be
/// text; base64 gives back 4/3 of what deflate saved, which the ratio above
/// already accounts for. It also means the encoded form can be *larger* than
/// the input for something small or incompressible, so [`LogPayload::encode`]
/// keeps whichever is smaller. That makes the encoded size never exceed the
/// plain size, which is what lets `MAX_STATE_TRANSFER_LOG_BYTES` stay a bound
/// on the message as well as on memory.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "encoding", content = "log")]
pub enum LogPayload {
    /// The JSON [`TransferableLog::export_log`] produced, verbatim.
    Plain(serde_json::Value),
    /// The same JSON, zlib-deflated and base64-encoded.
    Deflate(String),
}

/// Largest log [`LogPayload::decode`] will *inflate*, in bytes, for a caller
/// that names no bound of its own.
///
/// Compression cuts both ways: at the ratios measured above a few megabytes
/// of base64 deflate expand to something on the order of a gigabyte.
/// Bounding the reader rather than trusting the sender is the same
/// discipline the relay's `read_frame` and the bootnode's `read_body`
/// already apply, and for the same reason: the socket is unauthenticated.
///
/// This default does not bound a node's state transfer. A node joining by
/// state transfer names its own bound to [`LogPayload::decode_within`], its
/// donor-side ceiling (`MAX_STATE_TRANSFER_LOG_BYTES` in `generic.rs`, 128
/// MiB): a payload a donor would refuse to send is one a joiner should
/// refuse to accept. That ceiling, not this one, is the one sized for a
/// 5,000-object model's logs (21 MB for the copy, 62 to 88 MB for the cut
/// source), which a relay session carries as chunk frames since SI.13 (D2).
/// The logs this default admits are smaller.
const MAX_INFLATED_BYTES: u64 = 48 * 1024 * 1024;

impl LogPayload {
    /// Encode an exported log, given the serialised form of it that the caller
    /// has already produced.
    ///
    /// Both arguments rather than one because the donor needs the serialised
    /// length anyway, to decide whether the transfer is within its ceiling at
    /// all, and serialising a large log twice is part of what this exists to
    /// avoid.
    pub fn encode(log: serde_json::Value, serialized: &[u8]) -> Self {
        use std::io::Write;

        use base64::Engine as _;

        let mut encoder =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        let deflated = encoder
            .write_all(serialized)
            .and_then(|()| encoder.finish());
        let Ok(deflated) = deflated else {
            // Writing to a `Vec` does not fail for any reason worth a distinct
            // wire form; send it uncompressed and let the ceiling do its job.
            return LogPayload::Plain(log);
        };
        let encoded = base64::engine::general_purpose::STANDARD.encode(deflated);
        if encoded.len() < serialized.len() {
            LogPayload::Deflate(encoded)
        } else {
            LogPayload::Plain(log)
        }
    }

    /// Recover the exported log, or `None` if this payload cannot be read
    /// or would inflate past [`MAX_INFLATED_BYTES`].
    ///
    /// `None` rather than an error type because the one caller already has a
    /// defined answer for a log it cannot parse — fall back to a delta sync —
    /// and a peer built from a different model is the likeliest cause either
    /// way.
    pub fn decode(self) -> Option<serde_json::Value> {
        self.decode_within(MAX_INFLATED_BYTES)
    }

    /// [`Self::decode`], refusing a payload that would inflate past `limit`
    /// bytes rather than allocating it.
    pub fn decode_within(self, limit: u64) -> Option<serde_json::Value> {
        match self {
            LogPayload::Plain(value) => crate::json_decode::checked_value(value)
                .map_err(|e| eprintln!("Refusing an unreadable plain log: {e}"))
                .ok(),
            LogPayload::Deflate(text) => crate::json_decode::decode(&inflate(&text, limit)?)
                .map_err(|e| eprintln!("Refusing an unreadable inflated log: {e}"))
                .ok(),
        }
    }

    /// This payload as a [`StateFrame`] carries it: `Plain` as the exact text
    /// of the value, a JSON string (DT.20), `Deflate` as it is.
    pub fn to_wire(&self) -> LogPayload {
        match self {
            LogPayload::Plain(value) => {
                LogPayload::Plain(serde_json::Value::String(value.to_string()))
            }
            LogPayload::Deflate(text) => LogPayload::Deflate(text.clone()),
        }
    }
}

/// Base64, then zlib, refusing an output past `limit` bytes rather than
/// allocating it.
fn inflate(text: &str, limit: u64) -> Option<Vec<u8>> {
    use std::io::Read;

    use base64::Engine as _;

    let deflated = base64::engine::general_purpose::STANDARD
        .decode(text)
        .ok()?;
    let mut raw = Vec::new();
    // One byte past the limit, so an oversized payload is detected rather
    // than silently truncated into something that might still parse — the
    // same shape as `moirai-bootnode`'s `read_body`.
    flate2::read::ZlibDecoder::new(&deflated[..])
        .take(limit.saturating_add(1))
        .read_to_end(&mut raw)
        .ok()?;
    (raw.len() as u64 <= limit).then_some(raw)
}

/// A `StateResponse` as it travels (DT.20, note 28 sections 3.4 and 3.5): the
/// donor's statement and signature, `null` for both from an unsigned donor,
/// beside the exact snapshot text and log bytes the statement hashes. `log`'s
/// `Plain` carries that text as a JSON string, never a value, so a joiner
/// hashes the string it was handed and parses from that same string.
///
/// The frame every `StateResponse` line decodes into. `TransportMessage`'s
/// `StateResponse` variant is the in-process form of an unsigned answer, and
/// travels as this frame ([`StateFrame::unsigned`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateFrame {
    /// The bytes of a [`TransferStatement`], lowercase hexadecimal, or `null`.
    #[serde(default, with = "hex_wire::optional")]
    pub statement: Option<Vec<u8>>,
    /// The donor's Ed25519 signature over `statement`, lowercase hexadecimal,
    /// or `null`.
    #[serde(default, with = "hex_wire::optional")]
    pub signature: Option<Vec<u8>>,
    /// The donor's serialized snapshot, the exact text it hashed.
    pub snapshot_bytes: String,
    /// The donor's log, via [`TransferableLog::export_log`], compressed unless
    /// compressing it does not help; `Plain` as text.
    pub log: LogPayload,
    /// The log this snapshot belongs to.
    pub log_id: LogId,
}

impl StateFrame {
    /// An unsigned answer, as the in-process `StateResponse` travels.
    pub fn unsigned<O: Serialize>(
        snapshot: &StateSnapshot<O>,
        log: &LogPayload,
        log_id: &LogId,
    ) -> serde_json::Result<Self> {
        Ok(Self {
            statement: None,
            signature: None,
            snapshot_bytes: serde_json::to_string(snapshot)?,
            log: log.to_wire(),
            log_id: log_id.clone(),
        })
    }

    /// This frame as the in-process `StateResponse` holds it: the snapshot
    /// parsed from its text and `Plain` text parsed into its value; the
    /// frame back when either does not read.
    pub(crate) fn into_unsigned<O: DeserializeOwned>(
        self,
    ) -> Result<(StateSnapshot<O>, LogPayload, LogId), Self> {
        let Ok(snapshot) = crate::json_decode::decode(self.snapshot_bytes.as_bytes()) else {
            return Err(self);
        };
        let log = match self.log {
            LogPayload::Plain(serde_json::Value::String(ref text)) => {
                match crate::json_decode::decode(text.as_bytes()) {
                    Ok(value) => LogPayload::Plain(value),
                    Err(_) => return Err(self),
                }
            }
            LogPayload::Plain(_) => return Err(self),
            LogPayload::Deflate(text) => LogPayload::Deflate(text),
        };
        Ok((snapshot, log, self.log_id))
    }

    /// The exact uncompressed log bytes this frame carries: the `Plain` text as
    /// it travelled, or the `Deflate` form inflated under `limit`. `None` for
    /// a `Plain` value that is not text, or a payload that does not inflate
    /// within the bound. What a donor's statement hashes, and what a joiner
    /// parses after the hash matched: never a re-serialization.
    pub(crate) fn log_bytes(&self, limit: u64) -> Option<Vec<u8>> {
        match &self.log {
            LogPayload::Plain(serde_json::Value::String(text)) => Some(text.as_bytes().to_vec()),
            LogPayload::Plain(_) => None,
            LogPayload::Deflate(text) => inflate(text, limit),
        }
    }
}

/// `TransportMessage::StateResponse`'s wire form: the unsigned [`StateFrame`].
pub(crate) fn serialize_unsigned_response<O: Serialize, S: Serializer>(
    snapshot: &StateSnapshot<O>,
    log: &LogPayload,
    log_id: &LogId,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::ser::Error as _;

    StateFrame::unsigned(snapshot, log, log_id)
        .map_err(S::Error::custom)?
        .serialize(serializer)
}

/// Field 0 of a transfer statement (note 28 section 3.4): the 25 raw bytes of
/// the signing domain, so that a statement's signature can never be read as a
/// signature over anything else.
pub const TRANSFER_DOMAIN: &[u8] = b"moirai/state-transfer/v1\0";

/// Field 1 of a transfer statement: the encoding version.
const TRANSFER_ENCODING_VERSION: u8 = 1;

/// What a donor signs about one state transfer (note 28 section 3.4): that it,
/// admitted at the joiner's heads, holds this log as the bytes beside the
/// statement say, in answer to this request.
///
/// [`TransferStatement::to_bytes`] lays the fields out with the governance
/// writer's conventions: big-endian integers, `u32` length prefixes and
/// counts, fixed 32-byte keys and hashes. The heads are written ascending
/// without duplicates and the frontier ascending by key with zero entries
/// omitted, whatever order the fields hold, so two equal statements are equal
/// bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferStatement {
    /// The joiner's principal (field 2).
    pub requester: [u8; 32],
    /// The donor's principal, equal to the signing key (field 3).
    pub donor: [u8; 32],
    /// The request's nonce (field 4).
    pub nonce: [u8; 32],
    /// The whole `LogId` text (field 5).
    pub log_id: String,
    /// The rules digest of the descriptor the donor's log retains (field 6).
    pub rules_digest: [u8; 32],
    /// The governance session, the genesis hash (field 7).
    pub session: [u8; 32],
    /// The donor's governance heads at capture (field 8).
    pub donor_heads: Vec<[u8; 32]>,
    /// The donor's delivered frontier, by principal key (field 9).
    pub frontier: Vec<([u8; 32], u64)>,
    /// SHA-256 of the exact snapshot bytes carried (field 10).
    pub snapshot_sha256: [u8; 32],
    /// Their length (field 10).
    pub snapshot_len: u64,
    /// SHA-256 of the exact uncompressed log bytes (field 11).
    pub log_sha256: [u8; 32],
    /// Their length (field 11).
    pub log_len: u64,
}

impl TransferStatement {
    /// The heads, ascending, without duplicates.
    fn canonical_heads(&self) -> Vec<[u8; 32]> {
        let mut heads = self.donor_heads.clone();
        heads.sort_unstable();
        heads.dedup();
        heads
    }

    /// The frontier, ascending by key, zero entries omitted.
    pub fn canonical_frontier(&self) -> Vec<([u8; 32], u64)> {
        let mut frontier: Vec<([u8; 32], u64)> = self
            .frontier
            .iter()
            .copied()
            .filter(|(_, count)| *count != 0)
            .collect();
        frontier.sort_unstable();
        frontier
    }

    /// The bytes a donor signs, as note 28 section 3.4 lays them out.
    pub fn to_bytes(&self) -> Vec<u8> {
        let heads = self.canonical_heads();
        let frontier = self.canonical_frontier();
        let mut out = Vec::with_capacity(
            TRANSFER_DOMAIN.len()
                + 1
                + 3 * 32
                + 4
                + self.log_id.len()
                + 2 * 32
                + 4
                + 32 * heads.len()
                + 4
                + 40 * frontier.len()
                + 2 * 40,
        );
        out.extend_from_slice(TRANSFER_DOMAIN);
        out.push(TRANSFER_ENCODING_VERSION);
        out.extend_from_slice(&self.requester);
        out.extend_from_slice(&self.donor);
        out.extend_from_slice(&self.nonce);
        out.extend_from_slice(&length_prefix(self.log_id.len()));
        out.extend_from_slice(self.log_id.as_bytes());
        out.extend_from_slice(&self.rules_digest);
        out.extend_from_slice(&self.session);
        out.extend_from_slice(&length_prefix(heads.len()));
        for head in &heads {
            out.extend_from_slice(head);
        }
        out.extend_from_slice(&length_prefix(frontier.len()));
        for (key, count) in &frontier {
            out.extend_from_slice(key);
            out.extend_from_slice(&count.to_be_bytes());
        }
        out.extend_from_slice(&self.snapshot_sha256);
        out.extend_from_slice(&self.snapshot_len.to_be_bytes());
        out.extend_from_slice(&self.log_sha256);
        out.extend_from_slice(&self.log_len.to_be_bytes());
        out
    }

    /// Read a statement back from its bytes, or `None` when they are not one:
    /// another domain or version, a field cut short, or bytes left over.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader { bytes, at: 0 };
        if reader.take(TRANSFER_DOMAIN.len())? != TRANSFER_DOMAIN
            || reader.take(1)? != [TRANSFER_ENCODING_VERSION]
        {
            return None;
        }
        let requester = reader.b32()?;
        let donor = reader.b32()?;
        let nonce = reader.b32()?;
        let log_id_len = reader.u32()? as usize;
        let log_id = String::from_utf8(reader.take(log_id_len)?.to_vec()).ok()?;
        let rules_digest = reader.b32()?;
        let session = reader.b32()?;
        let head_count = reader.u32()? as usize;
        let mut donor_heads = Vec::with_capacity(head_count.min(bytes.len() / 32));
        for _ in 0..head_count {
            donor_heads.push(reader.b32()?);
        }
        let frontier_count = reader.u32()? as usize;
        let mut frontier = Vec::with_capacity(frontier_count.min(bytes.len() / 40));
        for _ in 0..frontier_count {
            let key = reader.b32()?;
            frontier.push((key, reader.u64()?));
        }
        let snapshot_sha256 = reader.b32()?;
        let snapshot_len = reader.u64()?;
        let log_sha256 = reader.b32()?;
        let log_len = reader.u64()?;
        if reader.at != bytes.len() {
            return None;
        }
        Some(Self {
            requester,
            donor,
            nonce,
            log_id,
            rules_digest,
            session,
            donor_heads,
            frontier,
            snapshot_sha256,
            snapshot_len,
            log_sha256,
            log_len,
        })
    }
}

/// A `u32` length prefix or count, big-endian. A count past `u32::MAX` cannot
/// occur here: every list is bounded by a frame of at most a few megabytes.
fn length_prefix(n: usize) -> [u8; 4] {
    u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes()
}

/// A cursor over statement bytes.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(n)?;
        let out = self.bytes.get(self.at..end)?;
        self.at = end;
        Some(out)
    }

    fn b32(&mut self) -> Option<[u8; 32]> {
        self.take(32)?.try_into().ok()
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
}

/// What an imported log says about itself, as the application reads it out of
/// its own log type (note 28 section 3.6, step 9): the document id and rules
/// digest its header names, the rules digest recomputed from the descriptor
/// it retains, and whether the table rebuilt from that descriptor is the one
/// it carries. The node compares these with the request and the statement;
/// the hook only reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferHeader {
    pub document_id: Option<String>,
    pub header_rules_digest: Option<[u8; 32]>,
    pub retained_rules_digest: Option<[u8; 32]>,
    pub table_matches: bool,
}

/// The application's header hook, installed beside its import function by
/// [`GenericNode::enable_transfer_header`]. Handed a log, never the node's own
/// copy of it on the joiner's side: the detached log a transfer imported.
///
/// [`GenericNode::enable_transfer_header`]: crate::generic::GenericNode::enable_transfer_header
pub type TransferHeaderFn<L> = fn(&L) -> TransferHeader;

/// Why a governed joiner refused a state transfer, spelled as note 28 section
/// 3.6 spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransferRefusal {
    Unsolicited,
    StaleNonce,
    WrongDonor,
    WrongRequester,
    WrongLog,
    WrongSession,
    DonorNotAdmitted,
    BadSignature,
    SnapshotMismatch,
    LogMismatch,
    Unreadable,
    WrongHeaderId,
    RulesMismatch,
    TableMismatch,
    FrontierMismatch,
    MaskDisagrees,
    SuffixSignature,
}

impl TransferRefusal {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Unsolicited => "unsolicited",
            Self::StaleNonce => "stale_nonce",
            Self::WrongDonor => "wrong_donor",
            Self::WrongRequester => "wrong_requester",
            Self::WrongLog => "wrong_log",
            Self::WrongSession => "wrong_session",
            Self::DonorNotAdmitted => "donor_not_admitted",
            Self::BadSignature => "bad_signature",
            Self::SnapshotMismatch => "snapshot_mismatch",
            Self::LogMismatch => "log_mismatch",
            Self::Unreadable => "unreadable",
            Self::WrongHeaderId => "wrong_header_id",
            Self::RulesMismatch => "rules_mismatch",
            Self::TableMismatch => "table_mismatch",
            Self::FrontierMismatch => "frontier_mismatch",
            Self::MaskDisagrees => "mask_disagrees",
            Self::SuffixSignature => "suffix_signature",
        }
    }
}

/// SHA-256 and byte length: what fields 10 and 11 of a statement bind.
pub(crate) fn digest_of(bytes: &[u8]) -> ([u8; 32], u64) {
    use sha2::Digest as _;

    (sha2::Sha256::digest(bytes).into(), bytes.len() as u64)
}

/// The 32 key bytes a principal's display id names (64 hexadecimal
/// characters), or `None` for an id that is not a key. A governance hash is
/// spelled the same way (`GET /api/governance/ops/{hash}`).
pub fn key_bytes_of(id: &str) -> Option<[u8; 32]> {
    let text = id.as_bytes();
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (byte, pair) in out.iter_mut().zip(text.chunks_exact(2)) {
        *byte = hex_pair(pair)?;
    }
    Some(out)
}

/// One byte from two lowercase hexadecimal digits, the one spelling a display
/// id and the transfer frames use. Spelled out rather than left to
/// `u8::from_str_radix`, which also takes uppercase and a leading `+`, as
/// `PublicKey::from_display_id` does (that one is crypto-only and checks the
/// key, so it is not reused here).
fn hex_pair(pair: &[u8]) -> Option<u8> {
    const fn nibble(digit: u8) -> Option<u8> {
        match digit {
            b'0'..=b'9' => Some(digit - b'0'),
            b'a'..=b'f' => Some(digit - b'a' + 10),
            _ => None,
        }
    }
    let [high, low] = pair else { return None };
    Some((nibble(*high)? << 4) | nibble(*low)?)
}

/// A fresh request nonce: 32 bytes from the operating system's random source
/// (note 28 section 3.3). `None` when the source fails, and the request is not
/// sent: a nonce that is not fresh is not a nonce.
pub(crate) fn fresh_nonce() -> Option<[u8; 32]> {
    let mut nonce = [0u8; 32];
    getrandom::fill(&mut nonce).ok()?;
    Some(nonce)
}

/// Lowercase hexadecimal on the wire for the transfer frames' byte fields:
/// a request's nonce, a response's statement and signature (note 28 sections
/// 3.3 and 3.4).
pub(crate) mod hex_wire {
    use serde::{de::Error as _, Deserialize, Deserializer, Serializer};

    fn encode(bytes: &[u8]) -> String {
        use std::fmt::Write as _;

        bytes
            .iter()
            .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
                let _ = write!(out, "{byte:02x}");
                out
            })
    }

    fn decode(text: &str) -> Option<Vec<u8>> {
        if !text.len().is_multiple_of(2) {
            return None;
        }
        text.as_bytes()
            .chunks_exact(2)
            .map(super::hex_pair)
            .collect()
    }

    /// Exactly 32 bytes, as 64 hexadecimal characters.
    pub(crate) mod bytes32 {
        use super::*;

        pub(crate) fn serialize<S: Serializer>(
            bytes: &[u8; 32],
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(&encode(bytes))
        }

        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<[u8; 32], D::Error> {
            let text = String::deserialize(deserializer)?;
            decode(&text)
                .and_then(|bytes| bytes.try_into().ok())
                .ok_or_else(|| D::Error::custom("expected 64 hexadecimal characters"))
        }
    }

    /// Any number of bytes, or `null`.
    pub(crate) mod optional {
        use super::*;

        pub(crate) fn serialize<S: Serializer>(
            bytes: &Option<Vec<u8>>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            match bytes {
                Some(bytes) => serializer.serialize_some(&encode(bytes)),
                None => serializer.serialize_none(),
            }
        }

        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<Vec<u8>>, D::Error> {
            Option::<String>::deserialize(deserializer)?
                .map(|text| {
                    decode(&text).ok_or_else(|| D::Error::custom("expected hexadecimal bytes"))
                })
                .transpose()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(value: serde_json::Value) -> (LogPayload, Option<serde_json::Value>) {
        let serialized = serde_json::to_vec(&value).unwrap();
        let payload = LogPayload::encode(value, &serialized);
        let wire = serde_json::to_string(&payload).unwrap();
        let back: LogPayload = serde_json::from_str(&wire).unwrap();
        (payload, back.decode())
    }

    #[test]
    fn a_repetitive_log_compresses_and_comes_back_unchanged() {
        // The shape a real exported log has: the same member-id list and the
        // same operation repeated once per retained operation.
        let entry = serde_json::json!({
            "op": {"Inc": 1.0},
            "tag": {"id": {"idx": 0, "resolver": ["049aa19e3a6a", "6bf2940fe957"], "seq": 1},
                    "lamport": 1}
        });
        let value = serde_json::json!({"unstable": vec![entry; 500]});
        let plain = serde_json::to_vec(&value).unwrap().len();
        let (payload, back) = round_trip(value.clone());

        assert!(matches!(payload, LogPayload::Deflate(_)));
        assert_eq!(back, Some(value));
        let encoded = serde_json::to_string(&payload).unwrap().len();
        assert!(
            encoded * 5 < plain,
            "expected better than 5x on a log of this shape, got {plain} -> {encoded}"
        );
    }

    #[test]
    fn a_small_log_is_left_alone() {
        let value = serde_json::json!({"stable": 0.0, "unstable": []});
        let (payload, back) = round_trip(value.clone());
        assert!(matches!(payload, LogPayload::Plain(_)));
        assert_eq!(back, Some(value));
    }

    #[test]
    fn an_oversized_inflation_is_refused_rather_than_allocated() {
        use std::io::Write;

        use base64::Engine as _;

        // A frame the relay would happily carry, holding far more than the
        // ceiling once inflated.
        let bomb = vec![b'x'; (MAX_INFLATED_BYTES + 1) as usize];
        let mut encoder =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&bomb).unwrap();
        let deflated = encoder.finish().unwrap();
        assert!(
            deflated.len() < 64 * 1024,
            "the point of this test is that a small frame inflates past the ceiling"
        );

        let payload =
            LogPayload::Deflate(base64::engine::general_purpose::STANDARD.encode(deflated));
        assert_eq!(payload.decode(), None);
    }
}
