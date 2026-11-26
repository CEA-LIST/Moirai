//! Transport abstraction for Moirai CRDT.
//!
//! This module provides a transport-independent interface for sending and receiving
//! CRDT events between replicas. Different implementations can use TCP, WebRTC,
//! WebSocket, or any other communication channel.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                    Moirai CRDT Core                         │
//! └──────────────────────────┬──────────────────────────────────┘
//!                            │
//!                            ▼
//! ┌─────────────────────────────────────────────────────────────┐
//! │                    Message Format Layer                     │
//! │              (EventMessage, BatchMessage, SinceMessage)     │
//! └──────────────────────────┬──────────────────────────────────┘
//!                            │
//!           ┌────────────────┼────────────────┐
//!           ▼                ▼                ▼
//!    ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
//!    │ TCP/Docker  │  │   WebRTC    │  │  WebSocket  │
//!    │  Transport  │  │  Transport  │  │  Transport  │
//!    └─────────────┘  └─────────────┘  └─────────────┘
//! ```

use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize, Serializer};
use std::io::{self, Write};
use std::net::TcpStream;

use crate::log_id::LogId;
use crate::message::{BatchMessage, EventMessage, SinceMessage};
use moirai_governance::SignedGovOp;
use moirai_protocol::broadcast::tcsb::StateSnapshot;
use moirai_protocol::governance::hash::Hash;

use crate::state_transfer::{LogPayload, StateFrame};

/// The most governance operations one frame may carry, in either direction
/// (ported from `eab1c73`).
///
/// A bound rather than a budget, and on the *count* rather than the bytes
/// because of what the count costs: every operation in a governance frame goes
/// through [`SignedGovOp`]'s codec and the plane's merge, which verify
/// signatures. A peer naming a hundred thousand operations would otherwise buy
/// seconds of a replica's event loop for one frame.
///
/// Sized so that a heal after a long partition still moves in a handful of
/// rounds: a receiver that is behind asks again with whatever
/// [`moirai_governance::Merged::missing`] still names, so a truncated answer
/// costs a round trip and never a lost operation.
pub const MAX_GOVERNANCE_BATCH: usize = 256;

/// Peer identifier type
pub type PeerId = String;

/// Messages that can be sent over any transport
///
/// `remote = "Self"`: the derived code is the inherent `serialize` and
/// `deserialize` below, which the trait impls wrap, so that an unsigned
/// `StateResponse` line reads back as [`TransportMessage::StateResponse`]
/// (see [`TransportMessage::read_back`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    remote = "Self",
    tag = "type",
    bound(serialize = "O: Serialize", deserialize = "O: DeserializeOwned")
)]
pub enum TransportMessage<O>
where
    O: Serialize + DeserializeOwned,
{
    /// Wraps moirai protocol events for transport-agnostic dispatch
    Event {
        event: EventMessage<O>,
    },
    Batch {
        batch: BatchMessage<O>,
    },
    SyncRequest {
        since: SinceMessage,
    },

    /// "I have nothing; send me everything."
    ///
    /// Sent instead of `SyncRequest` by a replica with no history at all,
    /// because a `SyncRequest` is answered out of the outbox and the outbox
    /// holds only what is not yet causally stable. Carries the requester's id
    /// so that the donor can tell a *fresh* joiner from a *returning* member
    /// and refuse the latter — wholesale adoption would discard whatever a
    /// returning member did while it was away. Merging the two is phase 3.
    ///
    /// The in-process form, with no nonce: handled as a request under the
    /// zero nonce, and on the wire it reads back as [`Self::StateRequestFrame`]
    /// with that nonce. What a node sends is the frame.
    #[serde(skip_deserializing)]
    StateRequest {
        #[serde(deserialize_with = "crate::message::deserialize_replica_id")]
        id: PeerId,
        /// The log the requester hosts. A donor hosting a different log answers
        /// `StateUnavailable` instead of a snapshot: adopting state across a
        /// log boundary would silently splice two histories that never merge.
        ///
        /// `Event`, `Batch` and `SyncRequest` carry no such field because the
        /// `Message` they wrap already does; these three variants are the ones
        /// that travel without a `Message` inside.
        log_id: LogId,
    },
    /// The compacted state, and the causal bookkeeping that makes sense of it.
    ///
    /// The two travel together on purpose: a matrix clock claiming operations
    /// the log does not contain would make the joiner reject them as duplicates
    /// forever.
    ///
    /// The in-process form of an unsigned answer. It travels as the
    /// [`StateFrame`] [`Self::StateResponseFrame`] carries, with `null` for
    /// the statement and the signature (DT.20), and every `StateResponse` line
    /// decodes as that frame.
    #[serde(
        skip_deserializing,
        serialize_with = "crate::state_transfer::serialize_unsigned_response"
    )]
    StateResponse {
        snapshot: StateSnapshot<O>,
        /// The donor's log, via `TransferableLog::export_log`, compressed
        /// unless compressing it does not help. See [`LogPayload`].
        log: LogPayload,
        /// The log this snapshot belongs to. A joiner refuses a response for a
        /// log it does not host, however plausible the payload looks.
        log_id: LogId,
    },
    /// A `StateRequest` as it travels (DT.20, note 28 section 3.3).
    #[serde(rename = "StateRequest")]
    StateRequestFrame {
        #[serde(deserialize_with = "crate::message::deserialize_replica_id")]
        id: PeerId,
        /// See [`Self::StateRequest`].
        log_id: LogId,
        /// Fresh for every request, 32 bytes from the operating system's
        /// random source, as 64 lowercase hexadecimal characters on the wire.
        /// A governed joiner adopts only the answer whose signed statement
        /// names the nonce of the request outstanding for the log. A request
        /// that names none reads as the zero nonce, which no governed joiner
        /// has outstanding.
        #[serde(default, with = "crate::state_transfer::hex_wire::bytes32")]
        nonce: [u8; 32],
    },
    /// A `StateResponse` as it travels: the exact bytes the donor hashed,
    /// beside its signed statement over those hashes (DT.20, note 28 sections
    /// 3.4 and 3.5); an ungoverned donor, or one with no key, sends `null`
    /// for both.
    #[serde(rename = "StateResponse")]
    StateResponseFrame(StateFrame),
    /// The donor declined. The requester falls back to `SyncRequest`, which is
    /// the correct behaviour for a returning member and a harmless one for a
    /// peer that simply cannot serve a transfer.
    StateUnavailable {
        reason: String,
        /// The log the *donor* hosts, so a refusal across a log boundary names
        /// the boundary instead of looking like a donor with nothing to give.
        log_id: LogId,
    },

    /// Hello handshake - announces replica identity
    Hello {
        #[serde(deserialize_with = "crate::message::deserialize_replica_id")]
        id: PeerId,
        metadata: Option<String>,
    },
    /// Acknowledgment
    Ack {
        #[serde(deserialize_with = "crate::message::deserialize_replica_id")]
        from: PeerId,
    },
    /// Peer disconnecting gracefully
    Goodbye {
        #[serde(deserialize_with = "crate::message::deserialize_replica_id")]
        id: PeerId,
    },
    /// Raw payload
    Raw {
        payload: O,
    },
    /// One piece of a message too long for one frame on a bounded link
    /// (SI.13 D2): `data` is the `index`th of `count` consecutive pieces of
    /// the message's JSON text. A relay session writes a message above its
    /// frame bound as chunks and reassembles them before the node sees the
    /// message, so nothing above the transport ever handles one.
    Chunk {
        /// Distinguishes one chunked message from the next of one sender.
        id: u64,
        index: u32,
        count: u32,
        data: String,
    },

    /// One governance operation, for the plane every hosted log of the
    /// receiving node reads (ported from `eab1c73`).
    ///
    /// The governance operation type is fixed by design, which is what lets one
    /// membership log govern logs of any operation type, so the three
    /// governance variants name [`SignedGovOp`] outright while the enum stays
    /// generic in `O`.
    Governance {
        /// Boxed because a `SignedGovOp` is several times larger than every
        /// other variant, and an unboxed field would make every model frame
        /// that size. `serde` sees through the box, so the wire is unchanged.
        op: Box<SignedGovOp>,
    },
    /// "I am missing these governance operations; send me what you hold."
    ///
    /// A receiver that cannot resolve a declared governance cut names the exact
    /// hashes it lacks and asks the peer that sent the frame, which applied
    /// that cut before it could issue under it.
    GovernanceRequest {
        missing: Vec<Hash>,
    },
    /// The operations a peer asked for, as many of them as the holder has.
    ///
    /// An operation whose own predecessors the requester also lacks is parked
    /// rather than applied, and the requester asks again for what is still
    /// missing, so the exchange converges in as many rounds as the gap is deep.
    GovernanceResponse {
        ops: Vec<SignedGovOp>,
    },
}

impl<O: Serialize + DeserializeOwned> Serialize for TransportMessage<O> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Self::serialize(self, serializer)
    }
}

impl<'de, O: Serialize + DeserializeOwned> Deserialize<'de> for TransportMessage<O> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::deserialize(deserializer).map(Self::read_back)
    }
}

impl<O: Serialize + DeserializeOwned> TransportMessage<O> {
    /// An unsigned `StateResponse` frame whose snapshot and log both read is
    /// the in-process [`Self::StateResponse`], as before DT.20; a signed
    /// one, or one that does not read, stays a frame, for the node to judge
    /// from its exact bytes.
    fn read_back(self) -> Self {
        match self {
            Self::StateResponseFrame(frame)
                if frame.statement.is_none() && frame.signature.is_none() =>
            {
                match frame.into_unsigned() {
                    Ok((snapshot, log, log_id)) => Self::StateResponse {
                        snapshot,
                        log,
                        log_id,
                    },
                    Err(frame) => Self::StateResponseFrame(frame),
                }
            }
            other => other,
        }
    }
}

/// Error type for transport operations
#[derive(Debug)]
pub enum TransportError {
    Io(io::Error),
    Serialization(String),
    PeerNotFound(PeerId),
    ConnectionClosed(PeerId),
    WouldBlock,
    Other(String),
}

impl From<io::Error> for TransportError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::WouldBlock {
            TransportError::WouldBlock
        } else {
            TransportError::Io(e)
        }
    }
}

impl From<serde_json::Error> for TransportError {
    fn from(e: serde_json::Error) -> Self {
        TransportError::Serialization(e.to_string())
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::Io(e) => write!(f, "IO error: {}", e),
            TransportError::Serialization(s) => write!(f, "Serialization error: {}", s),
            TransportError::PeerNotFound(p) => write!(f, "Peer not found: {}", p),
            TransportError::ConnectionClosed(p) => write!(f, "Connection closed: {}", p),
            TransportError::WouldBlock => write!(f, "Would block"),
            TransportError::Other(s) => write!(f, "{}", s),
        }
    }
}

impl std::error::Error for TransportError {}

/// Result type for transport operations
pub type TransportResult<T> = Result<T, TransportError>;

/// Write one newline-delimited JSON frame.
///
/// The framing every transport in this crate uses, in one place. It is
/// deliberately generic over the value rather than fixed to
/// [`TransportMessage`]: the relay transport writes the same framing around an
/// *envelope* that carries a `TransportMessage` as one of its fields, so both
/// share the codec and neither owns it.
pub(crate) fn write_frame<T: Serialize>(stream: &mut TcpStream, value: &T) -> TransportResult<()> {
    let json = serde_json::to_string(value)?;
    writeln!(stream, "{}", json)?;
    stream.flush()?;
    Ok(())
}

/// Resolve `host:port` to the addresses to try, in order.
///
/// [`TcpStream::connect`] does this itself, and every transport here has stopped
/// using it: a dial with no timeout is what a black-holed address turns into a
/// stalled event loop, so the resolution has to be separate from the connect.
///
/// The DNS lookup itself is still unbounded. Nothing in `std` bounds it, and a
/// hanging resolver is a different failure from an unreachable peer — worth
/// naming rather than pretending the timeout below covers it.
pub(crate) fn resolve(addr: &str) -> TransportResult<Vec<std::net::SocketAddr>> {
    use std::net::ToSocketAddrs;
    let resolved: Vec<_> = addr.to_socket_addrs()?.collect();
    if resolved.is_empty() {
        return Err(TransportError::Other(format!(
            "`{addr}` resolved to no address"
        )));
    }
    Ok(resolved)
}

/// Dial `addr`, giving up after `timeout`.
///
/// Every address the name resolves to is tried in turn, which is what
/// [`TcpStream::connect`] does — the timeout applies per address, so a dual-stack
/// name whose first family is unreachable still reaches the second.
pub(crate) fn dial(addr: &str, timeout: std::time::Duration) -> TransportResult<TcpStream> {
    let mut last = None;
    for target in resolve(addr)? {
        match TcpStream::connect_timeout(&target, timeout) {
            Ok(stream) => return Ok(stream),
            Err(e) => last = Some(e),
        }
    }
    Err(last
        .map(TransportError::from)
        .unwrap_or_else(|| TransportError::Other(format!("could not dial `{addr}`"))))
}

/// Connection status
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerStatus {
    Connected,
    Paused,
    Disconnected,
    Connecting,
}

/// Information about a peer
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub id: PeerId,
    pub address: String,
    pub status: PeerStatus,
    pub buffered_messages: usize,
}

/// Transport-agnostic interface for CRDT replication.
///

pub trait CrdtTransport {
    /// The operation type this transport handles
    type Op: Serialize + DeserializeOwned + Clone;

    /// Get this replica's ID
    fn local_id(&self) -> &PeerId;

    /// Send a message to a specific peer
    fn send(&mut self, peer: &PeerId, msg: TransportMessage<Self::Op>) -> TransportResult<()>;

    /// Broadcast a message to all connected (non-paused) peers
    fn broadcast(&mut self, msg: TransportMessage<Self::Op>) -> TransportResult<()>;

    /// Try to receive a message (non-blocking)
    fn try_recv(&mut self) -> TransportResult<Option<(PeerId, TransportMessage<Self::Op>)>>;

    /// Get list of all peers
    fn peers(&self) -> Vec<PeerInfo>;

    /// Check if a specific peer is connected
    fn is_connected(&self, peer: &PeerId) -> bool;

    /// Pause communication with a peer (for simulation)
    fn pause_peer(&mut self, peer: &PeerId) -> TransportResult<()>;

    /// Resume communication
    /// Buffered messages will be delivered
    fn resume_peer(&mut self, peer: &PeerId) -> TransportResult<()>;

    /// Pause all peers
    fn pause_all(&mut self) -> TransportResult<()>;

    /// Resume all peers
    fn resume_all(&mut self) -> TransportResult<()>;

    /// Get number of buffered messages for a peer
    fn buffered_count(&self, peer: &PeerId) -> usize;

    /// Accept new incoming connections (if applicable)
    fn accept_connections(&mut self) -> TransportResult<Vec<PeerId>>;

    /// Learn how to reach `peer`, so the next [`connect_to_peers`] can dial it.
    ///
    /// Returns `true` when this is new information — a peer that was unknown,
    /// or one whose address changed — so a caller can tell a discovery round
    /// that changed the roster from one that did not.
    ///
    /// The default is a no-op returning `false`, for transports that find
    /// their peers themselves and have no address book to update.
    ///
    /// [`connect_to_peers`]: CrdtTransport::connect_to_peers
    fn add_peer(&mut self, _peer: PeerId, _addr: String) -> bool {
        false
    }

    /// Connect to configured/known peers.
    ///
    /// Necessary for transports that require explicit connections (e.g. TCP)
    /// The default implementation is a no-op, for transports that discover peers automatically (e.g. gossip).
    fn connect_to_peers(&mut self) -> TransportResult<Vec<PeerId>> {
        Ok(vec![])
    }

    /// How each known peer is currently reached, as a short label.
    ///
    /// Empty by default, and that is the honest answer for a transport with one
    /// way of reaching a peer: there is no route to report because there is no
    /// choice. A composite over several providers overrides it, and that is what
    /// `/api/metrics` surfaces so an operator can see that one edge is direct
    /// and another relayed instead of inferring it from throughput.
    fn routes(&self) -> Vec<(PeerId, &'static str)> {
        Vec::new()
    }

    /// Learn where a relay is, so peers that cannot be dialled directly can
    /// still be reached.
    ///
    /// The endpoint is advertised by the bootnode rather than configured on the
    /// replica, so it arrives at run time with a roster and can change; hence a
    /// method rather than a constructor argument.
    ///
    /// Default is a no-op, exactly like [`add_peer`]: a transport with no
    /// notion of a relay ignores it, which is what keeps the whole relay path
    /// additive — a replica with no `BOOTNODE_URL` never hears of one and
    /// behaves as it did before.
    ///
    /// [`add_peer`]: CrdtTransport::add_peer
    fn set_relay(&mut self, _session: &str, _addr: &str) {}

    /// Get all messages buffered while a peer was paused.
    ///
    /// Called after [`resume_peer`] to deliver messages that arrived during the
    /// partition. The default implementation returns an empty vec.
    fn drain_buffer(&mut self, _peer: &PeerId) -> Vec<TransportMessage<Self::Op>> {
        vec![]
    }
}
