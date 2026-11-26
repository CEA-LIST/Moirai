//! DT.164a3 oracle shim (spec: cea-cdrt-knowledge/spec/items/DT.164a3.md; port design
//! section 2.4): the names 388715b's governance tests took from `moirai_protocol::log_id`,
//! on this tree. Model-store moved the log id to `moirai-network`, which this crate
//! cannot depend on, and the governance crate takes the log as its text (hook H1), so the
//! tests keep 388715b's id text and hand `as_str()` to the authenticator.
#![allow(dead_code)]

use std::{fmt, sync::Arc};

use moirai_protocol::{
    broadcast::{
        internalizer::{Resolver, SharedInterner},
        message::{BatchMessage, EventMessage, SinceMessage},
        tcsb::{StabilitySnapshot, StateSnapshot, Tcsb},
    },
    data_type::{replicated::ReplicatedDataType, sequential::SequentialDataType},
    replica::{Replica, ReplicaId},
    state::{log::IsLog, po_log::POLog},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// 388715b's `LogId` text: 32 lowercase hex characters, optionally `_` and a name.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogId(Arc<str>);

impl LogId {
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        let text: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        Self(Arc::from(text.as_str()))
    }

    pub fn from_bytes_named(bytes: [u8; 16], name: &str) -> Self {
        let bare = Self::from_bytes(bytes);
        let kept: String = name.chars().filter(char::is_ascii_alphanumeric).take(32).collect();
        if kept.is_empty() {
            return bare;
        }
        Self(Arc::from(format!("{bare}_{kept}").as_str()))
    }

    /// shortcut: accepts what 388715b accepts only for the well-formed ids the tests pass.
    pub fn parse(text: &str) -> Result<Self, String> {
        let hex = text.get(..32).ok_or_else(|| format!("length {}", text.len()))?;
        if !hex.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')) {
            return Err(format!("not lowercase hex: {text}"));
        }
        Ok(Self(Arc::from(text)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for LogId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for LogId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LogId({})", self.0)
    }
}

/// 388715b's `StableState = Vec<T>` on 5be63b1's `Sequential`: every stable
/// operation is kept, in the order it became stable (adaptation S14 of the
/// DT.164a3 spec: a test's own data type restated on the new data type traits).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound(serialize = "T: Serialize", deserialize = "T: Deserialize<'de>"))]
pub struct Kept<T>(pub Vec<T>);

impl<T> Default for Kept<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T: Clone + fmt::Debug> SequentialDataType for Kept<T> {
    type Update = T;
    // c6a4989 (Léo) adds Rejection and is_enabled to the sequential trait: every update is enabled.
    type Rejection = std::convert::Infallible;

    fn apply(&mut self, update: &T) {
        self.0.push(update.clone());
    }

    fn is_enabled(&self, _update: &T) -> Result<(), std::convert::Infallible> {
        Ok(())
    }

    fn is_default(&self) -> bool {
        self.0.is_empty()
    }
}

/// S14: what 388715b's `impl ReplicatedDataType for T { StableState = Vec<T>;
/// Rejection = Infallible }` plus `impl UsesUnstableService for T {}` gave: the
/// operation is its own update, every operation is enabled, stabilizing keeps
/// it, a reset prunes. The redundancy rules (`CausalCompaction`) stay in the
/// test that defines the type, as they were in its `ReplicatedDataType` impl.
#[macro_export]
macro_rules! kept_data_type {
    ($t:ty) => {
        impl moirai_protocol::data_type::replicated::ReplicatedDataType for $t {
            type Update = $t;
            type Stable = Kept<$t>;
            type Rejection = std::convert::Infallible;
        }
        impl<U> moirai_protocol::data_type::replicated::Precondition<U> for $t {
            fn is_enabled(
                _stable: &Kept<$t>,
                _unstable: &U,
                _update: &$t,
            ) -> Result<(), std::convert::Infallible> {
                Ok(())
            }
        }
        impl<U> moirai_protocol::data_type::replicated::CausalStabilize<U> for $t {}
        impl<U> moirai_protocol::data_type::replicated::CausalReset<U> for $t {}
    };
}

/// 388715b's `IsReplica::bootstrap_with_log_id` and `..._and_interner` on
/// `Replica` (S2): model-store's replica holds no log id, so the id is
/// dropped here and handed to `set_authenticator` at the call site (H1).
pub trait Bootstrap: Sized {
    fn bootstrap_with_log_id(id: String, members: &[&str], log: LogId) -> Self;
    fn bootstrap_with_log_id_and_interner(
        id: String,
        members: &[&str],
        log: LogId,
        interner: SharedInterner,
    ) -> Self;
}

impl<L: IsLog> Bootstrap for Replica<L, Tcsb<L::Update>> {
    fn bootstrap_with_log_id(id: String, members: &[&str], _log: LogId) -> Self {
        Self::bootstrap(ReplicaId::from(id), members)
    }

    fn bootstrap_with_log_id_and_interner(
        id: String,
        members: &[&str],
        _log: LogId,
        interner: SharedInterner,
    ) -> Self {
        Self::bootstrap_with_interner(ReplicaId::from(id), members, interner)
    }
}

/// A serde round trip, as every frame between two nodes takes (S8). On
/// 388715b a protocol message carried the log id and serialized whole; here
/// the envelope is `moirai-network`'s, which this crate cannot depend on, so
/// a message travels as its parts (payload and resolver), each through
/// serde_json, and is rebuilt; anything else serde can carry travels whole.
pub trait Wire: Sized {
    fn wire(&self) -> Self;
}

fn json<T: Serialize + DeserializeOwned>(value: &T) -> T {
    let bytes = serde_json::to_vec(value).expect("DT.164a3 wire: encodes");
    serde_json::from_slice(&bytes).expect("DT.164a3 wire: decodes")
}

fn resolver(r: &Resolver) -> Resolver {
    json(r)
}

impl<P: Clone + Serialize + DeserializeOwned> Wire for EventMessage<P> {
    fn wire(&self) -> Self {
        EventMessage::new(json(self.event()), resolver(self.resolver()))
    }
}

impl<P: Clone + Serialize + DeserializeOwned> Wire for BatchMessage<P> {
    fn wire(&self) -> Self {
        BatchMessage::new(json(self.batch()), resolver(self.resolver()))
    }
}

impl Wire for SinceMessage {
    fn wire(&self) -> Self {
        SinceMessage::new(json(self.since()), resolver(self.resolver()))
    }
}

impl<P: Clone + Serialize + DeserializeOwned> Wire for StateSnapshot<P> {
    fn wire(&self) -> Self {
        json(self)
    }
}

impl<R: ReplicatedDataType, U> Wire for POLog<R, U>
where
    POLog<R, U>: Serialize + DeserializeOwned,
{
    fn wire(&self) -> Self {
        json(self)
    }
}

/// 388715b's `Replica::stability` (S9): model-store reads it from the replica's `Tcsb`.
pub trait Stability {
    fn stability(&self) -> StabilitySnapshot;
}

impl<L: IsLog> Stability for Replica<L, Tcsb<L::Update>> {
    fn stability(&self) -> StabilitySnapshot {
        self.tcsb().stability()
    }
}
