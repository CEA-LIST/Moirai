//! A replica's identity, which is its Ed25519 public key.

use std::{
    cmp::Ordering,
    fmt::{Debug, Display, Formatter, Result as FmtResult, Write as _},
    hash::{Hash as StdHash, Hasher},
};

use curve25519_dalek::edwards::CompressedEdwardsY;
use ed25519_dalek::{
    KEYPAIR_LENGTH, PUBLIC_KEY_LENGTH, SECRET_KEY_LENGTH, SIGNATURE_LENGTH, Signer as _,
    SigningKey, VerifyingKey,
};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::error::GovernanceError;

/// Length in bytes of the seed a signing key is built from.
pub const SEED_LENGTH: usize = SECRET_KEY_LENGTH;

/// Length in bytes of a public key, which is what a display id spells.
///
/// Under this crate's own name for the same reason [`SIGNATURE_LEN`] is: the
/// gate decides whether a replica id is *shaped* like a principal without
/// parsing it, and that check needs the width without reaching for the curve
/// crate at the call site.
pub const PUBLIC_KEY_LEN: usize = PUBLIC_KEY_LENGTH;

/// Length in bytes of an Ed25519 signature.
///
/// Re-exported under this crate's own name rather than reached for through
/// `ed25519_dalek` at each use, because the size of a governance operation on
/// the wire is a number the evaluation reports and one the rest of the
/// workspace must be able to name without depending on the curve crate.
pub const SIGNATURE_LEN: usize = SIGNATURE_LENGTH;

/// Environment variable that fixes a replica's keypair instead of drawing one
/// from the operating system.
///
/// The point is reproducibility, not configuration. A governance test that
/// wants the same principal on every run, or a rig that wants a replica's
/// display id to be stable across a restart within one experiment, sets this;
/// a deployment does not. The value is hashed rather than used raw, so
/// `MOIRAI_GOV_SEED=replica-a` is a legal and readable way to write it.
pub const SEED_ENV: &str = "MOIRAI_GOV_SEED";

/// Environment variable naming a file that holds a replica's seed as
/// `gov-mint keygen` writes it: 64 lowercase hexadecimal characters,
/// optionally followed by one newline (see [`ReplicaKeypair::from_seed_hex`]).
///
/// Unlike [`SEED_ENV`], this is a deployment's secret: the operator mounts the
/// file into the one replica it belongs to, and the seed never appears in the
/// replica's environment.
pub const SEED_FILE_ENV: &str = "MOIRAI_GOV_SEED_FILE";

/// Domain separator mixed into a seed derived from [`SEED_ENV`], so that the
/// same string used as a seed here and as an input anywhere else in the system
/// cannot produce a related key.
const SEED_DOMAIN: &[u8] = b"moirai/governance/v1/seed\0";

/// A replica's public half, and therefore its identity.
///
/// # Why the key and not a name
///
/// Today a replica is a string read from `REPLICA_ID`, defaulted to a container
/// hostname, and nothing anywhere checks that a replica is the one it claims to
/// be. An admission gate deciding on principals is worth nothing if a principal
/// is an unverified string, so under D2 the principal is the key and the string
/// becomes its display form ([`PublicKey::display_id`]) rather than its
/// identity.
///
/// # What that costs, stated rather than hidden
///
/// Keypairs are generated in memory at process start and there is no persistent
/// key storage on this branch, so a restarted member comes back as a stranger
/// and has to be re-admitted. That is a deliberate scope boundary and not an
/// oversight: a key file is a permissions story and a decision about what
/// happens when the file is copied.
///
/// # Ordering
///
/// Over the compressed key bytes, so that member sets and quorum evidence can
/// live in ordered collections and fold in one order everywhere. It carries no
/// meaning beyond determinism — seniority is a policy value, not a byte
/// comparison.
#[derive(Clone, Copy)]
pub struct PublicKey(VerifyingKey);

impl PublicKey {
    /// Adopt thirty-two bytes as a public key, checking that they are a point
    /// on the curve.
    ///
    /// Validated on the way in rather than at every verification, because a key
    /// arrives once — inside the operation that admits its holder — and is
    /// verified against on every operation that holder ever issues.
    pub fn from_bytes(
        bytes: &[u8; PUBLIC_KEY_LENGTH],
        context: &'static str,
    ) -> Result<Self, GovernanceError> {
        VerifyingKey::from_bytes(bytes)
            .map(Self)
            .map_err(|_| GovernanceError::MalformedPublicKey { context })
    }

    /// The compressed key bytes, for a canonical encoder or a wire format.
    pub fn as_bytes(&self) -> &[u8; PUBLIC_KEY_LENGTH] {
        self.0.as_bytes()
    }

    /// The display form of this identity: 64 lowercase hexadecimal characters.
    ///
    /// This is what `REPLICA_ID` becomes and what the string interner keys on,
    /// so it has to be injective — a truncated prefix would let two principals
    /// collide into one matrix-clock column, which is precisely the ungoverned
    /// door D2 exists to close. Use [`PublicKey::short`] for log lines.
    pub fn display_id(&self) -> String {
        self.0.as_bytes().iter().fold(
            String::with_capacity(PUBLIC_KEY_LENGTH * 2),
            |mut out, byte| {
                let _ = write!(out, "{byte:02x}");
                out
            },
        )
    }

    /// Read an identity back out of its display form, or `None` if the string
    /// is not one.
    ///
    /// The inverse of [`PublicKey::display_id`], and it is needed because the
    /// two planes meet at a *string*: the model plane interns replica ids, the
    /// governance plane folds public keys, and the mask on the stability
    /// denominator has to turn one into the other. `None` is the answer for
    /// every id that is not a key — a hostname, a `REPLICA_ID` from a
    /// deployment that predates this branch, a bootstrap name — and the caller
    /// treats it as "not a governed principal" rather than as an error, because
    /// hearing an ungoverned name on the wire is a normal event and not a fault.
    pub fn from_display_id(id: &str) -> Option<Self> {
        let text = id.as_bytes();
        if text.len() != PUBLIC_KEY_LENGTH * 2 {
            return None;
        }
        let mut bytes = [0u8; PUBLIC_KEY_LENGTH];
        for (byte, pair) in bytes.iter_mut().zip(text.chunks_exact(2)) {
            // Lowercase only, spelled out rather than left to `from_str_radix`,
            // which also accepts uppercase. One canonical spelling is what stops
            // two ids interning as two columns for one principal.
            let [high, low] = pair else { return None };
            *byte = (nibble(*high)? << 4) | nibble(*low)?;
        }
        // Through the checked constructor: a display id is untrusted input, and
        // a string of hexadecimal that is not a point on the curve is not an
        // identity however well formed it looks.
        Self::from_bytes(&bytes, "display id").ok()
    }

    /// The first eight hexadecimal characters, for human-facing output only.
    pub fn short(&self) -> String {
        let mut id = self.display_id();
        id.truncate(8);
        id
    }

    /// Check a signature over `message`.
    ///
    /// `verify_strict` rather than `verify`: it rejects small-order and
    /// non-canonical public keys, which is what stops one signature from
    /// verifying under two different keys. Governance operations are the
    /// evidence a member set is folded from, so a signature that is valid for
    /// two authors is an equivocation the void rule would never see.
    pub fn verify(&self, message: &[u8], signature: &Signature) -> bool {
        self.0.verify_strict(message, &signature.0).is_ok()
    }

    /// Whether this key is one of the eight points that verify anything.
    ///
    /// Half of what [`PublicKey::verify`]'s strictness is; see
    /// [`verify_batch`], which has to apply it by hand.
    fn is_weak(&self) -> bool {
        self.0.is_weak()
    }
}

/// Check a batch of signatures as one equation, to the same standard
/// [`PublicKey::verify`] holds a single one to.
///
/// `messages[i]`, `signatures[i]` and `keys[i]` are one claim. The answer is
/// about all of them together: `true` means every claim in the batch checks out,
/// and `false` means at least one does not and says nothing about which. A
/// caller that needs to know which must re-ask [`PublicKey::verify`] per claim,
/// and [`crate::ModelSigner`] does exactly that, because a frame with one forged
/// operation in it has to refute that operation and deliver the rest.
///
/// # Why it is sound to conclude anything from one equation
///
/// The batch check multiplies each signature's verification equation by a fresh
/// 128-bit scalar and asks whether the sum is the identity. A batch containing
/// an invalid signature passes only if the forger guessed those scalars, which
/// is why `false` is conclusive and `true` is conclusive to within `2^-128`.
/// `ed25519-dalek` derives the scalars from a transcript of the batch's own
/// contents rather than from an RNG, so this is deterministic: two replicas
/// shown the same frame reach the same answer, which a fold that has to converge
/// cannot do without.
///
/// # The two checks the equation does not make, and why they are here
///
/// `verify_strict` refuses a small-order public key and a small-order signature
/// commitment; the batch equation asks about neither, so a batch that only
/// solved the equation would be *weaker* than the single-signature path beside
/// it — and what that strictness buys is that one signature cannot verify under
/// two keys, which is the property the void rule is built on. Both are applied
/// here, per claim, before the equation is asked. Refusing the whole batch on
/// one weak key is not a lost verdict: the caller re-asks per claim and the
/// per-claim answer is `verify_strict`'s.
///
/// # Cost
///
/// Measured on the evaluation's machine, 512-byte messages: 40 µs per signature
/// checked singly, 19 µs in a batch of eight or more, 24 µs with the two checks
/// above included. Below two claims the batch's transcript and multiscalar setup
/// cost more than they save, which is why the caller has a floor.
pub fn verify_batch(messages: &[&[u8]], signatures: &[Signature], keys: &[PublicKey]) -> bool {
    if messages.len() != signatures.len() || messages.len() != keys.len() {
        return false;
    }
    if keys.iter().any(PublicKey::is_weak) || !signatures.iter().all(Signature::commits_strictly) {
        return false;
    }
    // Unwrapped into the curve crate's own types, which is two allocations for
    // the whole batch against the twenty microseconds per signature the batch
    // saves.
    let inner: Vec<ed25519_dalek::Signature> = signatures.iter().map(|one| one.0).collect();
    let verifying: Vec<VerifyingKey> = keys.iter().map(|key| key.0).collect();
    ed25519_dalek::verify_batch(messages, &inner, &verifying).is_ok()
}

/// Base64 over the compressed point: 44 characters against up to 129 for a
/// derived array of JSON numbers.
///
/// Hand-written for one reason beyond size — the way *in* goes through
/// [`PublicKey::from_bytes`], so a well-formed string of the right width that is
/// not a point on the curve is refused at the codec rather than carried around
/// as a key that can never verify anything. The same argument the display form's
/// reader makes, at the other boundary.
mod public_key_codec {
    use std::borrow::Cow;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

    use super::{PUBLIC_KEY_LENGTH, PublicKey};

    impl Serialize for PublicKey {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(&STANDARD.encode(self.as_bytes()))
        }
    }

    impl<'de> Deserialize<'de> for PublicKey {
        /// `Cow<'de, str>` for the reason `moirai_protocol`'s `Hash` codec
        /// gives: a reader-backed deserializer and an escaped encoding both
        /// refuse to borrow, and a governance frame may arrive as either.
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let encoded = <Cow<'de, str>>::deserialize(deserializer)?;
            let bytes = STANDARD
                .decode(encoded.as_ref())
                .map_err(D::Error::custom)?;
            let bytes: [u8; PUBLIC_KEY_LENGTH] = bytes.try_into().map_err(|v: Vec<u8>| {
                D::Error::custom(format!(
                    "expected {PUBLIC_KEY_LENGTH} public key bytes, got {}",
                    v.len()
                ))
            })?;
            Self::from_bytes(&bytes, "governance frame").map_err(D::Error::custom)
        }
    }
}

impl PartialEq for PublicKey {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for PublicKey {}

impl PartialOrd for PublicKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PublicKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl StdHash for PublicKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}

impl Display for PublicKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(&self.display_id())
    }
}

impl Debug for PublicKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "PublicKey({}…)", self.short())
    }
}

/// An Ed25519 signature over an operation's canonical bytes.
///
/// A thin wrapper so that the rest of the crate names a signature rather than a
/// 64-byte array, and so that `PartialEq` compares the encoding rather than
/// whatever the underlying representation happens to be.
#[derive(Clone, Copy)]
pub struct Signature(ed25519_dalek::Signature);

impl Signature {
    /// Adopt sixty-four bytes as a signature.
    ///
    /// Infallible on purpose: any sixty-four bytes are a syntactically
    /// well-formed signature, and whether they *mean* anything is decided by
    /// [`PublicKey::verify`] against a message and a key. There is no useful
    /// error to return here that would not be a false reassurance.
    pub fn from_bytes(bytes: &[u8; SIGNATURE_LENGTH]) -> Self {
        Self(ed25519_dalek::Signature::from_bytes(bytes))
    }

    /// The signature bytes, for a canonical encoder or a wire format.
    pub fn to_bytes(self) -> [u8; SIGNATURE_LENGTH] {
        self.0.to_bytes()
    }

    /// Whether this signature's commitment is a curve point of large order.
    ///
    /// The other half of what [`PublicKey::verify`]'s strictness is, and the
    /// other thing [`verify_batch`] has to apply by hand. `false` covers both
    /// refusals `verify_strict` makes here: thirty-two bytes that do not
    /// decompress to a point at all, and a point of small order.
    fn commits_strictly(&self) -> bool {
        CompressedEdwardsY::from_slice(self.0.r_bytes())
            .ok()
            .and_then(|commitment| commitment.decompress())
            .is_some_and(|point| !point.is_small_order())
    }
}

/// Base64 over the sixty-four bytes, for the same reason a public key travels
/// that way: 88 characters against up to 257 for a derived array of JSON
/// numbers.
///
/// Infallible on the way in beyond its width, matching
/// [`Signature::from_bytes`]: any sixty-four bytes are a syntactically
/// well-formed signature, and whether they *mean* anything is decided by
/// [`PublicKey::verify`] against a message and a key.
mod signature_codec {
    use std::borrow::Cow;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

    use super::{SIGNATURE_LENGTH, Signature};

    impl Serialize for Signature {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(&STANDARD.encode(self.0.to_bytes()))
        }
    }

    impl<'de> Deserialize<'de> for Signature {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let encoded = <Cow<'de, str>>::deserialize(deserializer)?;
            let bytes = STANDARD
                .decode(encoded.as_ref())
                .map_err(D::Error::custom)?;
            let bytes: [u8; SIGNATURE_LENGTH] = bytes.try_into().map_err(|v: Vec<u8>| {
                D::Error::custom(format!(
                    "expected {SIGNATURE_LENGTH} signature bytes, got {}",
                    v.len()
                ))
            })?;
            Ok(Self::from_bytes(&bytes))
        }
    }
}

impl PartialEq for Signature {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bytes() == other.0.to_bytes()
    }
}

impl Eq for Signature {}

impl Debug for Signature {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let bytes = self.0.to_bytes();
        write!(
            f,
            "Signature({:02x}{:02x}{:02x}{:02x}…)",
            bytes[0], bytes[1], bytes[2], bytes[3]
        )
    }
}

/// A replica's signing material: the private half, and the public half that is
/// its identity.
///
/// # Lifetime
///
/// One process start to one process exit. Nothing here writes a key to disk and
/// nothing reads one, so the private half exists only in this value and dies
/// with it.
///
/// # `Debug`
///
/// Written by hand and prints the public identity only. A derived `Debug` would
/// put the private scalar into every log line that printed a replica, and the
/// derive would have been added by whoever needed to print something else.
#[derive(Clone)]
pub struct ReplicaKeypair {
    signing: SigningKey,
}

impl ReplicaKeypair {
    /// Build a keypair from an explicit 32-byte seed.
    ///
    /// This is the constructor every test uses, because a governance scenario
    /// that cannot name its principals cannot assert anything about them.
    pub fn from_seed(seed: &[u8; SEED_LENGTH]) -> Self {
        Self {
            signing: SigningKey::from_bytes(seed),
        }
    }

    /// Build a keypair from a seed written as 64 lowercase hexadecimal
    /// characters, the form `gov-mint keygen` writes, or `None` for any other
    /// text. The bytes are the seed itself, not a phrase to hash, so the
    /// principal is the one `keygen` printed. One spelling only, as for
    /// [`PublicKey::from_display_id`]; the caller strips a trailing newline.
    ///
    /// The bytes are decoded into a buffer that is wiped when it goes out of
    /// scope, on the accepted path and on every refusal, so a text refused
    /// half-way leaves no decoded seed bytes in this function's dead frame.
    pub fn from_seed_hex(text: &str) -> Option<Self> {
        let text = text.as_bytes();
        if text.len() != SEED_LENGTH * 2 {
            return None;
        }
        let mut seed = Zeroizing::new([0u8; SEED_LENGTH]);
        for (byte, pair) in seed.iter_mut().zip(text.chunks_exact(2)) {
            let [high, low] = pair else { return None };
            *byte = (nibble(*high)? << 4) | nibble(*low)?;
        }
        Some(Self::from_seed(&seed))
    }

    /// Draw a fresh keypair from operating-system entropy.
    ///
    /// Fails rather than falling back. A replica whose key came from a clock is
    /// a replica whose identity another party can reconstruct, and under D2 the
    /// identity is the whole of the access-control decision.
    pub fn generate() -> Result<Self, GovernanceError> {
        let mut seed = [0u8; SEED_LENGTH];
        getrandom::fill(&mut seed)?;
        Ok(Self::from_seed(&seed))
    }

    /// The keypair a process should run with: reproducible when the environment
    /// asks for it, random otherwise.
    ///
    /// The environment value is hashed with a domain separator rather than used
    /// as key bytes directly, for two reasons. Any string then works as a seed,
    /// so a rig can write `MOIRAI_GOV_SEED=replica-a` and read the same word
    /// back out of a failure message. And a value reused as a seed somewhere
    /// else in the system cannot produce a key related to this one.
    /// An *empty* value counts as unset, and that is a safety rule rather than
    /// a convenience. Compose and Kubernetes both pass an unset variable
    /// through as `FOO=""`, so a rig that forwarded the seed without setting it
    /// would hand every replica in the cluster the hash of the empty string —
    /// one identity, shared by principals the gate is supposed to tell apart.
    pub fn from_env_or_generate() -> Result<Self, GovernanceError> {
        Self::from_phrase_or_generate(std::env::var(SEED_ENV).ok().as_deref())
    }

    /// The rule [`ReplicaKeypair::from_env_or_generate`] applies, with the
    /// environment lifted out so it can be stated once and tested without a
    /// process-wide mutation the rest of the suite would race.
    fn from_phrase_or_generate(phrase: Option<&str>) -> Result<Self, GovernanceError> {
        match phrase {
            Some(phrase) if !phrase.is_empty() => Ok(Self::from_phrase(phrase)),
            _ => Self::generate(),
        }
    }

    /// The keypair a seed *phrase* names, which is what [`SEED_ENV`] carries.
    ///
    /// Public because the derivation has a second caller that is not a replica:
    /// whatever mints a cluster's admissions has to know the public half of a
    /// principal *before* that principal's process starts, and it knows it by
    /// the same word the process will be given. Two derivations that could
    /// drift would mint a roster for replicas that never arrive, so there is
    /// one and it is named.
    ///
    /// Any string works, because the phrase is hashed with a domain separator
    /// rather than used as key bytes: `MOIRAI_GOV_SEED=replica-a` is legal and
    /// readable, and a value reused as a seed elsewhere in the system cannot
    /// produce a key related to this one. It is *not* a password — the phrase
    /// determines the private half outright — which is why nothing in a
    /// deployment sets it.
    pub fn from_phrase(phrase: &str) -> Self {
        Self::from_seed(&derive_seed(phrase.as_bytes()))
    }

    /// This replica's identity.
    pub fn public(&self) -> PublicKey {
        PublicKey(self.signing.verifying_key())
    }

    /// Sign a message, which for every caller in this crate is an operation's
    /// canonical bytes.
    pub fn sign(&self, message: &[u8]) -> Signature {
        Signature(self.signing.sign(message))
    }
}

impl Debug for ReplicaKeypair {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "ReplicaKeypair({}…)", self.public().short())
    }
}

/// One lowercase hexadecimal digit, or `None` for anything else.
const fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

/// Turn arbitrary bytes into a 32-byte seed, domain-separated.
fn derive_seed(value: &[u8]) -> [u8; SEED_LENGTH] {
    let mut hasher = Sha256::new();
    hasher.update(SEED_DOMAIN);
    hasher.update(value);
    hasher.finalize().into()
}

/// A signing key is a seed plus the public half it determines; asserting the
/// relation here means the constants above cannot drift apart silently.
const _: () = assert!(KEYPAIR_LENGTH == SECRET_KEY_LENGTH + PUBLIC_KEY_LENGTH);

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    #[test]
    fn a_seed_determines_the_identity() {
        let one = ReplicaKeypair::from_seed(&[7u8; SEED_LENGTH]);
        let same = ReplicaKeypair::from_seed(&[7u8; SEED_LENGTH]);
        let other = ReplicaKeypair::from_seed(&[8u8; SEED_LENGTH]);
        assert_eq!(one.public(), same.public());
        assert_ne!(one.public(), other.public());
    }

    /// A seed phrase names one identity, and two phrases name two.
    ///
    /// The rule whatever mints a cluster's admissions depends on: it derives a
    /// member's public half from the word that member's process will be handed,
    /// so a phrase that produced a different key in the two places would admit
    /// principals that never arrive.
    #[test]
    fn a_seed_phrase_names_one_identity() {
        assert_eq!(
            ReplicaKeypair::from_phrase("replica-a").public(),
            ReplicaKeypair::from_seed(&derive_seed(b"replica-a")).public()
        );
        assert_ne!(
            ReplicaKeypair::from_phrase("replica-a").public(),
            ReplicaKeypair::from_phrase("replica-b").public()
        );
    }

    /// An empty `MOIRAI_GOV_SEED` asks for nothing, and asking for nothing is
    /// not asking for the empty string's key.
    ///
    /// Falsified by: two replicas started with an empty seed sharing one
    /// identity. Compose and Kubernetes both pass an unset variable through as
    /// `FOO=""`, so a rig that forwarded the seed without setting it would hand
    /// every replica in the cluster the same principal — and the cluster would
    /// converge anyway, which is what makes this a defect no other test finds.
    #[test]
    fn an_empty_seed_is_not_a_seed() {
        let empty = ReplicaKeypair::from_phrase_or_generate(Some(""))
            .expect("the OS provides entropy")
            .public();
        let unset = ReplicaKeypair::from_phrase_or_generate(None)
            .expect("the OS provides entropy")
            .public();
        assert_ne!(empty, unset, "an empty seed was treated as a seed");
        assert_ne!(
            empty,
            ReplicaKeypair::from_phrase("").public(),
            "an empty seed produced the empty string's key"
        );
        assert_eq!(
            ReplicaKeypair::from_phrase_or_generate(Some("replica-a"))
                .expect("a phrase needs no entropy")
                .public(),
            ReplicaKeypair::from_phrase("replica-a").public()
        );
    }

    #[test]
    fn a_generated_identity_is_not_the_previous_one() {
        let one = ReplicaKeypair::generate().expect("the OS provides entropy");
        let other = ReplicaKeypair::generate().expect("the OS provides entropy");
        assert_ne!(one.public(), other.public());
    }

    #[test]
    fn a_signature_verifies_only_under_its_own_key_and_its_own_message() {
        let signer = ReplicaKeypair::from_seed(&[1u8; SEED_LENGTH]);
        let stranger = ReplicaKeypair::from_seed(&[2u8; SEED_LENGTH]);
        let signature = signer.sign(b"approve(d)");

        assert!(signer.public().verify(b"approve(d)", &signature));
        assert!(!signer.public().verify(b"revoke(d)", &signature));
        assert!(!stranger.public().verify(b"approve(d)", &signature));
    }

    /// A batch answers about the batch, and it answers the same way the
    /// single-signature path does about each of its members.
    #[test]
    fn a_batch_agrees_with_the_single_check_it_replaces() {
        let signers: Vec<ReplicaKeypair> = (1..=4)
            .map(|seed| ReplicaKeypair::from_seed(&[seed as u8; SEED_LENGTH]))
            .collect();
        let messages: Vec<Vec<u8>> = (0..4).map(|n| vec![n as u8; 512]).collect();
        let refs: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
        let keys: Vec<PublicKey> = signers.iter().map(ReplicaKeypair::public).collect();
        let mut signatures: Vec<Signature> = signers
            .iter()
            .zip(&messages)
            .map(|(signer, message)| signer.sign(message))
            .collect();

        assert!(verify_batch(&refs, &signatures, &keys));
        assert!(
            keys.iter()
                .zip(&refs)
                .zip(&signatures)
                .all(|((key, message), signature)| key.verify(message, signature))
        );

        // One signature moved onto its neighbour's message. The batch is a
        // single answer, so it goes false; the per-claim answers stay true
        // except for the one that was moved.
        signatures[2] = signers[2].sign(b"something else entirely");
        assert!(
            !verify_batch(&refs, &signatures, &keys),
            "a batch containing an invalid signature was accepted"
        );
        for (nth, ((key, message), signature)) in
            keys.iter().zip(&refs).zip(&signatures).enumerate()
        {
            assert_eq!(
                key.verify(message, signature),
                nth != 2,
                "claim {nth} was decided by the batch rather than on its own"
            );
        }

        // Mismatched lengths are a caller error and are refused rather than
        // silently checking a prefix.
        assert!(!verify_batch(&refs[..2], &signatures, &keys));
    }

    /// A forgery is refused wherever it sits in the batch, first or last.
    ///
    /// The equation is one sum over every claim, so the failure this shape of
    /// code has is an off-by-one in the range it sums: a batch that asked about
    /// `[..n - 1]` would answer correctly about every forgery except one in the
    /// final position, and would answer correctly about every honest batch as
    /// well. `a_batch_agrees_with_the_single_check_it_replaces` puts its forgery
    /// at index 2 of 4 and cannot see that. This sweeps the position instead of
    /// picking one, so no single index can be the one that is not asked about.
    ///
    /// Falsified by any width and position at which a batch carrying a forged
    /// claim is accepted.
    #[test]
    fn a_forgery_is_refused_at_every_position_in_the_batch() {
        for width in 1..=5u8 {
            let signers: Vec<ReplicaKeypair> = (1..=width)
                .map(|seed| ReplicaKeypair::from_seed(&[seed; SEED_LENGTH]))
                .collect();
            let messages: Vec<Vec<u8>> = (0..width).map(|n| vec![n; 512]).collect();
            let refs: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
            let keys: Vec<PublicKey> = signers.iter().map(ReplicaKeypair::public).collect();
            let honest: Vec<Signature> = signers
                .iter()
                .zip(&messages)
                .map(|(signer, message)| signer.sign(message))
                .collect();
            assert!(
                verify_batch(&refs, &honest, &keys),
                "the honest batch of {width} was refused, so the sweep below \
                 would pass for the wrong reason"
            );

            for at in 0..usize::from(width) {
                let mut signatures = honest.clone();
                // The right author over the wrong bytes: the one refusal only
                // the equation can make, so a batch that skipped this claim
                // would have no other check to fall back on.
                signatures[at] = signers[at].sign(b"bytes this claim does not carry");
                assert!(
                    !verify_batch(&refs, &signatures, &keys),
                    "a batch of {width} claims was accepted with the forgery at \
                     position {at}, so the equation is not being asked about \
                     every claim in it"
                );
            }
        }
    }

    /// The forgery the batch equation alone would accept.
    ///
    /// With the identity point as the public key, `[h]A` is the identity for
    /// every message, so `[s]B = R + [h]A` holds for *any* scalar `s` once `R`
    /// is set to `[s]B`. That is a signature which verifies over every message
    /// anybody ever sends, under a key that is not a key. `verify_strict`
    /// refuses it on the small-order public key; the batch equation has no such
    /// clause, so [`verify_batch`] has to carry it, and this is what says it
    /// still does.
    #[test]
    fn a_small_order_key_forges_nothing_in_a_batch_either() {
        use curve25519_dalek::{constants::ED25519_BASEPOINT_TABLE, scalar::Scalar};

        // The compressed identity: y = 1, sign bit clear.
        let mut compressed = [0u8; PUBLIC_KEY_LENGTH];
        compressed[0] = 1;
        let weak = PublicKey::from_bytes(&compressed, "test")
            .expect("the identity point is a well-formed encoding");

        let scalar = Scalar::from(0x0BAD_C0FFEE_u64);
        let mut forged = [0u8; SIGNATURE_LENGTH];
        forged[..PUBLIC_KEY_LENGTH]
            .copy_from_slice((ED25519_BASEPOINT_TABLE * &scalar).compress().as_bytes());
        forged[PUBLIC_KEY_LENGTH..].copy_from_slice(scalar.as_bytes());
        let forged = Signature::from_bytes(&forged);

        assert!(
            !weak.verify(b"whatever it likes", &forged),
            "the single-signature path accepted a small-order key, so the \
             batch assertion below proves nothing"
        );
        assert!(
            !verify_batch(&[b"whatever it likes"], &[forged], &[weak]),
            "a batch accepted a signature that verifies under a key of small \
             order, which is exactly the claim one signature must not make \
             under two identities"
        );

        // And it does not launder itself by travelling with honest company.
        let signer = ReplicaKeypair::from_seed(&[9u8; SEED_LENGTH]);
        let honest = signer.sign(b"honest work");
        assert!(verify_batch(
            &[b"honest work"],
            &[honest],
            &[signer.public()]
        ));
        assert!(!verify_batch(
            &[b"honest work", b"whatever it likes"],
            &[honest, forged],
            &[signer.public(), weak]
        ));
    }

    /// The other clause the batch equation leaves out: a commitment of small
    /// order.
    ///
    /// Asserted against the predicate rather than through a forged batch,
    /// because a signature whose commitment is small order *and* which solves
    /// the verification equation under a real key would need that key's discrete
    /// logarithm. The clause is unreachable from outside; the predicate is not,
    /// and an edit that dropped it would pass every other test in this file.
    #[test]
    fn a_commitment_of_small_order_is_not_strict() {
        // The compressed identity again, this time in the commitment half.
        let mut bytes = [0u8; SIGNATURE_LENGTH];
        bytes[0] = 1;
        assert!(!Signature::from_bytes(&bytes).commits_strictly());

        // Thirty-two bytes that decompress to nothing at all.
        let mut bytes = [0u8; SIGNATURE_LENGTH];
        bytes[..PUBLIC_KEY_LENGTH].copy_from_slice(&[0x02; PUBLIC_KEY_LENGTH]);
        assert!(!Signature::from_bytes(&bytes).commits_strictly());

        let signer = ReplicaKeypair::from_seed(&[4u8; SEED_LENGTH]);
        assert!(signer.sign(b"honest work").commits_strictly());
    }

    #[test]
    fn the_display_id_is_injective_where_a_prefix_would_not_be() {
        let key = ReplicaKeypair::from_seed(&[3u8; SEED_LENGTH]).public();
        // Full width, because the interner keys matrix-clock columns on it.
        assert_eq!(key.display_id().len(), PUBLIC_KEY_LENGTH * 2);
        assert_eq!(key.short().len(), 8);
        assert!(key.display_id().starts_with(&key.short()));
    }

    /// The mask on the stability denominator turns an interned replica id back
    /// into a principal, so the display form has to be readable as well as
    /// writable — and unreadable for every string that is not one, since a
    /// bootstrap name reaching the fold as a principal would be an identity
    /// nobody signed for.
    #[test]
    fn a_display_id_reads_back_as_the_identity_and_nothing_else_does() {
        let key = ReplicaKeypair::from_seed(&[6u8; SEED_LENGTH]).public();
        assert_eq!(PublicKey::from_display_id(&key.display_id()), Some(key));

        assert_eq!(PublicKey::from_display_id("replica-a"), None, "a name");
        assert_eq!(PublicKey::from_display_id(&key.short()), None, "too short");
        assert_eq!(
            PublicKey::from_display_id(&key.display_id().to_uppercase()),
            None,
            "the display form is lowercase, and one canonical spelling is what \
             stops two ids meaning one principal"
        );
        assert_eq!(
            PublicKey::from_display_id(&"02".repeat(PUBLIC_KEY_LENGTH)),
            None,
            "well-formed hexadecimal that is not a point on the curve"
        );
        assert_eq!(
            PublicKey::from_display_id(&"zz".repeat(PUBLIC_KEY_LENGTH)),
            None,
            "the right length and not hexadecimal"
        );
    }

    #[test]
    fn a_public_key_round_trips_through_the_wire_and_a_fabricated_one_does_not() {
        let key = ReplicaKeypair::from_seed(&[11u8; SEED_LENGTH]).public();
        let json = serde_json::to_string(&key).expect("a key serializes");
        assert_eq!(
            json.len(),
            46,
            "44 base64 characters and two quotes: {json}"
        );
        assert_eq!(
            serde_json::from_str::<PublicKey>(&json).expect("and comes back"),
            key
        );

        // Refused on the way in rather than carried as a key that can never
        // verify: right width, well-formed base64, not on the curve.
        let off_curve = serde_json::to_string(
            &base64::engine::general_purpose::STANDARD.encode([0x02u8; PUBLIC_KEY_LENGTH]),
        )
        .expect("a string serializes");
        assert!(serde_json::from_str::<PublicKey>(&off_curve).is_err());
        assert!(serde_json::from_str::<PublicKey>("\"AAAA\"").is_err());
        assert!(serde_json::from_str::<PublicKey>("\"not base64\"").is_err());
    }

    #[test]
    fn a_public_key_round_trips_through_its_bytes() {
        let key = ReplicaKeypair::from_seed(&[4u8; SEED_LENGTH]).public();
        let back = PublicKey::from_bytes(key.as_bytes(), "test").expect("a real key parses");
        assert_eq!(back, key);
    }

    #[test]
    fn bytes_off_the_curve_are_refused_rather_than_adopted() {
        // Roughly half of all 32-byte strings decompress to a curve point and
        // half do not; 0x02 repeated is one that does not, checked rather than
        // assumed. Refusing here is what stops a fabricated principal from
        // being carried around as a key that can never verify anything.
        let refused = PublicKey::from_bytes(&[0x02u8; PUBLIC_KEY_LENGTH], "test");
        assert!(matches!(
            refused,
            Err(GovernanceError::MalformedPublicKey { .. })
        ));
        // And a real key is not refused, so the check above is discriminating.
        let real = ReplicaKeypair::from_seed(&[5u8; SEED_LENGTH]).public();
        assert!(PublicKey::from_bytes(real.as_bytes(), "test").is_ok());
    }

    #[test]
    fn a_seeded_environment_value_is_reproducible() {
        let one = ReplicaKeypair::from_seed(&derive_seed(b"replica-a"));
        let same = ReplicaKeypair::from_seed(&derive_seed(b"replica-a"));
        let other = ReplicaKeypair::from_seed(&derive_seed(b"replica-b"));
        assert_eq!(one.public(), same.public());
        assert_ne!(one.public(), other.public());
    }

    #[test]
    fn debug_never_prints_the_private_half() {
        let keypair = ReplicaKeypair::from_seed(&[9u8; SEED_LENGTH]);
        let printed = format!("{keypair:?}");
        // The seed is 0x09 repeated; its hexadecimal form must not appear.
        assert!(!printed.contains("0909"), "{printed}");
        assert!(printed.contains(&keypair.public().short()));
    }
}
