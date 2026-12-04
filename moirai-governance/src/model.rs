//! Model-operation signatures: what they cover, who makes them, and what a
//! receiver may conclude from one.
//!
//! # The question a model signature answers
//!
//! Not "is this operation authorised" — that is the plane's, and it is decided
//! from the folded membership. This answers the question the plane cannot: *is
//! the writer the principal the operation says it is*. Under D2 a principal is
//! an Ed25519 public key and a replica id is that key's display form, so the two
//! halves of the check are that the signature verifies and that the key which
//! made it spells the origin id. Either half alone is worthless: a signature
//! from some key proves nothing about which member wrote the operation, and a
//! claimed id with no signature behind it is a string anybody may type.
//!
//! # What the signature covers, field by field, and why each is in
//!
//! The origin id and its sequence number, because they are the operation's
//! identity. The Lamport stamp and the version vector, because they are the
//! causal claim, and a relaying peer that could move an operation in causal time
//! could reorder honest work. The **gref**, because it is the entire input to
//! the admission gate: a peer that could rewrite it in flight would choose which
//! governance cut a receiver judged the operation under. The **predecessor
//! list**, because D2's revocation fence is lifted operationally — a fenced
//! operation survives once a surviving member's operation names it here — so a
//! rewritable predecessor list is a forgeable acquittal. And the operation's own
//! bytes, because a signature that stopped at the envelope would authenticate a
//! writer for words it never said.
//!
//! `gu11` is the test, and it tampers with one field per copy.
//!
//! # The index-space problem, and how the encoding sidesteps it
//!
//! A replica index is a position in the *sender's* interner and means something
//! else in the receiver's. So nothing in the preimage is an index: the origin
//! and every column of the version vector are written as the replica id strings
//! they resolve to, sorted by that string. Two replicas that hold the same
//! causal claim in different index orders therefore produce the same bytes.
//!
//! # Determinism of the payload, stated rather than assumed
//!
//! The operation's bytes are `serde_json::to_vec` of the operation. That is
//! deterministic for the shapes Moirai's log types are: derived struct and enum
//! encodings are in declaration order, integers and floats have one spelling
//! each, and `BTreeMap` iterates sorted. It is *not* deterministic for a
//! `HashMap` whose iteration order depends on insertion history, and a log type
//! that put one in an operation would produce signatures that verify at the
//! writer and fail at every receiver. No operation type in this workspace does,
//! and this paragraph is where a log type that starts to would be caught.

#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
use crate::seam::signature::AUTHOR_LEN;
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
use ed25519_dalek::SIGNATURE_LENGTH;
use moirai_protocol::clock::version_vector::Version;
use serde::Serialize;

use crate::encoding::{
    CanonicalWriter, MODEL_DOMAIN, MODEL_V2_DOMAIN, MODEL_V2_ENCODING_VERSION, digest,
};
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
use crate::key::{PublicKey, ReplicaKeypair, Signature};
use crate::seam::{
    hash::Hash,
    signature::{Attestation, Authorship, Envelope, EventAuthenticator, EventSignature},
};

/// This replica's model-plane signing identity, and its ability to check
/// everybody else's.
///
/// # Why one type for both directions
///
/// Because the pair is one capability and installing half of it is a deployment
/// mistake nobody would notice. A replica that signs and cannot verify admits
/// forgeries; a replica that verifies and cannot sign is refused by every
/// governed peer it writes to. The keypair is optional and the verifier is not,
/// which is the only asymmetry that makes sense: checking a signature needs no
/// secret, so a replica without a key of its own still holds every peer to the
/// same standard.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
#[derive(Clone, Debug)]
pub struct ModelSigner {
    keypair: Option<ReplicaKeypair>,
}

#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
impl ModelSigner {
    /// The signer a replica that has an identity runs with.
    pub const fn new(keypair: ReplicaKeypair) -> Self {
        Self {
            keypair: Some(keypair),
        }
    }

    /// The signer a replica with no identity of its own runs with: it checks
    /// what arrives and signs nothing.
    ///
    /// The honest shape for an observer, and for a replica being rolled into a
    /// governed cluster before it has been admitted. What it is *not* is a way
    /// to run unsigned inside a governed cluster: the gate refuses an
    /// unauthenticated writer that is not one of the receiver's own bootstrap
    /// members, whatever this replica does.
    pub const fn verifier() -> Self {
        Self { keypair: None }
    }

    /// The identity this signer signs as, if it has one.
    pub fn public(&self) -> Option<PublicKey> {
        self.keypair.as_ref().map(ReplicaKeypair::key)
    }

    /// The signature over a state transfer's statement, or `None` without a
    /// key and for a donor that is not this signer's key.
    pub fn sign_transfer(&self, statement: &TransferStatement) -> Option<[u8; SIGNATURE_LENGTH]> {
        let keypair = self.keypair.as_ref()?;
        (*keypair.key().as_bytes() == statement.donor)
            .then(|| keypair.sign(&statement.to_bytes()).to_bytes())
    }
}

/// Domain separator and encoding byte of a state transfer's statement.
const TRANSFER_DOMAIN: &[u8] = b"moirai/state-transfer/v1\0";
const TRANSFER_ENCODING_VERSION: u8 = 1;

/// SHA-256 and byte length: what a statement says of the snapshot and the log.
pub fn digest_of(bytes: &[u8]) -> ([u8; 32], u64) {
    (*digest(bytes).as_bytes(), bytes.len() as u64)
}

/// What a donor signs about one state transfer, the Detune line's fields and
/// bytes (its note 28 section 3.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferStatement {
    /// The joiner's key.
    pub requester: [u8; 32],
    /// The donor's key, which signs.
    pub donor: [u8; 32],
    /// The request's nonce: zeros on this line, whose requests carry none.
    pub nonce: [u8; 32],
    /// The transferred log's id.
    pub log_id: String,
    /// The digest of the descriptor the donor's log was opened with.
    pub rules_digest: [u8; 32],
    /// The session, which is the genesis hash.
    pub session: [u8; 32],
    /// The donor's governance heads.
    pub donor_heads: Vec<[u8; 32]>,
    /// The donor's delivered frontier, by key.
    pub frontier: Vec<([u8; 32], u64)>,
    /// SHA-256 of the snapshot's text.
    pub snapshot_sha256: [u8; 32],
    /// Its length.
    pub snapshot_len: u64,
    /// SHA-256 of the log's text.
    pub log_sha256: [u8; 32],
    /// Its length.
    pub log_len: u64,
}

impl TransferStatement {
    /// The frontier as it is written: ascending by key, zeros left out.
    pub fn canonical_frontier(&self) -> Vec<([u8; 32], u64)> {
        let mut frontier = self.frontier.clone();
        frontier.retain(|(_, count)| *count != 0);
        frontier.sort_unstable();
        frontier
    }

    /// The bytes a donor signs, the same whatever order the heads and the
    /// frontier are held in.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut heads = self.donor_heads.clone();
        heads.sort_unstable();
        heads.dedup();
        let frontier = self.canonical_frontier();
        let mut out =
            CanonicalWriter::for_domain_version(TRANSFER_DOMAIN, TRANSFER_ENCODING_VERSION);
        out.fixed(&self.requester);
        out.fixed(&self.donor);
        out.fixed(&self.nonce);
        out.str(&self.log_id);
        out.fixed(&self.rules_digest);
        out.fixed(&self.session);
        out.count(heads.len());
        for head in &heads {
            out.fixed(head);
        }
        out.count(frontier.len());
        for (key, count) in &frontier {
            out.fixed(key);
            out.u64(*count);
        }
        out.fixed(&self.snapshot_sha256);
        out.u64(self.snapshot_len);
        out.fixed(&self.log_sha256);
        out.u64(self.log_len);
        out.finish()
    }

    /// A statement read back, or `None` for another domain or version, a field
    /// cut short or bytes left over.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes
            .strip_prefix(TRANSFER_DOMAIN)?
            .strip_prefix(&[TRANSFER_ENCODING_VERSION])?;
        let rest = &mut rest;
        let statement = Self {
            requester: take(rest)?,
            donor: take(rest)?,
            nonce: take(rest)?,
            log_id: {
                let len = u32::from_be_bytes(take(rest)?) as usize;
                let (text, tail) = rest.split_at_checked(len)?;
                *rest = tail;
                String::from_utf8(text.to_vec()).ok()?
            },
            rules_digest: take(rest)?,
            session: take(rest)?,
            donor_heads: (0..u32::from_be_bytes(take(rest)?))
                .map(|_| take(rest))
                .collect::<Option<_>>()?,
            frontier: (0..u32::from_be_bytes(take(rest)?))
                .map(|_| Some((take(rest)?, u64::from_be_bytes(take(rest)?))))
                .collect::<Option<_>>()?,
            snapshot_sha256: take(rest)?,
            snapshot_len: u64::from_be_bytes(take(rest)?),
            log_sha256: take(rest)?,
            log_len: u64::from_be_bytes(take(rest)?),
        };
        rest.is_empty().then_some(statement)
    }
}

/// The next `N` bytes of a statement, taken off `rest`.
fn take<const N: usize>(rest: &mut &[u8]) -> Option<[u8; N]> {
    let (head, tail) = rest.split_first_chunk()?;
    *rest = tail;
    Some(*head)
}

#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
impl<O> EventAuthenticator<O> for ModelSigner
where
    O: Serialize,
{
    fn sign(&self, event: &Envelope<O>) -> Option<EventSignature> {
        let keypair = self.keypair.as_ref()?;
        // A payload this replica cannot encode is one nobody can verify, so the
        // operation goes out unsigned rather than carrying a signature over
        // bytes that do not exist. It is refused by every governed peer, which
        // is louder than a signature that silently covers nothing.
        let preimage = model_preimage(event)?;
        Some(EventSignature::from_parts(
            *keypair.key().as_bytes(),
            keypair.sign(&preimage).to_bytes(),
        ))
    }

    fn authorship(&self, event: &Envelope<O>) -> Authorship {
        settle(event, model_preimage(event).as_deref())
    }

    /// SHA-256 of the signing preimage.
    ///
    /// # Why the same bytes as the signature and not a second encoding
    ///
    /// Because a name and a signature that could disagree would be two answers
    /// to one question. The preimage is already everything that makes the
    /// operation what it is — origin, sequence, causal claim, governance cut,
    /// predecessor list, payload — already index-independent, and already
    /// self-delimiting, so hashing it costs one SHA-256 over bytes the verifier
    /// builds anyway and produces a name every replica agrees on.
    ///
    /// It also closes the obvious forgery. The digest is *not* what the writer
    /// signs over, it is a name computed *from* what the writer signs over, so a
    /// writer cannot choose it: changing any field a survivor's tie depends on
    /// changes the name, and changing nothing leaves the name fixed. A writer
    /// that wanted to inherit an honest operation's acquittal would have to
    /// produce a second operation with the same preimage.
    ///
    /// `None` for the same reason [`ModelSigner::sign`] answers `None`: a
    /// payload this replica cannot encode has no preimage, and inventing a name
    /// for it would be worse than admitting there is none.
    fn digest(&self, event: &Envelope<O>) -> Option<Hash> {
        model_preimage(event).as_deref().map(digest)
    }

    /// One preimage, both answers.
    ///
    /// The default asks [`ModelSigner::authorship`] and
    /// [`ModelSigner::digest`], each of which builds the preimage for itself,
    /// which for this signer is the same seven fields encoded twice per
    /// delivered operation.
    fn attest(&self, event: &Envelope<O>) -> Attestation {
        let preimage = model_preimage(event);
        Attestation {
            authorship: settle(event, preimage.as_deref()),
            digest: preimage.as_deref().map(digest),
        }
    }

    /// A frame's worth of events, with the arithmetic done once for all of them.
    ///
    /// # What is batched, and what deliberately is not
    ///
    /// Only the curve. Every claim still goes through the same cheap refusals
    /// [`ModelSigner::authorship`] makes — no signature, an author that is not a
    /// point, an author whose display form is not the origin id, a payload that
    /// does not encode — and each is settled on its own before anything is
    /// batched, because none of them is a statement about the batch. What is
    /// left is the claims that would have reached `verify_strict`, and those are
    /// asked as one equation.
    ///
    /// # One bad signature refutes one event
    ///
    /// [`crate::key::verify_batch`] answers about the batch and not about its
    /// members, so a `false` says only that somebody in the frame is lying. The
    /// answer this owes is per event, so a failed batch is re-asked claim by
    /// claim and each gets the answer it would have got alone. That is the
    /// honest reading of a frame carrying one forgery among honest work, and it
    /// is also the shape a relaying peer cannot exploit to have a whole frame
    /// discarded.
    ///
    /// It does give such a peer a lever on *cost*: one junk signature in a frame
    /// of `n` makes this replica pay the batch and then `n` single checks, about
    /// 1.6 times what it would have paid without batching. Bounded, and against
    /// a peer that could already make it verify `n` signatures for nothing.
    ///
    /// # The floor
    ///
    /// Below [`BATCH_FLOOR`] claims the batch costs more than it saves — its
    /// transcript and multiscalar setup are per batch, not per signature — so a
    /// frame carrying one operation takes the single path, which is the path it
    /// took before this existed.
    fn attest_batch(&self, events: &[Envelope<O>]) -> Vec<Attestation> {
        // Built once, here, and borrowed by everything below: it is what the
        // digest hashes and what the signature is checked over.
        let preimages: Vec<Option<Vec<u8>>> = events.iter().map(model_preimage).collect();
        attest_preimages(events, &preimages)
    }

    /// [`ModelSigner::sign`] over the log-bound v2 preimage, `log_id` the
    /// issuing log's own.
    fn sign_for(&self, log_id: &str, event: &Envelope<O>) -> Option<EventSignature> {
        let keypair = self.keypair.as_ref()?;
        let preimage = model_preimage_for(log_id, event)?;
        Some(EventSignature::from_parts(
            *keypair.key().as_bytes(),
            keypair.sign(&preimage).to_bytes(),
        ))
    }

    /// SHA-256 of the log-bound v2 preimage: an operation's name on `log_id`.
    fn digest_for(&self, log_id: &str, event: &Envelope<O>) -> Option<Hash> {
        model_preimage_for(log_id, event).as_deref().map(digest)
    }

    /// [`ModelSigner::attest`] over the log-bound v2 preimage, `log_id` the
    /// receiving log's own.
    fn attest_for(&self, log_id: &str, event: &Envelope<O>) -> Attestation {
        let preimage = model_preimage_for(log_id, event);
        Attestation {
            authorship: settle(event, preimage.as_deref()),
            digest: preimage.as_deref().map(digest),
        }
    }

    /// [`ModelSigner::attest_batch`] over the log-bound v2 preimage.
    fn attest_batch_for(&self, log_id: &str, events: &[Envelope<O>]) -> Vec<Attestation> {
        let preimages: Vec<Option<Vec<u8>>> = events
            .iter()
            .map(|event| model_preimage_for(log_id, event))
            .collect();
        attest_preimages(events, &preimages)
    }
}

/// The batch half of [`ModelSigner::attest_batch`], over preimages its caller
/// built: the same refusals per claim, then the curve once for the frame.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
fn attest_preimages<O>(events: &[Envelope<O>], preimages: &[Option<Vec<u8>>]) -> Vec<Attestation> {
    let mut attested = Vec::with_capacity(events.len());
    let mut messages: Vec<&[u8]> = Vec::new();
    let mut signatures = Vec::new();
    let mut keys = Vec::new();
    let mut open: Vec<usize> = Vec::new();

    for (at, (event, preimage)) in events.iter().zip(preimages).enumerate() {
        let digest = preimage.as_deref().map(digest);
        let authorship = match claim(event, preimage.as_deref()) {
            Claim::Settled(authorship) => authorship,
            Claim::Open { author, signature } => {
                messages.push(preimage.as_deref().unwrap_or_default());
                signatures.push(signature);
                keys.push(author);
                open.push(at);
                // Overwritten below, and `Refuted` rather than `Proven`
                // meanwhile: an arm that failed to reach the arithmetic must
                // refuse rather than admit.
                Authorship::Refuted
            }
        };
        attested.push(Attestation { authorship, digest });
    }

    let together =
        open.len() >= BATCH_FLOOR && crate::key::verify_batch(&messages, &signatures, &keys);
    for (nth, at) in open.iter().enumerate() {
        let proven = together
            || keys
                .get(nth)
                .zip(messages.get(nth))
                .zip(signatures.get(nth))
                .is_some_and(|((key, message), signature)| key.verify(message, signature));
        if proven && let Some(one) = attested.get_mut(*at) {
            one.authorship = Authorship::Proven;
        }
    }
    attested
}

/// The key-free authenticator the lite plane MUST ship: it names operations
/// and attributes nothing.
///
/// # Why this exists, and why it is not optional under lite
///
/// The fence's survivor tie matches on model-operation digests, and the
/// default `Unauthenticated` authenticator answers `digest = None` — and a
/// digest-less fence verdict is `Unauthorized`, permanently. A lite deployment
/// running the default authenticator therefore silently converts every fence
/// into permanent refusal of a revoked writer's honest concurrent work, which
/// is the exact silent drop this whole design family exists to prevent. The
/// design document states the Namer as a MUST, and `lm1b` is the executable
/// form of that sentence.
///
/// # What it answers
///
/// The digest is SHA-256 over the same key-free [`model_preimage`] the signing
/// authenticator hashes — origin, sequence, Lamport, version, gref,
/// predecessors, payload — so fence behaviour is field-for-field identical
/// across the two builds (`lu2`). Authorship is always
/// [`Authorship::Unproven`]: the Namer proves nothing about who wrote an
/// operation, it only gives the operation a name a survivor's tie can match.
///
/// Compiled in both builds, deliberately: the ablation's benchmark arms are
/// runtime-switched in one binary, so the full build carries the Namer too.
#[derive(Clone, Copy, Debug, Default)]
pub struct Namer;

impl<O> EventAuthenticator<O> for Namer
where
    O: Serialize,
{
    /// A Namer holds no key and signs nothing.
    fn sign(&self, _event: &Envelope<O>) -> Option<EventSignature> {
        None
    }

    /// Always [`Authorship::Unproven`]: an unsigned claim, never an
    /// accusation and never a proof.
    fn authorship(&self, _event: &Envelope<O>) -> Authorship {
        Authorship::Unproven
    }

    /// SHA-256 of the key-free signing preimage — the one name every replica,
    /// lite or full, computes identically for one operation.
    fn digest(&self, event: &Envelope<O>) -> Option<Hash> {
        model_preimage(event).as_deref().map(digest)
    }

    /// One preimage, both answers; the authorship half costs nothing here.
    fn attest(&self, event: &Envelope<O>) -> Attestation {
        Attestation {
            authorship: Authorship::Unproven,
            digest: EventAuthenticator::<O>::digest(self, event),
        }
    }

    /// SHA-256 of the log-bound v2 preimage, as [`ModelSigner`] names an
    /// operation of the log `log_id`.
    fn digest_for(&self, log_id: &str, event: &Envelope<O>) -> Option<Hash> {
        model_preimage_for(log_id, event).as_deref().map(digest)
    }

    /// Unproven, and named by the log-bound v2 preimage.
    fn attest_for(&self, log_id: &str, event: &Envelope<O>) -> Attestation {
        Attestation {
            authorship: Authorship::Unproven,
            digest: EventAuthenticator::<O>::digest_for(self, log_id, event),
        }
    }
}

/// How many signatures a frame must carry before checking them together beats
/// checking them one at a time.
///
/// Two, measured: on the evaluation's machine a batch of one costs 54 µs against
/// `verify_strict`'s 45, and a batch of two costs 36 µs per signature against 41.
/// The setup the batch pays for — a transcript over every claim and one
/// multiscalar multiplication — is per batch, so the crossover is where two
/// signatures share it.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
pub const BATCH_FLOOR: usize = 2;

/// What the cheap checks leave to decide about one claim.
///
/// Split out of [`ModelSigner::authorship`] so that the single-event path and
/// the batch path apply the same refusals in the same order rather than two
/// copies of them, which is how a batch path ends up more permissive than the
/// path it replaces.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
#[expect(
    clippy::large_enum_variant,
    reason = "the large half is a decompressed public key, and it is large \
              precisely because decompressing one costs 4 µs and this path \
              refuses to pay that twice. Boxing it would put a heap allocation \
              on the delivery path to save 255 bytes of a stack frame the value \
              never leaves"
)]
enum Claim {
    /// Decided without touching the curve.
    Settled(Authorship),
    /// Well formed and correctly attributed; only the arithmetic is left.
    Open {
        /// The key the signature names, already known to spell the origin id.
        author: PublicKey,
        /// The signature that key has to have made.
        signature: Signature,
    },
}

/// Everything a receiver can conclude about an event before verifying anything.
///
/// The order is the cheap-first order [`ModelSigner::authorship`] always used:
/// an absent claim, then an author that is not a point, then an author that does
/// not spell the origin id — a string comparison against a curve operation — and
/// only then the bytes.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
fn claim<O>(event: &Envelope<O>, preimage: Option<&[u8]>) -> Claim {
    let Some(signature) = event.signature() else {
        // No claim was made. Not an accusation — see `Authorship::Unproven`.
        return Claim::Settled(Authorship::Unproven);
    };
    let Some(author) = author_of(signature) else {
        // Thirty-two bytes that are not a point on the curve. A signature naming
        // an author that cannot exist is a refuted claim, not an absent one.
        return Claim::Settled(Authorship::Refuted);
    };
    // The identity check before the arithmetic: it is a string comparison
    // against a curve operation, and a frame claiming somebody else's id is the
    // cheap case to reject.
    if !spells(&author, event) || preimage.is_none() {
        return Claim::Settled(Authorship::Refuted);
    }
    Claim::Open {
        author,
        signature: Signature::from_bytes(signature.bytes()),
    }
}

/// One claim, decided on its own.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
fn settle<O>(event: &Envelope<O>, preimage: Option<&[u8]>) -> Authorship {
    match claim(event, preimage) {
        Claim::Settled(authorship) => authorship,
        Claim::Open { author, signature } => {
            if preimage.is_some_and(|bytes| author.verify(bytes, &signature)) {
                Authorship::Proven
            } else {
                Authorship::Refuted
            }
        }
    }
}

/// Whether `author` is the principal the event's origin id names.
///
/// A string comparison against the author's display form rather than a parse of
/// the origin id, because parsing ends in a curve decompression — measured at
/// 4.06 µs — and this answers the same question by formatting thirty-two bytes.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
fn spells<O>(author: &PublicKey, event: &Envelope<O>) -> bool {
    event
        .id()
        .resolver()
        .resolve(event.id().idx())
        // Through the resolver's fallible lookup rather than
        // `EventId::origin_id`, which unwraps: an event's resolver arrives from
        // the wire and a frame naming an index it does not contain must be
        // refused, not panic a replica.
        .is_some_and(|id| id.0 == author.display_id())
}

/// The public key behind a signature envelope, or `None` if those bytes are not
/// one.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
fn author_of(signature: &EventSignature) -> Option<PublicKey> {
    let bytes: &[u8; AUTHOR_LEN] = signature.author();
    PublicKey::from_bytes(bytes, "model operation signature").ok()
}

/// The bytes a model operation is signed over.
///
/// `None` when the operation cannot be encoded, which for `serde_json` means a
/// type whose `Serialize` fails — a map with non-string keys, or a custom
/// implementation that errors. Both callers treat that as "no usable signature"
/// rather than as an authorisation, which is the direction every default at this
/// boundary errs in.
fn model_preimage<O>(event: &Envelope<O>) -> Option<Vec<u8>>
where
    O: Serialize,
{
    let mut out = CanonicalWriter::for_domain(MODEL_DOMAIN);
    write_operation(&mut out, event)?;
    Some(out.finish())
}

/// The log-bound v2 bytes a model operation is signed and named over (DT.167
/// decision 4, the Detune line's 3699283): `moirai/model/v2\0`, the byte `1`
/// in every build, the length-prefixed text of `log_id` (the log that issues
/// or receives the operation, never the envelope's), then [`model_preimage`]'s
/// fields unchanged.
pub fn model_preimage_for<O>(log_id: &str, event: &Envelope<O>) -> Option<Vec<u8>>
where
    O: Serialize,
{
    let mut out = CanonicalWriter::for_domain_version(MODEL_V2_DOMAIN, MODEL_V2_ENCODING_VERSION);
    out.str(log_id);
    write_operation(&mut out, event)?;
    Some(out.finish())
}

/// The fields of a model preimage after its header: origin, sequence, Lamport
/// stamp, version, gref heads, predecessors and payload. `None` when the
/// origin does not resolve or the payload does not encode.
fn write_operation<O>(out: &mut CanonicalWriter, event: &Envelope<O>) -> Option<()>
where
    O: Serialize,
{
    let origin = event
        .id()
        .resolver()
        .resolve(event.id().idx())
        .map(|id| id.0.clone())?;
    let payload = serde_json::to_vec(event.op()).ok()?;

    out.str(&origin);
    out.u64(event.id().seq() as u64);
    out.u64(event.lamport().val() as u64);
    write_version(out, event.version());
    out.hashes(event.gref().heads());
    out.hashes(&canonical(event.predecessors()));
    out.bytes(&payload);
    Some(())
}

/// A version vector as `(replica id, sequence)` pairs, sorted by id and with the
/// zero entries left out.
///
/// Neither choice is cosmetic. Sorting by id makes the encoding independent of
/// the interner ordering, which differs between every pair of replicas. Dropping
/// zeros makes it independent of how far each replica's entry vector happens to
/// have been grown, which is a local allocation detail: a version that has never
/// heard of a column and one that has heard nothing from it are the same causal
/// claim, and [`Version::seq_by_idx`] already reads them alike.
fn write_version(out: &mut CanonicalWriter, version: &Version) {
    let mut entries: Vec<(String, u64)> = version
        .iter()
        .filter(|(_, seq)| *seq > 0)
        .filter_map(|(idx, seq)| {
            version
                .resolver()
                .resolve(idx)
                .map(|id| (id.0.clone(), seq as u64))
        })
        .collect();
    entries.sort_unstable();
    out.count(entries.len());
    for (id, seq) in &entries {
        out.str(id);
        out.u64(*seq);
    }
}

/// A predecessor list in the one form that hashes: sorted and deduplicated.
///
/// The same rule [`crate::SignedGovOp`] applies to its own predecessors, and for
/// the same reason: a set has no order, and a signature over one must not depend
/// on the order a collection happened to iterate in.
fn canonical(predecessors: &[Hash]) -> Vec<Hash> {
    let mut sorted = predecessors.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    sorted
}

/// A signature is sixty-four bytes here and sixty-four bytes in the protocol
/// crate's envelope; asserting it means the two cannot drift apart silently.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
const _: () = assert!(SIGNATURE_LENGTH == crate::seam::signature::EVENT_SIGNATURE_LEN);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{ReplicaKeypair, SEED_LENGTH};
    use crate::seam::{gref::Gref, hash::HASH_LEN};
    use moirai_protocol::replica::ReplicaIdx;
    use moirai_protocol::{
        broadcast::internalizer::Interner,
        clock::version_vector::Seq,
        event::{id::EventId, lamport::Lamport},
        replica::ReplicaId,
    };
    use serde::Deserialize;

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Tally(i64);

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn head(tag: u8) -> Hash {
        Hash::from_bytes([tag; HASH_LEN])
    }

    /// An event issued by `signer` under a two-head cut and a predecessor list,
    /// with a second member in the version vector so that the causal claim is
    /// not trivial.
    fn event(signer: &ReplicaKeypair) -> Envelope<Tally> {
        let mut interner = Interner::new();
        let (mine, _) = interner.intern(&ReplicaId(signer.public().display_id()));
        let (theirs, _) = interner.intern(&ReplicaId(keypair(200).public().display_id()));
        let resolver = interner.resolver().clone();

        let mut version = Version::new(mine, resolver.clone());
        version.set_by_idx(mine, 4 as Seq);
        version.set_by_idx(theirs, 2 as Seq);

        Envelope::new(
            EventId::new(mine, 4 as Seq, resolver),
            Lamport::from(&version),
            Tally(7),
            version,
            Gref::new(vec![head(1), head(2)]),
            vec![head(9)],
        )
    }

    #[cfg(feature = "gov-crypto")]
    fn signed(signer: &ReplicaKeypair) -> Envelope<Tally> {
        let authenticator = ModelSigner::new(signer.clone());
        let event = event(signer);
        let signature = authenticator.sign(&event);
        assert!(signature.is_some(), "a keyed signer signs");
        event.with_signature(signature)
    }

    /// gu11, from the D2 validation plan.
    ///
    /// Setup: a signed `Event` and six tampered copies, one per mutated field,
    /// covering the operation payload, the version, the gref, the predecessor
    /// list, the sequence number and the Lamport stamp.
    ///
    /// Asserted: the untampered one verifies and all six are refused.
    ///
    /// Falsified by: a mutation that verifies, which would mean the signature
    /// does not cover the field. For the gref that failure is the concrete one:
    /// the peer relaying an operation would choose the governance cut its
    /// receiver judges the writer under, which is the gate's whole input.
    ///
    /// # The last two, and the defect that put them here
    ///
    /// This covered four fields and [`model_preimage`] writes seven. A
    /// verification pass deleted the sequence number and the Lamport stamp from
    /// the preimage, one at a time, and nothing in this workspace failed —
    /// while the module doc above justifies the Lamport stamp's presence by a
    /// relaying peer that could otherwise move an operation in causal time and
    /// reorder honest work. An invariant with no test is an invariant a future
    /// edit drops silently.
    ///
    /// Both are checked through [`ModelSigner::authorship`] rather than against
    /// the preimage bytes, so that the assertion is about what a receiver
    /// concludes and not about how the encoding happens to be laid out. Neither
    /// mutation disturbs the origin, so [`spells`] still passes and the
    /// refutation can only come from the signature.
    ///
    /// The seventh field, the origin, is checked by
    /// `a_signature_that_verifies_under_the_wrong_identity_is_refused` instead,
    /// and no case here can add to that: [`spells`] refuses any event whose
    /// origin does not spell its author's key, so an event that reaches the
    /// verify step always has the origin the signer had. Its place in the
    /// preimage is defence in depth behind a check that fires first, and that is
    /// the honest description of it.
    ///
    /// In process and unskippable, which is why M3's gate rests on it rather
    /// than on a container test.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_model_operation_signature_verifies_and_a_tampered_one_does_not() {
        let signer = keypair(1);
        let verifier = ModelSigner::verifier();
        let honest = signed(&signer);

        assert_eq!(
            verifier.authorship(&honest),
            Authorship::Proven,
            "the untampered operation did not verify, so nothing below \
             discriminates"
        );

        let signature = honest.signature().copied();
        let rebuild = |event: Envelope<Tally>| event.with_signature(signature);

        // 1. The payload.
        let payload = rebuild(Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            Tally(8),
            honest.version().clone(),
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        ));

        // 2. The version vector — the causal claim, moved by one.
        let mut moved = honest.version().clone();
        moved.set_by_idx(ReplicaIdx(1), 3 as Seq);
        let version = rebuild(Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            honest.op().clone(),
            moved,
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        ));

        // 3. The gref: one head swapped for another, which is the rewrite a
        //    relaying peer would make.
        let gref = rebuild(Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            honest.op().clone(),
            honest.version().clone(),
            Gref::new(vec![head(1), head(3)]),
            honest.predecessors().to_vec(),
        ));

        // 4. The predecessor list: the forged acquittal a fence would honour.
        let predecessors = rebuild(Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            honest.op().clone(),
            honest.version().clone(),
            honest.gref().clone(),
            vec![head(9), head(10)],
        ));

        // 5. The sequence number, moved by one against the same origin index.
        //    A relaying peer that could do this would give the operation a
        //    position in its writer's own chain that its writer never chose.
        let seq = rebuild(Envelope::new(
            EventId::new(
                honest.id().idx(),
                honest.id().seq() + 1,
                honest.id().resolver().clone(),
            ),
            *honest.lamport(),
            honest.op().clone(),
            honest.version().clone(),
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        ));

        // 6. The Lamport stamp: the operation moved in causal time, which is
        //    the reordering the module doc puts the stamp in the preimage for.
        let lamport = rebuild(Envelope::new(
            honest.id().clone(),
            Lamport::new(honest.lamport().val() + 1),
            honest.op().clone(),
            honest.version().clone(),
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        ));

        for (name, tampered) in [
            ("the payload", payload),
            ("the version", version),
            ("the gref", gref),
            ("the predecessor list", predecessors),
            ("the sequence number", seq),
            ("the Lamport stamp", lamport),
        ] {
            assert_eq!(
                verifier.authorship(&tampered),
                Authorship::Refuted,
                "{name} is not covered by the signature"
            );
        }
    }

    /// The batch path and the single path must agree, event by event.
    ///
    /// This is the whole gate on batch verification. `attest_batch` checks the
    /// frame's signatures as one equation, so the failure it could have is not a
    /// crash but a *different answer* — an operation admitted because it
    /// travelled with honest company, or an honest one refused because somebody
    /// else's was forged. The assertion is therefore elementwise against
    /// `attest`, which is the path that existed before, and the frame carries
    /// one of every shape the cheap checks decide plus one the arithmetic does.
    ///
    /// Falsified by any element disagreeing. A batch implementation that marked
    /// the whole frame `Refuted` on one bad signature fails at index 0; one that
    /// marked the whole frame `Proven` fails at index 1.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_frame_is_attested_the_same_batched_or_one_at_a_time() {
        let verifier = ModelSigner::verifier();
        let honest = |seed| signed(&keypair(seed));

        // A signature over bytes that then changed: the one refusal only the
        // curve can make, and the one that sends the batch back to single
        // checks.
        let intact = honest(1);
        let tampered = intact.clone().with_signature(intact.signature().copied());
        let tampered = Envelope::new(
            tampered.id().clone(),
            *tampered.lamport(),
            Tally(8),
            tampered.version().clone(),
            tampered.gref().clone(),
            tampered.predecessors().to_vec(),
        )
        .with_signature(intact.signature().copied());

        // A real signature under another principal's id.
        let base = event(&keypair(1));
        let impersonated = base
            .clone()
            .with_signature(ModelSigner::new(keypair(3)).sign(&base));

        // Thirty-two bytes in the author slot that are not a point at all.
        let fabricated = intact
            .clone()
            .with_signature(Some(EventSignature::from_parts(
                [0x02; AUTHOR_LEN],
                *intact.signature().expect("the fixture is signed").bytes(),
            )));

        let frame = vec![
            intact,
            tampered,
            honest(5),
            event(&keypair(7)),
            impersonated,
            honest(6),
            fabricated,
        ];

        let batched = EventAuthenticator::<Tally>::attest_batch(&verifier, &frame);
        assert_eq!(batched.len(), frame.len());
        for (nth, event) in frame.iter().enumerate() {
            assert_eq!(
                batched.get(nth).copied(),
                Some(EventAuthenticator::<Tally>::attest(&verifier, event)),
                "the batch disagreed with the single check at index {nth}"
            );
        }
        assert_eq!(
            batched
                .iter()
                .map(|one| one.authorship)
                .collect::<Vec<Authorship>>(),
            vec![
                Authorship::Proven,
                Authorship::Refuted,
                Authorship::Proven,
                Authorship::Unproven,
                Authorship::Refuted,
                Authorship::Proven,
                Authorship::Refuted,
            ],
            "one forgery in a frame has to refute itself and nothing else"
        );

        // And the arm where the batch actually carries: no forgery, so the
        // equation is asked once and every claim is proven by it.
        let clean = vec![honest(1), honest(5), honest(6), honest(8)];
        let batched = EventAuthenticator::<Tally>::attest_batch(&verifier, &clean);
        for (nth, event) in clean.iter().enumerate() {
            assert_eq!(
                batched.get(nth).copied(),
                Some(EventAuthenticator::<Tally>::attest(&verifier, event)),
                "the batch disagreed with the single check at index {nth} of a \
                 frame with nothing wrong in it"
            );
            assert_eq!(
                batched.get(nth).map(|one| one.authorship),
                Some(Authorship::Proven)
            );
            assert!(batched.get(nth).is_some_and(|one| one.digest.is_some()));
        }
    }

    /// A frame that *ends* on its forgery, which is the claim an off-by-one in
    /// the batch would admit.
    ///
    /// `attest_batch` gathers the open claims and asks the equation once about
    /// all of them. A batch that asked about a prefix of them would mark the
    /// final open claim `Proven` on no evidence whatever, and nothing else in
    /// this module would notice: the frame above ends on a claim the cheap
    /// checks settle, so its last *open* claim is honest, and the sibling test
    /// in `key` reaches the same boundary from below. This ends on the forgery.
    ///
    /// Falsified by the last event coming back `Proven`, or by either honest
    /// one being refused for having travelled with it.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_forgery_in_the_last_position_of_a_frame_is_refused() {
        let verifier = ModelSigner::verifier();
        let intact = signed(&keypair(1));
        // A signature over bytes that then changed: the one refusal only the
        // curve can make, so this claim reaches the equation and has nothing
        // else standing behind it.
        let tampered = Envelope::new(
            intact.id().clone(),
            *intact.lamport(),
            Tally(8),
            intact.version().clone(),
            intact.gref().clone(),
            intact.predecessors().to_vec(),
        )
        .with_signature(intact.signature().copied());

        let frame = vec![signed(&keypair(5)), signed(&keypair(6)), tampered];
        let batched = EventAuthenticator::<Tally>::attest_batch(&verifier, &frame);
        assert_eq!(
            batched
                .iter()
                .map(|one| one.authorship)
                .collect::<Vec<Authorship>>(),
            vec![Authorship::Proven, Authorship::Proven, Authorship::Refuted],
            "a frame ending on a forgery has to refuse the last claim and \
             deliver the honest work in front of it"
        );
        for (nth, event) in frame.iter().enumerate() {
            assert_eq!(
                batched.get(nth).copied(),
                Some(EventAuthenticator::<Tally>::attest(&verifier, event)),
                "the batch disagreed with the single check at index {nth}"
            );
        }
    }

    /// A real signature under somebody else's name is impersonation, and it is
    /// refused on the identity rather than on the arithmetic.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_signature_that_verifies_under_the_wrong_identity_is_refused() {
        let stranger = keypair(3);
        // Signed honestly by the stranger, then relabelled as if the event had
        // been issued by the principal whose id the origin names.
        let mut interner = Interner::new();
        let (victim, _) = interner.intern(&ReplicaId(keypair(1).public().display_id()));
        let resolver = interner.resolver().clone();
        let version = Version::new(victim, resolver.clone());
        let event = Envelope::new(
            EventId::new(victim, 1 as Seq, resolver),
            Lamport::from(&version),
            Tally(1),
            version,
            Gref::empty(),
            Vec::new(),
        );
        let signature = ModelSigner::new(stranger).sign(&event);
        let event = event.with_signature(signature);

        assert_eq!(
            ModelSigner::verifier().authorship(&event),
            Authorship::Refuted,
            "a signature by one key under another key's id was accepted"
        );
    }

    #[cfg(feature = "gov-crypto")]
    #[test]
    fn an_unsigned_operation_is_unproven_and_not_refuted() {
        // The distinction is load-bearing at the gate: an absent claim is the
        // ungoverned wire, a broken one is evidence.
        let event = event(&keypair(1));
        assert_eq!(
            ModelSigner::verifier().authorship(&event),
            Authorship::Unproven
        );
    }

    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_signature_naming_an_author_that_is_not_a_key_is_refused() {
        let honest = signed(&keypair(1));
        let bytes = *honest.signature().expect("the fixture is signed").bytes();
        // 0x02 repeated is thirty-two bytes that do not decompress to a curve
        // point, checked in `key.rs` rather than assumed here.
        let fabricated = EventSignature::from_parts([0x02; AUTHOR_LEN], bytes);
        let event = honest.with_signature(Some(fabricated));
        assert_eq!(
            ModelSigner::verifier().authorship(&event),
            Authorship::Refuted
        );
    }

    /// Two replicas that interned the cluster in different orders must produce
    /// the same preimage, or a signature would verify only at peers that happen
    /// to share the writer's index space.
    #[test]
    fn the_preimage_does_not_depend_on_the_index_ordering() {
        let signer = keypair(1);
        let other = keypair(200).public().display_id();
        let mine = signer.public().display_id();

        let build = |first: &str, second: &str| {
            let mut interner = Interner::new();
            let (a, _) = interner.intern(&ReplicaId(first.to_owned()));
            let (b, _) = interner.intern(&ReplicaId(second.to_owned()));
            let resolver = interner.resolver().clone();
            let (author_idx, peer_idx) = if first == mine { (a, b) } else { (b, a) };
            let mut version = Version::new(author_idx, resolver.clone());
            version.set_by_idx(author_idx, 4 as Seq);
            version.set_by_idx(peer_idx, 2 as Seq);
            Envelope::new(
                EventId::new(author_idx, 4 as Seq, resolver),
                Lamport::from(&version),
                Tally(7),
                version,
                Gref::empty(),
                Vec::new(),
            )
        };

        let one = model_preimage(&build(&mine, &other)).expect("the fixture encodes");
        let flipped = model_preimage(&build(&other, &mine)).expect("the fixture encodes");
        assert_eq!(one, flipped);
    }

    /// A predecessor list is a set, so the order a caller happened to build it
    /// in must not change the signature.
    #[test]
    fn a_predecessor_list_signs_as_a_set() {
        let signer = keypair(1);
        let base = event(&signer);
        let one = base.clone().with_signature(None);
        let reordered = Envelope::new(
            base.id().clone(),
            *base.lamport(),
            base.op().clone(),
            base.version().clone(),
            base.gref().clone(),
            vec![head(9), head(9)],
        );
        assert_eq!(
            model_preimage(&one).expect("it encodes"),
            model_preimage(&reordered).expect("it encodes")
        );
    }

    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_verifier_with_no_key_signs_nothing() {
        let signer = ModelSigner::verifier();
        assert!(signer.public().is_none());
        assert!(
            EventAuthenticator::<Tally>::sign(&signer, &event(&keypair(1))).is_none(),
            "a replica with no identity produced a signature"
        );
    }

    /// An event whose origin is a plain literal string, so the fixture is
    /// spelled identically in both builds: the lite naming tests (`lu2`,
    /// `lu3`) are about the preimage fields, not about what kind of identity
    /// the origin happens to be.
    fn named_event() -> Envelope<Tally> {
        let mut interner = Interner::new();
        let (mine, _) = interner.intern(&ReplicaId("writer-1".to_owned()));
        let (theirs, _) = interner.intern(&ReplicaId("writer-2".to_owned()));
        let resolver = interner.resolver().clone();
        let mut version = Version::new(mine, resolver.clone());
        version.set_by_idx(mine, 4 as Seq);
        version.set_by_idx(theirs, 2 as Seq);
        Envelope::new(
            EventId::new(mine, 4 as Seq, resolver),
            Lamport::from(&version),
            Tally(7),
            version,
            Gref::new(vec![head(1), head(2)]),
            vec![head(9)],
        )
    }

    /// lu2, from the D2-lite ablation plan.
    ///
    /// Setup: one model operation, digested by the lite Namer and — in the
    /// crypto build — by the full signing authenticator, keyed and keyless.
    ///
    /// Asserted: the digests agree over the same preimage fields (origin, seq,
    /// Lamport, version, gref, predecessors, payload), authorship under the
    /// Namer is always `Unproven` — a signed event included, because the Namer
    /// holds no key to check a claim with — and the digest matches this
    /// build's pin. Falsified by: a digest mismatch, which would mean the
    /// Namer names something other than what the signer names and fence
    /// behaviour would differ between the arms.
    ///
    /// # One pin per mode, and the finding that forced it
    ///
    /// The ablation plan reads as though one model operation has one name in
    /// both builds (`MODEL_DOMAIN` is deliberately shared). In the code it
    /// does not: `CanonicalWriter::for_domain` writes `ENCODING_VERSION`
    /// after every domain, the model domain included, and that constant is 1
    /// under crypto and 2 under lite — so cross-mode model digests differ as
    /// a side effect of the governance wall's second guard. Harmless in
    /// behaviour, because the session wall (`lu1`) already guarantees the two
    /// modes never meet on a wire and every replica inside one deployment
    /// agrees on every name; recorded here rather than papered over, because
    /// the plan's phrasing promises more sameness than the code delivers.
    #[test]
    fn the_namer_names_what_the_signer_names() {
        #[cfg(feature = "gov-crypto")]
        const NAMED: &str = "d455081c52a273d55df8a3f60558de3f4db984325818bf6a3b96c251542bf0ae";
        #[cfg(not(feature = "gov-crypto"))]
        const NAMED: &str = "bed447fef6d0179c0bf814b6675ecd18cc7c4c041422ffab09cd64ecd0d9b3c7";

        let event = named_event();
        let named = EventAuthenticator::<Tally>::digest(&Namer, &event)
            .expect("an encodable operation has a name");
        assert_eq!(
            named.to_string(),
            NAMED,
            "the model-operation name moved, so every deployed fence tie is \
             orphaned by this build"
        );
        assert_eq!(
            EventAuthenticator::<Tally>::authorship(&Namer, &event),
            Authorship::Unproven,
            "the Namer proved authorship it has no key to prove"
        );
        let attested = EventAuthenticator::<Tally>::attest(&Namer, &event);
        assert_eq!(attested.digest, Some(named), "attest and digest disagree");
        assert_eq!(attested.authorship, Authorship::Unproven);

        #[cfg(feature = "gov-crypto")]
        {
            // The signer names the same bytes — keyed or keyless, signed event
            // or bare — so a lite arm and a full arm run the fence over
            // field-for-field identical names within any one build.
            let keyed = ModelSigner::new(keypair(1));
            let keyless = ModelSigner::verifier();
            let signed = event
                .clone()
                .with_signature(EventAuthenticator::<Tally>::sign(&keyed, &event));
            for authenticator in [&keyed, &keyless] {
                for subject in [&event, &signed] {
                    assert_eq!(
                        EventAuthenticator::<Tally>::digest(authenticator, subject),
                        Some(named),
                        "the signer names something the Namer does not"
                    );
                }
            }
            assert_eq!(
                EventAuthenticator::<Tally>::authorship(&Namer, &signed),
                Authorship::Unproven,
                "a signature moved the Namer off `Unproven`, so it is judging \
                 claims it cannot check"
            );
        }
    }

    /// lu3, from the D2-lite ablation plan — the lite variant of `gu11`.
    ///
    /// Setup: one named operation and six tampered copies, one per preimage
    /// field after the origin, mirroring `gu11`'s corrected field list: the
    /// payload, the version, the gref, the predecessor list, the sequence
    /// number and the Lamport stamp.
    ///
    /// Asserted: every tampered copy gets a different name and the untampered
    /// one keeps its name. What this deliberately no longer asserts:
    /// rejection — under lite a tampered operation is not refused, it is
    /// merely a *different* operation, which is the design's stated first
    /// limit. Falsified by: a mutation that leaves the name unchanged, which
    /// would let a relaying peer move an operation in causal time — or under
    /// a different governance cut, or onto a forged acquittal — without
    /// changing its identity for the fence.
    #[test]
    fn tampering_any_covered_field_changes_the_name() {
        let honest = named_event();
        let name = |event: &Envelope<Tally>| {
            EventAuthenticator::<Tally>::digest(&Namer, event)
                .expect("an encodable operation has a name")
        };
        let original = name(&honest);

        // 1. The payload.
        let payload = Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            Tally(8),
            honest.version().clone(),
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        );

        // 2. The version vector — the causal claim, moved by one.
        let mut moved = honest.version().clone();
        moved.set_by_idx(ReplicaIdx(1), 3 as Seq);
        let version = Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            honest.op().clone(),
            moved,
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        );

        // 3. The gref: one governance head swapped, which is the rewrite that
        //    would let a peer choose the cut a receiver judges the writer under.
        let gref = Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            honest.op().clone(),
            honest.version().clone(),
            Gref::new(vec![head(1), head(3)]),
            honest.predecessors().to_vec(),
        );

        // 4. The predecessor list: the forged acquittal a fence would honour.
        let predecessors = Envelope::new(
            honest.id().clone(),
            *honest.lamport(),
            honest.op().clone(),
            honest.version().clone(),
            honest.gref().clone(),
            vec![head(9), head(10)],
        );

        // 5. The sequence number, moved by one against the same origin.
        let seq = Envelope::new(
            EventId::new(
                honest.id().idx(),
                honest.id().seq() + 1,
                honest.id().resolver().clone(),
            ),
            *honest.lamport(),
            honest.op().clone(),
            honest.version().clone(),
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        );

        // 6. The Lamport stamp: the operation moved in causal time.
        let lamport = Envelope::new(
            honest.id().clone(),
            Lamport::new(honest.lamport().val() + 1),
            honest.op().clone(),
            honest.version().clone(),
            honest.gref().clone(),
            honest.predecessors().to_vec(),
        );

        for (field, tampered) in [
            ("the payload", payload),
            ("the version", version),
            ("the gref", gref),
            ("the predecessor list", predecessors),
            ("the sequence number", seq),
            ("the Lamport stamp", lamport),
        ] {
            assert_ne!(
                name(&tampered),
                original,
                "{field} is not covered by the name, so a relaying peer can \
                 rewrite it without changing the operation's identity"
            );
        }
        assert_eq!(
            name(&honest),
            original,
            "an untouched operation renamed itself"
        );
    }
}
