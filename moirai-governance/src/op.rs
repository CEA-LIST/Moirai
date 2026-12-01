//! The five governance operations, and the signed envelope that carries one.

use crate::seam::hash::Hash;

#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
use crate::error::GovernanceError;
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
use crate::key::{ReplicaKeypair, SIGNATURE_LEN, Signature};
use crate::{
    encoding::{Canonical, CanonicalWriter, digest},
    policy::{Credential, Policy, Role},
    principal::Principal,
};

/// A governance act.
///
/// Six variants and no more, which is the whole vocabulary a member set is
/// folded from. Model logs never see any of this: they consume the folded view
/// and contain no governance semantics, which is the architectural line D2 draws
/// against its sibling D1.
///
/// Five of the six are the design's own list. The sixth, [`GovOp::Succeed`], is
/// forced by the non-strandedness meta-rule rather than chosen: the rule says
/// retiring the last administrator is expressible *only* as a composite that
/// promotes a successor in the same step, and a composite that cannot be
/// written is a rule with no escape hatch, which is a cluster that freezes the
/// first time its founder tries to hand over.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GovOp {
    /// The cluster's self-certifying root.
    ///
    /// Appears exactly once, has no predecessors, and its hash *is* the session
    /// id. Everything else in the DAG is reachable from it, which is what lets
    /// a joiner verify a chain it was handed by a stranger.
    Genesis {
        /// The principal who founded the cluster, admin by construction.
        founder: Principal,
        /// A human-readable label. Part of the preimage, so two clusters
        /// founded by the same key with different labels are different
        /// clusters with different session ids.
        label: String,
        /// The policy the cluster starts under.
        policy: Policy,
    },
    /// An offer of membership to a principal that has not accepted it.
    ///
    /// Separate from `Approve` because they answer different questions and can
    /// be written by different principals at different times: an invitation is
    /// evidence the invitee shows a bootnode before anybody has admitted it,
    /// and it is what carries the invitee's key into the DAG in the first
    /// place.
    Invite {
        /// The principal being offered membership.
        invitee: Principal,
        /// The role the offer is for.
        role: Role,
        /// What kind of principal this is, recorded at the offer so that an
        /// agent's accountable human is in the log before the agent writes
        /// anything.
        credential: Credential,
    },
    /// Admission: the operation, and the only operation, that puts a principal
    /// into the member set.
    ///
    /// This is where the plane amortizes. One approve enters the denominator of
    /// every model log the cluster governs, rather than one approve per log,
    /// and it is also how the principal's public key reaches every other
    /// replica — admission and key distribution are the same event, so there is
    /// no separate key exchange to get wrong.
    Approve {
        /// The principal being admitted.
        principal: Principal,
        /// The role it is admitted to.
        role: Role,
        /// Its credential class.
        credential: Credential,
    },
    /// Withdrawal of a principal's authority.
    ///
    /// Bites at the plane boundary, per receiver, the moment it is applied: new
    /// operations by the principal stop being admitted in every model log at
    /// once, so the revoke-to-fence latency is the replication latency of one
    /// small governance operation and is independent of how many logs there
    /// are. Operations already concurrent with it are fenced rather than
    /// destroyed.
    Revoke {
        /// The principal losing its authority.
        principal: Principal,
    },
    /// Promotion of a successor and retirement of an incumbent, atomically.
    ///
    /// # Why this is one operation and not two
    ///
    /// The non-strandedness meta-rule refuses any decision whose post-state
    /// empties the admin role, so a lone `Revoke` of the last administrator can
    /// never take effect. Two separate operations do not help: whichever of
    /// them the fold considers, the intermediate state it is judged against is
    /// the one that has to be legal. Only a single decision whose post-state
    /// already contains the successor passes, which is exactly what this
    /// carries.
    ///
    /// The successor is admitted as [`Role::Admin`] and nothing else, because a
    /// composite that could hand governance to a non-administrator would be the
    /// stranding it exists to prevent, spelled differently.
    Succeed {
        /// The principal taking over as administrator.
        successor: Principal,
        /// The successor's credential class.
        credential: Credential,
        /// The administrator stepping down.
        retiring: Principal,
    },
    /// A change to the policy in force.
    ///
    /// Valid only under the quorum of the *old* policy, which is what stops a
    /// cluster lowering its own bar in a single step, and it governs only
    /// conflicts entirely in its causal future.
    ///
    /// Absent from the lite build: D2-lite forfeits versioned policy — the
    /// tie-break is pinned to the genesis policy's, changing policy means
    /// redeploying — so the operation does not exist rather than existing and
    /// being refused. Its preimage tag stays reserved either way.
    #[cfg(feature = "gov-crypto")]
    PolicyChange {
        /// The policy that replaces the one in force.
        policy: Policy,
    },
}

impl GovOp {
    /// The tag this variant carries in a preimage.
    ///
    /// Written out rather than derived from declaration order, so that adding a
    /// variant later cannot change the hash of an operation already in a DAG.
    const fn tag(&self) -> u8 {
        match self {
            Self::Genesis { .. } => 1,
            Self::Invite { .. } => 2,
            Self::Approve { .. } => 3,
            Self::Revoke { .. } => 4,
            #[cfg(feature = "gov-crypto")]
            Self::PolicyChange { .. } => 5,
            Self::Succeed { .. } => 6,
        }
    }

    /// Whether an author holding `role` at this operation's own cut may cast
    /// it: an invitation needs a writer, every other decision an admin. The
    /// fold's rule, and the one a refusal at receive reads. A genesis answers
    /// false: it is never judged by this rule, since the fold gives the root
    /// no vote and the merge refuses every genesis but the root.
    pub const fn may_be_cast_by(&self, role: Option<Role>) -> bool {
        match self {
            Self::Invite { .. } => matches!(role, Some(Role::Admin | Role::Member)),
            _ => matches!(role, Some(Role::Admin)),
        }
    }

    /// Whether this operation is the DAG's root.
    pub const fn is_genesis(&self) -> bool {
        matches!(self, Self::Genesis { .. })
    }

    /// The principal this operation is about, where it is about one.
    ///
    /// `Genesis` names its founder and `PolicyChange` names nobody, which is
    /// why this is an `Option` rather than a total function: a fold that wants
    /// "the subject" has to say what it means for the two operations that have
    /// none.
    ///
    /// [`GovOp::Succeed`] is about two principals and reports the retiring one,
    /// because the retirement is the half that needs authority and the half the
    /// non-strandedness rule judges. The fold matches on the variant rather
    /// than calling this, precisely so that the successor is never lost to a
    /// convenience accessor; this exists for log lines and audit output.
    pub const fn subject(&self) -> Option<&Principal> {
        match self {
            Self::Genesis { founder, .. } => Some(founder),
            Self::Invite { invitee, .. } => Some(invitee),
            Self::Approve { principal, .. } | Self::Revoke { principal } => Some(principal),
            Self::Succeed { retiring, .. } => Some(retiring),
            #[cfg(feature = "gov-crypto")]
            Self::PolicyChange { .. } => None,
        }
    }
}

impl Canonical for GovOp {
    fn write_canonical(&self, out: &mut CanonicalWriter) {
        out.u8(self.tag());
        match self {
            Self::Genesis {
                founder,
                label,
                policy,
            } => {
                founder.write_canonical(out);
                out.str(label);
                policy.write_canonical(out);
            }
            Self::Invite {
                invitee,
                role,
                credential,
            } => {
                invitee.write_canonical(out);
                role.write_canonical(out);
                credential.write_canonical(out);
            }
            Self::Approve {
                principal,
                role,
                credential,
            } => {
                principal.write_canonical(out);
                role.write_canonical(out);
                credential.write_canonical(out);
            }
            Self::Revoke { principal } => principal.write_canonical(out),
            Self::Succeed {
                successor,
                credential,
                retiring,
            } => {
                successor.write_canonical(out);
                credential.write_canonical(out);
                retiring.write_canonical(out);
            }
            #[cfg(feature = "gov-crypto")]
            Self::PolicyChange { policy } => policy.write_canonical(out),
        }
    }
}

/// A governance operation with its causal predecessors, its author, and a
/// signature over all of it.
///
/// # The invariant
///
/// A value of this type always carries a signature that verifies and a hash
/// that matches its contents. There is no constructor that skips either check:
/// [`SignedGovOp::sign`] produces both, and [`SignedGovOp::from_parts`] — the
/// path anything arriving from the wire takes — recomputes both and refuses
/// what does not agree. So code downstream never has to ask whether an
/// operation was checked, which is the kind of question that gets answered
/// wrongly once and then forever.
///
/// # What the signature covers
///
/// The operation, the predecessor list, and the author, all through the same
/// canonical preimage. Predecessors are inside it deliberately: an operation
/// whose position in the DAG could be rewritten in flight is an operation whose
/// causal context a relaying peer chooses, and arbitration is defined at the
/// greatest common causal prefix of a conflict set.
///
/// # What it does not cover
///
/// Itself. The hash is over the preimage rather than over the signed bytes, so
/// an operation's identity is its content and not its signature. Ed25519 is
/// deterministic, so for an honest signer the two are equivalent; making the
/// hash content-only means two replicas that independently reconstruct the same
/// operation agree on its identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedGovOp {
    op: GovOp,
    predecessors: Vec<Hash>,
    author: Principal,
    #[cfg(feature = "gov-crypto")]
    signature: Signature,
    /// The runtime-signed build: `Some` in a signed session, `None` in a lite one.
    #[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
    signature: Option<Signature>,
    hash: Hash,
}

impl SignedGovOp {
    /// Author and sign an operation.
    ///
    /// Predecessors are canonicalised here — sorted and deduplicated — rather
    /// than being the caller's problem, because the signature is over these
    /// bytes and a head *set* has no order. Two replicas that hold the same
    /// heads must produce the same operation.
    #[cfg(feature = "gov-crypto")]
    pub fn sign(op: GovOp, predecessors: Vec<Hash>, keypair: &ReplicaKeypair) -> Self {
        let predecessors = canonical_predecessors(predecessors);
        let author = keypair.public();
        let preimage = preimage(&op, &predecessors, &author);
        let hash = digest(&preimage);
        let signature = keypair.sign(&preimage);
        Self {
            op,
            predecessors,
            author,
            signature,
            hash,
        }
    }

    /// Rebuild an operation from parts that arrived from somewhere else,
    /// checking the signature before the value exists.
    ///
    /// The error names the *recomputed* hash rather than any hash the sender
    /// supplied, because a sender that got the signature wrong is a sender
    /// whose accompanying hash means nothing.
    #[cfg(feature = "gov-crypto")]
    pub fn from_parts(
        op: GovOp,
        predecessors: Vec<Hash>,
        author: Principal,
        signature: Signature,
    ) -> Result<Self, GovernanceError> {
        let predecessors = canonical_predecessors(predecessors);
        let preimage = preimage(&op, &predecessors, &author);
        let hash = digest(&preimage);
        if !author.verify(&preimage, &signature) {
            return Err(GovernanceError::InvalidSignature { hash });
        }
        Ok(Self {
            op,
            predecessors,
            author,
            signature,
            hash,
        })
    }

    /// The operation itself.
    pub const fn op(&self) -> &GovOp {
        &self.op
    }

    /// The operations this one names as its causal predecessors, sorted.
    pub fn predecessors(&self) -> &[Hash] {
        &self.predecessors
    }

    /// Who signed it, which under D2 is also who they are.
    ///
    /// Under the lite build there is no signature behind this: the author is
    /// whoever the operation *claims* wrote it, which is the design's stated
    /// first limit.
    pub const fn author(&self) -> &Principal {
        &self.author
    }

    /// The signature over the canonical preimage.
    #[cfg(feature = "gov-crypto")]
    pub const fn signature(&self) -> &Signature {
        &self.signature
    }

    /// This operation's identity in the DAG.
    pub const fn hash(&self) -> &Hash {
        &self.hash
    }

    /// How many bytes this operation costs to replicate.
    ///
    /// The canonical preimage plus the signature over it. The preimage already
    /// contains the author's key and the predecessor list, so that sum is
    /// everything a peer needs to reconstruct the value through
    /// [`SignedGovOp::from_parts`] and nothing it does not — the hash is
    /// recomputed rather than sent, for the reason [`SignedGovOp`]'s own
    /// invariant gives.
    ///
    /// # Why this exists rather than a `serialized.len()` somewhere
    ///
    /// Because governance bytes are a number D2 has to answer for: G-A10 says
    /// they are flat in the number of model logs a replica hosts, and `gm16`
    /// asserts it exactly rather than approximately. A count taken off whatever
    /// the transport happened to produce would fold framing and encoding
    /// choices into the claim; this is the operation's own size, identical at
    /// every replica, which is the quantity the claim is about. Transport
    /// framing sits on top and is the same per operation whatever N is.
    ///
    /// # Cost
    ///
    /// Rebuilds the preimage, so it allocates. Called once per governance apply
    /// — the rare path — and never per model operation.
    pub fn wire_len(&self) -> usize {
        #[cfg(feature = "gov-crypto")]
        {
            preimage(&self.op, &self.predecessors, &self.author).len() + SIGNATURE_LEN
        }
        #[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
        {
            match self.signature {
                Some(_) => self.signed_preimage().len() + SIGNATURE_LEN,
                None => preimage(&self.op, &self.predecessors, &self.author).len(),
            }
        }
        #[cfg(not(any(feature = "gov-crypto", all(feature = "signing", not(test)))))]
        {
            preimage(&self.op, &self.predecessors, &self.author).len()
        }
    }

    /// Rebuild an operation from parts that arrived unsigned — the lite
    /// build's one door, shared by the wire codec and every local author.
    ///
    /// # What is checked, and what deliberately is not
    ///
    /// Shape only: predecessors are canonicalised and the content hash is
    /// recomputed, exactly as `from_parts` does. There is no signature to
    /// verify, so authorship is a claim this constructor cannot test — any
    /// peer, or any middlebox, can mint an operation naming any author, and
    /// the fold will apply it. That is D2-lite's stated first limit, and it is
    /// acceptable only inside a closed deployment of mutually trusting
    /// replicas.
    #[cfg(not(feature = "gov-crypto"))]
    pub fn from_parts_unsigned(op: GovOp, predecessors: Vec<Hash>, author: Principal) -> Self {
        let predecessors = canonical_predecessors(predecessors);
        let preimage = preimage(&op, &predecessors, &author);
        let hash = digest(&preimage);
        Self {
            op,
            predecessors,
            author,
            #[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
            signature: None,
            hash,
        }
    }
}

/// The runtime-signed build (GV.08): one type for both modes, the mode carried by
/// the value. A signed operation's preimage is under the signed domain, so it never
/// shares a hash with an unsigned one; a session takes only operations of its
/// genesis's mode (`GovDag::insert`, `GovPlane::merge`).
#[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
impl SignedGovOp {
    /// Author and sign an operation, as the signed build's `sign`.
    pub fn sign(op: GovOp, predecessors: Vec<Hash>, keypair: &ReplicaKeypair) -> Self {
        let predecessors = canonical_predecessors(predecessors);
        let author = keypair.public();
        let preimage = preimage_in(CanonicalWriter::signed(), &op, &predecessors, &author);
        Self {
            op,
            predecessors,
            author,
            signature: Some(keypair.sign(&preimage)),
            hash: digest(&preimage),
        }
    }

    /// Rebuild a signed operation from the wire, checking the signature under the
    /// key its author's display id names before the value exists.
    pub fn from_parts(
        op: GovOp,
        predecessors: Vec<Hash>,
        author: Principal,
        signature: Signature,
    ) -> Result<Self, GovernanceError> {
        let predecessors = canonical_predecessors(predecessors);
        let mut out = CanonicalWriter::signed();
        write_preimage(&mut out, &op, &predecessors, &author);
        // One JSON form for a key (GV.09): every principal is a key's 64-hex id.
        if let Some(id) = out.not_a_key() {
            return Err(GovernanceError::NotAKeyId { id: id.to_owned() });
        }
        let preimage = out.finish();
        let hash = digest(&preimage);
        let key = crate::PublicKey::from_display_id(&author.display_id()).ok_or(
            GovernanceError::MalformedPublicKey {
                context: "a signed governance operation's author",
            },
        )?;
        if !key.verify(&preimage, &signature) {
            return Err(GovernanceError::InvalidSignature { hash });
        }
        Ok(Self {
            op,
            predecessors,
            author,
            signature: Some(signature),
            hash,
        })
    }

    /// The signature over the signed preimage, `None` for a lite operation.
    pub const fn signature(&self) -> Option<&Signature> {
        self.signature.as_ref()
    }

    /// Whether this operation is signed, which is its session's mode.
    pub const fn is_signed(&self) -> bool {
        self.signature.is_some()
    }

    /// The first principal of a signed operation that is no key's 64-hex display
    /// id: `sign` writes it as a string, which no peer's `from_parts` takes.
    pub(crate) fn not_a_key(&self) -> Option<String> {
        self.signature?;
        let mut out = CanonicalWriter::signed();
        write_preimage(&mut out, &self.op, &self.predecessors, &self.author);
        out.not_a_key().map(str::to_owned)
    }

    fn signed_preimage(&self) -> Vec<u8> {
        preimage_in(
            CanonicalWriter::signed(),
            &self.op,
            &self.predecessors,
            &self.author,
        )
    }
}

/// The lite test suite's stand-in for `sign`, so retained tests build
/// operations through one spelling in both modes. The "keypair" holds no key —
/// see `crate::key_lite` — only the principal a seed names.
#[cfg(all(test, not(feature = "gov-crypto")))]
impl SignedGovOp {
    pub(crate) fn sign(
        op: GovOp,
        predecessors: Vec<Hash>,
        keypair: &crate::key::ReplicaKeypair,
    ) -> Self {
        Self::from_parts_unsigned(op, predecessors, keypair.public())
    }
}

/// Sort and deduplicate a predecessor list into the one form that hashes.
fn canonical_predecessors(mut predecessors: Vec<Hash>) -> Vec<Hash> {
    predecessors.sort_unstable();
    predecessors.dedup();
    predecessors
}

/// The bytes an operation is signed and hashed over.
///
/// Field order is fixed here and nowhere else, which is what makes the encoding
/// checkable in one reading.
fn preimage(op: &GovOp, predecessors: &[Hash], author: &Principal) -> Vec<u8> {
    preimage_in(CanonicalWriter::new(), op, predecessors, author)
}

/// [`preimage`] under the domain `out` was started with.
fn preimage_in(
    mut out: CanonicalWriter,
    op: &GovOp,
    predecessors: &[Hash],
    author: &Principal,
) -> Vec<u8> {
    write_preimage(&mut out, op, predecessors, author);
    out.finish()
}

/// The fields of [`preimage`], in its order, after the domain.
fn write_preimage(
    out: &mut CanonicalWriter,
    op: &GovOp,
    predecessors: &[Hash],
    author: &Principal,
) {
    author.write_canonical(out);
    out.hashes(predecessors);
    op.write_canonical(out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{ReplicaKeypair, SEED_LENGTH};
    use crate::seam::hash::HASH_LEN;

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn head(tag: u8) -> Hash {
        Hash::from_bytes([tag; HASH_LEN])
    }

    fn revoke_of(key: &ReplicaKeypair) -> GovOp {
        GovOp::Revoke {
            principal: key.public(),
        }
    }

    /// Signature coverage: crypto build only — the lite build has no
    /// signature to verify, and its tamper property (a changed field is a
    /// *different* operation, not a refused one) is the lu3 test's subject.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn a_signed_operation_verifies_and_a_tampered_one_does_not() {
        let admin = keypair(1);
        let victim = keypair(2);
        let signed = SignedGovOp::sign(revoke_of(&victim), vec![head(1)], &admin);

        // The honest parts rebuild.
        assert!(
            SignedGovOp::from_parts(
                signed.op().clone(),
                signed.predecessors().to_vec(),
                *signed.author(),
                *signed.signature(),
            )
            .is_ok()
        );

        // The operation, the predecessors and the author are each covered.
        for tampered in [
            SignedGovOp::from_parts(
                revoke_of(&keypair(3)),
                signed.predecessors().to_vec(),
                *signed.author(),
                *signed.signature(),
            ),
            SignedGovOp::from_parts(
                signed.op().clone(),
                vec![head(9)],
                *signed.author(),
                *signed.signature(),
            ),
            SignedGovOp::from_parts(
                signed.op().clone(),
                signed.predecessors().to_vec(),
                keypair(4).public(),
                *signed.signature(),
            ),
        ] {
            assert!(matches!(
                tampered,
                Err(GovernanceError::InvalidSignature { .. })
            ));
        }
    }

    #[test]
    fn two_writers_holding_one_predecessor_set_produce_one_operation() {
        let admin = keypair(1);
        let victim = keypair(2);
        let one = SignedGovOp::sign(revoke_of(&victim), vec![head(1), head(2)], &admin);
        let other = SignedGovOp::sign(revoke_of(&victim), vec![head(2), head(1), head(1)], &admin);
        assert_eq!(one.hash(), other.hash());
        assert_eq!(one, other);
    }

    #[cfg(feature = "gov-crypto")]
    #[test]
    fn moving_an_operation_to_a_different_causal_position_breaks_its_signature() {
        // A relaying peer that could rewrite predecessors would choose where in
        // the DAG an operation sits, and arbitration is defined at exactly that
        // position.
        let admin = keypair(1);
        let signed = SignedGovOp::sign(revoke_of(&keypair(2)), vec![head(1)], &admin);
        let moved = SignedGovOp::from_parts(
            signed.op().clone(),
            vec![head(1), head(2)],
            *signed.author(),
            *signed.signature(),
        );
        assert!(matches!(
            moved,
            Err(GovernanceError::InvalidSignature { .. })
        ));
    }

    /// Crypto build only, because the fixture enumerates `PolicyChange`,
    /// which the lite build does not have; the lite identity property is lu3's.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn each_variant_has_its_own_identity_under_one_author_and_one_cut() {
        let admin = keypair(1);
        let subject = keypair(2).public();
        let ops = [
            GovOp::Invite {
                invitee: subject,
                role: Role::Member,
                credential: Credential::Human,
            },
            GovOp::Approve {
                principal: subject,
                role: Role::Member,
                credential: Credential::Human,
            },
            GovOp::Revoke { principal: subject },
            GovOp::Succeed {
                successor: subject,
                credential: Credential::Human,
                retiring: admin.public(),
            },
            GovOp::PolicyChange {
                policy: Policy::default(),
            },
        ];
        let hashes: Vec<Hash> = ops
            .iter()
            .map(|op| *SignedGovOp::sign(op.clone(), vec![head(1)], &admin).hash())
            .collect();
        for (i, one) in hashes.iter().enumerate() {
            for other in &hashes[i + 1..] {
                assert_ne!(one, other);
            }
        }
    }

    /// Crypto build only, for the fixture's `PolicyChange` arm.
    #[cfg(feature = "gov-crypto")]
    #[test]
    fn the_subject_is_the_principal_the_operation_is_about() {
        let subject = keypair(2).public();
        assert_eq!(
            GovOp::Revoke { principal: subject }.subject(),
            Some(&subject)
        );
        assert_eq!(
            GovOp::PolicyChange {
                policy: Policy::default()
            }
            .subject(),
            None
        );
        // A composite names the principal it retires, which is the half that
        // needs authority.
        let retiring = keypair(1).public();
        assert_eq!(
            GovOp::Succeed {
                successor: subject,
                credential: Credential::Human,
                retiring,
            }
            .subject(),
            Some(&retiring)
        );
    }

    #[test]
    fn a_composite_that_swaps_its_two_principals_is_a_different_operation() {
        // The successor and the retiree occupy fixed positions in the preimage,
        // so a relaying peer cannot turn a handover into its reverse.
        let admin = keypair(1);
        let successor = keypair(2).public();
        let forward = SignedGovOp::sign(
            GovOp::Succeed {
                successor: successor.to_owned(),
                credential: Credential::Human,
                retiring: admin.public(),
            },
            vec![head(1)],
            &admin,
        );
        let reversed = SignedGovOp::sign(
            GovOp::Succeed {
                successor: admin.public(),
                credential: Credential::Human,
                retiring: successor,
            },
            vec![head(1)],
            &admin,
        );
        assert_ne!(forward.hash(), reversed.hash());
    }
}
