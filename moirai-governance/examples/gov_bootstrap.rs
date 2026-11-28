//! Mint a cluster: a genesis certificate, and the admissions that make its
//! replicas principals.
//!
//! # Why this exists
//!
//! `network_node` attaches a governance plane when `GOV_GENESIS` names one, and
//! nothing else in this workspace can produce that value. A certificate is a
//! signed operation over a founder's key, so writing one by hand is not an
//! option and neither is deriving one inside the replica: a founder key derived
//! from a shared seed at process start would put the cluster's founding private
//! half in every replica, which is the decision D2's implementation plan says
//! must not be taken by accident. So it is taken here, once, outside the
//! replicas, and only the *public* results are handed to them.
//!
//! # What travels, and what does not
//!
//! Everything this prints is public: a genesis certificate and a list of signed
//! admissions are exactly what the governance stream carries between replicas.
//! The founder's private half exists inside this process and dies with it. Each
//! member's private half is derived from its own seed *inside that member*, from
//! `MOIRAI_GOV_SEED`, and never appears here — this program only needs the
//! public halves, and it derives them from the same seeds the members will use.
//!
//! That last point is the whole reason the members are named by seed rather than
//! by key: a rig can name its replicas in words, and a test can predict the
//! identity a replica will have before it starts.
//!
//! # Usage
//!
//! ```bash
//! cargo run -p moirai-governance --example gov_bootstrap -- \
//!     --label cea-crdt --founder founder --member node-a --member node-b
//! ```
//!
//! Which prints one JSON object:
//!
//! ```json
//! {
//!   "session": "1f3a…",
//!   "genesis": { … },
//!   "ops": [ … ],
//!   "members": [ { "seed": "node-a", "id": "…64 hex…" }, … ]
//! }
//! ```
//!
//! `genesis` goes into every replica's `GOV_GENESIS`, `ops` into every replica's
//! `GOV_OPS`, and each member's own seed into its `MOIRAI_GOV_SEED`. The `id`
//! column is what that replica will answer to on the wire, which is what a
//! `PEERS` list in a governed run has to be written in.
//!
//! # The founder is a principal too
//!
//! `--founder <seed>` names a key that is an administrator by construction —
//! the genesis says so — so it needs no admission of its own. Give the founder
//! seed to a replica and that replica can write further governance operations;
//! withhold it and the cluster's membership is fixed at what this program
//! minted, which is the right shape for an experiment that wants a stable
//! roster.

use std::process::ExitCode;

#[cfg(not(feature = "gov-crypto"))]
use moirai_governance::Principal;
#[cfg(feature = "gov-crypto")]
use moirai_governance::key::ReplicaKeypair;
use moirai_governance::{
    GovOp, SignedGovOp,
    policy::{Credential, Policy, Role},
    session::GenesisCertificate,
};
use serde_json::{Value, json};

/// What the command line asked for.
struct Request {
    label: String,
    founder: String,
    /// Admissions and withdrawals, in the order the flags named them.
    ///
    /// One list rather than two, because the chain is what carries the
    /// authority: a revocation written before its target's admission is a
    /// revocation of a principal nobody admitted, and only the order the
    /// operator wrote can say which was meant.
    decisions: Vec<Decision>,
}

/// One governance decision to mint, named by the seed it concerns.
enum Decision {
    /// Admit this seed's principal to a role.
    Approve(String, Role),
    /// Withdraw the authority of a seed's principal admitted earlier.
    ///
    /// Founder-signed and chained like an admission, which is a whole quorum
    /// under `Policy::default`. A rig that wants a revocation to arrive over the
    /// wire hands the longer roster to one replica and the shorter one to the
    /// rest: there is no endpoint that injects a governance operation, because a
    /// governance operation is a signed decision and not a control command.
    Revoke(String),
}

fn main() -> ExitCode {
    match run() {
        Ok(document) => {
            println!("{document}");
            ExitCode::SUCCESS
        }
        Err(why) => {
            eprintln!("gov_bootstrap: {why}");
            eprintln!("{USAGE}");
            ExitCode::FAILURE
        }
    }
}

const USAGE: &str = "\
usage: gov_bootstrap --founder <seed> [--label <name>] [--member <seed>]...
                     [--admin <seed>]... [--observer <seed>]...

  --founder   the seed of the key that founds the cluster; an admin by
              construction, and the signer of every admission below
  --label     a human name recorded in the genesis operation (default: moirai)
  --member    a replica admitted as a writer of model operations
  --admin     the same, plus the authority to write governance operations
  --observer  admitted, holds the governance stream, writes no model
              operations and counts in no stability denominator
";

fn run() -> Result<String, String> {
    let request = parse(std::env::args().skip(1))?;

    // Deterministic in the seed, so two runs of this program over the same
    // arguments mint the same cluster — which is what makes an experiment
    // re-runnable and a level-3 test able to name the principal it asserts
    // about before the replica exists.
    let founder = seeded(&request.founder)?;
    let genesis = mint_genesis(&founder, &request.label);

    // Chained and not fanned out, and that is a correctness requirement rather
    // than a style: two operations by one author that are concurrent *with each
    // other* are an equivocation, and the fold voids both arms and everything
    // they certified. So each admission names the previous one, which is what an
    // honest author writing at its own current heads produces.
    let mut heads = vec![*genesis.signed().hash()];
    let mut ops = Vec::with_capacity(request.decisions.len());
    let mut members = Vec::new();
    let mut revocations = Vec::new();
    for decision in &request.decisions {
        let op = match decision {
            Decision::Approve(seed, role) => {
                let principal = principal_of(seed)?;
                members.push(row(seed, &display_id(&principal), ops.len()));
                GovOp::Approve {
                    principal,
                    role: *role,
                    credential: Credential::Human,
                }
            }
            Decision::Revoke(seed) => {
                let principal = principal_of(seed)?;
                revocations.push(row(seed, &display_id(&principal), ops.len()));
                GovOp::Revoke { principal }
            }
        };
        let signed = mint_op(op, heads.clone(), &founder);
        heads = vec![*signed.hash()];
        ops.push(signed);
    }

    // `index` on each row is a position in `ops`, and it is there so a rig can
    // take a *prefix* of the chain: the operations are chained rather than
    // fanned out, so `ops[..=index]` is a roster that is complete at that
    // decision and holds nothing later. That is the only way to hand one replica
    // a revocation its peers have not seen, which is what G-E3 measures the
    // propagation of.
    let document = json!({
        "session": genesis.session_id().short(),
        "founder": founder_id(&founder),
        "genesis": genesis.signed(),
        "ops": ops,
        "members": Value::Array(members),
        "revocations": Value::Array(revocations),
    });
    serde_json::to_string_pretty(&document)
        .map_err(|e| format!("the document does not encode: {e}"))
}

/// One line of the `members` or `revocations` index: what a decision concerns,
/// who that is on the wire, and where the operation sits in the chain.
fn row(seed: &str, id: &str, index: usize) -> Value {
    json!({ "seed": seed, "id": id, "index": index })
}

/// The keypair a seed word names, exactly as `MOIRAI_GOV_SEED` derives it.
///
/// The same public constructor the environment path goes through, so that a
/// replica started with `MOIRAI_GOV_SEED=node-a` is the principal this program
/// admitted under `--member node-a`. A second derivation here that drifted from
/// that one would mint a roster for replicas that never start.
#[cfg(feature = "gov-crypto")]
fn seeded(word: &str) -> Result<ReplicaKeypair, String> {
    Ok(ReplicaKeypair::from_phrase(word))
}

/// The principal a seed word names under D2-lite: the word itself.
///
/// There is no key and no derivation — a lite replica started with
/// `REPLICA_ID=node-a` *is* the principal `node-a` — so the seed column and
/// the id column of the printed document coincide, and `MOIRAI_GOV_SEED` has
/// no lite meaning. The empty string is refused for `Principal::new`'s reason:
/// under lite the string is the whole identity, and a blank one would hand
/// every misconfigured replica one shared principal.
#[cfg(not(feature = "gov-crypto"))]
fn seeded(word: &str) -> Result<Principal, String> {
    Principal::new(word).ok_or_else(|| "the empty string names no principal".to_owned())
}

/// The public identity `seed` will answer to on the wire.
#[cfg(feature = "gov-crypto")]
fn principal_of(seed: &str) -> Result<moirai_governance::key::PublicKey, String> {
    Ok(ReplicaKeypair::from_phrase(seed).public())
}

/// Under lite the identity *is* the string.
#[cfg(not(feature = "gov-crypto"))]
fn principal_of(seed: &str) -> Result<Principal, String> {
    seeded(seed)
}

#[cfg(feature = "gov-crypto")]
fn display_id(principal: &moirai_governance::key::PublicKey) -> String {
    principal.display_id()
}

#[cfg(not(feature = "gov-crypto"))]
fn display_id(principal: &Principal) -> String {
    principal.display_id()
}

#[cfg(feature = "gov-crypto")]
fn founder_id(founder: &ReplicaKeypair) -> String {
    founder.public().display_id()
}

#[cfg(not(feature = "gov-crypto"))]
fn founder_id(founder: &Principal) -> String {
    founder.display_id()
}

/// A genesis certificate over the founder's identity — signed where a key
/// exists, unsigned where the lite build has none to sign with.
#[cfg(feature = "gov-crypto")]
fn mint_genesis(founder: &ReplicaKeypair, label: &str) -> GenesisCertificate {
    GenesisCertificate::create(founder, label, Policy::default())
}

#[cfg(not(feature = "gov-crypto"))]
fn mint_genesis(founder: &Principal, label: &str) -> GenesisCertificate {
    GenesisCertificate::create_unsigned(founder.clone(), label, Policy::default())
}

/// One chained governance decision, in the mode's one authoring form.
#[cfg(feature = "gov-crypto")]
fn mint_op(
    op: GovOp,
    heads: Vec<moirai_governance::seam::hash::Hash>,
    founder: &ReplicaKeypair,
) -> SignedGovOp {
    SignedGovOp::sign(op, heads, founder)
}

#[cfg(not(feature = "gov-crypto"))]
fn mint_op(
    op: GovOp,
    heads: Vec<moirai_governance::seam::hash::Hash>,
    founder: &Principal,
) -> SignedGovOp {
    SignedGovOp::from_parts_unsigned(op, heads, founder.clone())
}

/// The value a flag takes, or the error naming the flag that was left bare.
fn value_of<I: Iterator<Item = String>>(args: &mut I, flag: &str) -> Result<String, String> {
    args.next().ok_or_else(|| format!("`{flag}` needs a value"))
}

fn parse<I: Iterator<Item = String>>(mut args: I) -> Result<Request, String> {
    let mut label = "moirai".to_owned();
    let mut founder = None;
    let mut decisions = Vec::new();

    while let Some(flag) = args.next() {
        let decision = match flag.as_str() {
            "--label" => {
                label = value_of(&mut args, &flag)?;
                continue;
            }
            "--founder" => {
                founder = Some(value_of(&mut args, &flag)?);
                continue;
            }
            "--member" => Decision::Approve(value_of(&mut args, &flag)?, Role::Member),
            "--admin" => Decision::Approve(value_of(&mut args, &flag)?, Role::Admin),
            "--observer" => Decision::Approve(value_of(&mut args, &flag)?, Role::Observer),
            "--revoke" => Decision::Revoke(value_of(&mut args, &flag)?),
            "-h" | "--help" => return Err("nothing minted".to_owned()),
            other => return Err(format!("unknown argument `{other}`")),
        };
        decisions.push(decision);
    }

    Ok(Request {
        label,
        founder: founder.ok_or("a cluster needs a founder: pass --founder <seed>")?,
        decisions,
    })
}
