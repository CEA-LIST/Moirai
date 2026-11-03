//! The governance door and the read-only governance view of a governed node
//! (DT.21; note 28 revision 3, sections 4.3 and 4.4).
//!
//! What `POST /api/governance`, `GET /api/governance/ops/{hash}` and
//! `GET /api/governance` answer, computed from the node's plane on the event
//! loop. Every hash and principal is written as 64 lowercase hexadecimal
//! characters, every role and tie-break by its serde variant name.
//!
//! The door keeps three answers apart for each operation: its `receipt` (what
//! this submission did to the node's DAG), its `authority` (whether the author
//! held the role the operation needs at the operation's own predecessors) and
//! its `effect` (what the node's view now says about the operation's
//! subjects). The precedence is section 4.3's:
//!
//! 1. not a signed operation: `refused`, `bad_signature` or `malformed`;
//! 2. a hash the DAG holds: `already_present`, never deleted, never
//!    rebroadcast;
//! 3. a genesis, or an operation without predecessors: `refused`,
//!    `second_root`;
//! 4. a predecessor missing: `parked` with `missing` and `undetermined`, or
//!    `refused`, `buffer_full`, when the plane's buffer is full;
//! 5. otherwise the authority decides: `refused`, `insufficient_authority`,
//!    not inserted; or `inserted`, with `also_placed`.

use moirai_governance::wire::Unreadable;
use moirai_governance::{GovOp, GovPlane, Principal, SharedPlane, SignedGovOp};
use moirai_protocol::governance::hash::Hash;
use serde::Serialize;
use serde_json::{json, Value};

/// One element of a submission's `ops`, as the HTTP thread decoded it: a
/// signed operation whose signature verified, or why it is not one.
pub(crate) type Submitted = Result<SignedGovOp, Unreadable>;

/// What the door did with one submitted operation.
pub(crate) struct Door {
    /// The result object for this operation.
    pub(crate) result: Value,
    /// The operation, when this submission inserted it: the caller drains the
    /// hosted logs and broadcasts it once.
    pub(crate) inserted: Option<SignedGovOp>,
    /// Hashes the operation was parked on, to ask the connected peers for.
    pub(crate) missing: Vec<Hash>,
}

impl Door {
    fn answer(result: Value) -> Self {
        Self {
            result,
            inserted: None,
            missing: Vec::new(),
        }
    }

    fn refused(reason: &str) -> Self {
        Self::answer(json!({ "receipt": "refused", "reason": reason }))
    }
}

/// Section 4.3's steps 1 to 5 for one operation, against `plane`.
pub(crate) fn submit(plane: &SharedPlane, submitted: Submitted) -> Door {
    // Step 1: signature and shape, decided by the HTTP thread's decode.
    let op = match submitted {
        Ok(op) => op,
        Err(Unreadable::BadSignature) => return Door::refused("bad_signature"),
        Err(Unreadable::Malformed(_)) => return Door::refused("malformed"),
    };
    let hash = *op.hash();
    let absent: Vec<Hash> = {
        let plane = plane.read();
        // Step 2: the DAG holds it, however it came.
        if plane.dag().contains(&hash) {
            return Door::answer(json!({
                "receipt": "already_present",
                "authority": authority(&plane, &op),
                "effect": effect(&plane, &op),
            }));
        }
        // Step 3: a second root, in either spelling.
        if op.op().is_genesis() || op.predecessors().is_empty() {
            return Door::refused("second_root");
        }
        op.predecessors()
            .iter()
            .filter(|pred| !plane.dag().contains(pred))
            .copied()
            .collect()
    };
    // Step 4: a predecessor missing. Parked as wire intake parks, and placed
    // later by settlement with no door check.
    if !absent.is_empty() {
        let merged = plane.merge([op]);
        if merged.refused().contains(&hash) {
            return Door::refused("buffer_full");
        }
        let plane = plane.read();
        return match plane.parked_missing(&hash) {
            Some(missing) => Door {
                result: json!({
                    "receipt": "parked",
                    "missing": hexes(&missing),
                    "authority": "undetermined",
                }),
                inserted: None,
                missing,
            },
            // Unreachable while a predecessor is absent; answered from the
            // view rather than guessed.
            None => Door::answer(lookup(&plane, &hash)),
        };
    }
    // Step 5: predecessors present and the hash new.
    let authorized = plane.read().authorizes(&op).unwrap_or(false);
    if !authorized {
        let plane = plane.read();
        return Door::answer(json!({
            "receipt": "refused",
            "reason": "insufficient_authority",
            "authority": "insufficient",
            "effect": effect(&plane, &op),
        }));
    }
    let placed = match plane.write().place(op.clone()) {
        Ok(placed) => placed,
        Err(_) => return Door::refused("malformed"),
    };
    let plane = plane.read();
    let also_placed: Vec<Hash> = placed.into_iter().filter(|h| *h != hash).collect();
    Door {
        result: json!({
            "receipt": "inserted",
            "authority": "authorized",
            "effect": effect(&plane, &op),
            "also_placed": hexes(&also_placed),
        }),
        inserted: Some(op),
        missing: Vec::new(),
    }
}

/// `GET /api/governance/ops/{hash}`: `present`, `parked` or `unknown`.
pub(crate) fn lookup(plane: &GovPlane, hash: &Hash) -> Value {
    if let Some(op) = plane.get(hash) {
        return json!({
            "receipt": "present",
            "authority": authority(plane, op),
            "effect": effect(plane, op),
            "op": op,
        });
    }
    match plane.parked_missing(hash) {
        Some(missing) => json!({
            "receipt": "parked",
            "missing": hexes(&missing),
            "authority": "undetermined",
        }),
        None => json!({ "receipt": "unknown" }),
    }
}

/// The entire admitted DAG in audit_replay's input form. Serialize the stored
/// operations directly: going through `Value` would reorder their wire keys
/// and lose byte identity with gov-mint's encoding. Parked operations are
/// outside the DAG and are never read here.
pub(crate) fn export(plane: &GovPlane) -> serde_json::Result<String> {
    #[derive(Serialize)]
    struct Export<'a> {
        ops: Vec<&'a SignedGovOp>,
    }
    serde_json::to_string(&Export {
        ops: plane.dag().operations_topological(),
    })
}

/// `GET /api/governance`, less the per-log parts the node adds (`held`,
/// `refuted`), which the plane does not hold.
pub(crate) fn view(plane: &GovPlane, own: &str, held: Value, refuted: Value) -> Value {
    let view = plane.view();
    let members: Vec<Value> = view
        .members()
        .iter()
        .map(|(principal, membership)| {
            json!({
                "principal": principal.display_id(),
                "role": name(&membership.role()),
                "credential": name(membership.credential()),
            })
        })
        .collect();
    let invited: Vec<Value> = view
        .invitations()
        .iter()
        .map(|(principal, invitation)| {
            json!({ "principal": principal.display_id(), "role": name(&invitation.role()) })
        })
        .collect();
    let withdrawn: Vec<Value> = plane
        .withdrawals_applied()
        .filter(|id| {
            Principal::from_display_id(id).is_some_and(|p| state(plane, &p) == "withdrawn")
        })
        .map(|id| json!({ "principal": id }))
        .collect();
    json!({
        "session": plane.session_id().as_hash().to_string(),
        "self": own,
        "heads": hexes(plane.gref().heads()),
        "applied": plane.applied(),
        "parked": {
            "count": plane.pending(),
            "missing": hexes(&plane.pending_missing()),
        },
        "members": members,
        "invited": invited,
        "withdrawn": withdrawn,
        "held": held,
        "refuted": refuted,
    })
}

fn hexes(hashes: &[Hash]) -> Vec<String> {
    hashes.iter().map(Hash::to_string).collect()
}

/// A value's serde name: a role's or a credential's variant name.
fn name<T: Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap_or(Value::Null)
}

/// `root` for the genesis; otherwise whether the author held the role the
/// operation needs at its own predecessors.
fn authority(plane: &GovPlane, op: &SignedGovOp) -> &'static str {
    if op.op().is_genesis() {
        return "root";
    }
    match plane.authorizes(op) {
        Ok(true) => "authorized",
        Ok(false) => "insufficient",
        Err(_) => "undetermined",
    }
}

/// A principal's state in this node's view: its role if it is a member, else
/// `invited` while an invitation stands, else `withdrawn` once a `Revoke` or a
/// `Succeed` naming it has been applied here, else `none`.
fn state(plane: &GovPlane, principal: &Principal) -> String {
    let view = plane.view();
    if let Some(role) = view.role_of(principal) {
        return name(&role).as_str().unwrap_or("none").to_owned();
    }
    if view.invitations().contains_key(principal) {
        return "invited".to_owned();
    }
    if plane.was_withdrawn(&principal.display_id()) {
        return "withdrawn".to_owned();
    }
    "none".to_owned()
}

fn subject(plane: &GovPlane, principal: &Principal) -> Value {
    json!({ "principal": principal.display_id(), "view": state(plane, principal) })
}

/// The tagged effect of section 4.3 (revision 3), read from the view now.
fn effect(plane: &GovPlane, op: &SignedGovOp) -> Value {
    let principal = |principal: &Principal| {
        json!({
            "kind": "principal",
            "principal": principal.display_id(),
            "view": state(plane, principal),
        })
    };
    match op.op() {
        GovOp::Genesis { founder, .. } => json!({
            "kind": "genesis",
            "session": plane.session_id().as_hash().to_string(),
            "founder": subject(plane, founder),
        }),
        GovOp::Invite { invitee, .. } => principal(invitee),
        GovOp::Approve { principal: p, .. } | GovOp::Revoke { principal: p } => principal(p),
        GovOp::Succeed {
            successor,
            retiring,
            ..
        } => json!({
            "kind": "succession",
            "successor": subject(plane, successor),
            "retiring": subject(plane, retiring),
        }),
        // `PolicyChange`, the one kind left. Not named: it exists when the
        // governance crate is built signed, which is not this crate's own
        // `crypto` feature (a dev-dependency can turn it on underneath a
        // lite build of this crate), and in the lite governance build this
        // arm is unreachable.
        #[allow(unreachable_patterns)]
        _ => {
            let policy = plane.view().policy();
            json!({
                "kind": "policy",
                "in_force": {
                    "admission_quorum": policy.admission_quorum(),
                    "revocation_quorum": policy.revocation_quorum(),
                    "policy_change_quorum": policy.policy_change_quorum(),
                    "tie_break": name(&policy.tie_break()),
                },
            })
        }
    }
}
