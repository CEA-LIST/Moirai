//! DT.21 oracle, `gov-mint` and the registry (vault `spec/items/DT.21.md`; note
//! 28 sections 4.1 and 4.2). Every `gov-mint` command runs inside a network
//! namespace with no route out (`bwrap --unshare-net`). The end-to-end case
//! starts three `model_node` processes from what `gov-mint` signed with a
//! founder seed file no node is given, and submits the approval with
//! `gov-submit`.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt21_mint -- --test-threads=1 --nocapture
//! ```

mod dt21_common;

use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};

use dt21_common::*;
use moirai_governance::{Credential, GovOp, Policy, Role, SignedGovOp};
use serde_json::{json, Value};

fn is_key(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn read_op(path: &Path) -> Option<SignedGovOp> {
    serde_json::from_str(&fs::read_to_string(path).ok()?).ok()
}

fn heads_file(dir: &Path, name: &str, heads: &[String]) -> String {
    write_json(&dir.join(name), &json!({ "heads": heads }));
    name.to_owned()
}

/// Run one signing command and read what it wrote: the operation, if its file
/// parses (which checks its signature), and the hash it printed.
fn signed(dir: &Path, args: &[&str], out: &str) -> (Option<SignedGovOp>, String, String) {
    match mint(dir, args) {
        Ok(ran) => (
            if ran.code == Some(0) {
                read_op(&dir.join(out))
            } else {
                None
            },
            ran.last_line(),
            format!("exit {:?} stderr {}", ran.code, ran.stderr.trim()),
        ),
        Err(e) => (None, String::new(), e),
    }
}

#[test]
fn dt21_mint_and_registry() {
    let mut c = Checks::new("MINT");
    let dir = scratch("mint");
    let http = Http::new();

    // ---- G1: keygen ----
    let kg = mint(&dir, &["keygen", "--out", "admin.seed"]);
    let founder = kg.as_ref().map(Ran::last_line).unwrap_or_default();
    let mode = fs::metadata(dir.join("admin.seed"))
        .map(|m| m.permissions().mode() & 0o777)
        .unwrap_or(0);
    c.check(
        "G1-1-keygen",
        kg.as_ref().is_ok_and(|r| r.code == Some(0)) && is_key(&founder) && mode == 0o600,
        format!(
            "principal `{founder}`, mode {mode:o}, {:?}",
            kg.as_ref().map(|r| r.code)
        ),
    );
    let other = mint(&dir, &["keygen", "--out", "other.seed"])
        .map(|r| r.last_line())
        .unwrap_or_default();
    c.check(
        "G1-2-fresh-key",
        is_key(&other) && other != founder,
        format!("`{other}` against `{founder}`"),
    );
    let before = fs::read(dir.join("admin.seed")).unwrap_or_default();
    let again = mint(&dir, &["keygen", "--out", "admin.seed"]);
    let after = fs::read(dir.join("admin.seed")).unwrap_or_default();
    c.check(
        "G1-3-written-once",
        again.as_ref().is_ok_and(|r| r.code.is_some_and(|c| c != 0))
            && !before.is_empty()
            && before == after,
        format!(
            "second keygen on the same file: {:?}",
            again.as_ref().map(|r| r.code)
        ),
    );

    // ---- G2: genesis ----
    let (genesis, printed, why) = signed(
        &dir,
        &[
            "genesis",
            "--founder",
            "admin.seed",
            "--label",
            LABEL,
            "--out",
            "genesis.json",
        ],
        "genesis.json",
    );
    let g_ok = genesis.as_ref().is_some_and(|g| {
        g.predecessors().is_empty()
            && g.author().display_id() == founder
            && printed == ohx(g)
            && matches!(g.op(), GovOp::Genesis { founder: f, label, policy }
                if f.display_id() == founder && label == LABEL && *policy == Policy::default())
    });
    c.check("G2-genesis", g_ok, format!("printed `{printed}`; {why}"));
    let session = genesis.as_ref().map(ohx).unwrap_or_default();

    // ---- G3: approve, invite, revoke, each after the heads it was given ----
    let mut previous = session.clone();
    let mut roster: Vec<SignedGovOp> = Vec::new();
    let steps: [(&str, &str, &str); 5] = [
        ("approve", ALICE, "alice.json"),
        ("approve", BOB, "bob.json"),
        ("approve", CAROL, "carol.json"),
        ("invite", JO, "jo.json"),
        ("revoke", XAVIER, "revoke.json"),
    ];
    for (i, (verb, phrase, out)) in steps.iter().enumerate() {
        let after = heads_file(&dir, &format!("heads{i}.json"), &[previous.clone()]);
        let principal = k(phrase);
        let (op, printed, why) = signed(
            &dir,
            &[
                verb,
                "--founder",
                "admin.seed",
                "--principal",
                &principal,
                "--role",
                "member",
                "--after",
                &after,
                "--out",
                out,
            ],
            out,
        );
        let ok = op.as_ref().is_some_and(|op| {
            let kind_ok = match (verb, op.op()) {
                (
                    &"approve",
                    GovOp::Approve {
                        principal: p,
                        role,
                        credential,
                    },
                ) => {
                    p.display_id() == principal
                        && *role == Role::Member
                        && *credential == Credential::Human
                }
                (
                    &"invite",
                    GovOp::Invite {
                        invitee,
                        role,
                        credential,
                    },
                ) => {
                    invitee.display_id() == principal
                        && *role == Role::Member
                        && *credential == Credential::Human
                }
                (&"revoke", GovOp::Revoke { principal: p }) => p.display_id() == principal,
                _ => false,
            };
            kind_ok
                && op.author().display_id() == founder
                && op.predecessors().iter().map(hx).collect::<Vec<_>>() == vec![previous.clone()]
                && printed == ohx(op)
        });
        c.check(
            &format!("G3-{verb}-{phrase}"),
            ok,
            format!("printed `{printed}`; {why}"),
        );
        if let Some(op) = op {
            if *verb != "revoke" {
                previous = ohx(&op);
                roster.push(op);
            }
        }
    }

    // ---- G4: a principal is a public key, never a seed or a phrase ----
    let after = heads_file(&dir, "heads-bad.json", &[previous.clone()]);
    let bad = mint(
        &dir,
        &[
            "approve",
            "--founder",
            "admin.seed",
            "--principal",
            ALICE,
            "--role",
            "member",
            "--after",
            &after,
            "--out",
            "bad.json",
        ],
    );
    c.check(
        "G4-principal-is-a-key",
        bad.as_ref().is_ok_and(|r| r.code.is_some_and(|c| c != 0))
            && !dir.join("bad.json").exists(),
        format!("{:?}", bad.as_ref().map(|r| r.code)),
    );

    // ---- G5: chain, in causal order ----
    let chained = mint(
        &dir,
        &[
            "chain",
            "jo.json",
            "alice.json",
            "genesis.json",
            "carol.json",
            "bob.json",
        ],
    );
    let listed: Option<Vec<SignedGovOp>> = chained
        .as_ref()
        .ok()
        .filter(|r| r.code == Some(0))
        .and_then(|r| serde_json::from_str(&r.stdout).ok());
    let mut want: Vec<String> = roster.iter().map(ohx).collect();
    want.push(session.clone());
    let causal = listed.as_ref().is_some_and(|ops| {
        let hashes: Vec<String> = ops.iter().map(ohx).collect();
        set_of(&hashes) == set_of(&want)
            && hashes.len() == want.len()
            && ops.iter().enumerate().all(|(i, op)| {
                op.predecessors().iter().all(|p| {
                    let p = hx(p);
                    !hashes.contains(&p) || hashes[..i].contains(&p)
                })
            })
    });
    c.check(
        "G5-chain-causal",
        causal,
        format!("{} operations listed", listed.as_ref().map_or(0, Vec::len)),
    );

    // ---- G7: the registry, end to end ----
    // Nothing to start a node from without a genesis and a roster from gov-mint:
    // the same checks, each failed with that reason.
    if genesis.is_none() || roster.len() != 4 {
        c.fail_all(
            &[
                "UP",
                "G7-1-registry-roles",
                "G7-2-founder-in-no-node",
                "G7-3-approve-after-saved-view",
                "G7-4-submitted-acknowledged",
                "G7-5-jo-member-everywhere",
            ],
            "gov-mint signed no genesis and roster to start the nodes from",
        );
        c.finish();
        return;
    }
    let genesis_text = fs::read_to_string(dir.join("genesis.json")).unwrap_or_default();
    let ops_text = serde_json::to_string(&roster).unwrap_or_default();
    let env = |phrase: &str| {
        vec![
            ("GOV_GENESIS".to_owned(), genesis_text.clone()),
            ("GOV_OPS".to_owned(), ops_text.clone()),
            ("MOIRAI_GOV_SEED".to_owned(), phrase.to_owned()),
        ]
    };
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("alice", ALICE, env(ALICE)).peers(&["bob", "jo"]),
            NodeSpec::governed("bob", BOB, env(BOB)).peers(&["alice", "jo"]),
            NodeSpec::governed("jo", JO, env(JO)).peers(&["alice", "bob"]),
        ],
    );
    let (alice, bob, jo) = (&nodes[0], &nodes[1], &nodes[2]);
    await_health(&http, &[alice, bob, jo]);
    await_mesh(
        &http,
        &[
            (alice, vec![bob.id.clone(), jo.id.clone()]),
            (bob, vec![alice.id.clone(), jo.id.clone()]),
            (jo, vec![alice.id.clone(), bob.id.clone()]),
        ],
    );
    let up = governed_up(&http, &[alice, bob, jo]);
    c.check("UP", up.is_ok(), format!("{up:?}"));
    let v = http.view(alice).unwrap_or(Value::Null);
    c.check(
        "G7-1-registry-roles",
        !session.is_empty()
            && v["session"] == json!(session)
            && v["self"] == json!(k(ALICE))
            && v["members"].as_array().is_some_and(|m| m.len() == 4)
            && v["members"].as_array().is_some_and(|m| {
                m.iter()
                    .any(|e| e["principal"] == json!(founder) && e["role"] == json!("Admin"))
            })
            && [ALICE, BOB, CAROL]
                .iter()
                .all(|p| member_role(&v, p).as_deref() == Some("Member"))
            && list_has(&v, "invited", JO),
        format!(
            "session {} members {} invited {}",
            v["session"], v["members"], v["invited"]
        ),
    );
    let selves: Vec<Value> = [alice, bob, jo]
        .iter()
        .map(|n| {
            http.view(n)
                .map(|v| v["self"].clone())
                .unwrap_or(Value::Null)
        })
        .collect();
    c.check(
        "G7-2-founder-in-no-node",
        selves.iter().all(|s| s.is_string() && *s != json!(founder)),
        format!("selves {selves:?}"),
    );
    let bob_view = http.view(bob).unwrap_or(Value::Null);
    write_json(&dir.join("heads.json"), &bob_view);
    let (approval, printed, why) = signed(
        &dir,
        &[
            "approve",
            "--founder",
            "admin.seed",
            "--principal",
            &k(JO),
            "--role",
            "member",
            "--after",
            "heads.json",
            "--out",
            "approve-jo.json",
        ],
        "approve-jo.json",
    );
    let bob_heads = str_set(&bob_view["heads"]);
    c.check(
        "G7-3-approve-after-saved-view",
        approval.as_ref().is_some_and(|op| {
            bob_heads.is_some()
                && Some(op.predecessors().iter().map(hx).collect()) == bob_heads
                && printed == ohx(op)
        }),
        format!("bob's heads {:?}; {why}", bob_heads),
    );
    let mut chain = vec![genesis.clone()]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    chain.extend(roster.iter().cloned());
    write_json(&dir.join("chain.json"), &json!(chain));
    let targets = vec![alice.base.clone(), bob.base.clone(), jo.base.clone()];
    let submitted = Submit::start(
        &dir.join("approve-jo.json"),
        Some(&dir.join("chain.json")),
        &targets,
    );
    match submitted {
        Ok(mut s) => {
            let code = s.exit(Duration::from_secs(40));
            let outcomes: Vec<Value> = targets
                .iter()
                .map(|t| {
                    s.done(t)
                        .map(|d| d["outcome"].clone())
                        .unwrap_or(Value::Null)
                })
                .collect();
            c.check(
                "G7-4-submitted-acknowledged",
                code == Some(0) && outcomes.iter().all(|o| *o == json!("acknowledged")),
                format!("exit {code:?}, outcomes {outcomes:?}"),
            );
        }
        Err(e) => {
            c.check(
                "G7-4-submitted-acknowledged",
                false,
                format!("gov-submit: {e}"),
            );
        }
    }
    let wait = if up.is_ok() {
        Duration::from_secs(10)
    } else {
        Duration::ZERO
    };
    let members: Vec<Option<String>> = [alice, bob, jo]
        .iter()
        .map(|n| {
            wait_for(wait, || {
                let v = http.view(n)?;
                (member_role(&v, JO).as_deref() == Some("Member")).then_some(())
            });
            http.view(n).and_then(|v| member_role(&v, JO))
        })
        .collect();
    c.check(
        "G7-5-jo-member-everywhere",
        members.iter().all(|r| r.as_deref() == Some("Member")),
        format!("jo's role at alice, bob, jo: {members:?}"),
    );
    c.finish();
}
