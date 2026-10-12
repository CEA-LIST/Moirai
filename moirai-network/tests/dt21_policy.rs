//! DT.21 oracle, GS3, GS5 and GS6 (vault `spec/items/DT.21.md`; note 28
//! section 4.3, the tagged effect for `principal`, `policy` and `succession`).
//! Note 28 places them in process because their policies are not the Detune
//! fixture's; here each runs on `model_node` processes started with its own
//! genesis and roster, which is the same door at a higher level. The premises
//! of `dt21_premises.rs` show the expected views follow from the fold.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt21_policy -- --test-threads=1 --nocapture
//! ```

mod dt21_common;

use std::time::Duration;

use dt21_common::*;
use moirai_governance::Role;
use serde_json::{json, Value};

#[test]
fn dt21_policy_and_succession() {
    let mut c = Checks::new("POLICY");
    let dir = scratch("policy");
    let http = Http::new();
    let f3 = gs3_fixture();
    let f5 = gs5_fixture();
    let f6 = gs6_fixture();
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("gs3", ALICE, f3.env(ALICE)),
            NodeSpec::governed("gs5", ALICE, f5.env(ALICE)),
            NodeSpec::governed("gs6a", ALICE, f6.env(ALICE)).peers(&["gs6b"]),
            NodeSpec::governed("gs6b", BOB, f6.env(BOB)).peers(&["gs6a"]),
        ],
    );
    let (n3, n5, a6, b6) = (&nodes[0], &nodes[1], &nodes[2], &nodes[3]);
    await_health(&http, &[n3, n5, a6, b6]);
    await_mesh(
        &http,
        &[(a6, vec![b6.id.clone()]), (b6, vec![a6.id.clone()])],
    );
    let up = governed_up(&http, &[n3, n5, a6, b6]);
    c.check("UP", up.is_ok(), format!("{up:?}"));
    let wait = if up.is_ok() {
        Duration::from_secs(10)
    } else {
        Duration::ZERO
    };

    // ---- GS3: admission quorum two, two administrators ----
    let first = sign(approve(JO, Role::Member), &[f3.head()], ADMIN);
    let (status, r) = http.submit_one(n3, &first);
    c.check(
        "GS3-1-authorized-still-invited",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": principal_effect(JO, "invited")}),
            ),
        format!("{status} {r}"),
    );
    let second = sign(approve(JO, Role::Member), &[*first.hash()], ADMIN2);
    let (status, r) = http.submit_one(n3, &second);
    c.check(
        "GS3-2-second-admin-member",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": principal_effect(JO, "Member")}),
            ),
        format!("{status} {r}"),
    );
    let v = http.view(n3).unwrap_or(Value::Null);
    c.check(
        "GS3-3-view",
        member_role(&v, JO).as_deref() == Some("Member")
            && member_role(&v, ADMIN2).as_deref() == Some("Admin"),
        format!("members {}", v["members"]),
    );

    // ---- GS5: the policy in force ----
    let raise = sign(policy_change(2), &[f5.head()], ADMIN);
    let (status, r) = http.submit_one(n5, &raise);
    c.check(
        "GS5-1-admin-policy-change",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": policy_effect(2)}),
            ),
        format!("{status} {r}"),
    );
    let lower = sign(policy_change(1), &[*raise.hash()], ALICE);
    let (status, r) = http.submit_one(n5, &lower);
    c.check(
        "GS5-2-member-policy-change-refused",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "refused", "reason": "insufficient_authority",
                "authority": "insufficient", "effect": policy_effect(2)}),
            ),
        format!("{status} {r}"),
    );
    let gone = http.op(n5, &ohx(&lower));
    let kept = http.op(n5, &ohx(&raise));
    c.check(
        "GS5-3-get",
        gone["receipt"] == json!("unknown")
            && contains(
                &kept,
                &json!({"receipt": "present", "authority": "authorized",
                "effect": policy_effect(2)}),
            ),
        format!("lower {gone}, raise {kept}"),
    );

    // ---- GS6: succession, posted at one node, learned over the wire ----
    let handover = sign(succeed(ADMIN2, ADMIN), &[f6.head()], ADMIN);
    let succession = json!({"kind": "succession",
        "successor": {"principal": k(ADMIN2), "view": "Admin"},
        "retiring": {"principal": k(ADMIN), "view": "withdrawn"}});
    let (status, r) = http.submit_one(a6, &handover);
    c.check(
        "GS6-1-posted",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": succession}),
            ),
        format!("{status} {r}"),
    );
    let learned = await_op(
        &http,
        b6,
        &ohx(&handover),
        &json!({"receipt": "present"}),
        wait,
    );
    c.check(
        "GS6-2-learned-over-the-wire",
        contains(
            &learned,
            &json!({"receipt": "present", "authority": "authorized",
            "effect": succession}),
        ),
        format!("GET ops at the second node {learned}"),
    );
    let v = http.view(b6).unwrap_or(Value::Null);
    c.check(
        "GS6-3-view",
        member_role(&v, ADMIN2).as_deref() == Some("Admin")
            && member_role(&v, ADMIN).is_none()
            && list_has(&v, "withdrawn", ADMIN),
        format!("members {} withdrawn {}", v["members"], v["withdrawn"]),
    );
    c.finish();
}
