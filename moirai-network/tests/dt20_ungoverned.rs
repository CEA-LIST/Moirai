//! DT.20 oracle, unchanged where nothing is governed (vault
//! `spec/items/DT.20.md`, clause 7): under the always-admit default, with no
//! plane and no key, a joiner adopts a donor's answer to its request (U1) and,
//! as at `a1d32e6`, an answer it never asked for (U2); neither needs a
//! statement, and no refusal is counted. In process (L2), every node a
//! `GenericNode`, every frame a line.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt20_ungoverned -- --test-threads=1 --show-output
//! ```

mod dt20_common;

use dt20_common::*;

/// An ungoverned donor (dt-alice's phrase, no plane) hosting F3 with three
/// writes; nothing opens it, and nothing needs to.
fn donor() -> Peer {
    let mut donor = ungoverned_node(ALICE, &[f3()], &[]);
    write_all(&mut donor, &f3(), &[901, 902, 903]);
    donor.take();
    donor
}

#[test]
fn dt20_u1_an_ungoverned_joiner_adopts_the_answer_to_its_request() {
    let mut c = Case::new("u1");
    let mut alice = donor();
    let mut jo = ungoverned_node(JO, &[f3()], &[ALICE]);
    let asks = poll(&mut jo);
    c.check(
        "U1-asked",
        asks.len() == 1 && asks[0].to.as_deref() == Some(alice.id.as_str()),
        format!("one poll wrote {} request(s)", asks.len()),
    );
    let ask = asks
        .into_iter()
        .next()
        .unwrap_or_else(|| stop("u1", "a request"));
    let a = answer_ask(&mut alice, &ask);
    c.report(
        "U1-unsigned",
        format!(
            "the ungoverned donor's answer carries a statement: {}, a signature: {}",
            a.statement_bytes().is_some(),
            a.signature().is_some()
        ),
    );
    expect_adoption(&mut c, "U1", &mut jo, &f3(), &alice.id, &a.line(), &alice);
    c.finish();
}

#[test]
fn dt20_u2_an_ungoverned_joiner_adopts_an_answer_it_did_not_ask_for() {
    let mut c = Case::new("u2");
    let mut alice = donor();
    let mut jo = ungoverned_node(JO, &[f3()], &[]);
    let a = answer(&mut alice, &jo.id, &f3(), &[0; 32]);
    let counts_before = refusals(&jo, &f3());
    jo.take();
    jo.offer(&alice.id, &a.line())
        .unwrap_or_else(|e| stop("u2", format!("the response line decodes: {e}")));
    c.check(
        "U2-adopted",
        jo.value(&f3()) == alice.value(&f3()) && !jo.value(&f3()).is_empty(),
        format!(
            "dt-jo's F3 {:?} against dt-alice's {:?}",
            jo.value(&f3()),
            alice.value(&f3())
        ),
    );
    c.check(
        "U2-clean",
        refusals(&jo, &f3()) == counts_before,
        format!("refusals: {:?}", refusals(&jo, &f3())),
    );
    c.finish();
}
