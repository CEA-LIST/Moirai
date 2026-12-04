//! NW.18, P3: DT.16's capture scenario (`dt16_capture_l3.rs@08b6791`) over a
//! `nw18::Wire` (vault `spec/items/NW.18.md`, section 5). The scenario below
//! is DT.16's, copied line for line from its `scenario` (with `judge`,
//! `Expect`, `Raw` and `BobWriter`) with three changes and no other: the two
//! relays are the wire (on TCP the same two relays, `nw18::TcpWire`; on Zenoh
//! the frame bridge, `nw18z::Bridge`), the hold is `nw18::MarkerHold` (DT.16's
//! `Hold` as a rule: the same marker, the same counters, the same release
//! under one lock), and the relays' `connect_to` calls are the wire's
//! `attach`, which on Zenoh first witnesses each node under its principal on
//! its own router. Every check id, condition and expected byte is DT.16's.
//! The checks print under the row's prefix (`NW.18 TCP DT.16`, `NW.18 ZENOH
//! DT.16`), never `DT.16`, so DT.16's own oracle never counts them.
//!
//! DT.171: re-pointed to the model store. The row mints the fixture before its
//! wire starts and hands it in (`minted`), since a governed node's Zenoh
//! session is its genesis's hash (as `nw18_scen/dt03.rs`); operations enter
//! through the door (GV.14) where gov-submit posted them; the Rust verifier is
//! `moirai_audit::version::verify` in process (GV.16: no verify-version binary).
#![allow(dead_code, unused_imports)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use crate::dt14_common::{
    ALICE, BOB, Http, JO, Json, Minted, Proc, Program, Spec, await_health, await_mesh, has_role,
    holds, json_digest, k, launch, rules_dir, scratch, submit, wait_for,
};
use crate::dt16_common::{
    VerifyOut, attest_message, attestation_name, b64, evidence_dir, governance_trust,
    harness_error, is_hex64, jcs, payload_v1, pinned_trust, show, statement, strict_ok,
    verify_rust, verify_ts, version_digest, write_bundle, write_file,
};
use crate::nw18::{Checks, MarkerHold, NodeRef, Side, Wire};
use serde_json::{Value, json};

pub fn node_ref(p: &Proc) -> NodeRef {
    NodeRef {
        name: p.name.clone(),
        principal: p.id.clone(),
        pid: p.child.id(),
        listen: p.listen,
        http: p.http,
    }
}

const PRED: &str = "DT16-PRED";
const DEP: &str = "DT16-DEP";
const STREAM_PREFIX: &str = "DT16-S";
const STREAM_WRITES: usize = 150;
const ONE_PASS_MIN_CAPTURES: usize = 20;
const ONE_PASS_MIN_DISTINCT: usize = 3;

pub const IDS: &[&str] = &[
    "UP",
    "F1",
    "W-DELIVERED",
    "CAP-alice",
    "CAP-bob",
    "EXPORT-alice",
    "EXPORT-bob",
    "PAYLOAD-alice",
    "PAYLOAD-bob",
    "DIGEST-alice",
    "DIGEST-bob",
    "ATTEST-alice",
    "ATTEST-bob",
    "EQUAL",
    "DIV-HEADS",
    "DIV-EQUAL",
    "DIV-ATTEST",
    "RESUMED",
    "HOLD-HELD",
    "HOLD-bob",
    "HOLD-alice",
    "RELEASED",
    "REL-EQUAL",
    "STREAM",
    "ONE-PASS",
    "LIVE-RUST",
    "LIVE-TS",
    "LIVE-GOV",
    "LIVE-TAMPER",
];

// -----------------------------------------------------------------------------
// HTTP reads that keep the bytes
// -----------------------------------------------------------------------------

struct Raw {
    client: reqwest::blocking::Client,
}

impl Raw {
    fn new() -> Self {
        Self {
            client: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_else(|e| harness_error("http client", e)),
        }
    }

    fn get(&self, p: &Proc, path: &str) -> (u16, Vec<u8>, Option<String>) {
        match self.client.get(format!("{}{path}", p.base)).send() {
            Ok(r) => {
                let status = r.status().as_u16();
                let etag = r
                    .headers()
                    .get("ETag")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                (
                    status,
                    r.bytes().map(|b| b.to_vec()).unwrap_or_default(),
                    etag,
                )
            }
            Err(e) => (0, format!("request failed: {e}").into_bytes(), None),
        }
    }

    /// The exact body of `GET /api/model/{f1}/state`.
    fn state(&self, p: &Proc, f1: &str) -> Option<Vec<u8>> {
        let (s, b, _) = self.get(p, &format!("/api/model/{f1}/state"));
        (s == 200).then_some(b)
    }

    fn version(&self, p: &Proc, f1: &str) -> Option<Vec<u8>> {
        let (s, b, _) = self.get(p, &format!("/api/model/{f1}/version"));
        (s == 200).then_some(b)
    }

    fn delivered(&self, p: &Proc, f1: &str) -> Option<u64> {
        let (_, _, etag) = self.get(p, &format!("/api/model/{f1}/state"));
        etag?.trim_matches('"').rsplit('.').next()?.parse().ok()
    }

    fn capture(&self, p: &Proc, f1: &str) -> Result<Captured, String> {
        let (status, body, _) = self.get(p, &format!("/api/model/{f1}/capture"));
        if status != 200 {
            return Err(format!(
                "{} answered {status} with `{}`",
                p.name,
                show(&body)
            ));
        }
        let v: Value = serde_json::from_slice(&body).map_err(|e| {
            format!(
                "{} answered a body that is not JSON ({e}): `{}`",
                p.name,
                show(&body)
            )
        })?;
        let field = |name: &str| -> Result<String, String> {
            v[name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("{} answered no string `{name}`: `{}`", p.name, show(&body)))
        };
        let bytes = |name: &str| -> Result<Vec<u8>, String> {
            let text = field(name)?;
            b64(&text).ok_or_else(|| format!("`{name}` is not standard padded base64"))
        };
        let digest = field("version_digest")?;
        let signer = field("signer")?;
        if !is_hex64(&digest) || !is_hex64(&signer) {
            return Err(format!(
                "version_digest {digest} or signer {signer} is not 64 lowercase hex"
            ));
        }
        Ok(Captured {
            export: bytes("export")?,
            payload: bytes("payload")?,
            attestation: bytes("attestation")?,
            digest,
            signer,
        })
    }
}

#[derive(Clone, Debug)]
struct Captured {
    export: Vec<u8>,
    payload: Vec<u8>,
    attestation: Vec<u8>,
    digest: String,
    signer: String,
}

fn heads_of(view: &Value) -> Vec<String> {
    let mut heads: Vec<String> = view["heads"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|h| h.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    heads.sort();
    heads
}

fn frontier(entries: &[(&str, u64)]) -> BTreeMap<String, u64> {
    entries
        .iter()
        .filter(|(_, n)| *n > 0)
        .map(|(k, n)| (k.to_string(), *n))
        .collect()
}

/// What the scenario knows to build the expected bytes.
struct Expect<'a> {
    f1: &'a str,
    rules: &'a str,
    session: &'a str,
}

impl Expect<'_> {
    fn payload(&self, export: &[u8], frontier: &BTreeMap<String, u64>) -> Vec<u8> {
        jcs(&payload_v1(
            self.f1,
            self.rules,
            export,
            frontier,
            self.session,
        ))
    }

    /// The attestation file note 27 section 6 defines for this capture,
    /// signature taken from the file and checked with `verify_strict`.
    fn attestation(
        &self,
        cap: &Captured,
        digest: &str,
        heads: &[String],
        signer: &str,
    ) -> Result<(), String> {
        let v: Value = serde_json::from_slice(&cap.attestation).map_err(|e| {
            format!(
                "attestation is not JSON ({e}): `{}`",
                show(&cap.attestation)
            )
        })?;
        let obj = v.as_object().ok_or("attestation is not an object")?;
        let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
        if keys != BTreeSet::from(["signature", "statement"]) {
            return Err(format!(
                "attestation members {keys:?}, not signature and statement"
            ));
        }
        let sig = obj["signature"]
            .as_str()
            .ok_or("signature is not a string")?;
        if sig.len() != 128 || crate::dt16_common::unhex(sig).is_none() {
            return Err(format!("signature {sig} is not 128 lowercase hex"));
        }
        let st = statement(digest, self.session, heads, signer);
        let want = jcs(&json!({ "signature": sig, "statement": st }));
        if cap.attestation != want {
            return Err(format!(
                "attestation bytes `{}`; expected `{}`",
                show(&cap.attestation),
                show(&want)
            ));
        }
        if !strict_ok(signer, &attest_message(&st), sig) {
            return Err(
                "the signature does not verify (verify_strict) over the tagged statement".into(),
            );
        }
        if cap.signer != signer {
            return Err(format!("envelope signer {}, expected {signer}", cap.signer));
        }
        Ok(())
    }
}

fn pending(http: &Http, p: &Proc, f1: &str) -> Option<u64> {
    http.metrics(p, f1).and_then(|m| m["pending_ops"].as_u64())
}

fn doc(http: &Http, p: &Proc, f1: &str) -> Value {
    http.state(p, f1).unwrap_or(Value::Null)
}

/// One capture judged against everything the schedule fixes.
#[allow(clippy::too_many_arguments)]
fn judge(
    e: &Expect,
    cap: &Captured,
    export_seen: &[&[u8]],
    want_frontier: &BTreeMap<String, u64>,
    heads: &[String],
    signer: &str,
) -> Result<(), String> {
    let mut why = Vec::new();
    if !export_seen.iter().all(|s| *s == cap.export.as_slice()) {
        why.push(format!(
            "export `{}` is not the state body served around the capture `{}`",
            show(&cap.export),
            export_seen.first().map(|s| show(s)).unwrap_or_default()
        ));
    }
    let want = e.payload(&cap.export, want_frontier);
    if cap.payload != want {
        why.push(format!(
            "payload `{}`; expected `{}`",
            show(&cap.payload),
            show(&want)
        ));
    }
    let d = version_digest(&want);
    if cap.digest != d {
        why.push(format!("version_digest {}; expected {d}", cap.digest));
    }
    if let Err(w) = e.attestation(cap, &d, heads, signer) {
        why.push(w);
    }
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("; "))
    }
}

pub fn scenario(
    c: &mut Checks,
    wire: &dyn Wire,
    minted: Result<Minted, String>,
) -> Result<(), String> {
    let dir = scratch("dt16");
    let ev = evidence_dir(&dir, "capture");
    let http = Http::new();
    let raw = Raw::new();
    let js = Json::new();
    let rules = json_digest();
    let rules_path = rules_dir(&dir, false).to_string_lossy().to_string();
    let (ka, kb, kj) = (k(ALICE), k(BOB), k(JO));

    // ---- UP ----
    let minted = minted.map_err(|e| {
        c.check("UP", false, format!("gov-mint: {e}"));
        "UP failed".to_string()
    })?;
    let session = minted.session();
    let node_env = |phrase: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules_path.clone()));
        env
    };
    // NW.18: the wire in place of DT.16's two relays (`nw18::Wire`); on TCP
    // the same two relays, on Zenoh the frame bridge. The hold is DT.16's.
    let hold = MarkerHold::install(&wire.interceptor(), PRED, DEP);
    let side_spec = |name: &str, id: &str, phrase: &str, side: Side, other: &str| {
        let mut env = node_env(phrase);
        env.extend(wire.node_env(side));
        let spec = Spec::new(name, id, Program::ModelNode, env);
        match wire.peer_port(side) {
            Some(port) => spec.extra(other, port),
            None => spec,
        }
    };
    let specs = vec![
        side_spec("alice", &ka, ALICE, Side::A, &kb),
        side_spec("bob", &kb, BOB, Side::B, &ka),
    ];
    let procs = launch(&dir, specs).map_err(|e| {
        c.check("UP", false, &e);
        "UP failed".to_string()
    })?;
    let (alice, bob) = (&procs[0], &procs[1]);
    let attached = wire.attach(&node_ref(alice), &node_ref(bob));
    let up = attached
        .clone()
        .and_then(|_| await_health(&http, &[alice, bob]))
        .and_then(|_| await_mesh(&http, &[(alice, vec![kb.clone()]), (bob, vec![ka.clone()])]));
    if !c.check(
        "UP",
        up.is_ok() && hold.frames_to_b() > 0,
        format!(
            "{up:?}; alice {ka}, bob {kb}, governed, session {session}; {}: {attached:?}",
            wire.transport()
        ),
    ) {
        return Err("UP failed".into());
    }

    // ---- F1: dt-bob creates it, dt-alice joins ----
    let created = http
        .register(bob, None, &rules)
        .and_then(|f1| http.write(bob, &f1, &js.put("B0", 'b')).map(|_| f1));
    let f1 = match created {
        Ok(f1) => f1,
        Err(e) => {
            c.check("F1", false, &e);
            return Err("F1 failed".into());
        }
    };
    let n0 = wait_for(Duration::from_secs(15), || {
        let d = http.state(bob, &f1)?;
        if !holds(&d, "B0") || pending(&http, bob, &f1)? != 0 {
            return None;
        }
        raw.delivered(bob, &f1)
    });
    let joined = http.register(alice, Some(&f1), &rules);
    let quiet = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        (a == b
            && holds(&a, "B0")
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    if !c.check(
        "F1",
        joined.is_ok() && quiet.is_some() && n0.is_some_and(|n| n >= 1),
        format!(
            "F1 {f1} under {rules}; join {joined:?}; n0 {n0:?}; alice {}, bob {}",
            doc(&http, alice, &f1),
            doc(&http, bob, &f1)
        ),
    ) {
        return Err("F1 failed".into());
    }
    let n0 = n0.expect("checked");
    let e = Expect {
        f1: &f1,
        rules: &rules,
        session: &session,
    };

    // ---- W: B1 at dt-bob, A0 at dt-alice, the same delivered set at both ----
    let wrote = http
        .write(bob, &f1, &js.put("B1", 'b'))
        .and_then(|_| http.write(alice, &f1, &js.put("A0", 'a')));
    let q1 = frontier(&[(&ka, 1), (&kb, n0 + 1)]);
    let q1_jcs = jcs(&serde_json::to_value(&q1).expect("map"));
    let settled = wrote.is_ok()
        && wait_for(Duration::from_secs(30), || {
            let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
            (a == b
                && holds(&a, "A0")
                && holds(&a, "B1")
                && pending(&http, alice, &f1)? == 0
                && pending(&http, bob, &f1)? == 0
                && raw.version(alice, &f1)? == q1_jcs
                && raw.version(bob, &f1)? == q1_jcs)
                .then_some(())
        })
        .is_some();
    if !c.check(
        "W-DELIVERED",
        settled,
        format!(
            "writes {wrote:?}; alice {}, bob {}; /version alice `{}` bob `{}`, expected `{}`",
            doc(&http, alice, &f1),
            doc(&http, bob, &f1),
            show(&raw.version(alice, &f1).unwrap_or_default()),
            show(&raw.version(bob, &f1).unwrap_or_default()),
            show(&q1_jcs)
        ),
    ) {
        return Err("W-DELIVERED failed".into());
    }

    // ---- CAP: one capture at each node, quiescent ----
    let mut caps: BTreeMap<&str, Captured> = BTreeMap::new();
    let mut heads0: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut state_w: BTreeMap<&str, Vec<u8>> = BTreeMap::new();
    for (name, p, key) in [("alice", alice, &ka), ("bob", bob, &kb)] {
        let view_before = http.view(p).map(|v| heads_of(&v)).unwrap_or_default();
        let before = raw.state(p, &f1).unwrap_or_default();
        heads0.insert(name, view_before.clone());
        state_w.insert(name, before.clone());
        let cap = raw.capture(p, &f1);
        let after = raw.state(p, &f1).unwrap_or_default();
        let view_after = http.view(p).map(|v| heads_of(&v)).unwrap_or_default();
        let ok = c.check(
            &format!("CAP-{name}"),
            cap.is_ok() && !view_before.is_empty() && view_before == view_after,
            match &cap {
                Ok(cp) => format!(
                    "{name} answered 200: export {} bytes, payload {} bytes, attestation {} bytes, \
                     version_digest {}, signer {}; governance heads {view_before:?} before, {view_after:?} after",
                    cp.export.len(), cp.payload.len(), cp.attestation.len(), cp.digest, cp.signer
                ),
                Err(w) => w.clone(),
            },
        );
        let cap = match cap {
            Ok(cap) if ok => cap,
            other => {
                let why = format!("no capture to judge: {:?}", other.err());
                for id in ["EXPORT", "PAYLOAD", "DIGEST", "ATTEST"] {
                    c.check(&format!("{id}-{name}"), false, &why);
                }
                continue;
            }
        };
        c.check(
            &format!("EXPORT-{name}"),
            cap.export == before && cap.export == after,
            format!(
                "export `{}`; state served before `{}`, after `{}`",
                show(&cap.export),
                show(&before),
                show(&after)
            ),
        );
        let want = e.payload(&cap.export, &q1);
        c.check(
            &format!("PAYLOAD-{name}"),
            cap.payload == want,
            format!(
                "payload `{}`; expected `{}`",
                show(&cap.payload),
                show(&want)
            ),
        );
        let d = version_digest(&want);
        c.check(
            &format!("DIGEST-{name}"),
            cap.digest == d && version_digest(&cap.payload) == cap.digest,
            format!(
                "version_digest {}; SHA-256(tag || expected payload) {d}",
                cap.digest
            ),
        );
        let att = e.attestation(&cap, &d, &view_before, key);
        c.check(
            &format!("ATTEST-{name}"),
            att.is_ok(),
            format!("heads {view_before:?}, signer {key}: {att:?}"),
        );
        caps.insert(name, cap);
    }
    let (cap_a0, cap_b0) = (caps.get("alice").cloned(), caps.get("bob").cloned());
    match (&cap_a0, &cap_b0) {
        (Some(a0), Some(b0)) => c.check(
            "EQUAL",
            a0.payload == b0.payload && a0.digest == b0.digest,
            format!(
                "alice's payload `{}` digest {}; bob's `{}` digest {}",
                show(&a0.payload),
                a0.digest,
                show(&b0.payload),
                b0.digest
            ),
        ),
        _ => c.check("EQUAL", false, "no capture at one node or both"),
    };
    // The payload both captures must hold: the state served at W, the frontier q1.
    let p0 = e.payload(&state_w["alice"], &q1);
    let d0 = version_digest(&p0);
    let descriptor = {
        let (s, body, _) = raw.get(alice, &format!("/api/model/{f1}/metamodel"));
        if s != 200 {
            harness_error(
                "descriptor",
                format!("alice answered {s} for the model's descriptor"),
            );
        }
        body
    };
    c.report(
        "descriptor",
        format!(
            "{} bytes from alice's GET /api/model/{{F1}}/metamodel; recomputed rules digest {}",
            descriptor.len(),
            serde_json::from_slice::<Value>(&descriptor)
                .map(|v| moirai_semantics::metamodel_digest(&v))
                .unwrap_or_else(|e| format!("unparsable: {e}"))
        ),
    );

    // ---- DIV: governance heads diverge, no model event ----
    let paused = http.pause(alice, &kb).and_then(|_| http.pause(bob, &ka));
    let alice_view = http.view(alice);
    let approve = alice_view
        .as_ref()
        .ok_or_else(|| "alice serves no governance view".to_string())
        .and_then(|v| minted.approve_jo(v));
    let approve_file = minted.dir.join("approve-jo.json");
    // DT.171: the door (POST /api/governance, GV.14) where gov-submit posted it.
    let submitted = approve.as_ref().map_err(Clone::clone).and_then(|_| {
        submit(
            &approve_file,
            &[alice.base.clone()],
            Duration::from_secs(60),
        )
    });
    let alice_member = wait_for(Duration::from_secs(15), || {
        http.view(alice).filter(|v| has_role(v, &kj, "Member"))
    });
    thread::sleep(Duration::from_secs(1));
    let heads_a1 = http.view(alice).map(|v| heads_of(&v)).unwrap_or_default();
    let bob_view = http.view(bob);
    let heads_b1 = bob_view.as_ref().map(heads_of).unwrap_or_default();
    let unchanged = raw.state(alice, &f1).as_ref() == Some(&state_w["alice"])
        && raw.state(bob, &f1).as_ref() == Some(&state_w["bob"])
        && state_w["alice"] == state_w["bob"]
        && raw.version(alice, &f1) == Some(q1_jcs.clone())
        && raw.version(bob, &f1) == Some(q1_jcs.clone());
    let div = paused.is_ok()
        && submitted
            .as_ref()
            .is_ok_and(|s| s.code == Some(0) && s.stored_at(&alice.base))
        && alice_member.is_some()
        && heads_a1 != heads0["alice"]
        && heads_b1 == heads0["bob"]
        && bob_view
            .as_ref()
            .is_some_and(|v| !has_role(v, &kj, "Member"))
        && heads_a1 != heads_b1
        && unchanged;
    if !c.check(
        "DIV-HEADS",
        div,
        format!(
            "pause {paused:?}; Approve(jo) {:?} submitted to alice only: {:?}; alice heads {heads_a1:?} (were {:?}), \
             bob heads {heads_b1:?}; states and frontiers unchanged {unchanged}",
            approve.as_ref().map(crate::dt16_common::op_hash),
            submitted.as_ref().map(|s| (s.code, s.outcomes.clone())),
            heads0["alice"]
        ),
    ) {
        let _ = http.resume(alice, &kb).and_then(|_| http.resume(bob, &ka));
        return Err("DIV-HEADS failed".into());
    }
    let cap_a1 = raw.capture(alice, &f1);
    let cap_b1 = raw.capture(bob, &f1);
    match (&cap_a1, &cap_b1) {
        (Ok(a1), Ok(b1)) => {
            c.check(
                "DIV-EQUAL",
                a1.payload == b1.payload && a1.payload == p0 && a1.digest == b1.digest,
                format!(
                    "alice `{}` {}, bob `{}` {}; expected `{}` {d0}, the payload before the divergence",
                    show(&a1.payload),
                    a1.digest,
                    show(&b1.payload),
                    b1.digest,
                    show(&p0)
                ),
            );
            let ja = e.attestation(a1, &d0, &heads_a1, &ka);
            let jb = e.attestation(b1, &d0, &heads_b1, &kb);
            c.check(
                "DIV-ATTEST",
                ja.is_ok() && jb.is_ok() && heads_a1 != heads_b1,
                format!("alice names {heads_a1:?}: {ja:?}; bob names {heads_b1:?}: {jb:?}"),
            );
        }
        _ => {
            c.check(
                "DIV-EQUAL",
                false,
                format!(
                    "alice {:?}; bob {:?}",
                    cap_a1.as_ref().err(),
                    cap_b1.as_ref().err()
                ),
            );
            c.check("DIV-ATTEST", false, "no capture to judge");
        }
    }
    // Resume, then hand the approval to dt-bob the way DT.21 does, through the door
    // (DT.171: on the model store G also syncs as a log, so the door may answer already_present).
    let resumed = http.resume(alice, &kb).and_then(|_| http.resume(bob, &ka));
    let to_bob = approve
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|_| submit(&approve_file, &[bob.base.clone()], Duration::from_secs(60)));
    let rejoined = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.view(alice)?, http.view(bob)?);
        (heads_of(&a) == heads_of(&b) && has_role(&b, &kj, "Member")).then_some(())
    });
    if !c.check(
        "RESUMED",
        resumed.is_ok()
            && to_bob
                .as_ref()
                .is_ok_and(|s| s.code == Some(0) && s.stored_at(&bob.base))
            && rejoined.is_some()
            && await_mesh(&http, &[(alice, vec![kb.clone()]), (bob, vec![ka.clone()])]).is_ok(),
        format!(
            "resume {resumed:?}; Approve(jo) submitted to bob: {:?}; heads alice {:?}, bob {:?}",
            to_bob.as_ref().map(|s| (s.code, s.outcomes.clone())),
            http.view(alice).map(|v| heads_of(&v)),
            http.view(bob).map(|v| heads_of(&v))
        ),
    ) {
        return Err("RESUMED failed".into());
    }
    let heads_now = http.view(alice).map(|v| heads_of(&v)).unwrap_or_default();

    // ---- HOLD: dt-bob has received DT16-DEP and not delivered it ----
    hold.start();
    let wrote = http
        .write(alice, &f1, &js.put(PRED, 'p'))
        .and_then(|_| http.write(alice, &f1, &js.put(DEP, 'd')));
    let bob_holds_dep = || {
        let d = http.state(bob, &f1)?;
        (pending(&http, bob, &f1)? == 1 && !holds(&d, PRED) && !holds(&d, DEP)).then_some(())
    };
    let reached = wrote.is_ok()
        && wait_for(Duration::from_secs(15), || {
            let a = http.state(alice, &f1)?;
            (holds(&a, PRED) && holds(&a, DEP)).then_some(())
        })
        .is_some()
        && wait_for(Duration::from_secs(15), bob_holds_dep).is_some();
    let mut steady = reached;
    let window = Instant::now();
    while steady && window.elapsed() < Duration::from_secs(3) {
        steady &= bob_holds_dep().is_some();
        thread::sleep(Duration::from_millis(250));
    }
    let bob_state_h = raw.state(bob, &f1).unwrap_or_default();
    let bob_version_h = raw.version(bob, &f1).unwrap_or_default();
    let cap_bh = raw.capture(bob, &f1);
    let bob_state_h2 = raw.state(bob, &f1).unwrap_or_default();
    let alice_state_h = raw.state(alice, &f1).unwrap_or_default();
    let cap_ah = raw.capture(alice, &f1);
    let heads_bh = http.view(bob).map(|v| heads_of(&v)).unwrap_or_default();
    steady &= bob_holds_dep().is_some();
    let kept = hold.kept_total();
    let dep_through = hold.dependent_through();
    let held_ok = steady && kept >= 1 && dep_through >= 1;
    c.check(
        "HOLD-HELD",
        held_ok,
        format!(
            "writes {wrote:?}; {kept} frames carrying {PRED} kept, {dep_through} carrying {DEP} passed; \
             bob pending_ops {:?}, serves {}; alice serves {}",
            pending(&http, bob, &f1),
            doc(&http, bob, &f1),
            doc(&http, alice, &f1)
        ),
    );
    let h_bob = frontier(&[(&ka, 1), (&kb, n0 + 1)]);
    let h_alice = frontier(&[(&ka, 3), (&kb, n0 + 1)]);
    match &cap_bh {
        Ok(cap) => {
            let verdict = judge(
                &e,
                cap,
                &[&bob_state_h, &bob_state_h2],
                &h_bob,
                &heads_bh,
                &kb,
            );
            let frontier_jcs = jcs(&serde_json::to_value(&h_bob).expect("map"));
            c.check(
                "HOLD-bob",
                held_ok && verdict.is_ok() && bob_version_h == frontier_jcs,
                format!(
                    "bob's /version in the window `{}` (expected `{}`); {verdict:?}",
                    show(&bob_version_h),
                    show(&frontier_jcs)
                ),
            );
        }
        Err(w) => {
            c.check("HOLD-bob", false, w);
        }
    }
    match &cap_ah {
        Ok(cap) => {
            let verdict = judge(&e, cap, &[&alice_state_h], &h_alice, &heads_now, &ka);
            c.check("HOLD-alice", verdict.is_ok(), format!("{verdict:?}"));
        }
        Err(w) => {
            c.check("HOLD-alice", false, w);
        }
    }
    let released = hold.release();
    let delivered = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        (a == b
            && holds(&b, PRED)
            && holds(&b, DEP)
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    if !c.check(
        "RELEASED",
        held_ok && delivered.is_some(),
        format!(
            "{released} kept frames sent; bob serves {}",
            doc(&http, bob, &f1)
        ),
    ) {
        return Err("RELEASED failed".into());
    }
    let (ra, rb) = (raw.capture(alice, &f1), raw.capture(bob, &f1));
    match (&ra, &rb) {
        (Ok(a), Ok(b)) => {
            let sa = raw.state(alice, &f1).unwrap_or_default();
            let ja = judge(&e, a, &[&sa], &h_alice, &heads_now, &ka);
            let jb = judge(&e, b, &[&sa], &h_alice, &heads_now, &kb);
            c.check(
                "REL-EQUAL",
                ja.is_ok() && jb.is_ok() && a.payload == b.payload,
                format!(
                    "alice {ja:?}; bob {jb:?}; payloads equal {}",
                    a.payload == b.payload
                ),
            );
        }
        _ => {
            c.check(
                "REL-EQUAL",
                false,
                format!("alice {:?}; bob {:?}", ra.as_ref().err(), rb.as_ref().err()),
            );
        }
    }

    // ---- STREAM and ONE-PASS: dt-bob writes, dt-alice captures meanwhile ----
    let base = n0 + 1;
    let writer = {
        let base_url = bob.base.clone();
        let f1 = f1.clone();
        thread::spawn(move || {
            let http = Http::new();
            let js = Json::new();
            let probe = BobWriter { base: base_url };
            let mut ok = 0usize;
            for i in 0..STREAM_WRITES {
                if probe
                    .write(&http, &f1, &js, &format!("{STREAM_PREFIX}{i:03}"))
                    .is_ok()
                {
                    ok += 1;
                }
            }
            ok
        })
    };
    let mut stream_caps: Vec<Result<Captured, String>> = Vec::new();
    while !writer.is_finished() {
        stream_caps.push(raw.capture(alice, &f1));
    }
    let written = writer.join().unwrap_or(0);
    let converged = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        let n = |d: &Value| {
            d.as_object()
                .map(|o| o.keys().filter(|k| k.starts_with(STREAM_PREFIX)).count())
        };
        (a == b
            && n(&a)? == STREAM_WRITES
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    c.check(
        "STREAM",
        written == STREAM_WRITES && converged.is_some(),
        format!(
            "{written} of {STREAM_WRITES} writes at bob answered success; both converged {}",
            converged.is_some()
        ),
    );
    let mut problems = Vec::new();
    let mut counts = BTreeSet::new();
    let mut good = 0usize;
    for (i, cap) in stream_caps.iter().enumerate() {
        let Ok(cap) = cap else {
            problems.push(format!(
                "capture {i}: {}",
                cap.as_ref().err().cloned().unwrap_or_default()
            ));
            continue;
        };
        let doc_keys = serde_json::from_slice::<Value>(&cap.export)
            .ok()
            .and_then(|d| {
                d.as_object()
                    .map(|o| o.keys().filter(|k| k.starts_with(STREAM_PREFIX)).count() as u64)
            });
        let p: Option<Value> = serde_json::from_slice(&cap.payload).ok();
        let fb = p.as_ref().and_then(|p| p["frontier"][&kb].as_u64());
        let fa = p.as_ref().and_then(|p| p["frontier"][&ka].as_u64());
        let consistent = match (doc_keys, fb) {
            (Some(n), Some(fb)) => {
                let want = e.payload(&cap.export, &frontier(&[(&ka, 3), (&kb, fb)]));
                fb == base + n
                    && fa == Some(3)
                    && cap.payload == want
                    && cap.digest == version_digest(&want)
            }
            _ => false,
        };
        if consistent {
            good += 1;
            counts.insert(fb.unwrap_or(0));
        } else {
            problems.push(format!(
                "capture {i}: {doc_keys:?} stream keys in the export, frontier K_bob {fb:?} (base {base}), K_alice {fa:?}; \
                 payload `{}`",
                show(&cap.payload)
            ));
        }
    }
    c.check(
        "ONE-PASS",
        problems.is_empty() && good >= ONE_PASS_MIN_CAPTURES && counts.len() >= ONE_PASS_MIN_DISTINCT,
        format!(
            "{good} of {} captures during the stream consistent (at least {ONE_PASS_MIN_CAPTURES}); \
             {} distinct K_bob counts (at least {ONE_PASS_MIN_DISTINCT}): {:?}; first problems: {:?}",
            stream_caps.len(),
            counts.len(),
            counts.iter().take(12).collect::<Vec<_>>(),
            problems.iter().take(3).collect::<Vec<_>>()
        ),
    );

    // ---- LIVE: the captured bundles through both verifiers ----
    let pinned_ab = ev.join("trust-alice-bob.json");
    write_file(
        &pinned_ab,
        pinned_trust(&[ka.clone(), kb.clone()])
            .to_string()
            .as_bytes(),
    );
    let pinned_b = ev.join("trust-bob.json");
    write_file(
        &pinned_b,
        pinned_trust(&[kb.clone()]).to_string().as_bytes(),
    );
    let mut bundles: Vec<(
        &str,
        std::path::PathBuf,
        Option<std::path::PathBuf>,
        &str,
        bool,
        Vec<String>,
        String,
    )> = Vec::new();
    let both = |a: &Captured, b: &Captured| {
        vec![
            (attestation_name(&ka), a.attestation.clone()),
            (attestation_name(&kb), b.attestation.clone()),
        ]
    };
    if let (Some(a0), Some(b0)) = (&cap_a0, &cap_b0) {
        let dir_a = ev.join("cap");
        write_bundle(&dir_a, &a0.export, &a0.payload, &descriptor, &both(a0, b0));
        bundles.push((
            "cap",
            dir_a,
            Some(pinned_ab.clone()),
            "accept",
            true,
            vec![ka.clone(), kb.clone()],
            d0.clone(),
        ));
        let dir_n = ev.join("cap-unattested");
        write_bundle(&dir_n, &a0.export, &a0.payload, &descriptor, &[]);
        bundles.push((
            "cap-unattested",
            dir_n,
            None,
            "accept",
            false,
            vec![],
            d0.clone(),
        ));
    }
    if let (Ok(a1), Ok(b1)) = (&cap_a1, &cap_b1) {
        let dir_d = ev.join("div");
        write_bundle(&dir_d, &a1.export, &a1.payload, &descriptor, &both(a1, b1));
        bundles.push((
            "div",
            dir_d,
            Some(pinned_ab.clone()),
            "accept",
            true,
            vec![ka.clone(), kb.clone()],
            a1.digest.clone(),
        ));
    }
    if let Ok(bh) = &cap_bh {
        let dir_h = ev.join("hold-bob");
        write_bundle(
            &dir_h,
            &bh.export,
            &bh.payload,
            &descriptor,
            &[(attestation_name(&kb), bh.attestation.clone())],
        );
        bundles.push((
            "hold-bob",
            dir_h,
            Some(pinned_b.clone()),
            "accept",
            true,
            vec![kb.clone()],
            bh.digest.clone(),
        ));
    }
    let mut rust_runs: BTreeMap<&str, VerifyOut> = BTreeMap::new();
    let mut rust_why = Vec::new();
    for (name, d, trust, result, auth, signers, digest) in &bundles {
        let run = verify_rust(d, Some(digest), trust.as_deref());
        if let Err(w) = run.matches(result, Some(digest), *auth, signers) {
            rust_why.push(format!("{name}: {w} ({})", run.summary()));
        }
        rust_runs.insert(name, run);
    }
    c.check(
        "LIVE-RUST",
        bundles.len() == 4 && rust_why.is_empty(),
        format!(
            "{} bundles (cap, div, cap-unattested, hold-bob); problems: {rust_why:?}",
            bundles.len()
        ),
    );
    let mut ts_why = Vec::new();
    for (name, d, trust, result, auth, signers, digest) in &bundles {
        let run = verify_ts(d, Some(digest), trust.as_deref());
        if let Err(w) = run.matches(result, Some(digest), *auth, signers) {
            ts_why.push(format!("{name}: {w} ({})", run.summary()));
        } else if let Some(r) = rust_runs.get(name) {
            let mut a = r.signers.clone();
            let mut b = run.signers.clone();
            a.sort();
            b.sort();
            if r.results != run.results
                || r.digests != run.digests
                || r.authenticated != run.authenticated
                || a != b
            {
                ts_why.push(format!(
                    "{name}: Rust {} against TypeScript {}",
                    r.summary(),
                    run.summary()
                ));
            }
        }
    }
    c.check(
        "LIVE-TS",
        bundles.len() == 4 && ts_why.is_empty(),
        format!(
            "the same {} bundles through the TypeScript verifier; problems: {ts_why:?}",
            bundles.len()
        ),
    );
    // Governance trust: the pinned genesis and the operations up to both heads.
    let gov = match (&approve, &cap_a1, &cap_b1) {
        (Ok(op), Ok(a1), Ok(_)) => {
            let mut ops: Vec<Value> = minted
                .roster
                .iter()
                .map(|o| serde_json::to_value(o).expect("op"))
                .collect();
            ops.push(serde_json::to_value(op).expect("op"));
            let trust = ev.join("trust-governance.json");
            write_file(
                &trust,
                governance_trust(&minted.genesis, &ops)
                    .to_string()
                    .as_bytes(),
            );
            let run = verify_rust(&ev.join("div"), Some(&a1.digest), Some(&trust));
            let verdict = run.matches("accept", Some(&a1.digest), true, &[ka.clone(), kb.clone()]);
            (
                verdict.is_ok(),
                format!(
                    "div bundle under the minted genesis and roster plus Approve(jo): {}; {verdict:?}",
                    run.summary()
                ),
            )
        }
        _ => (false, "no divergent captures or no Approve(jo)".to_string()),
    };
    c.check("LIVE-GOV", gov.0, gov.1);
    let tamper = match (&cap_a0, &cap_b0) {
        (Some(a0), Some(b0)) => {
            let dir_t = ev.join("cap-tampered");
            let mut tampered = a0.export.clone();
            if let Some(i) = tampered.iter().position(|b| *b == b'b') {
                tampered[i] = b'c';
            }
            write_bundle(&dir_t, &tampered, &a0.payload, &descriptor, &both(a0, b0));
            let rt = verify_rust(&dir_t, Some(&d0), Some(&pinned_ab));
            let tt = verify_ts(&dir_t, Some(&d0), Some(&pinned_ab));
            let vr = rt.matches("content-sha256-mismatch", None, false, &[]);
            let vt = tt.matches("content-sha256-mismatch", None, false, &[]);
            (
                tampered != a0.export && vr.is_ok() && vt.is_ok(),
                format!(
                    "one export byte changed: Rust {} {vr:?}; TypeScript {} {vt:?}",
                    rt.summary(),
                    tt.summary()
                ),
            )
        }
        _ => (false, "no capture to tamper with".to_string()),
    };
    c.check("LIVE-TAMPER", tamper.0, tamper.1);
    c.report("bundles", ev.display());
    let _ = fs::write(ev.join("f1.txt"), f1.as_bytes());
    Ok(())
}

/// The writer thread's handle on dt-bob: its base URL only.
struct BobWriter {
    base: String,
}

impl BobWriter {
    fn write(&self, http: &Http, f1: &str, js: &Json, key: &str) -> Result<(), String> {
        let body = serde_json::to_string(&js.put(key, 's')).map_err(|e| e.to_string())?;
        let (status, answer) = http.post(&self.base, &format!("/api/model/{f1}/op"), &body)?;
        if status == 200 && answer["success"] == json!(true) {
            Ok(())
        } else {
            Err(format!("{status}: {answer}"))
        }
    }
}
