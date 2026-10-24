//! NW.20, P6 run Z: DT.15's governed stack scenario on the router (vault
//! `spec/items/NW.20.md`, section 6; DT.15's scenario `dt15_governed_stack.rs`
//! at the NW.20 oracle commit, copied, and the plan's question C4(a), a full
//! twin). Run only by `tests/nw20/harness.sh`, on its own image tag, never by
//! `tests/dt15/oracle.sh`.
//!
//! The four cases are DT.15's, in its order, on one demo infrastructure, with
//! every check DT.15 makes kept unless a change below names it. What changes,
//! and nothing else:
//!
//! - T1. Every call of the stack script goes through `zstack`, DT.15's
//!   `stack()` without its TCP pin (NW.20 P-04): `MOIRAI_TRANSPORT` is left
//!   unset, so the stack follows the binary's default. `zup` gives dt-carol
//!   `ZENOH_MODE=client` beside `MOIRAI_STACK_NETWORK=detune_island`.
//! - T2. The infrastructure is the router, `dt-router` (the stack script's
//!   `MOIRAI_ROUTER_NAME`), alias `router`, connected to `detune_island` by
//!   the scenario as DT.15 connects dt-relay; the teardown removes it.
//! - T3. Registered ids added: R1-RHEALTH, R1-WITNESS, M-WITNESS,
//!   G2-RHEALTH, R2-RHEALTH. G2-RELAYED is G2-ROUTED. KEYS 5, R1 20,
//!   MAIN 71, END 2.
//! - T4. R1-INFRA: `infra up` exits 0, `dt-router` runs, no `dt-bootnode`
//!   and no `dt-relay` exist; R1-RHEALTH: the router is healthy (below).
//! - T5. R1-ROUTE and M-ROUTE read the kernel's tables, not `routes()`
//!   (under Zenoh every connected peer reads `zenoh`, note 41's answer to
//!   Q3): see `route_evidence`. R1-WITNESS and M-WITNESS: a raw Zenoh client
//!   on the router (`nw20_router_witness`, in a container on `detune_stack`)
//!   sees the token `moirai/<session>/node/<principal>` of every replica.
//! - T6. R1's sixty seconds: when dt-alice's route to dt-carol stops
//!   reading `zenoh` is reported, never judged (plan section 6.5).
//! - T7. Placement and key placement name the router as the infrastructure.
//! - T8. The cut is dt-router stopped: dt-carol, a client, then has no live
//!   route (`peer_count` 0, no route reading `zenoh`, `direct` or `relayed`).
//! - T9. M-PORTS: the router publishes no port and 127.0.0.1:7200 is free.
//! - T10. dt-xavier's writer is `nw20_xavier_writer_zenoh` (DT.15's writer
//!   without its bootnode discovery), given `ZENOH_ROUTER=tcp/router:7447`
//!   and `SESSION_ID=detune`, no `BOOTNODE_URL`, no `ADVERTISE_ADDR` and no
//!   `MOIRAI_TRANSPORT`: it runs on the default.
//! - T11. g2 and R2 stop and start dt-router where DT.15 stops and starts
//!   dt-relay; G2-RHEALTH and R2-RHEALTH: the router is healthy again, a new
//!   process (started after the `docker start`), and the route evidence
//!   holds again, dt-carol's renewed link to it included. G2-ROUTED: dt-carol
//!   reads a `zenoh` route to dt-alice, is on the island alone, and the route
//!   evidence holds. R2-RESTORE waits for `zenoh` routes where DT.15 waited
//!   for `relayed` ones.
//! - T12. END scans the router's logs and finds nothing of the run left.
//!
//! The router's health (note 44 finding 7), each time: its container runs,
//! started after the given time when one is given; its network namespace
//! holds a LISTEN socket on 7447 (`/proc/net/tcp` read inside it); and a raw
//! Zenoh client session opens on it from `detune_stack`. A `PORTS_FILE` is
//! never read.
//!
//! The route evidence (plan section 6.6, note 44 finding 5): from each
//! container's `/proc/net/tcp` and `/proc/net/tcp6` and the containers'
//! addresses in `docker inspect`. A client (dt-carol) holds exactly one
//! established connection besides its HTTP port's, to the router's 7447,
//! and listens on nothing but 8081; a peer holds at least one established
//! connection to the router's 7447 and at least one with each other peer
//! named (a direct link, either direction); the router holds at least one
//! established connection on 7447 from every replica named. Every count is
//! printed. This is route evidence, not a confidentiality claim: broadcasts
//! dt-carol consumes reach the router from the peers too.

#![cfg(feature = "network")]

mod dt14_common;
mod dt15_common;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

use dt15_common::*;
use std::process::Command;
use moirai_network::governance::SignedGovOp;
use serde_json::{Value, json};

/// The twin (see the module documentation); run by tests/nw20/harness.sh.
#[test]
#[ignore = "NW.20's router twin of DT.15's scenario, run by tests/nw20/harness.sh"]
fn nw20_dt15_router_twin() {
    if std::env::var("DT15_STACK").is_err() || std::env::var("NW20_WITNESS_BIN").is_err() {
        println!("NW.20 twin not configured: run tests/nw20/harness.sh");
        return;
    }
    println!("NW.20 TWIN: DT.15's scenario on the router, the stack on the binary's default");
    let cfg = Config::from_env();
    let mut guard = Guard {
        cfg: &cfg,
        torn: false,
    };
    let http = Http::new();
    let keys = keys_case(&cfg);
    let r1 = r1_case(&cfg, &http, keys.as_ref());
    let main = main_case(&cfg, &http, keys.as_ref());
    let end = end_case(&cfg, keys.as_ref(), &mut guard);
    let ok = keys.is_some() && r1 && main && end;
    println!("DT.15 SCENARIO: {}", if ok { "PASS" } else { "FAIL" });
    assert!(ok, "DT.15 scenario failed");
}

// -----------------------------------------------------------------------------
// Teardown by name, also on a panic
// -----------------------------------------------------------------------------

struct Guard<'a> {
    cfg: &'a Config,
    torn: bool,
}

impl Guard<'_> {
    fn teardown(&mut self) -> Vec<String> {
        self.torn = true;
        let mut notes = Vec::new();
        for name in [CAROL, BOB, ALICE, JO] {
            if container_exists(name) {
                let (ran, left) = zdown(self.cfg, name);
                notes.push(format!(
                    "down {name}: exit {:?}{}",
                    ran.code,
                    if left {
                        " (removed with docker rm -f)"
                    } else {
                        ""
                    }
                ));
            }
        }
        if container_exists(XAVIER) {
            if is_writer(XAVIER) {
                let ran = docker(&["rm", "-f", XAVIER], Duration::from_secs(60));
                notes.push(format!("rm -f dt-xavier's writer: exit {:?}", ran.code));
            } else {
                let (ran, left) = zdown(self.cfg, XAVIER);
                notes.push(format!(
                    "down {XAVIER}: exit {:?}{}",
                    ran.code,
                    if left {
                        " (removed with docker rm -f)"
                    } else {
                        ""
                    }
                ));
            }
        }
        for c in [ROUTER, RELAY, BOOTNODE] {
            if networks_of(c).iter().any(|n| n == ISLAND) {
                let ran = docker(
                    &["network", "disconnect", ISLAND, c],
                    Duration::from_secs(30),
                );
                notes.push(format!("disconnect {c} from {ISLAND}: exit {:?}", ran.code));
            }
        }
        if container_exists(ROUTER) || container_exists(BOOTNODE) || container_exists(RELAY) {
            // The infrastructure by its own project, named here and not taken
            // from the env file alone.
            let extra = vec![
                ("MOIRAI_INFRA_PROJECT".to_owned(), INFRA_PROJECT.to_owned()),
                ("MOIRAI_STACK_NETWORK".to_owned(), STACK_NET.to_owned()),
            ];
            let ran = zstack(
                self.cfg,
                &extra,
                &["infra", "down"],
                Duration::from_secs(120),
            );
            notes.push(format!(
                "infra down (project {INFRA_PROJECT}): exit {:?}",
                ran.code
            ));
        }
        if docker(&["network", "inspect", ISLAND], Duration::from_secs(20)).ok() {
            let ran = docker(&["network", "rm", ISLAND], Duration::from_secs(30));
            notes.push(format!("network rm {ISLAND}: exit {:?}", ran.code));
        }
        notes
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        if !self.torn {
            let notes = self.teardown();
            println!(
                "DT.15 REPORT GUARD teardown on the way out: {}",
                notes.join("; ")
            );
        }
    }
}

fn is_writer(name: &str) -> bool {
    inspect(name).is_some_and(|v| v["Config"]["Labels"]["dt15.role"] == json!("xavier-writer"))
}

// -----------------------------------------------------------------------------
// KEYS
// -----------------------------------------------------------------------------

/// The registry of the run: principals (public) and seed texts (compared,
/// never printed), and the governance minted for both sessions.
struct Keys {
    principal: BTreeMap<String, String>,
    seeds: BTreeMap<String, String>,
    r1: Session,
    main: Session,
}

#[derive(Clone)]
#[allow(dead_code)]
struct Session {
    label: &'static str,
    dir: PathBuf,
    genesis: SignedGovOp,
    session: String,
    files: GovFiles,
    /// Every operation file of the session so far, in causal order.
    chain: Vec<PathBuf>,
}

impl Keys {
    fn k(&self, name: &str) -> String {
        self.principal.get(name).cloned().unwrap_or_default()
    }
}

fn keys_case(cfg: &Config) -> Option<Keys> {
    let mut c = Checks::new("KEYS", &["K-DIR", "K-GEN", "K-FILES", "K-IMAGE", "K-MINT"]);
    let result = keys_steps(cfg, &mut c);
    let (keys, blocked) = match result {
        Ok(keys) => (Some(keys), None),
        Err(why) => (None, Some(why)),
    };
    let ok = c.finish(blocked);
    if ok { keys } else { None }
}

fn under(path: &Path, root: &str) -> bool {
    let root = fs::canonicalize(root).unwrap_or_else(|_| PathBuf::from(root));
    path.starts_with(&root)
}

fn keys_steps(cfg: &Config, c: &mut Checks) -> Result<Keys, String> {
    // K-DIR: the operator directory and this run's key directory.
    let me = my_uid();
    let opdir = fs::canonicalize(&cfg.opdir).unwrap_or_else(|_| cfg.opdir.clone());
    let keydir = fs::canonicalize(&cfg.keydir).unwrap_or_else(|_| cfg.keydir.clone());
    let forbidden = [
        "/volatile/home/vp242103/Documents/Projects/cea-crdt",
        "/volatile/home/vp242103/.cache/cea-crdt-scratch",
        "/tmp",
    ];
    let outside = forbidden.iter().all(|root| !under(&opdir, root));
    let op_mode = mode_of(&opdir);
    let key_mode = mode_of(&keydir);
    let dir_ok = outside
        && op_mode.is_some_and(|(m, uid, _)| m == 0o700 && uid == me)
        && key_mode.is_some_and(|(m, uid, _)| m == 0o700 && uid == me)
        && keydir.parent() == Some(opdir.as_path());
    c.check(
        "K-DIR",
        dir_ok,
        format!(
            "operator directory {} mode {:?}, key directory {} mode {:?}, uid {me}; outside the project, the scratch root and /tmp: {outside}",
            opdir.display(),
            op_mode.map(|(m, u, _)| format!("{m:o} uid {u}")),
            keydir.display(),
            key_mode.map(|(m, u, _)| format!("{m:o} uid {u}"))
        ),
    );
    if !dir_ok {
        return Err("the operator directory is not as registered".into());
    }

    // K-GEN: six seeds from gov-mint keygen, inside a namespace with no route out.
    let mut principal = BTreeMap::new();
    let mut problems = Vec::new();
    for name in [ADMIN, ALICE, BOB, CAROL, JO, XAVIER] {
        let out = cfg.keydir.join(format!("{name}.seed"));
        let ran = mint(cfg, &["keygen", "--out", &out.display().to_string()]);
        let printed = ran.last_line();
        if ran.ok() && is_hex64(&printed) {
            principal.insert(name.to_owned(), printed);
        } else {
            problems.push(format!("{name}: exit {:?} {}", ran.code, ran.stderr.trim()));
        }
    }
    let distinct: BTreeSet<&String> = principal.values().collect();
    let gen_ok = problems.is_empty() && principal.len() == 6 && distinct.len() == 6;
    c.check(
        "K-GEN",
        gen_ok,
        format!("principals {principal:?}; problems {problems:?}"),
    );
    write_text(
        &cfg.evidence.join("registry.json"),
        &serde_json::to_string_pretty(&json!({
            "note": "public keys only; the seeds stay in the operator directory and are removed after the run",
            "principals": principal,
            "ports": {ALICE: 8181, BOB: 8182, CAROL: 8183, JO: 8184, XAVIER: 8185},
            "networks": {ALICE: STACK_NET, BOB: STACK_NET, CAROL: ISLAND, JO: STACK_NET, XAVIER: STACK_NET},
        }))
        .unwrap_or_default(),
    );
    if !gen_ok {
        return Err("keygen did not give six principals".into());
    }

    // K-FILES: each seed 0600, ours, 64 lowercase hex and a newline, distinct.
    let mut seeds = BTreeMap::new();
    let mut detail = Vec::new();
    let mut files_ok = true;
    for name in [ADMIN, ALICE, BOB, CAROL, JO, XAVIER] {
        let path = cfg.keydir.join(format!("{name}.seed"));
        let mode = mode_of(&path);
        let raw = fs::read(&path).unwrap_or_default();
        let text = String::from_utf8_lossy(&raw).to_string();
        let well =
            raw.len() == 65 && raw.last() == Some(&b'\n') && is_hex64(text.trim_end_matches('\n'));
        let ok = mode.is_some_and(|(m, uid, len)| m == 0o600 && uid == me && len == 65) && well;
        files_ok &= ok;
        detail.push(format!(
            "{name}: mode {:?}, 64 lowercase hex and a newline: {well}",
            mode.map(|(m, u, l)| format!("{m:o} uid {u} {l} bytes"))
        ));
        seeds.insert(name.to_owned(), text.trim().to_owned());
    }
    let distinct: BTreeSet<&String> = seeds.values().collect();
    files_ok &= distinct.len() == 6;
    c.check(
        "K-FILES",
        files_ok,
        format!(
            "{}; six distinct seeds: {}",
            detail.join("; "),
            distinct.len() == 6
        ),
    );
    if !files_ok {
        return Err("the seed files are not as registered".into());
    }

    // K-IMAGE: the image was tagged by its build before any seed of this run
    // existed. `Metadata.LastTagTime` is when a build last put the tag on it;
    // `Created` can name an earlier build when BuildKit reuses cached layers.
    let tagged = docker(
        &[
            "image",
            "inspect",
            "-f",
            "{{.Metadata.LastTagTime}}",
            &cfg.image_ref,
        ],
        Duration::from_secs(20),
    )
    .stdout
    .trim()
    .to_owned();
    // Whole seconds, rounded up: `date +%s%3N` is not a millisecond clock on
    // this machine's uutils date (DT.01a's amendment A1).
    let tagged_ms = run(
        {
            let mut d = std::process::Command::new("date");
            d.args(["-d", &tagged, "+%s"]);
            d
        },
        Duration::from_secs(5),
    )
    .stdout
    .trim()
    .parse::<u64>()
    .map(|s| s * 1000 + 999)
    .unwrap_or(u64::MAX);
    let earliest_seed = [ADMIN, ALICE, BOB, CAROL, JO, XAVIER]
        .iter()
        .filter_map(|n| {
            fs::metadata(cfg.keydir.join(format!("{n}.seed")))
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as u64)
        })
        .min()
        .unwrap_or(0);
    c.check(
        "K-IMAGE",
        tagged_ms < earliest_seed,
        format!(
            "{} tagged by its build at {tagged} ({tagged_ms} ms); first seed written at {earliest_seed} ms",
            cfg.image_ref
        ),
    );

    // K-MINT: both sessions, signed offline with K_admin's seed file.
    let admin_seed = cfg.keydir.join("admin.seed").display().to_string();
    let r1 = mint_session(
        cfg,
        LABEL_R1,
        &admin_seed,
        &principal,
        &[
            ("approve", ALICE),
            ("approve", BOB),
            ("approve", CAROL),
            ("invite", JO),
        ],
    );
    let main = mint_session(
        cfg,
        LABEL_MAIN,
        &admin_seed,
        &principal,
        &[("approve", ALICE), ("approve", BOB), ("approve", CAROL)],
    );
    let mint_ok = r1.is_ok() && main.is_ok();
    c.check(
        "K-MINT",
        mint_ok,
        format!(
            "{LABEL_R1}: {}; {LABEL_MAIN}: {}",
            r1.as_ref()
                .map(|s| format!(
                    "session {} with {} roster operation(s)",
                    s.session,
                    s.chain.len() - 1
                ))
                .unwrap_or_else(|e| e.clone()),
            main.as_ref()
                .map(|s| format!(
                    "session {} with {} roster operation(s)",
                    s.session,
                    s.chain.len() - 1
                ))
                .unwrap_or_else(|e| e.clone()),
        ),
    );
    let (Ok(r1), Ok(main)) = (r1, main) else {
        return Err("the governance could not be minted".into());
    };
    Ok(Keys {
        principal,
        seeds,
        r1,
        main,
    })
}

fn parse_op(path: &Path) -> Result<SignedGovOp, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// One signing command; the operation written, checked against the hash it
/// printed and against K_admin as its author.
fn mint_op(cfg: &Config, args: &[&str], out: &Path, admin: &str) -> Result<SignedGovOp, String> {
    let ran = mint(cfg, args);
    if !ran.ok() {
        return Err(format!(
            "gov-mint {} exited {:?}: {}",
            args[0],
            ran.code,
            ran.stderr.trim()
        ));
    }
    let op = parse_op(out)?;
    let printed = op_hash(&ran).unwrap_or_default();
    if printed != op.hash().to_string() {
        return Err(format!(
            "gov-mint printed `{printed}` for an operation hashing to {}",
            op.hash()
        ));
    }
    if op.author().display_id() != admin {
        return Err(format!(
            "{} is signed by {}, not K_admin",
            out.display(),
            op.author().display_id()
        ));
    }
    Ok(op)
}

fn heads_file(path: &Path, heads: &[String]) {
    write_text(path, &json!({ "heads": heads }).to_string());
}

/// `gov-mint chain` of the files, written to `out`.
fn chain_file(cfg: &Config, files: &[PathBuf], out: &Path) -> Result<(), String> {
    let mut args = vec!["chain".to_owned()];
    args.extend(files.iter().map(|f| f.display().to_string()));
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let ran = mint(cfg, &refs);
    if !ran.ok() {
        return Err(format!(
            "gov-mint chain exited {:?}: {}",
            ran.code,
            ran.stderr.trim()
        ));
    }
    let parsed: Value =
        serde_json::from_str(ran.stdout.trim()).map_err(|e| format!("gov-mint chain: {e}"))?;
    if parsed.as_array().map(Vec::len) != Some(files.len()) {
        return Err(format!(
            "gov-mint chain printed {} operation(s) for {}",
            parsed.as_array().map(Vec::len).unwrap_or(0),
            files.len()
        ));
    }
    write_text(out, &parsed.to_string());
    Ok(())
}

fn mint_session(
    cfg: &Config,
    label: &'static str,
    admin_seed: &str,
    principal: &BTreeMap<String, String>,
    roster: &[(&str, &str)],
) -> Result<Session, String> {
    let dir = cfg.evidence.join(label);
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let admin = principal.get(ADMIN).cloned().unwrap_or_default();
    let genesis_path = dir.join("genesis.json");
    let genesis = mint_op(
        cfg,
        &[
            "genesis",
            "--founder",
            admin_seed,
            "--label",
            label,
            "--out",
            &genesis_path.display().to_string(),
        ],
        &genesis_path,
        &admin,
    )?;
    let mut previous = genesis.hash().to_string();
    let mut chain = vec![genesis_path.clone()];
    let mut ops = Vec::new();
    for (i, (verb, name)) in roster.iter().enumerate() {
        let (verb, name) = (*verb, *name);
        let heads = dir.join(format!("heads-roster{i}.json"));
        heads_file(&heads, &[previous.clone()]);
        let out = dir.join(format!("roster{i}-{verb}-{name}.json"));
        let k = principal.get(name).cloned().unwrap_or_default();
        let op = mint_op(
            cfg,
            &[
                verb,
                "--founder",
                admin_seed,
                "--principal",
                &k,
                "--role",
                "member",
                "--after",
                &heads.display().to_string(),
                "--out",
                &out.display().to_string(),
            ],
            &out,
            &admin,
        )?;
        previous = op.hash().to_string();
        chain.push(out);
        ops.push(op);
    }
    let ops_path = dir.join("ops.json");
    write_text(
        &ops_path,
        &serde_json::to_string(&ops).map_err(|e| e.to_string())?,
    );
    let session = genesis.hash().to_string();
    Ok(Session {
        label,
        dir,
        genesis,
        session,
        files: GovFiles {
            genesis: genesis_path,
            ops: ops_path,
        },
        chain,
    })
}

/// The view a decision is minted after: dt-alice's, or, when it cannot be
/// read, the session chain's last operation as the one head (reported; a run
/// in which a view cannot be read fails its view checks anyway).
fn heads_view(http: &Http, session: &Session, c: &Checks) -> Value {
    match http.view(&base_of(ALICE)) {
        Some(view) => view,
        None => {
            let last = session
                .chain
                .last()
                .and_then(|p| parse_op(p).ok())
                .map(|op| op.hash().to_string())
                .unwrap_or_default();
            c.report("HEADS-FALLBACK", format!("dt-alice's view cannot be read; minting after the chain's last operation {last}"));
            json!({ "heads": [last] })
        }
    }
}

/// `gov-mint invite|approve` of `name` after the heads of `view`, appended to
/// the session's chain; answers the operation file and the chain file.
fn mint_decision(
    cfg: &Config,
    keys: &Keys,
    session: &mut Session,
    verb: &str,
    name: &str,
    view: &Value,
) -> Result<(PathBuf, PathBuf, SignedGovOp), String> {
    let heads = session.dir.join(format!("heads-{verb}-{name}.json"));
    write_text(&heads, &view.to_string());
    let out = session.dir.join(format!("{verb}-{name}.json"));
    let admin_seed = cfg.keydir.join("admin.seed").display().to_string();
    let op = mint_op(
        cfg,
        &[
            verb,
            "--founder",
            &admin_seed,
            "--principal",
            &keys.k(name),
            "--role",
            "member",
            "--after",
            &heads.display().to_string(),
            "--out",
            &out.display().to_string(),
        ],
        &out,
        &keys.k(ADMIN),
    )?;
    session.chain.push(out.clone());
    let chain = session.dir.join(format!("chain-{verb}-{name}.json"));
    chain_file(cfg, &session.chain, &chain)?;
    Ok((out, chain, op))
}

// -----------------------------------------------------------------------------
// Shared checks
// -----------------------------------------------------------------------------

/// Bring-up of `names` in order; answers the per-name outcome.
fn bring_up(cfg: &Config, http: &Http, names: &[&str], gov: &GovFiles) -> (bool, String) {
    let mut ok = true;
    let mut detail = Vec::new();
    for name in names {
        let ran = zup(cfg, name, Some(gov));
        let healthy = ran.ok()
            && wait_for(Duration::from_secs(30), || {
                http.healthy(&base_of(name)).then_some(())
            })
            .is_some();
        ok &= ran.ok() && healthy;
        detail.push(format!(
            "up {name}: exit {:?}, healthy {healthy}{}",
            ran.code,
            if ran.ok() {
                String::new()
            } else {
                format!(
                    " ({})",
                    ran.both()
                        .lines()
                        .rev()
                        .take(3)
                        .collect::<Vec<_>>()
                        .join(" / ")
                )
            }
        ));
    }
    (ok, detail.join("; "))
}

/// Networks, image and project of each replica and of the infrastructure.
fn placement(cfg: &Config, names: &[&str]) -> (bool, String) {
    let mut ok = true;
    let mut detail = Vec::new();
    let mut all: Vec<(String, Vec<String>, String)> = names
        .iter()
        .map(|n| {
            (
                n.to_string(),
                vec![cfg.network_of(n).to_string()],
                format!("moirai-replica-{n}"),
            )
        })
        .collect();
    for infra in [ROUTER] {
        all.push((
            infra.to_owned(),
            vec![ISLAND.to_owned(), STACK_NET.to_owned()],
            INFRA_PROJECT.to_owned(),
        ));
    }
    for (name, want_nets, want_project) in all {
        let mut nets = networks_of(&name);
        nets.sort();
        let mut want = want_nets.clone();
        // The registered placement, whatever the configuration says.
        if name == CAROL {
            want = vec![ISLAND.to_owned()];
        }
        want.sort();
        let image = image_of(&name);
        let project = project_of(&name);
        let this = nets == want && image == cfg.image_id && project == want_project;
        ok &= this;
        detail.push(format!(
            "{name} on {nets:?} (registered {want:?}), image {image}, project {project}"
        ));
    }
    (ok, detail.join("; "))
}

/// The registered governance view of one replica.
fn view_check(
    http: &Http,
    keys: &Keys,
    session: &Session,
    name: &str,
    invited_jo: bool,
) -> (bool, String) {
    let Some(view) = http.view(&base_of(name)) else {
        return (
            false,
            format!(
                "{name}: GET /api/governance answered {}",
                http.view_status(&base_of(name))
            ),
        );
    };
    let want_roles: BTreeMap<String, String> = [
        (keys.k(ADMIN), "Admin".to_owned()),
        (keys.k(ALICE), "Member".to_owned()),
        (keys.k(BOB), "Member".to_owned()),
        (keys.k(CAROL), "Member".to_owned()),
    ]
    .into_iter()
    .collect();
    let got_roles = roles(&view);
    let got_invited = invited(&view);
    let want_invited: BTreeSet<String> = if invited_jo {
        [keys.k(JO)].into_iter().collect()
    } else {
        BTreeSet::new()
    };
    let me = view["self"].as_str().unwrap_or("").to_owned();
    let ok = view["session"] == json!(session.session)
        && me == keys.k(name)
        && me != keys.k(ADMIN)
        && got_roles == want_roles
        && got_invited == want_invited
        && !got_roles.contains_key(&keys.k(XAVIER))
        && !got_invited.contains(&keys.k(XAVIER));
    (
        ok,
        format!(
            "{name}: session {} (registered {}), self {me} (registered {}), members {got_roles:?}, invited {got_invited:?}",
            view["session"],
            session.session,
            keys.k(name)
        ),
    )
}

/// Key placement: each replica mounts its own seed file, read-only, and
/// nothing else from the operator directory; the infrastructure mounts
/// nothing from it; no container's inspect output holds any seed.
fn key_placement(cfg: &Config, keys: &Keys, names: &[&str]) -> (bool, String) {
    let opdir = fs::canonicalize(&cfg.opdir).unwrap_or_else(|_| cfg.opdir.clone());
    let mut ok = true;
    let mut detail = Vec::new();
    let mut mounted: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut containers: Vec<&str> = names.to_vec();
    containers.extend([ROUTER]);
    for name in containers {
        let binds: Vec<(String, String, bool)> = binds_of(name)
            .into_iter()
            .filter(|(src, _, _)| {
                let p = fs::canonicalize(src).unwrap_or_else(|_| PathBuf::from(src));
                p.starts_with(&opdir)
            })
            .collect();
        for (src, _, _) in &binds {
            mounted
                .entry(src.clone())
                .or_default()
                .push(name.to_owned());
        }
        let own = fs::canonicalize(cfg.keydir.join(format!("{name}.seed"))).unwrap_or_default();
        let this = if name == ROUTER {
            binds.is_empty()
        } else {
            binds.len() == 1
                && fs::canonicalize(&binds[0].0).unwrap_or_default() == own
                && !binds[0].2
        };
        let leaked = seeds_in(&inspect_text(name), &keys.seeds);
        ok &= this && leaked.is_empty();
        detail.push(format!(
            "{name}: operator-directory mounts {:?}; seeds in docker inspect: {leaked:?}",
            binds
                .iter()
                .map(|(s, d, rw)| format!(
                    "{} -> {d}{}",
                    Path::new(s)
                        .file_name()
                        .map(|f| f.to_string_lossy().to_string())
                        .unwrap_or_default(),
                    if *rw { " rw" } else { " ro" }
                ))
                .collect::<Vec<_>>()
        ));
    }
    let shared: Vec<String> = mounted
        .iter()
        .filter(|(_, by)| by.len() > 1)
        .map(|(src, by)| {
            format!(
                "{} by {by:?}",
                Path::new(src)
                    .file_name()
                    .map(|f| f.to_string_lossy().to_string())
                    .unwrap_or_default()
            )
        })
        .collect();
    let admin_mounted = mounted.keys().any(|src| src.ends_with("/admin.seed"));
    ok &= shared.is_empty() && !admin_mounted;
    (
        ok,
        format!(
            "{}; shared {shared:?}; admin.seed mounted: {admin_mounted}",
            detail.join("; ")
        ),
    )
}

/// Scan the logs of `names` for any seed; the logs are kept as evidence with
/// any seed replaced.
fn scan_logs(cfg: &Config, keys: &Keys, names: &[&str], tag: &str) -> (bool, String) {
    let mut ok = true;
    let mut detail = Vec::new();
    for name in names {
        if !container_exists(name) {
            detail.push(format!("{name}: absent"));
            ok = false;
            continue;
        }
        let mut text = logs_of(name);
        let found = seeds_in(&text, &keys.seeds);
        for s in keys.seeds.values() {
            if s.len() == 64 {
                text = text.replace(s.as_str(), "<SEED-REDACTED>");
                text = text.replace(&s.to_uppercase(), "<SEED-REDACTED>");
            }
        }
        write_text(&cfg.evidence.join(format!("log-{tag}-{name}.txt")), &text);
        ok &= found.is_empty();
        detail.push(format!(
            "{name}: {} lines, seeds found {found:?}",
            text.lines().count()
        ));
    }
    (ok, detail.join("; "))
}

/// The routes `name` reports, read until `want` holds or `limit` passes.
fn await_routes(
    http: &Http,
    name: &str,
    want: &[(String, &str)],
    limit: Duration,
) -> (bool, String) {
    let mut last = Value::Null;
    let ok = wait_for(limit, || {
        let m = http.node_metrics(&base_of(name))?;
        last = m.clone();
        want.iter()
            .all(|(peer, r)| route(&m, peer) == *r)
            .then_some(())
    })
    .is_some();
    (
        ok,
        format!("{name} routes {} (want {:?})", last["routes"], want),
    )
}

/// The cut: dt-router not running, the island holding dt-carol and no other
/// running container (a stopped router is no endpoint), dt-carol on the
/// island alone, and dt-carol with no live route: `peer_count` 0 and no
/// route reading `zenoh`, `direct` or `relayed`.
fn route_check(http: &Http) -> (bool, String) {
    let router_running = running(ROUTER);
    let island = members_of_network(ISLAND);
    let allowed: BTreeSet<&str> = [CAROL, ROUTER].into_iter().collect();
    let island_ok =
        island.iter().any(|n| n == CAROL) && island.iter().all(|n| allowed.contains(n.as_str()));
    let carol_nets = networks_of(CAROL);
    let metrics = http.node_metrics(&base_of(CAROL)).unwrap_or(Value::Null);
    let quiet = z_no_live_route(&metrics);
    let ok = !router_running && island_ok && carol_nets == vec![ISLAND.to_owned()] && quiet;
    (
        ok,
        format!(
            "dt-router running {router_running}; {ISLAND} holds {island:?}; dt-carol on {carol_nets:?}; dt-carol peer_count {} routes {}",
            metrics["peer_count"], metrics["routes"]
        ),
    )
}

// -----------------------------------------------------------------------------
// R1: dt-carol frozen while Approve(jo) is submitted, then resumed
// -----------------------------------------------------------------------------

fn r1_case(cfg: &Config, http: &Http, keys: Option<&Keys>) -> bool {
    let registered = [
        "R1-INFRA",
        "R1-RHEALTH",
        "R1-UP",
        "R1-PLACE",
        "R1-VIEW-alice",
        "R1-VIEW-bob",
        "R1-VIEW-carol",
        "R1-VIEW-jo",
        "R1-KP",
        "R1-ROUTE",
        "R1-WITNESS",
        "R1-PAUSED",
        "R1-THREE",
        "R1-NOT-BEFORE",
        "R1-ACK",
        "R1-RECEIPT",
        "R1-MEMBER",
        "R1-EXIT",
        "R1-LOGS",
        "R1-DOWN",
    ];
    let mut c = Checks::new("R1", &registered);
    let blocked = match keys {
        None => Some("KEYS failed".to_owned()),
        Some(keys) => r1_steps(cfg, http, keys, &mut c).err(),
    };
    // Whatever stopped the case, its replicas go before the next session.
    let leftovers = remove_replicas(cfg, &[CAROL, BOB, ALICE, JO]);
    if !leftovers.is_empty() {
        c.report("R1-CLEANUP", leftovers.join("; "));
    }
    c.finish(blocked)
}

/// Unpause and remove, by name, any of `names` still there; answers what it did.
fn remove_replicas(cfg: &Config, names: &[&str]) -> Vec<String> {
    let mut notes = Vec::new();
    for name in names {
        if !container_exists(name) {
            continue;
        }
        if paused(name) {
            let _ = docker(&["unpause", name], Duration::from_secs(30));
        }
        if is_writer(name) {
            let ran = docker(&["rm", "-f", name], Duration::from_secs(60));
            notes.push(format!("rm -f {name}: exit {:?}", ran.code));
        } else {
            let (ran, left) = zdown(cfg, name);
            notes.push(format!(
                "down {name}: exit {:?}{}",
                ran.code,
                if left {
                    " (removed with docker rm -f)"
                } else {
                    ""
                }
            ));
        }
    }
    notes
}

fn r1_steps(cfg: &Config, http: &Http, keys: &Keys, c: &mut Checks) -> Result<(), String> {
    // The infrastructure, once for both sessions (note 25 2.5, DT.01a's sequence).
    let infra = zstack(cfg, &[], &["infra", "up"], Duration::from_secs(180));
    let island = docker(&["network", "create", ISLAND], Duration::from_secs(30));
    let router = docker(
        &["network", "connect", "--alias", ROUTER_ALIAS, ISLAND, ROUTER],
        Duration::from_secs(30),
    );
    let tcp_infra: Vec<&str> = [BOOTNODE, RELAY]
        .into_iter()
        .filter(|n| container_exists(n))
        .collect();
    let infra_ok = infra.ok() && island.ok() && router.ok() && running(ROUTER) && tcp_infra.is_empty();
    c.check(
        "R1-INFRA",
        infra_ok,
        format!(
            "infra up exit {:?}; network create {ISLAND} {:?}; connect {ROUTER} {:?}; {ROUTER} running {}; TCP infrastructure present {tcp_infra:?}",
            infra.code, island.code, router.code, running(ROUTER)
        ),
    );
    let (ok, detail) = router_health(cfg, None);
    c.check("R1-RHEALTH", ok, detail);
    if !infra_ok {
        return Err("the infrastructure did not come up".into());
    }

    let names = [ALICE, BOB, JO, CAROL];
    let session = &keys.r1;
    let (up_ok, up_detail) = bring_up(cfg, http, &names, &session.files);
    c.check("R1-UP", up_ok, up_detail);
    if !up_ok {
        return Err("the session R1 replicas did not come up".into());
    }
    let (ok, detail) = placement(cfg, &names);
    c.check("R1-PLACE", ok, detail);
    for (id, name) in [
        ("R1-VIEW-alice", ALICE),
        ("R1-VIEW-bob", BOB),
        ("R1-VIEW-carol", CAROL),
        ("R1-VIEW-jo", JO),
    ] {
        let (ok, detail) = view_check(http, keys, session, name, true);
        c.check(id, ok, detail);
    }
    let (ok, detail) = key_placement(cfg, keys, &names);
    c.check("R1-KP", ok, detail);
    let (ok, detail) = await_evidence(cfg, &[ALICE, BOB, JO], &[CAROL]);
    c.check("R1-ROUTE", ok, detail);
    let (ok, detail) = witness(cfg, keys, &names);
    c.check("R1-WITNESS", ok, detail);

    // Approve(jo), minted offline after dt-alice's saved view.
    let mut r1 = session.clone();
    let view = heads_view(http, &r1, c);
    let (op_file, chain, op) = mint_decision(cfg, keys, &mut r1, "approve", JO, &view)?;
    let hash = op.hash().to_string();

    // Freeze dt-carol, then submit to all four.
    let paused_cmd = docker(&["pause", CAROL], Duration::from_secs(30));
    let t_pause = now_ms();
    let targets: Vec<String> = [ALICE, BOB, JO, CAROL].iter().map(|n| base_of(n)).collect();
    let mut submit = Submit::start(cfg, "r1-approve-jo", &op_file, &chain, &targets)?;
    let t_submit = submit.started;
    let paused_at_submit = paused(CAROL);
    let three = wait_for(Duration::from_secs(10), || {
        [ALICE, BOB, JO]
            .iter()
            .all(|n| {
                submit
                    .done(&base_of(n))
                    .is_some_and(|d| d["outcome"] == json!("acknowledged"))
            })
            .then_some(())
    })
    .is_some();
    c.check(
        "R1-THREE",
        three,
        format!(
            "within 10 s of T_submit {t_submit}: {:?}",
            [ALICE, BOB, JO]
                .iter()
                .map(|n| (
                    n.to_string(),
                    submit.done(&base_of(n)).map(|d| d["outcome"].clone())
                ))
                .collect::<Vec<_>>()
        ),
    );
    // Sixty seconds with dt-carol frozen, twice the budget. NW.20: when
    // dt-alice stops reading a Zenoh route to her is recorded, not judged.
    let mut carol_gone_at: Option<u64> = None;
    while now_ms() < t_submit + 60_000 {
        if carol_gone_at.is_none() {
            let m = http.node_metrics(&base_of(ALICE)).unwrap_or(Value::Null);
            if route(&m, &keys.k(CAROL)) != "zenoh" {
                carol_gone_at = Some(now_ms());
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    let paused_before_resume = paused(CAROL);
    c.check(
        "R1-PAUSED",
        paused_cmd.ok() && paused_at_submit && paused_before_resume,
        format!(
            "docker pause exit {:?} at {t_pause}; paused at T_submit {paused_at_submit}, right before unpause {paused_before_resume}",
            paused_cmd.code
        ),
    );
    let unpause = docker(&["unpause", CAROL], Duration::from_secs(30));
    let t_resume = now_ms();
    if !unpause.ok() {
        return Err(format!("docker unpause dt-carol exited {:?}", unpause.code));
    }
    let receipt_at = wait_for(Duration::from_secs(30), || {
        let (r, a) = http.op_receipt(&base_of(CAROL), &hash);
        (r == "present" && a == "authorized").then(now_ms)
    });
    let member_at = wait_for(Duration::from_secs(30), || {
        http.view(&base_of(CAROL))
            .is_some_and(|v| has_role(&v, &keys.k(JO), "Member"))
            .then(now_ms)
    });
    let left = (t_resume + 30_000).saturating_sub(now_ms());
    let code = submit.wait(Duration::from_millis(left.max(1)));
    let carol_target = base_of(CAROL);
    let done = submit.done(&carol_target);
    let done_ms = done
        .as_ref()
        .and_then(|d| d["done_ms"].as_u64())
        .unwrap_or(0);
    let acked = done
        .as_ref()
        .is_some_and(|d| d["outcome"] == json!("acknowledged"));
    c.check(
        "R1-RECEIPT",
        receipt_at.is_some_and(|t| t <= t_resume + 30_000),
        format!("dt-carol's GET /api/governance/ops/{hash} present and authorized at {receipt_at:?}, T_resume {t_resume}"),
    );
    c.check(
        "R1-MEMBER",
        member_at.is_some_and(|t| t <= t_resume + 30_000),
        format!("dt-carol's view lists K_jo as a Member at {member_at:?}, T_resume {t_resume}"),
    );
    c.check(
        "R1-ACK",
        acked && done_ms >= t_resume && done_ms <= t_resume + 30_000,
        format!("gov-submit's done line for dt-carol {done:?}; T_resume {t_resume}"),
    );
    c.check(
        "R1-EXIT",
        code == Some(0),
        format!("gov-submit exit {code:?} by T_resume + 30 s"),
    );
    let attempts = submit.attempts(&carol_target);
    let before: Vec<&Value> = attempts
        .iter()
        .filter(|a| a["start_ms"].as_u64().unwrap_or(0) < t_resume)
        .collect();
    let answered_before = before
        .iter()
        .filter(|a| {
            a["result"] == json!("answer") && a["end_ms"].as_u64().unwrap_or(u64::MAX) < t_resume
        })
        .count();
    c.check(
        "R1-NOT-BEFORE",
        before.len() >= 5 && answered_before == 0,
        format!(
            "{} attempt(s) on dt-carol started before T_resume, {answered_before} answered before it; results {:?}",
            before.len(),
            before.iter().map(|a| a["result"].as_str().unwrap_or("?").to_owned()).collect::<Vec<_>>()
        ),
    );
    c.report(
        "R1-TIMES",
        format!(
            "T_pause {t_pause}, T_submit {t_submit}, T_resume {t_resume}; dt-carol attempts {}; dt-alice's route to dt-carol left `zenoh` at {carol_gone_at:?}",
            attempts.len()
        ),
    );

    let (ok, detail) = scan_logs(cfg, keys, &names, "r1");
    c.check("R1-LOGS", ok, detail);
    let mut notes = Vec::new();
    for name in [CAROL, BOB, ALICE, JO] {
        let (ran, left) = zdown(cfg, name);
        notes.push(format!(
            "down {name}: exit {:?}{}",
            ran.code,
            if left {
                ", still there, removed with docker rm -f"
            } else {
                ""
            }
        ));
    }
    let gone = names.iter().all(|n| !container_exists(n));
    let clean = notes
        .iter()
        .all(|n| n.contains("exit Some(0)") && !n.contains("still there"));
    c.check("R1-DOWN", gone && clean, notes.join("; "));
    Ok(())
}

// -----------------------------------------------------------------------------
// MAIN
// -----------------------------------------------------------------------------

const MAIN_CHECKS: &[&str] = &[
    "M-UP",
    "M-PLACE",
    "M-PORTS",
    "M-VIEW-alice",
    "M-VIEW-bob",
    "M-VIEW-carol",
    "M-VIEW-jo",
    "M-VIEW-xavier",
    "M-KP",
    "M-ROUTE",
    "M-WITNESS",
    "F1-CREATE",
    "TV-bob",
    "TV-carol",
    "TV-jo",
    "TV-xavier",
    "XH-REFUSED",
    "XH-DOWN",
    "XW-UP",
    "XW-KP",
    "XW-SYNC",
    "X0-WRITTEN",
    "X-HELD-alice",
    "X-HELD-bob",
    "X-HELD-carol",
    "G2-CUT",
    "G2-INVITE",
    "G2-A1",
    "G2-LACK",
    "G2-RESOLVE",
    "G2-RHEALTH",
    "G2-ROUTED",
    "J0-WRITTEN",
    "J-HELD-alice",
    "J-HELD-bob",
    "J-HELD-carol",
    "R2-CUT",
    "R2-PRE",
    "R2-THREE",
    "J1-WRITTEN",
    "R2-LACK",
    "R2-FORWARD",
    "R2-RECEIPT",
    "R2-MEMBER",
    "REL-carol-own",
    "R2-NOLATER",
    "R2-ROUTE2",
    "R2-SUBMIT",
    "R2-RESTORE",
    "R2-RHEALTH",
    "AFTER-carol",
    "REL-alice",
    "REL-bob",
    "AFTER-alice",
    "AFTER-bob",
    "W-FINAL",
    "FINAL",
    "STABLE",
    "DENOM-default",
    "X-HELD-end",
    "NEVER-X-alice",
    "NEVER-X-bob",
    "NEVER-X-carol",
    "NEVER-J-alice",
    "NEVER-J-bob",
    "NEVER-J-carol",
    "DENOM-alice",
    "DENOM-bob",
    "DENOM-carol",
    "M-LOGS",
    "M-DOWN",
];

/// The document every member serves at the end, written by hand from the
/// schedule: each key one write, `X-WAS-HERE` in none.
fn expected_final() -> Value {
    json!({
        "A0": "a", "A1": "a", "A2": "a", "B2": "b", "C2": "c",
        "JO-EARLY": "j", "JO-AFTER-APPROVE": "k",
    })
}

/// The poller's density floor (spec section 3): the reads cover the window
/// from `t_watch` to FINAL; no gap between the starts of two consecutive
/// reads answered 200 exceeds `MAX_GAP_MS`, except a gap that starts inside a
/// relay cut window (from 1 s before a `docker stop dt-relay` to 5 s after
/// the matching `docker start`), which may reach `CUT_GAP_MS`: a node's event
/// loop can stall while the relay it was using is gone (rehearsals B2 and B3,
/// spec section 10). Every gap over `MAX_GAP_MS` is listed.
const FIRST_READ_MS: u64 = 1000;
const MAX_GAP_MS: u64 = 1000;
const CUT_GAP_MS: u64 = 12_000;
const CUT_BEFORE_MS: u64 = 1000;
const CUT_AFTER_MS: u64 = 5000;
const MIN_READS: u64 = 30;

fn density(s: &Seen, t_watch: u64, t_final: u64, cuts: &[(u64, u64)]) -> (bool, String) {
    let first = s.first_read();
    let last = s.last_read();
    let in_cut = |start: u64| {
        cuts.iter().any(|(stop, start_again)| {
            start + CUT_BEFORE_MS >= *stop && start <= start_again + CUT_AFTER_MS
        })
    };
    let long: Vec<(u64, u64, bool)> = s
        .read_starts
        .windows(2)
        .map(|w| (w[0], w[1].saturating_sub(w[0]), in_cut(w[0])))
        .filter(|(_, gap, _)| *gap > MAX_GAP_MS)
        .collect();
    let c1 =
        first.is_some_and(|f| f <= t_watch + FIRST_READ_MS) && last.is_some_and(|l| l >= t_final);
    let c2 =
        s.read_starts.len() >= 2 && long.iter().all(|(_, gap, cut)| *cut && *gap <= CUT_GAP_MS);
    let c3 = s.reads >= MIN_READS;
    (
        c1 && c2 && c3,
        format!(
            "{} reads ({} unreadable); first {} ms after the watch began, last {} ms after FINAL; longest gap {:?}; gaps over {MAX_GAP_MS} ms (start, ms, inside a cut window) {:?}; coverage {c1}, gap {c2}, count {c3}",
            s.reads,
            s.unreadable,
            first.map(|f| f as i64 - t_watch as i64).unwrap_or(-1),
            last.map(|l| l as i64 - t_final as i64).unwrap_or(-1),
            s.max_gap(),
            long
        ),
    )
}

fn main_case(cfg: &Config, http: &Http, keys: Option<&Keys>) -> bool {
    let mut c = Checks::new("MAIN", MAIN_CHECKS);
    let blocked = match keys {
        None => Some("KEYS failed".to_owned()),
        Some(keys) => main_steps(cfg, http, keys, &mut c).err(),
    };
    let leftovers = remove_replicas(cfg, &[CAROL, BOB, ALICE, JO, XAVIER]);
    if !leftovers.is_empty() {
        c.report("MAIN-CLEANUP", leftovers.join("; "));
    }
    c.finish(blocked)
}

fn write_retry(
    http: &Http,
    base: &str,
    f1: &str,
    key: &str,
    ch: char,
    limit: Duration,
) -> Result<(), String> {
    let js = Json::new();
    let mut last = String::new();
    let ok = wait_for(limit, || match http.write(base, f1, &js.put(key, ch)) {
        Ok(()) => Some(()),
        Err(e) => {
            last = e;
            None
        }
    });
    ok.ok_or(last)
}

fn serves(http: &Http, name: &str, f1: &str, key: &str) -> bool {
    http.state(&base_of(name), f1)
        .is_some_and(|d| holds(&d, key))
}

fn main_steps(cfg: &Config, http: &Http, keys: &Keys, c: &mut Checks) -> Result<(), String> {
    let mut session = keys.main.clone();
    let (kx, kj) = (keys.k(XAVIER), keys.k(JO));

    // ---- bring-up: five model_node replicas, dt-xavier honest ----
    let names = [ALICE, BOB, JO, CAROL, XAVIER];
    let (ok, detail) = bring_up(cfg, http, &names, &session.files);
    c.check("M-UP", ok, detail);
    if !ok {
        return Err("the main session's replicas did not come up".into());
    }
    let (ok, detail) = placement(cfg, &names);
    c.check("M-PLACE", ok, detail);
    // Every published port on 127.0.0.1 only.
    let mut port_ok = true;
    let mut port_detail = Vec::new();
    let want_port: Vec<(&str, String)> = vec![
        (ROUTER, String::new()),
        (ALICE, "8081/tcp -> 127.0.0.1:8181".into()),
        (BOB, "8081/tcp -> 127.0.0.1:8182".into()),
        (CAROL, "8081/tcp -> 127.0.0.1:8183".into()),
        (JO, "8081/tcp -> 127.0.0.1:8184".into()),
        (XAVIER, "8081/tcp -> 127.0.0.1:8185".into()),
    ];
    for (name, want) in &want_port {
        let got = docker_port(name);
        port_ok &= &got == want;
        port_detail.push(format!("docker port {name}: '{got}'"));
    }
    let others = other_addresses();
    let bootnode_port = listeners_on(7200);
    port_ok &= bootnode_port.is_empty();
    port_detail.push(format!("ss 7200 (no bootnode under Zenoh): {bootnode_port:?}"));
    for port in [8181u16, 8182, 8183, 8184, 8185] {
        let l = listeners_on(port);
        let reach: Vec<String> = others
            .iter()
            .filter(|a| answers_http(a, port))
            .cloned()
            .collect();
        port_ok &= l == vec![format!("127.0.0.1:{port}")] && reach.is_empty();
        port_detail.push(format!("ss {port}: {l:?}, answers on {reach:?}"));
    }
    c.check(
        "M-PORTS",
        port_ok,
        format!(
            "{}; other addresses probed {others:?}",
            port_detail.join("; ")
        ),
    );
    for (id, name) in [
        ("M-VIEW-alice", ALICE),
        ("M-VIEW-bob", BOB),
        ("M-VIEW-carol", CAROL),
        ("M-VIEW-jo", JO),
        ("M-VIEW-xavier", XAVIER),
    ] {
        let (ok, detail) = view_check(http, keys, &session, name, false);
        c.check(id, ok, detail);
    }
    let (ok, detail) = key_placement(cfg, keys, &names);
    c.check("M-KP", ok, detail);
    let (ok, detail) = await_evidence(cfg, &[ALICE, BOB, JO, XAVIER], &[CAROL]);
    c.check("M-ROUTE", ok, detail);
    let (ok, detail) = witness(cfg, keys, &names);
    c.check("M-WITNESS", ok, detail);

    // ---- F1 ----
    let digest = json_digest();
    let js = Json::new();
    let f1 = http.register(&base_of(ALICE), None, &digest);
    let f1 = match f1 {
        Ok(id) => id,
        Err(e) => {
            c.check("F1-CREATE", false, format!("create: {e}"));
            return Err("F1 was not created".into());
        }
    };
    let a0 = http.write(&base_of(ALICE), &f1, &js.put("A0", 'a'));
    let created = a0.is_ok() && serves(http, ALICE, &f1, "A0");
    c.check(
        "F1-CREATE",
        created,
        format!("F1 {f1} under rules digest {digest}; A0: {a0:?}"),
    );
    if !created {
        return Err("A0 was not written".into());
    }
    write_text(&cfg.evidence.join("f1.txt"), &f1);
    for (id, name) in [
        ("TV-bob", BOB),
        ("TV-carol", CAROL),
        ("TV-jo", JO),
        ("TV-xavier", XAVIER),
    ] {
        let joined = http.register(&base_of(name), Some(&f1), &digest);
        let t0 = now_ms();
        let at = wait_for(Duration::from_secs(30), || {
            serves(http, name, &f1, "A0").then(now_ms)
        });
        c.check(
            id,
            joined.is_ok() && at.is_some(),
            format!(
                "join {joined:?}; A0 served {:?} ms after the join",
                at.map(|t| t - t0)
            ),
        );
    }
    // The poller watches dt-alice, dt-bob and dt-carol from here to FINAL.
    let t_watch = now_ms();
    let mut cuts: Vec<(u64, u64)> = Vec::new();
    let mut poller = Poller::start(
        [ALICE, BOB, CAROL]
            .iter()
            .map(|n| (n.to_string(), base_of(n)))
            .collect(),
        f1.clone(),
        kj.clone(),
        kx.clone(),
    );

    // ---- XH: the honest dt-xavier model_node is refused its own write ----
    let answer = http.write_raw(&base_of(XAVIER), &f1, &js.put(X_MARK, 'x'));
    let refused = matches!(&answer, Ok((_, body)) if body["success"] == json!(false)
        && body["message"].as_str().is_some_and(|m| m.contains("not ready")));
    let absent = !serves(http, XAVIER, &f1, X_MARK);
    c.check(
        "XH-REFUSED",
        refused && absent,
        format!("dt-xavier answered {answer:?}; its own document lacks {X_MARK}: {absent}"),
    );
    let (ran, left) = zdown(cfg, XAVIER);
    c.check(
        "XH-DOWN",
        ran.ok() && !left && !container_exists(XAVIER),
        format!("down dt-xavier exit {:?}; left behind {left}", ran.code),
    );

    // ---- XW: dt-xavier's writer, signing as himself without the guard ----
    let seed = cfg.seed_file(XAVIER);
    let mut args: Vec<String> = vec![
        "run".into(),
        "-d".into(),
        "--name".into(),
        XAVIER.into(),
        "--hostname".into(),
        XAVIER.into(),
        "--network".into(),
        STACK_NET.into(),
        "--network-alias".into(),
        XAVIER.into(),
        "-p".into(),
        "127.0.0.1:8185:8081".into(),
        "--label".into(),
        "dt15.role=xavier-writer".into(),
        "-v".into(),
        format!("{}:/opt/dt15/writer:ro", cfg.writer_bin.display()),
        "-e".into(),
        "NW20_XAVIER_WRITER=1".into(),
        "-e".into(),
        format!("LOG_ID={DEFAULT_LOG}"),
        "-e".into(),
        format!("DT15_F1={f1}"),
        "-e".into(),
        format!("ZENOH_ROUTER=tcp/{ROUTER_ALIAS}:{ROUTER_PORT}"),
        "-e".into(),
        "SESSION_ID=detune".into(),
        "-e".into(),
        "HTTP_PORT=8081".into(),
    ];
    if let Some(seed) = &seed {
        args.push("-v".into());
        args.push(format!("{}:/run/dt15/seed:ro", seed.display()));
        args.push("-e".into());
        args.push("DT15_SEED_FILE=/run/dt15/seed".into());
    }
    if cfg.governed {
        args.push("-e".into());
        args.push(format!(
            "GOV_GENESIS={}",
            fs::read_to_string(&session.files.genesis).unwrap_or_default()
        ));
        args.push("-e".into());
        args.push(format!(
            "GOV_OPS={}",
            fs::read_to_string(&session.files.ops).unwrap_or_default()
        ));
    } else {
        args.push("-e".into());
        args.push(format!("DT15_XAVIER_ID={kx}"));
    }
    args.extend([
        "--entrypoint".into(),
        "/opt/dt15/writer".into(),
        cfg.image_ref.clone(),
    ]);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let started = docker(&refs, Duration::from_secs(60));
    let healthy = wait_for(Duration::from_secs(60), || {
        http.healthy(&base_of(XAVIER)).then_some(())
    })
    .is_some();
    let wview = http.view(&base_of(XAVIER));
    let wself = wview
        .as_ref()
        .and_then(|v| v["self"].as_str().map(str::to_owned))
        .unwrap_or_default();
    let wnets = networks_of(XAVIER);
    let wimage = image_of(XAVIER);
    let wport = docker_port(XAVIER);
    let up_ok = started.ok()
        && healthy
        && (wself == kx || !cfg.governed)
        && wnets == vec![STACK_NET.to_owned()]
        && wimage == cfg.image_id
        && wport == "8081/tcp -> 127.0.0.1:8185"
        && listeners_on(8185) == vec!["127.0.0.1:8185".to_owned()];
    c.check(
        "XW-UP",
        up_ok,
        format!(
            "docker run exit {:?}; healthy {healthy}; self {wself} (K_xavier {kx}); networks {wnets:?}; image {wimage}; docker port '{wport}'; ss {:?}",
            started.code,
            listeners_on(8185)
        ),
    );
    if !started.ok() || !healthy {
        return Err("dt-xavier's writer did not come up".into());
    }
    let (ok, detail) = key_placement(cfg, keys, &[XAVIER]);
    c.check("XW-KP", ok, detail);
    let synced = wait_for(Duration::from_secs(30), || {
        serves(http, XAVIER, &f1, "A0").then_some(())
    })
    .is_some();
    c.check(
        "XW-SYNC",
        synced,
        format!("dt-xavier's writer serves A0: {synced}"),
    );
    let x0 = http.write(&base_of(XAVIER), &f1, &js.put(X_MARK, 'x'));
    let t_x0 = now_ms();
    c.check(
        "X0-WRITTEN",
        x0.is_ok() && serves(http, XAVIER, &f1, X_MARK),
        format!("write {x0:?}"),
    );
    for (id, name) in [
        ("X-HELD-alice", ALICE),
        ("X-HELD-bob", BOB),
        ("X-HELD-carol", CAROL),
    ] {
        let mut last = String::new();
        let at = wait_for(Duration::from_secs(15), || {
            let view = http.view(&base_of(name));
            let held = view.as_ref().map(|v| held_count(v, &f1, &kx)).unwrap_or(0);
            let ops = http
                .model_metrics(&base_of(name), &f1)
                .and_then(|m| m["held_ops"].as_u64())
                .unwrap_or(0);
            let lacks = !serves(http, name, &f1, X_MARK);
            last = format!(
                "view read {}, holds {held} of K_xavier's, held_ops {ops}, document lacks it {lacks}",
                view.is_some()
            );
            (held >= 1 && ops >= 1 && lacks).then(now_ms)
        });
        c.check(
            id,
            at.is_some(),
            format!(
                "{name}: {last}; {:?} ms after the write",
                at.map(|t| t - t_x0)
            ),
        );
    }

    // ---- g2: Invite(jo) behind a cut, A1 under it, resolved through the router ----
    let carol_view0 = http.view(&base_of(CAROL)).unwrap_or(Value::Null);
    let applied0 = carol_view0["applied"].as_u64().unwrap_or(0);
    let stop1 = docker(&["stop", "-t", "2", ROUTER], Duration::from_secs(60));
    let t_cut1 = now_ms();
    let mut cut_detail = String::new();
    let cut = wait_for(Duration::from_secs(30), || {
        let (ok, d) = route_check(http);
        cut_detail = d;
        ok.then_some(())
    })
    .is_some();
    c.check(
        "G2-CUT",
        stop1.ok() && cut,
        format!(
            "docker stop exit {:?} at {t_cut1}; {cut_detail}",
            stop1.code
        ),
    );
    if !cut {
        return Err("the first cut did not isolate dt-carol".into());
    }
    let alice_view = heads_view(http, &session, c);
    let (invite_file, invite_chain, invite) =
        mint_decision(cfg, keys, &mut session, "invite", JO, &alice_view)?;
    let invite_hash = invite.hash().to_string();
    let targets: Vec<String> = [ALICE, BOB, JO].iter().map(|n| base_of(n)).collect();
    let mut sub = Submit::start(cfg, "main-invite-jo", &invite_file, &invite_chain, &targets)?;
    let code = sub.wait(Duration::from_secs(30));
    let acks = [ALICE, BOB, JO]
        .iter()
        .filter(|n| {
            sub.done(&base_of(n))
                .is_some_and(|d| d["outcome"] == json!("acknowledged"))
        })
        .count();
    let jo_invited = wait_for(Duration::from_secs(10), || {
        http.view(&base_of(JO))
            .is_some_and(|v| lists_invited(&v, &kj))
            .then_some(())
    })
    .is_some();
    c.check(
        "G2-INVITE",
        code == Some(0) && acks == 3 && jo_invited,
        format!("Invite(jo) {invite_hash}: gov-submit exit {code:?}, {acks} of 3 acknowledged; dt-jo lists itself invited {jo_invited}"),
    );
    let a1 = http.write(&base_of(ALICE), &f1, &js.put("A1", 'a'));
    let spread = wait_for(Duration::from_secs(15), || {
        (serves(http, BOB, &f1, "A1") && serves(http, JO, &f1, "A1")).then_some(())
    })
    .is_some();
    c.check(
        "G2-A1",
        a1.is_ok() && spread,
        format!("A1 at dt-alice {a1:?}; served by dt-bob and dt-jo within 15 s: {spread}"),
    );
    let (r, a) = http.op_receipt(&base_of(CAROL), &invite_hash);
    let lv = http.view(&base_of(CAROL)).unwrap_or(Value::Null);
    let no_a1 = !serves(http, CAROL, &f1, "A1");
    let (still_cut, cut_now) = route_check(http);
    let lack = r == "unknown"
        && !lists_invited(&lv, &kj)
        && lv["applied"].as_u64() == Some(applied0)
        && no_a1
        && still_cut;
    c.check(
        "G2-LACK",
        lack,
        format!("dt-carol: Invite(jo) receipt {r} {a}; lists jo invited {}; applied {} (before the cut {applied0}); lacks A1 {no_a1}; {cut_now}", lists_invited(&lv, &kj), lv["applied"]),
    );
    let start1 = docker(&["start", ROUTER], Duration::from_secs(60));
    let t_restore1 = now_ms();
    cuts.push((t_cut1, t_restore1));
    let mut res_detail = String::new();
    let resolved_at = wait_for(Duration::from_secs(30), || {
        let has_a1 = serves(http, CAROL, &f1, "A1");
        let (r, a) = http.op_receipt(&base_of(CAROL), &invite_hash);
        let cv = http.view(&base_of(CAROL)).unwrap_or(Value::Null);
        let av = http.view(&base_of(ALICE)).unwrap_or(Value::Null);
        res_detail = format!(
            "dt-carol serves A1 {has_a1}; Invite(jo) {r} {a}; applied {} (before {applied0}); heads {:?}, dt-alice's {:?}",
            cv["applied"],
            heads(&cv),
            heads(&av)
        );
        (has_a1
            && r == "present"
            && a == "authorized"
            && cv["applied"].as_u64() == Some(applied0 + 1)
            && heads(&cv) == heads(&av)
            && heads(&cv) == vec![invite_hash.clone()])
        .then(now_ms)
    });
    c.check(
        "G2-RESOLVE",
        start1.ok() && resolved_at.is_some(),
        format!(
            "docker start exit {:?}; {res_detail}; {:?} ms after the restart",
            start1.code,
            resolved_at.map(|t| t - t_restore1)
        ),
    );
    let (h_ok, h_detail) = router_health(cfg, Some(t_restore1));
    c.check("G2-RHEALTH", h_ok, h_detail);
    let cm = http.node_metrics(&base_of(CAROL)).unwrap_or(Value::Null);
    let (e_ok, e_detail) = await_evidence(cfg, &[ALICE, BOB, JO, XAVIER], &[CAROL]);
    let routed = route(&cm, &keys.k(ALICE)) == "zenoh"
        && networks_of(CAROL) == vec![ISLAND.to_owned()]
        && e_ok;
    c.check(
        "G2-ROUTED",
        routed,
        format!(
            "dt-carol routes {}; on {:?}; {e_detail}",
            cm["routes"],
            networks_of(CAROL)
        ),
    );

    // ---- JO-EARLY: written by the invitee, held at every member ----
    let j0 = write_retry(
        http,
        &base_of(JO),
        &f1,
        JO_EARLY,
        'j',
        Duration::from_secs(10),
    );
    let t_j0 = now_ms();
    c.check(
        "J0-WRITTEN",
        j0.is_ok() && serves(http, JO, &f1, JO_EARLY),
        format!("write {j0:?}"),
    );
    for (id, name) in [
        ("J-HELD-alice", ALICE),
        ("J-HELD-bob", BOB),
        ("J-HELD-carol", CAROL),
    ] {
        let mut last = String::new();
        let at = wait_for(Duration::from_secs(15), || {
            let view = http.view(&base_of(name));
            let held = view.as_ref().map(|v| held_count(v, &f1, &kj)).unwrap_or(0);
            let lacks = !serves(http, name, &f1, JO_EARLY);
            last = format!(
                "view read {}, holds {held} of K_jo's, document lacks JO-EARLY {lacks}",
                view.is_some()
            );
            (held >= 1 && lacks).then(now_ms)
        });
        c.check(
            id,
            at.is_some(),
            format!(
                "{name}: {last}; {:?} ms after the write",
                at.map(|t| t - t_j0)
            ),
        );
    }

    // ---- R2: Approve(jo) behind a cut, through gate-fwd, one permit ----
    let mut gate = GateFwd::start(port_of(CAROL))?;
    let stop2 = docker(&["stop", "-t", "2", ROUTER], Duration::from_secs(60));
    let t_cut2 = now_ms();
    let mut cut_detail = String::new();
    let cut = wait_for(Duration::from_secs(30), || {
        let (ok, d) = route_check(http);
        cut_detail = d;
        ok.then_some(())
    })
    .is_some();
    c.check(
        "R2-CUT",
        stop2.ok() && cut,
        format!(
            "docker stop exit {:?} at {t_cut2}; {cut_detail}",
            stop2.code
        ),
    );
    if !cut {
        return Err("the second cut did not isolate dt-carol".into());
    }
    let alice_view = heads_view(http, &session, c);
    let predecessors = heads(&alice_view);
    let (approve_file, approve_chain, approve) =
        mint_decision(cfg, keys, &mut session, "approve", JO, &alice_view)?;
    let approve_hash = approve.hash().to_string();
    let pre: Vec<(String, String, String)> = predecessors
        .iter()
        .map(|h| {
            let (r, a) = http.op_receipt(&base_of(CAROL), h);
            (h.clone(), r, a)
        })
        .collect();
    c.check(
        "R2-PRE",
        !pre.is_empty() && pre.iter().all(|(_, r, _)| r == "present"),
        format!("Approve(jo) {approve_hash} names {predecessors:?}; at dt-carol {pre:?}"),
    );
    let gate_url = format!("http://127.0.0.1:{GATE_PORT}");
    let targets: Vec<String> = vec![base_of(ALICE), base_of(BOB), base_of(JO), gate_url.clone()];
    let mut sub = Submit::start(
        cfg,
        "main-approve-jo",
        &approve_file,
        &approve_chain,
        &targets,
    )?;
    let t_submit = sub.started;
    let three = wait_for(Duration::from_secs(10), || {
        [ALICE, BOB, JO]
            .iter()
            .all(|n| {
                sub.done(&base_of(n))
                    .is_some_and(|d| d["outcome"] == json!("acknowledged"))
            })
            .then_some(())
    })
    .is_some();
    c.check(
        "R2-THREE",
        three,
        format!(
            "dt-alice, dt-bob and dt-jo acknowledged within 10 s of T_submit {t_submit}: {three}"
        ),
    );
    let jo_member = wait_for(Duration::from_secs(10), || {
        http.view(&base_of(JO))
            .is_some_and(|v| has_role(&v, &kj, "Member"))
            .then_some(())
    })
    .is_some();
    let j1 = if jo_member {
        http.write(&base_of(JO), &f1, &js.put(JO_AFTER, 'k'))
    } else {
        Err("dt-jo's view never listed K_jo as a Member".into())
    };
    let t_j1 = now_ms();
    c.check(
        "J1-WRITTEN",
        j1.is_ok() && serves(http, JO, &f1, JO_AFTER),
        format!("write {j1:?}"),
    );

    // The lack, shown from T_submit + 30 s to T_open.
    while now_ms() < t_submit + 30_000 {
        thread::sleep(Duration::from_millis(100));
    }
    let mut polls = 0u32;
    let mut bad = Vec::new();
    while now_ms() < t_submit + 60_000 {
        let (r, _) = http.op_receipt(&base_of(CAROL), &approve_hash);
        let v = http.view(&base_of(CAROL)).unwrap_or(Value::Null);
        let doc = http.state(&base_of(CAROL), &f1).unwrap_or(Value::Null);
        polls += 1;
        if r != "unknown"
            || has_role(&v, &kj, "Member")
            || holds(&doc, JO_EARLY)
            || holds(&doc, JO_AFTER)
        {
            bad.push(format!(
                "at {}: receipt {r}, Member {}, JO-EARLY {}, JO-AFTER-APPROVE {}",
                now_ms(),
                has_role(&v, &kj, "Member"),
                holds(&doc, JO_EARLY),
                holds(&doc, JO_AFTER)
            ));
        }
        thread::sleep(Duration::from_millis(1000));
    }
    let (last_r, _) = http.op_receipt(&base_of(CAROL), &approve_hash);
    let forwarded_before = gate.count("forwarded");
    let dropped_before = gate.count("dropped");
    c.check(
        "R2-LACK",
        polls >= 25 && bad.is_empty() && last_r == "unknown" && forwarded_before == 0 && dropped_before >= 1,
        format!("{polls} polls of dt-carol from T_submit + 30 s, problems {bad:?}; last receipt {last_r}; gate-fwd forwarded {forwarded_before}, dropped {dropped_before}"),
    );
    let t_open = now_ms();
    gate.grant_one();
    while now_ms() < t_open + 30_000 {
        thread::sleep(Duration::from_millis(200));
    }
    let events = gate.events();
    let forwarded: Vec<&GateEvent> = events.iter().filter(|e| e.action == "forwarded").collect();
    let under_permit_dropped = events
        .iter()
        .filter(|e| e.action == "dropped-under-permit")
        .count();
    let approve_value: Value =
        serde_json::from_str(&fs::read_to_string(&approve_file).unwrap_or_default())
            .unwrap_or(Value::Null);
    let carried = forwarded.first().is_some_and(|e| {
        serde_json::from_str::<Value>(&e.body)
            .ok()
            .is_some_and(|b| {
                b["ops"]
                    .as_array()
                    .is_some_and(|ops| ops.len() == 1 && ops[0] == approve_value)
            })
    });
    c.check(
        "R2-FORWARD",
        forwarded.len() == 1 && under_permit_dropped == 0 && carried && forwarded[0].at >= t_open,
        format!(
            "gate-fwd: forwarded {} ({:?}), dropped {} in all, dropped under the permit {under_permit_dropped}; the forwarded body is Approve(jo): {carried}",
            forwarded.len(),
            forwarded.iter().map(|e| (e.at, e.request_line.clone())).collect::<Vec<_>>(),
            gate.count("dropped")
        ),
    );
    let answer_ok = forwarded.first().is_some_and(|e| {
        e.answer.contains("\"authorized\"")
            && (e.answer.contains("\"inserted\"") || e.answer.contains("\"already_present\""))
    });
    let (r, a) = http.op_receipt(&base_of(CAROL), &approve_hash);
    c.check(
        "R2-RECEIPT",
        answer_ok || (r == "present" && a == "authorized"),
        format!("forwarded answer authorized {answer_ok}; GET receipt {r} {a}"),
    );
    let cv = http.view(&base_of(CAROL)).unwrap_or(Value::Null);
    c.check(
        "R2-MEMBER",
        has_role(&cv, &kj, "Member"),
        format!(
            "dt-carol's view lists K_jo as a Member: {}",
            has_role(&cv, &kj, "Member")
        ),
    );
    let seen_c = poller.snapshot(CAROL);
    let cm = http.node_metrics(&base_of(CAROL)).unwrap_or(Value::Null);
    let held_jo = held_count(&cv, &f1, &kj);
    let rel_own = match (seen_c.first_jo_member, seen_c.first_early) {
        (Some(m), Some(e)) => {
            e >= t_open && e <= m + 10_000 && z_no_live_route(&cm) && !running(ROUTER) && held_jo == 0
        }
        _ => false,
    };
    c.check(
        "REL-carol-own",
        rel_own,
        format!(
            "dt-carol: first view with K_jo Member {:?}, first read with JO-EARLY {:?}, T_open {t_open}; held of K_jo now {held_jo}; dt-router running {}; dt-carol peer_count {} routes {}",
            seen_c.first_jo_member, seen_c.first_early, running(ROUTER), cm["peer_count"], cm["routes"]
        ),
    );
    c.check(
        "R2-NOLATER",
        !serves(http, CAROL, &f1, JO_AFTER),
        "dt-carol lacks JO-AFTER-APPROVE while it has no replication route",
    );
    let (ok, detail) = route_check(http);
    c.check("R2-ROUTE2", ok, detail);
    // dt-carol's one forwarded answer may be lost to gov-submit (its 2 s
    // attempt bound against a stalled node), and then it rightly never
    // acknowledges her; what it must never do is give her up, or acknowledge
    // her before the permit.
    let done = sub.done(&gate_url);
    let three_acked = [ALICE, BOB, JO].iter().all(|n| {
        sub.done(&base_of(n))
            .is_some_and(|d| d["outcome"] == json!("acknowledged"))
    });
    let carol_ok = match &done {
        None => true,
        Some(d) => {
            d["outcome"] == json!("acknowledged") && d["done_ms"].as_u64().unwrap_or(0) >= t_open
        }
    };
    let code = sub.wait(Duration::from_secs(1));
    c.check(
        "R2-SUBMIT",
        three_acked && carol_ok,
        format!("dt-alice, dt-bob and dt-jo acknowledged {three_acked}; dt-carol's done line {done:?} (none means still retrying); T_open {t_open}; gov-submit exit {code:?} (stopped here if still running)"),
    );
    c.report(
        "R2-TIMES",
        format!("T_cut2 {t_cut2}, T_submit {t_submit}, T_j1 {t_j1}, T_open {t_open}; gate-fwd events {:?}", events.iter().map(|e| (e.at, e.action.clone())).collect::<Vec<_>>()),
    );
    gate.stop();
    let start2 = docker(&["start", ROUTER], Duration::from_secs(60));
    let t_restore2 = now_ms();
    cuts.push((t_cut2, t_restore2));
    let (rc_ok, rc_detail) = await_routes(
        http,
        CAROL,
        &[(keys.k(ALICE), "zenoh")],
        Duration::from_secs(30),
    );
    let (ra_ok, ra_detail) = await_routes(
        http,
        ALICE,
        &[(keys.k(CAROL), "zenoh")],
        Duration::from_secs(30),
    );
    c.check(
        "R2-RESTORE",
        start2.ok() && rc_ok && ra_ok,
        format!(
            "docker start exit {:?}; {rc_detail}; {ra_detail}",
            start2.code
        ),
    );
    let (h_ok, h_detail) = router_health(cfg, Some(t_restore2));
    let (e_ok, e_detail) = await_evidence(cfg, &[ALICE, BOB, JO, XAVIER], &[CAROL]);
    c.check("R2-RHEALTH", h_ok && e_ok, format!("{h_detail}; {e_detail}"));
    let after_c = wait_for(Duration::from_secs(30), || {
        serves(http, CAROL, &f1, JO_AFTER).then(now_ms)
    });
    c.check(
        "AFTER-carol",
        after_c.is_some(),
        format!(
            "JO-AFTER-APPROVE at dt-carol {:?} ms after dt-router's restart",
            after_c.map(|t| t - t_restore2)
        ),
    );
    for (id_rel, id_after, name) in [
        ("REL-alice", "AFTER-alice", ALICE),
        ("REL-bob", "AFTER-bob", BOB),
    ] {
        let s = poller.snapshot(name);
        let rel = match (s.first_jo_member, s.first_early) {
            (Some(m), Some(e)) => e <= m + 30_000,
            _ => false,
        };
        c.check(
            id_rel,
            rel,
            format!(
                "{name}: first view with K_jo Member {:?}, first read with JO-EARLY {:?}",
                s.first_jo_member, s.first_early
            ),
        );
        let after = match (s.first_jo_member, s.first_after) {
            (Some(m), Some(a)) => a <= m.max(t_j1) + 30_000,
            _ => false,
        };
        c.check(
            id_after,
            after,
            format!(
                "{name}: first read with JO-AFTER-APPROVE {:?}; checkpoint {:?}, T_j1 {t_j1}",
                s.first_after, s.first_jo_member
            ),
        );
    }

    // ---- the end: every member writes, every member serves the same bytes ----
    let w = [(ALICE, "A2", 'a'), (BOB, "B2", 'b'), (CAROL, "C2", 'c')]
        .iter()
        .map(|(n, k, ch)| (n.to_string(), http.write(&base_of(n), &f1, &js.put(k, *ch))))
        .collect::<Vec<_>>();
    c.check(
        "W-FINAL",
        w.iter().all(|(_, r)| r.is_ok()),
        format!("{w:?}"),
    );
    let want = expected_final();
    let mut final_detail = String::new();
    let fin = wait_for(Duration::from_secs(30), || {
        let texts: Vec<Option<String>> = [ALICE, BOB, CAROL, JO]
            .iter()
            .map(|n| http.state_text(&base_of(n), &f1))
            .collect();
        let first = texts[0].clone()?;
        let same = texts.iter().all(|t| t.as_deref() == Some(first.as_str()));
        let value: Value = serde_json::from_str(&first).ok()?;
        final_detail = format!("byte-equal {same}; dt-alice serves {first}");
        (same && value == want).then_some(())
    })
    .is_some();
    let t_final = now_ms();
    c.check("FINAL", fin, format!("{final_detail}; expected {want}"));
    poller.stop_after(t_final, Duration::from_secs(5));
    let mut stable_detail = Vec::new();
    let stable = wait_for(Duration::from_secs(15), || {
        stable_detail.clear();
        let mut all = true;
        for n in [ALICE, BOB, CAROL, JO] {
            let m = http.model_metrics(&base_of(n), &f1).unwrap_or(Value::Null);
            let prefix = m["stable_prefix"].as_u64().unwrap_or(0);
            let denom = denominator(&m);
            all &= prefix >= 1 && !denom.contains(&kx);
            stable_detail.push(format!(
                "{n}: stable_prefix {prefix}, stable_version {}",
                m["stable_version"]
            ));
        }
        all.then_some(())
    })
    .is_some();
    c.check("STABLE", stable, stable_detail.join("; "));
    let mut dd = Vec::new();
    let mut dd_ok = true;
    for n in [ALICE, BOB, CAROL, JO] {
        let m = http.node_metrics(&base_of(n)).unwrap_or(Value::Null);
        dd_ok &= m.is_object() && !denominator(&m).contains(&kx);
        dd.push(format!("{n}: {}", m["stable_version"]));
    }
    c.check("DENOM-default", dd_ok, dd.join("; "));
    let mut xe = Vec::new();
    let mut xe_ok = true;
    for n in [ALICE, BOB, CAROL] {
        let held = http
            .view(&base_of(n))
            .map(|v| held_count(&v, &f1, &kx))
            .unwrap_or(0);
        xe_ok &= held >= 1;
        xe.push(format!("{n} holds {held} of K_xavier's"));
    }
    c.check("X-HELD-end", xe_ok, xe.join("; "));
    for (name, x_id, j_id, d_id) in [
        (ALICE, "NEVER-X-alice", "NEVER-J-alice", "DENOM-alice"),
        (BOB, "NEVER-X-bob", "NEVER-J-bob", "DENOM-bob"),
        (CAROL, "NEVER-X-carol", "NEVER-J-carol", "DENOM-carol"),
    ] {
        let s = poller.snapshot(name);
        c.report(
            &format!("SLOW-{name}"),
            format!(
                "{} request(s) over {SLOW_MS} ms: {:?}",
                s.slow.len(),
                s.slow.iter().take(12).collect::<Vec<_>>()
            ),
        );
        let (dense, dd) = density(&s, t_watch, t_final, &cuts);
        c.check(
            x_id,
            dense && s.x_reads == 0,
            format!("{dd}; reads with {X_MARK}: {}", s.x_reads),
        );
        c.check(
            j_id,
            dense && s.j_violations.is_empty(),
            format!(
                "{dd}; violations {:?}",
                s.j_violations.iter().take(3).collect::<Vec<_>>()
            ),
        );
        c.check(
            d_id,
            dense && s.metrics_reads >= MIN_READS && s.denom_violations.is_empty(),
            format!(
                "{dd}; {} model-metrics reads; K_xavier in the denominator {:?}",
                s.metrics_reads,
                s.denom_violations.iter().take(3).collect::<Vec<_>>()
            ),
        );
    }

    // ---- logs and teardown of the session's replicas ----
    let (ok, detail) = scan_logs(cfg, keys, &[ALICE, BOB, CAROL, JO, XAVIER], "main");
    c.check("M-LOGS", ok, detail);
    let mut notes = Vec::new();
    for name in [CAROL, BOB, ALICE, JO] {
        let (ran, left) = zdown(cfg, name);
        notes.push(format!(
            "down {name}: exit {:?}{}",
            ran.code,
            if left {
                ", still there, removed with docker rm -f"
            } else {
                ""
            }
        ));
    }
    let rm = docker(&["rm", "-f", XAVIER], Duration::from_secs(60));
    notes.push(format!("rm -f dt-xavier's writer: exit {:?}", rm.code));
    let gone = [ALICE, BOB, CAROL, JO, XAVIER]
        .iter()
        .all(|n| !container_exists(n));
    let clean = notes
        .iter()
        .all(|n| n.contains("exit Some(0)") && !n.contains("still there"));
    c.check("M-DOWN", gone && clean, notes.join("; "));
    Ok(())
}

// -----------------------------------------------------------------------------
// END
// -----------------------------------------------------------------------------

fn end_case(cfg: &Config, keys: Option<&Keys>, guard: &mut Guard<'_>) -> bool {
    let mut c = Checks::new("END", &["END-LOGS", "END-DOWN"]);
    if let Some(keys) = keys {
        let (ok, detail) = scan_logs(cfg, keys, &[ROUTER], "end");
        c.check("END-LOGS", ok, detail);
    }
    let notes = guard.teardown();
    let left: Vec<&str> = [ALICE, BOB, CAROL, JO, XAVIER, ROUTER, BOOTNODE, RELAY]
        .into_iter()
        .filter(|n| container_exists(n))
        .collect();
    let nets: Vec<&str> = [STACK_NET, ISLAND]
        .into_iter()
        .filter(|n| docker(&["network", "inspect", n], Duration::from_secs(20)).ok())
        .collect();
    let projects = docker(
        &["compose", "ls", "-a", "--format", "json"],
        Duration::from_secs(20),
    )
    .stdout;
    let projects: Vec<String> = serde_json::from_str::<Value>(&projects)
        .ok()
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|p| p["Name"].as_str().map(str::to_owned))
        .filter(|n| n == INFRA_PROJECT || n.starts_with("moirai-replica-dt-"))
        .collect();
    c.check(
        "END-DOWN",
        left.is_empty() && nets.is_empty() && projects.is_empty(),
        format!("teardown {notes:?}; containers left {left:?}; networks left {nets:?}; projects left {projects:?}"),
    );
    c.finish(keys.is_none().then(|| "KEYS failed".to_owned()))
}

// -----------------------------------------------------------------------------
// NW.20's spec-time rehearsal of the twin's router-side instruments
// -----------------------------------------------------------------------------

/// The twin's own `router_health`, `route_evidence` and router witness run on
/// a router layout made by hand from existing binaries (`moirai-router`, and
/// `model_node` given `MOIRAI_TRANSPORT=zenoh` explicitly) by
/// `tests/nw20/rehearse_router.sh`: dt-alice and dt-bob peers on
/// `detune_stack`, dt-carol a client alone on `detune_island`, dt-router on
/// both. Not part of any claim: it shows the instruments' positive paths, the
/// router's restart included, before the implementation exists (spec section
/// 10). Without `NW20_REHEARSE` it returns at once.
#[test]
#[ignore = "NW.20's spec-time rehearsal of the twin's instruments, run by tests/nw20/rehearse_router.sh"]
fn nw20_twin_instruments_rehearsal() {
    if std::env::var("NW20_REHEARSE").is_err() {
        return;
    }
    let cfg = Config::from_env();
    let ids: Vec<String> = [ALICE, BOB, CAROL].iter().map(|n| n.to_string()).collect();
    let mut all = true;
    let mut say = |id: &str, ok: bool, detail: String| {
        all &= ok;
        println!("NW20 REHEARSE {id} {} {detail}", if ok { "PASS" } else { "FAIL" });
    };
    let (ok, d) = router_health(&cfg, None);
    say("RHEALTH", ok, d);
    let (ok, d) = await_evidence(&cfg, &[ALICE, BOB], &[CAROL]);
    say("ROUTE", ok, d);
    let (code, text) = run_witness(&cfg, &ids, 20_000);
    say(
        "WITNESS",
        code == Some(0),
        format!("exit {code:?}: {}", text.lines().filter(|l| l.starts_with("NW20 RW")).collect::<Vec<_>>().join(" | ")),
    );
    let stop = docker(&["stop", "-t", "2", ROUTER], Duration::from_secs(60));
    let (ok, d) = route_evidence(&[ALICE, BOB], &[CAROL]);
    say(
        "CUT",
        stop.ok() && !running(ROUTER) && !ok,
        format!("router stopped {}; the evidence must not hold while it is down: {d}", stop.ok()),
    );
    thread::sleep(Duration::from_secs(5));
    let start = docker(&["start", ROUTER], Duration::from_secs(60));
    let t_start = now_ms();
    let (ok, d) = router_health(&cfg, Some(t_start));
    say("RHEALTH-AFTER", start.ok() && ok, d);
    // The freshness test can fail: a time a minute after the restart.
    let (ok, d) = router_health(&cfg, Some(t_start + 60_000));
    say("RHEALTH-STALE", !ok, format!("must not hold: {d}"));
    let (ok, d) = await_evidence(&cfg, &[ALICE, BOB], &[CAROL]);
    say("ROUTE-AFTER", ok, d);
    let (code, text) = run_witness(&cfg, &ids, 20_000);
    say(
        "WITNESS-AFTER",
        code == Some(0),
        format!("exit {code:?}: {}", text.lines().filter(|l| l.starts_with("NW20 RW")).collect::<Vec<_>>().join(" | ")),
    );
    println!("NW20 REHEARSE: {}", if all { "PASS" } else { "FAIL" });
    assert!(all, "NW.20 twin instruments rehearsal failed");
}

// -----------------------------------------------------------------------------
// NW.20: the stack script without DT.15's pin, the router's health, the route
// evidence from the kernel's tables, the router witness
// -----------------------------------------------------------------------------

/// The router container (the stack script's `MOIRAI_ROUTER_NAME` in the
/// harness's env file) and its alias on both networks.
const ROUTER: &str = "dt-router";
const ROUTER_ALIAS: &str = "router";
const ROUTER_PORT: u16 = 7447;

/// DT.15's `stack()` without its TCP pin: the env file sourced in a clean
/// environment, then `extra`, then the script; `MOIRAI_TRANSPORT` unset.
fn zstack(cfg: &Config, extra: &[(String, String)], args: &[&str], limit: Duration) -> Ran {
    let mut c = Command::new("env");
    c.arg("-i")
        .arg(format!(
            "PATH={}",
            std::env::var("PATH").unwrap_or_default()
        ))
        .arg(format!(
            "HOME={}",
            std::env::var("HOME").unwrap_or_default()
        ))
        .arg("bash")
        .arg("-c")
        .arg(r#"set -a; . "$0" || exit 97; set +a; exec env "$@""#)
        .arg(&cfg.env_file);
    for (k, v) in extra {
        c.arg(format!("{k}={v}"));
    }
    c.arg(&cfg.stack);
    c.args(args);
    let ran = run(c, limit);
    append(
        &cfg.evidence.join("stack.log"),
        &format!(
            "--- {} stack {} (extra {:?}) exit {:?}\n{}{}",
            now_ms(),
            args.join(" "),
            extra.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            ran.code,
            ran.stdout,
            ran.stderr
        ),
    );
    ran
}

/// DT.15's `up()` through `zstack`; dt-carol is the router's client.
fn zup(cfg: &Config, name: &str, gov: Option<&GovFiles>) -> Ran {
    let mut extra: Vec<(String, String)> = Vec::new();
    if name == CAROL {
        extra.push(("MOIRAI_STACK_NETWORK".into(), cfg.carol_network.clone()));
        extra.push(("ZENOH_MODE".into(), "client".into()));
    }
    let port = format!("127.0.0.1:{}", port_of(name));
    let seed = cfg.seed_file(name);
    let mut args: Vec<String> = vec!["up".into(), name.into(), "--port".into(), port];
    if let (true, Some(gov)) = (cfg.governed, gov) {
        extra.push(("GOV_GENESIS_FILE".into(), gov.genesis.display().to_string()));
        extra.push(("GOV_OPS_FILE".into(), gov.ops.display().to_string()));
        if let Some(seed) = seed {
            args.push("--seed-file".into());
            args.push(seed.display().to_string());
        }
    }
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    zstack(cfg, &extra, &refs, Duration::from_secs(180))
}

/// DT.15's `down()` through `zstack`.
fn zdown(cfg: &Config, name: &str) -> (Ran, bool) {
    let mut extra: Vec<(String, String)> = Vec::new();
    if name == CAROL {
        extra.push(("MOIRAI_STACK_NETWORK".into(), cfg.carol_network.clone()));
        extra.push(("ZENOH_MODE".into(), "client".into()));
    }
    let ran = zstack(cfg, &extra, &["down", name], Duration::from_secs(120));
    let left = container_exists(name);
    if left {
        let _ = docker(&["rm", "-f", name], Duration::from_secs(60));
    }
    (ran, left)
}

/// No live route under Zenoh: `peer_count` 0 and no route reading `zenoh`,
/// `direct` or `relayed`.
fn z_no_live_route(metrics: &Value) -> bool {
    no_live_route(metrics)
        && metrics["routes"]
            .as_object()
            .is_none_or(|routes| routes.values().all(|r| r != &json!("zenoh")))
}

/// Docker's embedded DNS server, which listens on this address at a random
/// port inside every container on a user-defined network (found by the
/// spec-time rehearsal: dt-carol "listened" on a second port). Never a
/// replication socket; left out of the route evidence.
const DOCKER_DNS: &str = "127.0.0.11";

/// One TCP socket of a container's network namespace.
#[derive(Debug, Clone)]
struct Sock {
    state: String,
    local_ip: String,
    local_port: u16,
    remote_ip: String,
    remote_port: u16,
}

fn hex_ip(hex: &str) -> String {
    // IPv4 in /proc/net/tcp is four bytes, least significant first; tcp6
    // holds an IPv4-mapped address in its last eight hex digits.
    let v4 = if hex.len() == 32 { &hex[24..] } else { hex };
    let b = u32::from_str_radix(v4, 16).unwrap_or(0).to_le_bytes();
    format!("{}.{}.{}.{}", b[0], b[1], b[2], b[3])
}

/// Every TCP socket of `name`'s namespace, from `/proc/net/tcp` and, when the
/// namespace has one, `/proc/net/tcp6`, read inside it (`docker exec`);
/// `None` if the IPv4 table cannot be read. Docker's containers have no
/// `/proc/net/tcp6` when IPv6 is off (seen in the red proof: a `cat` of both
/// exits 1 there).
fn sockets(name: &str) -> Option<Vec<Sock>> {
    let ran = docker(
        &[
            "exec",
            name,
            "sh",
            "-c",
            "cat /proc/net/tcp && { cat /proc/net/tcp6 2>/dev/null; true; }",
        ],
        Duration::from_secs(20),
    );
    if !ran.ok() || !ran.stdout.contains("local_address") {
        return None;
    }
    let mut out = Vec::new();
    for line in ran.stdout.lines() {
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() < 4 || !f[1].contains(':') || f[0] == "sl" {
            continue;
        }
        let (Some((lip, lport)), Some((rip, rport))) = (f[1].rsplit_once(':'), f[2].rsplit_once(':'))
        else {
            continue;
        };
        out.push(Sock {
            state: f[3].to_owned(),
            local_ip: hex_ip(lip),
            local_port: u16::from_str_radix(lport, 16).unwrap_or(0),
            remote_ip: hex_ip(rip),
            remote_port: u16::from_str_radix(rport, 16).unwrap_or(0),
        });
    }
    Some(out)
}

/// The IPv4 addresses of `name` on every network it is on.
fn ips_of(name: &str) -> BTreeSet<String> {
    inspect(name)
        .and_then(|v| {
            v["NetworkSettings"]["Networks"].as_object().map(|m| {
                m.values()
                    .filter_map(|n| n["IPAddress"].as_str().map(str::to_owned))
                    .filter(|ip| !ip.is_empty())
                    .collect()
            })
        })
        .unwrap_or_default()
}

/// The route evidence of the module documentation, for the peers and clients
/// named; every count printed.
fn route_evidence(peers: &[&str], clients: &[&str]) -> (bool, String) {
    let router_ips = ips_of(ROUTER);
    let mut ok = !router_ips.is_empty();
    let mut detail = vec![format!("{ROUTER} at {router_ips:?}")];
    let ips: BTreeMap<String, BTreeSet<String>> = peers
        .iter()
        .chain(clients.iter())
        .map(|n| (n.to_string(), ips_of(n)))
        .collect();
    let est = |name: &str| -> Option<Vec<Sock>> {
        sockets(name).map(|all| {
            all.into_iter()
                .filter(|s| {
                    s.state == "01"
                        && s.local_port != 8081
                        && s.local_ip != DOCKER_DNS
                        && s.remote_ip != DOCKER_DNS
                })
                .collect()
        })
    };
    for name in clients {
        let Some(e) = est(name) else {
            ok = false;
            detail.push(format!("{name}: tables unreadable"));
            continue;
        };
        let to_router = e
            .iter()
            .filter(|s| router_ips.contains(&s.remote_ip) && s.remote_port == ROUTER_PORT)
            .count();
        let others: Vec<String> = e
            .iter()
            .filter(|s| !(router_ips.contains(&s.remote_ip) && s.remote_port == ROUTER_PORT))
            .map(|s| format!("{}:{}->{}:{}", s.local_ip, s.local_port, s.remote_ip, s.remote_port))
            .collect();
        let listening: BTreeSet<u16> = sockets(name)
            .unwrap_or_default()
            .into_iter()
            .filter(|s| s.state == "0A" && s.local_ip != DOCKER_DNS)
            .map(|s| s.local_port)
            .collect();
        let this = to_router == 1 && others.is_empty() && listening.iter().all(|p| *p == 8081);
        ok &= this;
        detail.push(format!(
            "{name} (client): to {ROUTER}:{ROUTER_PORT} {to_router}, other links {others:?}, listening {listening:?}"
        ));
    }
    for name in peers {
        let Some(e) = est(name) else {
            ok = false;
            detail.push(format!("{name}: tables unreadable"));
            continue;
        };
        let to_router = e
            .iter()
            .filter(|s| router_ips.contains(&s.remote_ip) && s.remote_port == ROUTER_PORT)
            .count();
        let mut direct = Vec::new();
        let mut this = to_router >= 1;
        for other in peers.iter().filter(|o| *o != name) {
            let theirs = ips.get(*other).cloned().unwrap_or_default();
            let n = e.iter().filter(|s| theirs.contains(&s.remote_ip)).count();
            this &= n >= 1;
            direct.push(format!("{other} {n}"));
        }
        let to_clients: usize = clients
            .iter()
            .map(|c| {
                let theirs = ips.get(*c).cloned().unwrap_or_default();
                e.iter().filter(|s| theirs.contains(&s.remote_ip)).count()
            })
            .sum();
        this &= to_clients == 0;
        ok &= this;
        detail.push(format!(
            "{name} (peer): to {ROUTER}:{ROUTER_PORT} {to_router}, direct links [{}], links to a client {to_clients}",
            direct.join(", ")
        ));
    }
    match est(ROUTER) {
        None => {
            ok = false;
            detail.push(format!("{ROUTER}: tables unreadable"));
        }
        Some(e) => {
            let mut per = Vec::new();
            for (name, theirs) in &ips {
                let n = e
                    .iter()
                    .filter(|s| s.local_port == ROUTER_PORT && theirs.contains(&s.remote_ip))
                    .count();
                ok &= n >= 1;
                per.push(format!("{name} {n}"));
            }
            detail.push(format!("{ROUTER}: links on {ROUTER_PORT} from [{}]", per.join(", ")));
        }
    }
    (ok, detail.join("; "))
}

/// The route evidence, read until it holds or 30 s pass (links form after
/// the router introduces the peers); the last reading is the detail.
fn await_evidence(cfg: &Config, peers: &[&str], clients: &[&str]) -> (bool, String) {
    let mut last = (false, String::new());
    let ok = wait_for(Duration::from_secs(30), || {
        last = route_evidence(peers, clients);
        last.0.then_some(())
    })
    .is_some();
    append(
        &cfg.evidence.join("route-evidence.txt"),
        &format!("--- {} ok {ok}: {}", now_ms(), last.1),
    );
    (ok, last.1)
}

/// The router witness (`nw20_router_witness`) run once in a container of the
/// run's image on `detune_stack`, a client of `router:7447`, expecting the
/// ids given; answers its exit code and output.
fn run_witness(cfg: &Config, expect: &[String], wait_ms: u64) -> (Option<i32>, String) {
    let bin = std::env::var("NW20_WITNESS_BIN").unwrap_or_default();
    let name = format!("nw20-rw-{}", now_ms());
    let ran = docker(
        &[
            "run",
            "--rm",
            "--name",
            &name,
            "--network",
            STACK_NET,
            "-v",
            &format!("{bin}:/opt/nw20/witness:ro"),
            "-e",
            &format!("NW20_RW_ROUTER=tcp/{ROUTER_ALIAS}:{ROUTER_PORT}"),
            "-e",
            &format!("NW20_RW_EXPECT={}", expect.join(",")),
            "-e",
            &format!("NW20_RW_WAIT_MS={wait_ms}"),
            "--entrypoint",
            "/opt/nw20/witness",
            &cfg.image_ref,
        ],
        Duration::from_millis(wait_ms + 30_000),
    );
    let text = ran.both();
    append(
        &cfg.evidence.join("router-witness.txt"),
        &format!("--- {} expect {expect:?} exit {:?}\n{text}", now_ms(), ran.code),
    );
    (ran.code, text)
}

/// Every replica named seen on the router under its principal.
fn witness(cfg: &Config, keys: &Keys, names: &[&str]) -> (bool, String) {
    let expect: Vec<String> = names.iter().map(|n| keys.k(n)).collect();
    let (code, text) = run_witness(cfg, &expect, 20_000);
    let tokens: Vec<&str> = text
        .lines()
        .filter(|l| l.starts_with("NW20 RW TOKEN "))
        .collect();
    let end = text
        .lines()
        .find(|l| l.starts_with("NW20 RW END"))
        .unwrap_or("no END line");
    (
        code == Some(0),
        format!("router witness exit {code:?}: {end}; {} token line(s)", tokens.len()),
    )
}

/// The router's health (module documentation): running, started after
/// `since` (ms since the epoch) when given, listening on 7447 in its own
/// namespace, and a raw Zenoh client opens on it; read until it holds or
/// 30 s pass.
fn router_health(cfg: &Config, since: Option<u64>) -> (bool, String) {
    let mut last = String::new();
    let ok = wait_for(Duration::from_secs(30), || {
        let v = inspect(ROUTER).unwrap_or(Value::Null);
        let up = v["State"]["Running"] == json!(true);
        let started = v["State"]["StartedAt"].as_str().unwrap_or("").to_owned();
        // Whole seconds: this machine's `date` (uutils) ignores the width of
        // `%3N` and prints nanoseconds (found by the spec-time rehearsal).
        let started_s = run(
            {
                let mut c = Command::new("date");
                c.args(["-d", &started, "+%s"]);
                c
            },
            Duration::from_secs(5),
        )
        .stdout
        .trim()
        .parse::<u64>()
        .unwrap_or(0);
        // Started no earlier than 2 s before `since`: a router left over from
        // before the stop started minutes earlier.
        let fresh = since.is_none_or(|t| started_s > 0 && started_s + 2 >= t / 1000);
        let listening = sockets(ROUTER).is_some_and(|all| {
            all.iter()
                .any(|s| s.state == "0A" && s.local_port == ROUTER_PORT)
        });
        let (code, text) = if up && listening {
            run_witness(cfg, &[], 2_000)
        } else {
            (None, String::new())
        };
        let opened = code == Some(0) && text.contains("NW20 RW OPEN");
        last = format!(
            "{ROUTER} running {up}, started {started} ({started_s} s; no earlier than 2 s before {since:?} ms: {fresh}), LISTEN on {ROUTER_PORT} {listening}, a client session opened {opened}"
        );
        (up && fresh && listening && opened).then_some(())
    })
    .is_some();
    (ok, last)
}
