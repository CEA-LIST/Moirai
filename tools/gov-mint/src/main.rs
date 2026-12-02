//! `gov-mint`: the operator's offline signer of governance operations.
//!
//! One command per run, one decision per command: it reads a founder seed file
//! and, for a decision, a saved `GET /api/governance` whose `heads` the new
//! operation names as its predecessors; it writes one signed operation file
//! and exits. It has no network code, opens no socket and runs no daemon, and
//! its package carries no networking crate.
//!
//! ```text
//! gov-mint keygen --out F
//! gov-mint genesis --founder F --label L --out O
//! gov-mint invite|approve|revoke --founder F --principal K --role member --after H --out O
//! gov-mint chain FILE...
//! ```
//!
//! - `keygen` writes 32 random bytes as 64 lowercase hex characters to a new
//!   file of mode 0600, never over an existing one, and prints the principal.
//! - `genesis`, `invite`, `approve` and `revoke` print the operation's hash as
//!   their last line, and never write over an existing file. `invite` and
//!   `approve` give the role named and the credential `Human`; `revoke` names
//!   the principal alone.
//! - `--principal` is a public key's display form (64 lowercase hex), never a
//!   seed or a phrase; anything else is refused and nothing is written.
//! - `chain` prints one JSON array of the given operations, each after its
//!   predecessors: the `ops` of a `POST /api/governance`.
//!
//! Every operation file holds one signed operation, as the genesis file's `ops` do.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write as _,
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    process::ExitCode,
};

use moirai_governance::key::{SEED_LENGTH, unhex};
use moirai_governance::seam::hash::Hash;
use moirai_governance::{
    Credential, GenesisCertificate, GovOp, Policy, Principal, PublicKey, ReplicaKeypair, Role,
    SignedGovOp,
};
use serde_json::Value;
use zeroize::Zeroizing;

const USAGE: &str = "usage:
  gov-mint keygen --out F
  gov-mint genesis --founder F --label L --out O
  gov-mint invite|approve|revoke --founder F --principal K --role member --after H --out O
  gov-mint chain FILE...";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("gov-mint: {why}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let Some((command, rest)) = args.split_first() else {
        return Err(USAGE.to_owned());
    };
    match command.as_str() {
        "keygen" => keygen(&Flags::parse(rest, &["out"])?),
        "genesis" => genesis(&Flags::parse(rest, &["founder", "label", "out"])?),
        "invite" | "approve" | "revoke" => decision(
            command,
            &Flags::parse(rest, &["founder", "principal", "role", "after", "out"])?,
        ),
        "chain" => chain(rest),
        other => Err(format!("unknown command `{other}`\n{USAGE}")),
    }
}

/// `--name value` pairs, each name at most once and from a known list.
struct Flags(BTreeMap<String, String>);

impl Flags {
    fn parse(args: &[String], known: &[&str]) -> Result<Self, String> {
        let mut flags = BTreeMap::new();
        let mut rest = args.iter();
        while let Some(flag) = rest.next() {
            let name = flag
                .strip_prefix("--")
                .filter(|name| known.contains(name))
                .ok_or_else(|| format!("unexpected argument `{flag}`\n{USAGE}"))?;
            let value = rest
                .next()
                .ok_or_else(|| format!("`{flag}` needs a value"))?;
            if flags.insert(name.to_owned(), value.clone()).is_some() {
                return Err(format!("`{flag}` given twice"));
            }
        }
        Ok(Self(flags))
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    fn required(&self, name: &str) -> Result<&str, String> {
        self.get(name)
            .ok_or_else(|| format!("`--{name}` is required"))
    }
}

/// `keygen --out F`: a fresh seed in a new file of mode 0600, never over an
/// existing one; prints the principal.
fn keygen(flags: &Flags) -> Result<(), String> {
    let out = flags.required("out")?;
    let mut seed = Zeroizing::new([0u8; SEED_LENGTH]);
    getrandom::fill(&mut seed[..]).map_err(|e| format!("no operating-system entropy: {e}"))?;
    // Allocated at its full size: a buffer that grows leaves an unwiped copy behind.
    let mut text = Zeroizing::new(Vec::with_capacity(2 * SEED_LENGTH + 1));
    for byte in seed.iter().flat_map(|byte| [byte >> 4, byte & 0xf]) {
        text.push(b"0123456789abcdef"[usize::from(byte)]);
    }
    text.push(b'\n');
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(out)
        .map_err(|e| format!("cannot create the seed file `{out}`: {e}"))?;
    // The creation mode is filtered by the umask; set it outright.
    file.set_permissions(fs::Permissions::from_mode(0o600))
        .and_then(|()| file.write_all(&text))
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("cannot write the seed file `{out}`: {e}"))?;
    println!("{}", ReplicaKeypair::from_seed(&seed).public().display_id());
    Ok(())
}

/// The founder's keypair, from the seed file `keygen` wrote.
fn founder(flags: &Flags) -> Result<ReplicaKeypair, String> {
    let path = flags.required("founder")?;
    let text = fs::read_to_string(path)
        .map(Zeroizing::new)
        .map_err(|e| format!("cannot read the seed file `{path}`: {e}"))?;
    let seed = unhex::<SEED_LENGTH>(text.trim())
        .map(Zeroizing::new)
        .ok_or_else(|| format!("`{path}` holds no seed (64 lowercase hex characters)"))?;
    Ok(ReplicaKeypair::from_seed(&seed))
}

/// Write one signed operation to `out`, never over an existing file (a mistyped
/// `--out` could name a seed), and print its hash.
fn emit(op: &SignedGovOp, out: &str) -> Result<(), String> {
    let text = serde_json::to_string(op).map_err(|e| format!("cannot encode: {e}"))?;
    File::create_new(out)
        .and_then(|mut file| file.write_all(text.as_bytes()))
        .map_err(|e| format!("cannot write `{out}`: {e}"))?;
    println!("{}", op.hash());
    Ok(())
}

/// `genesis --founder F --label L --out O`, under the default policy.
fn genesis(flags: &Flags) -> Result<(), String> {
    let founder = founder(flags)?;
    let label = flags.required("label")?;
    let out = flags.required("out")?;
    let certificate = GenesisCertificate::create(&founder, label, Policy::default());
    emit(certificate.signed(), out)
}

/// The role `--role` names.
fn role(name: &str) -> Result<Role, String> {
    match name.to_ascii_lowercase().as_str() {
        "admin" => Ok(Role::Admin),
        "member" => Ok(Role::Member),
        "observer" => Ok(Role::Observer),
        _ => Err(format!(
            "`--role {name}`: expected admin, member or observer"
        )),
    }
}

/// The heads of a saved `GET /api/governance`: its `heads` array.
fn heads(path: &str) -> Result<Vec<Hash>, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("cannot read `{path}`: {e}"))?;
    let view: Value =
        serde_json::from_str(&text).map_err(|e| format!("`{path}` is not JSON: {e}"))?;
    let listed = view["heads"]
        .as_array()
        .ok_or_else(|| format!("`{path}` has no `heads` array"))?;
    let heads = listed
        .iter()
        .map(|head| {
            head.as_str()
                .and_then(unhex)
                .map(Hash::from_bytes)
                .ok_or_else(|| format!("`{path}`: {head} is not a hash (64 lowercase hex)"))
        })
        .collect::<Result<Vec<Hash>, String>>()?;
    if heads.is_empty() {
        return Err(format!("`{path}` names no heads"));
    }
    Ok(heads)
}

/// `invite|approve|revoke`: one decision about `--principal`, signed by the
/// founder after the heads of `--after`.
fn decision(verb: &str, flags: &Flags) -> Result<(), String> {
    let raw = flags.required("principal")?;
    let principal = PublicKey::from_display_id(raw)
        .and_then(|_| Principal::new(raw))
        .ok_or_else(|| {
            format!("`--principal {raw}` is not a public key (64 lowercase hex characters)")
        })?;
    let founder = founder(flags)?;
    let after = heads(flags.required("after")?)?;
    let out = flags.required("out")?;
    let op = match verb {
        "invite" => GovOp::Invite {
            invitee: principal,
            role: role(flags.required("role")?)?,
            credential: Credential::Human,
        },
        "approve" => GovOp::Approve {
            principal,
            role: role(flags.required("role")?)?,
            credential: Credential::Human,
        },
        _ => {
            if let Some(name) = flags.get("role") {
                role(name)?;
            }
            GovOp::Revoke { principal }
        }
    };
    emit(&SignedGovOp::sign(op, after, &founder), out)
}

/// `chain FILE...`: the operations given, each after its predecessors among
/// them and those that lack one last, as one JSON array; a file given twice is
/// listed once.
fn chain(files: &[String]) -> Result<(), String> {
    if files.is_empty() {
        return Err(format!("`chain` needs at least one file\n{USAGE}"));
    }
    let mut ops: Vec<SignedGovOp> = Vec::new();
    for path in files {
        let text = fs::read_to_string(path).map_err(|e| format!("cannot read `{path}`: {e}"))?;
        let op: SignedGovOp = serde_json::from_str(&text)
            .map_err(|e| format!("`{path}` is not a signed governance operation: {e}"))?;
        if !ops.iter().any(|known| known.hash() == op.hash()) {
            ops.push(op);
        }
    }
    let given: BTreeSet<Hash> = ops.iter().map(|op| *op.hash()).collect();
    let mut placed: BTreeSet<Hash> = BTreeSet::new();
    let mut ordered: Vec<&SignedGovOp> = Vec::with_capacity(ops.len());
    while ordered.len() < ops.len() {
        // An operation with a predecessor that is not given waits for the rest.
        let next = |may_lack: bool| {
            ops.iter().find(|op| {
                !placed.contains(op.hash())
                    && op
                        .predecessors()
                        .iter()
                        .all(|pred| placed.contains(pred) || (may_lack && !given.contains(pred)))
            })
        };
        let Some(op) = next(false).or_else(|| next(true)) else {
            return Err("the operations given name each other in a cycle".to_owned());
        };
        placed.insert(*op.hash());
        ordered.push(op);
    }
    let text = serde_json::to_string(&ordered).map_err(|e| format!("cannot encode: {e}"))?;
    println!("{text}");
    Ok(())
}
