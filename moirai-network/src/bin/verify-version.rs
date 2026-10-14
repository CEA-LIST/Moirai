//! `verify-version <dir> [--expect-digest <hex>] [--trust <file>]`
//!
//! Checks a version directory as note 27 section 10 has it, v0 and v1
//! (DT.16), and prints exactly one line `result: <code>` (`accept`, or the
//! code of the first failing check), exactly one line `authenticated: true`
//! or `authenticated: false`, and on accept one line `version_digest: <hex>`
//! and one line `signer: <hex>` per accepted attestation. Exit 0 on accept, 1
//! on a rejection, 2 on a usage error (then no result line).
//!
//! The directory holds `export.json`, `payload.json`, `descriptor.json` (the
//! rules digest is recomputed from it with the node's rule; missing, it fails
//! step 4) and the attestations presented, every file named
//! `attestation-*.json`. `evidence.json` and a `trust.json` in the directory
//! are never read: the trust configuration is the caller's, through
//! `--trust`, and without it no key is trusted. The trust file is either
//! `{"pinned_keys": ["<64 hex>", ...]}` or `{"genesis": <signed governance
//! operation>, "operations": [<signed operations>...]}` as `gov-mint` writes
//! them.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use moirai_network::version::{is_hex64, verify, Bundle, Outcome, Trust};
use serde_json::Value;

const USAGE: &str = "usage: verify-version <dir> [--expect-digest <hex>] [--trust <file>]";

struct Args {
    dir: PathBuf,
    expect_digest: Option<String>,
    trust: Trust,
}

fn usage(why: impl std::fmt::Display) -> String {
    format!("error: {why}\n{USAGE}")
}

/// The trust file: an object of exactly one of the two forms.
fn read_trust(path: &Path) -> Result<Trust, String> {
    let text = fs::read(path).map_err(|e| {
        usage(format!(
            "cannot read the trust file {}: {e}",
            path.display()
        ))
    })?;
    let value: Value = serde_json::from_slice(&text).map_err(|e| {
        usage(format!(
            "the trust file {} is not JSON: {e}",
            path.display()
        ))
    })?;
    let Value::Object(map) = value else {
        return Err(usage("the trust file is not a JSON object"));
    };
    let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
    keys.sort_unstable();
    match keys.as_slice() {
        ["pinned_keys"] => {
            let Some(Value::Array(items)) = map.get("pinned_keys") else {
                return Err(usage("pinned_keys is not an array"));
            };
            let mut pinned = BTreeSet::new();
            for item in items {
                match item.as_str() {
                    Some(key) if is_hex64(key) => {
                        pinned.insert(key.to_owned());
                    }
                    _ => return Err(usage(format!("pinned key {item} is not 64 lowercase hex"))),
                }
            }
            Ok(Trust::Pinned(pinned))
        }
        ["genesis", "operations"] => {
            let Some(Value::Array(operations)) = map.get("operations") else {
                return Err(usage("operations is not an array"));
            };
            Ok(Trust::Governance {
                genesis: map.get("genesis").cloned().unwrap_or(Value::Null),
                operations: operations.clone(),
            })
        }
        _ => Err(usage(
            "the trust file is neither {\"pinned_keys\": [...]} nor {\"genesis\": ..., \"operations\": [...]}",
        )),
    }
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    let mut dir = None;
    let mut expect_digest = None;
    let mut trust = None;
    let mut rest = argv.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--expect-digest" => {
                let value = rest
                    .next()
                    .ok_or_else(|| usage("--expect-digest takes a value"))?;
                if !is_hex64(value) || expect_digest.is_some() {
                    return Err(usage("--expect-digest takes 64 lowercase hex, once"));
                }
                expect_digest = Some(value.clone());
            }
            "--trust" => {
                let value = rest.next().ok_or_else(|| usage("--trust takes a file"))?;
                if trust.is_some() {
                    return Err(usage("--trust is given once"));
                }
                trust = Some(read_trust(Path::new(value))?);
            }
            flag if flag.starts_with("--") => return Err(usage(format!("unknown option {flag}"))),
            positional => {
                if dir.is_some() {
                    return Err(usage("give exactly one directory"));
                }
                dir = Some(PathBuf::from(positional));
            }
        }
    }
    Ok(Args {
        dir: dir.ok_or_else(|| usage("give exactly one directory"))?,
        expect_digest,
        trust: trust.unwrap_or(Trust::Nothing),
    })
}

fn read_bundle(dir: &Path) -> Result<Bundle, String> {
    let read = |name: &str| {
        fs::read(dir.join(name)).map_err(|e| {
            format!(
                "error: cannot read the version files in {}: {name}: {e}",
                dir.display()
            )
        })
    };
    let export = read("export.json")?;
    let payload = read("payload.json")?;
    let mut names: Vec<String> = fs::read_dir(dir)
        .map_err(|e| format!("error: cannot list {}: {e}", dir.display()))?
        .filter_map(|entry| entry.ok().and_then(|e| e.file_name().into_string().ok()))
        .filter(|name| name.starts_with("attestation-") && name.ends_with(".json"))
        .collect();
    names.sort();
    let attestations = names
        .into_iter()
        .map(|name| {
            let bytes = fs::read(dir.join(&name)).ok();
            (name, bytes)
        })
        .collect();
    Ok(Bundle {
        export,
        payload,
        descriptor: fs::read(dir.join("descriptor.json")).ok(),
        attestations,
    })
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let args = match parse_args(&argv) {
        Ok(args) => args,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(2);
        }
    };
    let bundle = match read_bundle(&args.dir) {
        Ok(bundle) => bundle,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(2);
        }
    };
    let outcome = verify(&bundle, args.expect_digest.as_deref(), &args.trust);
    let authenticated = outcome.authenticated();
    match outcome {
        Outcome::Accept {
            format_version,
            digest,
            signers,
        } => {
            println!("result: accept");
            println!("version_digest: {digest}");
            println!("authenticated: {authenticated}");
            for signer in &signers {
                println!("signer: {signer}");
            }
            println!("format_version: {format_version}");
            println!(
                "expected digest: {}",
                if args.expect_digest.is_some() {
                    "equals --expect-digest"
                } else {
                    "none given, compared with nothing"
                }
            );
            if !authenticated {
                println!(
                    "note: file consistency only, not authenticated: whoever replaces export.json and payload.json \
                     together, recomputing both hashes, passes"
                );
            }
            println!("evidence.json: not read; no check depends on it");
            ExitCode::SUCCESS
        }
        Outcome::Reject {
            format_version,
            code,
            reason,
        } => {
            println!("result: {code}");
            println!("reason: {}", reason.replace('\n', " "));
            println!("authenticated: false");
            if let Some(v) = format_version {
                println!("format_version: {v}");
            }
            println!("note: rejected, not authenticated");
            ExitCode::from(1)
        }
    }
}
