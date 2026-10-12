//! `gov-submit`: hand one signed governance operation to every target node
//! and keep at it until each one acknowledges or fails (note 28 section 4.5).
//!
//! ```text
//! gov-submit --op FILE [--chain FILE] --target URL [--target URL ...]
//! ```
//!
//! Per target, independently:
//!
//! - post `{"ops": [op]}` to `<URL>/api/governance`, with a 2 s bound on the
//!   whole attempt (connect, send, answer);
//! - on a connection error or a timeout, retry after 0.5, 1, 2 and 4 s, then
//!   every 4 s, each delay measured from the failed attempt's completion;
//! - on `parked`, post each missing parent the chain file holds, then the
//!   operation again;
//! - acknowledged on that target's own answer `inserted` or `already_present`
//!   with authority `authorized`, and on nothing else; failed, without a
//!   retry, on any refusal or any other authority.
//!
//! It never gives up by itself: it exits once every target is settled, 0 when
//! all acknowledged and 1 otherwise, and runs until then.
//!
//! Output, one JSON line each, times in milliseconds since the Unix epoch: an
//! `attempt` line per request, and a `done` line per target when it settles.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{ErrorKind, Read as _, Write as _},
    net::{SocketAddr, TcpStream, ToSocketAddrs as _},
    process::ExitCode,
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use moirai_governance::SignedGovOp;
use serde_json::{Value, json};

const USAGE: &str = "usage: gov-submit --op FILE [--chain FILE] --target URL [--target URL ...]";

/// The bound on one attempt, from its start to its answer.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);

/// The delays after the first failed attempts in a row; every later one waits
/// the last.
const SCHEDULE_MS: [u64; 4] = [500, 1000, 2000, 4000];

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let config = match Config::parse(&args) {
        Ok(config) => config,
        Err(why) => {
            eprintln!("gov-submit: {why}");
            return ExitCode::from(2);
        }
    };
    let config = Arc::new(config);
    let workers: Vec<_> = config
        .targets
        .iter()
        .cloned()
        .map(|target| {
            let config = Arc::clone(&config);
            thread::spawn(move || settle(&config, &target))
        })
        .collect();
    // Every worker joined before any verdict: a target still being retried
    // keeps the process running (no give-up).
    let settled: Vec<bool> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap_or(false))
        .collect();
    if settled.iter().all(|acknowledged| *acknowledged) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// What one run submits, and where.
struct Config {
    op: SignedGovOp,
    /// The chain file's operations by hash: where a missing parent comes from.
    chain: BTreeMap<String, SignedGovOp>,
    targets: Vec<String>,
}

impl Config {
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut op = None;
        let mut chain = BTreeMap::new();
        let mut targets = Vec::new();
        let mut rest = args.iter();
        while let Some(flag) = rest.next() {
            let value = rest
                .next()
                .ok_or_else(|| format!("`{flag}` needs a value\n{USAGE}"))?;
            match flag.as_str() {
                "--op" => op = Some(read_op(value)?),
                "--chain" => {
                    let text = fs::read_to_string(value)
                        .map_err(|e| format!("cannot read `{value}`: {e}"))?;
                    let ops: Vec<SignedGovOp> = serde_json::from_str(&text).map_err(|e| {
                        format!("`{value}` is not an array of signed governance operations: {e}")
                    })?;
                    chain.extend(ops.into_iter().map(|op| (op.hash().to_string(), op)));
                }
                "--target" => targets.push(value.clone()),
                other => return Err(format!("unexpected argument `{other}`\n{USAGE}")),
            }
        }
        let op = op.ok_or_else(|| format!("`--op` is required\n{USAGE}"))?;
        if targets.is_empty() {
            return Err(format!("at least one `--target` is required\n{USAGE}"));
        }
        Ok(Self { op, chain, targets })
    }
}

fn read_op(path: &str) -> Result<SignedGovOp, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("cannot read `{path}`: {e}"))?;
    serde_json::from_str(&text)
        .map_err(|e| format!("`{path}` is not a signed governance operation: {e}"))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// One line of output, written whole.
fn emit(line: &Value) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

/// How one attempt ended.
enum Ended {
    /// An HTTP answer: its status and its body as JSON (`Null` when not JSON).
    Answer(u16, Value),
    /// The attempt's 2 s ran out first.
    Timeout,
    /// The connection failed or closed before a whole answer.
    Error,
}

impl Ended {
    fn label(&self) -> &'static str {
        match self {
            Self::Answer(..) => "answer",
            Self::Timeout => "timeout",
            Self::Error => "error",
        }
    }
}

/// What the answer about the operation itself means for its target.
enum Verdict {
    Acknowledged,
    Failed,
    /// Parked at the target, waiting for these hashes.
    Parked(Vec<String>),
    /// Not an answer about the operation: try again on the schedule.
    Again,
}

fn verdict(ended: &Ended) -> Verdict {
    match ended {
        Ended::Timeout | Ended::Error => Verdict::Again,
        // The node did not take the submission in time, or is failing: no
        // answer about the operation, so the schedule applies.
        Ended::Answer(status, _) if *status >= 500 && *status != 501 => Verdict::Again,
        Ended::Answer(200, body) => {
            let result = &body["results"][0];
            let receipt = result["receipt"].as_str();
            let authorized = result["authority"].as_str() == Some("authorized");
            match receipt {
                Some("inserted" | "already_present") if authorized => Verdict::Acknowledged,
                Some("parked") => Verdict::Parked(
                    result["missing"]
                        .as_array()
                        .map(|missing| {
                            missing
                                .iter()
                                .filter_map(|hash| hash.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default(),
                ),
                _ => Verdict::Failed,
            }
        }
        Ended::Answer(..) => Verdict::Failed,
    }
}

/// Submit to one target until it is settled; `true` when acknowledged.
fn settle(config: &Config, target: &str) -> bool {
    let endpoint = Endpoint::parse(target);
    let op_hash = config.op.hash().to_string();
    // What to post next is the last element: the operation, with any parents
    // it is waiting for stacked above it.
    let mut stack: Vec<&SignedGovOp> = vec![&config.op];
    let mut supplied: BTreeSet<String> = BTreeSet::new();
    let mut failures = 0usize;
    let mut attempts = 0u64;
    let mut first_attempt_ms = None;
    let acknowledged = loop {
        let Some(current) = stack.last().copied() else {
            stack.push(&config.op);
            continue;
        };
        let hash = current.hash().to_string();
        let start_ms = now_ms();
        let ended = match &endpoint {
            Ok(endpoint) => endpoint.post(current),
            Err(_) => Ended::Error,
        };
        let end_ms = now_ms();
        attempts += 1;
        first_attempt_ms.get_or_insert(start_ms);
        let mut line = json!({
            "event": "attempt", "target": target, "op": hash,
            "start_ms": start_ms, "end_ms": end_ms, "result": ended.label(),
        });
        if let Ended::Answer(status, body) = &ended {
            let result = &body["results"][0];
            line["status"] = json!(status);
            for field in ["receipt", "authority"] {
                if let Some(value) = result.get(field).filter(|v| !v.is_null()) {
                    line[field] = value.clone();
                }
            }
        }
        emit(&line);

        let verdict = verdict(&ended);
        if matches!(verdict, Verdict::Again) {
            thread::sleep(Duration::from_millis(
                SCHEDULE_MS[failures.min(SCHEDULE_MS.len() - 1)],
            ));
            failures += 1;
            continue;
        }
        failures = 0;
        if hash != op_hash {
            // A parent's answer: it is posted, whatever it says; a parent that
            // is itself parked is posted again after its own parents.
            stack.pop();
            if let Verdict::Parked(missing) = verdict {
                let fresh = parents(config, &missing, &mut supplied);
                if !fresh.is_empty() {
                    stack.push(current);
                    stack.extend(fresh);
                }
            }
            continue;
        }
        match verdict {
            Verdict::Acknowledged => break true,
            Verdict::Failed => break false,
            Verdict::Parked(missing) => {
                let fresh = parents(config, &missing, &mut supplied);
                if fresh.is_empty() {
                    // Every parent the chain holds was posted, or the chain
                    // holds none: the target asks its peers itself, so wait on
                    // the schedule and post again.
                    thread::sleep(Duration::from_millis(SCHEDULE_MS[SCHEDULE_MS.len() - 1]));
                } else {
                    stack.extend(fresh);
                }
            }
            Verdict::Again => {}
        }
    };
    emit(&json!({
        "event": "done", "target": target,
        "outcome": if acknowledged { "acknowledged" } else { "failed" },
        "attempts": attempts,
        "first_attempt_ms": first_attempt_ms,
        "done_ms": now_ms(),
    }));
    acknowledged
}

/// The parents named `missing` that the chain holds and have not been posted
/// to this target yet, marked as posted.
fn parents<'a>(
    config: &'a Config,
    missing: &[String],
    supplied: &mut BTreeSet<String>,
) -> Vec<&'a SignedGovOp> {
    missing
        .iter()
        .filter_map(|hash| config.chain.get(hash))
        .filter(|op| supplied.insert(op.hash().to_string()))
        .collect()
}

/// Where a target's governance route is.
struct Endpoint {
    host: String,
    addr: SocketAddr,
    path: String,
}

impl Endpoint {
    /// `http://host[:port][/prefix]`.
    fn parse(url: &str) -> Result<Self, String> {
        let rest = url
            .strip_prefix("http://")
            .ok_or_else(|| format!("`{url}` is not an http:// URL"))?;
        let (authority, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        let host = if authority.contains(':') {
            authority.to_owned()
        } else {
            format!("{authority}:80")
        };
        let addr = host
            .to_socket_addrs()
            .map_err(|e| format!("`{url}`: {e}"))?
            .next()
            .ok_or_else(|| format!("`{url}` resolves to no address"))?;
        let prefix = prefix.trim_end_matches('/');
        let path = if prefix.is_empty() {
            "/api/governance".to_owned()
        } else {
            format!("/{prefix}/api/governance")
        };
        Ok(Self {
            host: authority.to_owned(),
            addr,
            path,
        })
    }

    /// One attempt, bounded by [`ATTEMPT_TIMEOUT`] as a whole.
    fn post(&self, op: &SignedGovOp) -> Ended {
        let deadline = Instant::now() + ATTEMPT_TIMEOUT;
        let body = json!({ "ops": [op] }).to_string();
        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.path,
            self.host,
            body.len()
        );
        let left = |deadline: Instant| {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
        };
        let Some(remaining) = left(deadline) else {
            return Ended::Timeout;
        };
        let mut stream = match TcpStream::connect_timeout(&self.addr, remaining) {
            Ok(stream) => stream,
            Err(e) if is_timeout(e.kind()) => return Ended::Timeout,
            Err(_) => return Ended::Error,
        };
        let Some(remaining) = left(deadline) else {
            return Ended::Timeout;
        };
        if stream.set_write_timeout(Some(remaining)).is_err() {
            return Ended::Error;
        }
        match stream.write_all(request.as_bytes()) {
            Ok(()) => {}
            Err(e) if is_timeout(e.kind()) => return Ended::Timeout,
            Err(_) => return Ended::Error,
        }
        let mut received = Vec::new();
        let mut buf = [0u8; 8192];
        loop {
            if let Some(answer) = parse_answer(&received) {
                return answer;
            }
            let Some(remaining) = left(deadline) else {
                return Ended::Timeout;
            };
            if stream.set_read_timeout(Some(remaining)).is_err() {
                return Ended::Error;
            }
            match stream.read(&mut buf) {
                Ok(0) => return parse_answer_at_end(&received),
                Ok(n) => received.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if is_timeout(e.kind()) => return Ended::Timeout,
                Err(_) => return Ended::Error,
            }
        }
    }
}

fn is_timeout(kind: ErrorKind) -> bool {
    matches!(kind, ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// The status line and headers of a response, once they are all in, with
/// the offset of the body.
fn head(received: &[u8]) -> Option<(u16, Option<usize>, usize)> {
    let end = received.windows(4).position(|w| w == b"\r\n\r\n")? + 4;
    let text = String::from_utf8_lossy(&received[..end]);
    let mut lines = text.lines();
    let status = lines
        .next()?
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let length = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse().ok())
            .flatten()
    });
    Some((status, length, end))
}

/// A whole answer with a declared length, as soon as it is in.
fn parse_answer(received: &[u8]) -> Option<Ended> {
    let (status, length, start) = head(received)?;
    let length = length?;
    let body = received.get(start..start + length)?;
    Some(Ended::Answer(
        status,
        serde_json::from_slice(body).unwrap_or(Value::Null),
    ))
}

/// The answer once the server closed: whole when its headers are in and its
/// body is as long as it said, or ran to the close when it said nothing.
fn parse_answer_at_end(received: &[u8]) -> Ended {
    match head(received) {
        Some((status, None, start)) => Ended::Answer(
            status,
            serde_json::from_slice(&received[start..]).unwrap_or(Value::Null),
        ),
        Some(_) => parse_answer(received).unwrap_or(Ended::Error),
        None => Ended::Error,
    }
}
