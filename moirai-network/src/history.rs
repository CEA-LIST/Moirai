//! Receiver-attested, from-creation history (note 28, format 1).

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use moirai_governance::{ModelSigner, ReplicaKeypair, SharedPlane};
use moirai_protocol::{
    event::Event,
    governance::hash::Hash,
    governance::signature::{Attestation, Authorship, EventAuthenticator, EventSignature},
    log_id::LogId,
    replica::DeliveryObserver,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

const RECORD: &[u8] = b"cea-crdt/detune-history-record\n";
const CHAIN: &[u8] = b"cea-crdt/detune-history-chain\n";
const CHECKPOINT: &[u8] = b"cea-crdt/detune-history-checkpoint\n";

#[derive(Clone, Copy, Debug)]
pub enum Issue {
    Remote,
    Local,
}

#[derive(Clone, Copy, Debug)]
pub enum Admission {
    GateAdmit,
    LocalUngated,
    FenceAdmit,
}

#[derive(Debug)]
pub struct Entry {
    pub issue: Issue,
    pub admission: Admission,
    pub author: [u8; 32],
    pub signature: [u8; 64],
    pub preimage: Vec<u8>,
    pub receiver_heads: Vec<[u8; 32]>,
}

pub struct CheckpointContext {
    pub frontier: Vec<([u8; 32], u64)>,
    pub version_digest: [u8; 32],
    pub rules_digest: [u8; 32],
    pub session: [u8; 32],
    pub gov_heads: Vec<[u8; 32]>,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
fn hex(bytes: &[u8]) -> String {
    crate::version::hex(bytes)
}
fn count(out: &mut Vec<u8>, n: usize) -> io::Result<()> {
    out.extend_from_slice(
        &u32::try_from(n)
            .map_err(|_| invalid("length exceeds u32"))?
            .to_be_bytes(),
    );
    Ok(())
}
fn bytes(out: &mut Vec<u8>, value: &[u8]) -> io::Result<()> {
    count(out, value.len())?;
    out.extend_from_slice(value);
    Ok(())
}
fn hashes(out: &mut Vec<u8>, values: &[[u8; 32]]) -> io::Result<()> {
    let mut values = values.to_vec();
    values.sort_unstable();
    values.dedup();
    count(out, values.len())?;
    for value in values {
        out.extend_from_slice(&value);
    }
    Ok(())
}

pub fn record_bytes(log_id: &str, index: u64, entry: &Entry) -> io::Result<Vec<u8>> {
    if index == 0 || entry.receiver_heads.is_empty() {
        return Err(invalid("empty record index or receiver heads"));
    }
    let mut out = RECORD.to_vec();
    out.push(1);
    bytes(&mut out, log_id.as_bytes())?;
    out.extend_from_slice(&index.to_be_bytes());
    out.push(match entry.issue {
        Issue::Remote => 1,
        Issue::Local => 2,
    });
    out.push(match entry.admission {
        Admission::GateAdmit => 1,
        Admission::LocalUngated => 2,
        Admission::FenceAdmit => 3,
    });
    out.extend_from_slice(&entry.author);
    out.extend_from_slice(&entry.signature);
    bytes(&mut out, &entry.preimage)?;
    out.extend_from_slice(&sha(&entry.preimage));
    hashes(&mut out, &entry.receiver_heads)?;
    Ok(out)
}

pub fn chain_start(log_id: &str, recorder: &[u8; 32]) -> [u8; 32] {
    let mut out = CHAIN.to_vec();
    out.extend_from_slice(&[1, 0]);
    bytes(&mut out, log_id.as_bytes()).expect("log id fits u32");
    out.extend_from_slice(recorder);
    sha(&out)
}

// Declaration order is the frozen, alphabetical JSON key order, independent
// of serde_json's map-order features elsewhere in the workspace.
#[derive(Serialize)]
struct Line<'a> {
    admission: &'static str,
    author: String,
    index: u64,
    issue: &'static str,
    link: String,
    log_id: &'a str,
    op_digest: String,
    preimage: String,
    receiver_heads: Vec<String>,
    signature: String,
}

#[derive(Debug)]
pub struct HistoryWriter {
    dir: PathBuf,
    log_id: String,
    recorder: ReplicaKeypair,
    records: File,
    last: u64,
    head: [u8; 32],
    covered: u64,
    uncovered_since: Option<Instant>,
    broken: bool,
}

impl HistoryWriter {
    pub fn create(dir: &Path, log_id: &str, recorder: ReplicaKeypair) -> io::Result<Self> {
        if dir.exists() && fs::read_dir(dir)?.next().is_some() {
            return Err(invalid("history directory is not empty"));
        }
        fs::create_dir_all(dir)?;
        let records = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.join("records.jsonl"))?;
        Ok(Self {
            dir: dir.to_owned(),
            log_id: log_id.to_owned(),
            head: chain_start(log_id, recorder.public().as_bytes()),
            recorder,
            records,
            last: 0,
            covered: 0,
            uncovered_since: None,
            broken: false,
        })
    }

    pub fn capture(&mut self, mut entry: Entry, at_deliver: &[u8]) -> io::Result<Option<u64>> {
        if self.broken {
            return Ok(None);
        }
        let result = (|| {
            let index = self
                .last
                .checked_add(1)
                .ok_or_else(|| invalid("history index overflow"))?;
            // Compare BEFORE building or appending a record. The evidence is
            // the attested bytes, never the different encoding at delivery.
            if entry.preimage != at_deliver {
                self.broken = true;
                self.write_new(&format!("capture-mismatch-{index}.bin"), &entry.preimage)?;
                return Ok(None);
            }
            entry.receiver_heads.sort_unstable();
            entry.receiver_heads.dedup();
            let record = record_bytes(&self.log_id, index, &entry)?;
            let mut chain = CHAIN.to_vec();
            chain.extend_from_slice(&[1, 1]);
            chain.extend_from_slice(&self.head);
            chain.extend_from_slice(&record);
            let head = sha(&chain);
            let line = Line {
                admission: match entry.admission {
                    Admission::GateAdmit => "gate-admit",
                    Admission::LocalUngated => "local-ungated",
                    Admission::FenceAdmit => "fence-admit",
                },
                author: hex(&entry.author),
                index,
                issue: match entry.issue {
                    Issue::Remote => "remote",
                    Issue::Local => "local",
                },
                link: hex(&head),
                log_id: &self.log_id,
                op_digest: hex(&sha(&entry.preimage)),
                preimage: STANDARD.encode(&entry.preimage),
                receiver_heads: entry.receiver_heads.iter().map(|h| hex(h)).collect(),
                signature: hex(&entry.signature),
            };
            let mut line = serde_json::to_vec(&line)?;
            line.push(b'\n');
            self.records.write_all(&line)?;
            self.records.flush()?;
            self.last = index;
            self.head = head;
            self.uncovered_since.get_or_insert_with(Instant::now);
            Ok(Some(index))
        })();
        if result.is_err() {
            self.broken = true;
        }
        result
    }

    pub fn is_broken(&self) -> bool {
        self.broken
    }

    pub(crate) fn due(&self) -> bool {
        !self.broken
            && self.last > self.covered
            && (self.last - self.covered >= 64
                || self
                    .uncovered_since
                    .is_some_and(|t| t.elapsed() >= Duration::from_secs(10)))
    }

    pub fn checkpoint(&mut self, context: &CheckpointContext) -> io::Result<Option<u64>> {
        if self.broken || self.last == 0 || self.last == self.covered {
            return Ok(None);
        }
        let result = (|| {
            if context.gov_heads.is_empty() {
                return Err(invalid("checkpoint has no governance heads"));
            }
            let mut out = CHECKPOINT.to_vec();
            out.push(1);
            bytes(&mut out, self.log_id.as_bytes())?;
            out.extend_from_slice(self.recorder.public().as_bytes());
            out.extend_from_slice(&self.last.to_be_bytes());
            out.extend_from_slice(&self.head);
            let mut frontier: Vec<_> = context
                .frontier
                .iter()
                .copied()
                .filter(|(_, n)| *n > 0)
                .collect();
            frontier.sort_unstable();
            if frontier.windows(2).any(|w| w[0].0 == w[1].0) {
                return Err(invalid("duplicate frontier key"));
            }
            count(&mut out, frontier.len())?;
            for (key, n) in frontier {
                out.extend_from_slice(&key);
                out.extend_from_slice(&n.to_be_bytes());
            }
            out.extend_from_slice(&context.version_digest);
            out.extend_from_slice(&context.rules_digest);
            out.extend_from_slice(&context.session);
            hashes(&mut out, &context.gov_heads)?;
            let sig = self.recorder.sign(&out).to_bytes();
            self.write_new(&format!("checkpoint-{}.bin", self.last), &out)?;
            self.write_new(&format!("checkpoint-{}.sig", self.last), &sig)?;
            self.covered = self.last;
            self.uncovered_since = None;
            Ok(Some(self.last))
        })();
        if result.is_err() {
            self.broken = true;
        }
        result
    }

    fn write_new(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.dir.join(name))?;
        file.write_all(bytes)?;
        file.flush()
    }

    pub(crate) fn stop(&mut self) {
        self.broken = true;
    }
}

/// Destination-bound v2 preimage. Each version uses ITS OWN resolver: after
/// internalization the event's columns are in local, rather than wire, order.
pub(crate) fn model_preimage<O: Serialize>(
    log_id: &LogId,
    event: &Event<O>,
) -> io::Result<Vec<u8>> {
    let mut out = b"moirai/model/v2\0".to_vec();
    out.push(1);
    bytes(&mut out, log_id.as_str().as_bytes())?;
    let origin = event
        .id()
        .resolver()
        .resolve(event.id().idx())
        .ok_or_else(|| invalid("unresolved origin"))?;
    bytes(&mut out, origin.as_bytes())?;
    out.extend_from_slice(&(event.id().seq() as u64).to_be_bytes());
    out.extend_from_slice(&(event.lamport().val() as u64).to_be_bytes());
    let version = event.version();
    let mut entries = Vec::new();
    for (idx, n) in version.iter().filter(|(_, n)| *n > 0) {
        let id = version
            .resolver()
            .resolve(idx)
            .ok_or_else(|| invalid("unresolved version column"))?;
        entries.push((id, n));
    }
    entries.sort_unstable();
    count(&mut out, entries.len())?;
    for (id, n) in entries {
        bytes(&mut out, id.as_bytes())?;
        out.extend_from_slice(&(n as u64).to_be_bytes());
    }
    hashes(
        &mut out,
        &event
            .gref()
            .heads()
            .iter()
            .map(|h| *h.as_bytes())
            .collect::<Vec<_>>(),
    )?;
    hashes(
        &mut out,
        &event
            .predecessors()
            .iter()
            .map(|h| *h.as_bytes())
            .collect::<Vec<_>>(),
    )?;
    bytes(&mut out, &serde_json::to_vec(event.op())?)?;
    Ok(out)
}

/// The normal signer, with retention of the bytes at the attestation boundary
/// enabled only for logs that have a history writer.
#[derive(Debug)]
pub(crate) struct CapturingSigner(pub ModelSigner);
impl<O: Serialize> EventAuthenticator<O> for CapturingSigner {
    fn sign(&self, e: &Event<O>) -> Option<EventSignature> {
        self.0.sign(e)
    }
    fn authorship(&self, e: &Event<O>) -> Authorship {
        self.0.authorship(e)
    }
    fn digest(&self, e: &Event<O>) -> Option<Hash> {
        self.0.digest(e)
    }
    fn attest(&self, e: &Event<O>) -> Attestation {
        self.0.attest(e)
    }
    fn attest_batch(&self, e: &[Event<O>]) -> Vec<Attestation> {
        self.0.attest_batch(e)
    }
    fn sign_for(&self, id: &LogId, e: &Event<O>) -> Option<EventSignature> {
        self.0.sign_for(id, e)
    }
    fn digest_for(&self, id: &LogId, e: &Event<O>) -> Option<Hash> {
        self.0.digest_for(id, e)
    }
    fn attest_for(&self, id: &LogId, e: &Event<O>) -> Attestation {
        self.0.attest_for(id, e)
    }
    fn attest_batch_for(&self, id: &LogId, e: &[Event<O>]) -> Vec<Attestation> {
        self.0.attest_batch_for(id, e)
    }
    fn capture_preimage_for(&self, id: &LogId, e: &Event<O>) -> Option<Vec<u8>> {
        model_preimage(id, e).ok()
    }
}

#[derive(Debug)]
pub(crate) struct CaptureObserver {
    pub writer: Arc<Mutex<HistoryWriter>>,
    pub plane: SharedPlane,
    pub log_id: LogId,
}
impl<O: Serialize> DeliveryObserver<O> for CaptureObserver {
    fn before_effect(&mut self, event: &Event<O>) {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        if writer.is_broken() {
            return;
        }
        let (Some(signature), Some(preimage)) = (event.signature(), event.attested_preimage())
        else {
            writer.stop();
            eprintln!("history {}: missing delivery attestation", self.log_id);
            return;
        };
        let local = signature.author() == writer.recorder.public().as_bytes();
        let heads = if local {
            event.gref().clone()
        } else {
            self.plane.gref()
        };
        let entry = Entry {
            issue: if local { Issue::Local } else { Issue::Remote },
            admission: if local {
                Admission::LocalUngated
            } else {
                Admission::GateAdmit
            },
            author: *signature.author(),
            signature: *signature.bytes(),
            preimage: preimage.to_vec(),
            receiver_heads: heads.heads().iter().map(|h| *h.as_bytes()).collect(),
        };
        let at_deliver = model_preimage(&self.log_id, event).unwrap_or_default();
        if let Err(error) = writer.capture(entry, &at_deliver) {
            eprintln!("history {}: capture failed: {error}", self.log_id);
        }
    }
}
