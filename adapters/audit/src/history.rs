//! The signed history of one log, note 28's format 1 (GV.17): one line per record, chained by
//! hashes, and checkpoints over the lines signed by the recorder.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File, OpenOptions, Permissions},
    io::{self, BufRead, BufReader, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use moirai_governance::{PublicKey, ReplicaKeypair, Signature};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::version::hex;

const RECORD: &[u8] = b"cea-crdt/detune-history-record\n";
const CHAIN: &[u8] = b"cea-crdt/detune-history-chain\n";
pub const CHECKPOINT: &[u8] = b"cea-crdt/detune-history-checkpoint\n";

/// The file of the lines.
pub const RECORDS: &str = "records.jsonl";

/// Who made an operation: another replica, or the recorder.
#[derive(Clone, Copy, Debug)]
pub enum Issue {
    Remote,
    Local,
}

/// How an operation came in.
#[derive(Clone, Copy, Debug)]
pub enum Admission {
    GateAdmit,
    LocalUngated,
    FenceAdmit,
}

/// What a record says of one operation.
#[derive(Clone, Debug)]
pub struct Entry {
    pub issue: Issue,
    pub admission: Admission,
    pub author: [u8; 32],
    pub signature: [u8; 64],
    /// The bytes the author signed.
    pub preimage: Vec<u8>,
    /// The recorder's governance heads when it took the operation.
    pub receiver_heads: Vec<[u8; 32]>,
}

impl Entry {
    fn verifies(&self) -> bool {
        PublicKey::from_bytes(&self.author, "history record").is_ok_and(|key| {
            let signature = Signature::from_bytes(&self.signature);
            key.verify(&self.preimage, &signature)
        })
    }
}

/// The state a checkpoint describes.
#[derive(Clone, Debug)]
pub struct CheckpointContext {
    pub frontier: Vec<([u8; 32], u64)>,
    pub version_digest: [u8; 32],
    pub rules_digest: [u8; 32],
    pub session: [u8; 32],
    pub gov_heads: Vec<[u8; 32]>,
}

fn invalid(why: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why.into())
}

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn count(out: &mut Vec<u8>, n: usize) -> io::Result<()> {
    let n = u32::try_from(n).map_err(|_| invalid("a length exceeds u32"))?;
    out.extend_from_slice(&n.to_be_bytes());
    Ok(())
}

fn bytes(out: &mut Vec<u8>, value: &[u8]) -> io::Result<()> {
    count(out, value.len())?;
    out.extend_from_slice(value);
    Ok(())
}

fn sorted(set: &[[u8; 32]]) -> Vec<[u8; 32]> {
    let mut set = set.to_vec();
    set.sort_unstable();
    set.dedup();
    set
}

fn hashes(out: &mut Vec<u8>, set: &[[u8; 32]]) -> io::Result<()> {
    let set = sorted(set);
    count(out, set.len())?;
    out.extend(set.iter().flatten());
    Ok(())
}

/// The bytes of record `index` (from 1) of a log.
pub fn record_bytes(log_id: &str, index: u64, entry: &Entry) -> io::Result<Vec<u8>> {
    if index == 0 || entry.receiver_heads.is_empty() {
        return Err(invalid("a record without a number or governance heads"));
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

/// The link the first record follows.
pub fn chain_start(log_id: &str, recorder: &[u8; 32]) -> [u8; 32] {
    let mut out = CHAIN.to_vec();
    out.extend_from_slice(&[1, 0]);
    bytes(&mut out, log_id.as_bytes()).expect("a log id fits u32");
    out.extend_from_slice(recorder);
    sha(&out)
}

/// The line of record `index`, with its line feed, and its link; `previous` is the link before.
pub fn line(
    log_id: &str,
    index: u64,
    previous: &[u8; 32],
    entry: &Entry,
) -> io::Result<(Vec<u8>, [u8; 32])> {
    let mut chain = CHAIN.to_vec();
    chain.extend_from_slice(&[1, 1]);
    chain.extend_from_slice(previous);
    chain.extend_from_slice(&record_bytes(log_id, index, entry)?);
    let link = sha(&chain);
    let admission = match entry.admission {
        Admission::GateAdmit => "gate-admit",
        Admission::LocalUngated => "local-ungated",
        Admission::FenceAdmit => "fence-admit",
    };
    let issue = match entry.issue {
        Issue::Remote => "remote",
        Issue::Local => "local",
    };
    let heads: Vec<String> = sorted(&entry.receiver_heads)
        .iter()
        .map(|head| hex(head))
        .collect();
    // Written out: the format fixes the order of the keys, which serde_json's features may change.
    let text = format!(
        "{{\"admission\":\"{admission}\",\"author\":\"{}\",\"index\":{index},\"issue\":\"{issue}\",\
         \"link\":\"{}\",\"log_id\":{},\"op_digest\":\"{}\",\"preimage\":\"{}\",\
         \"receiver_heads\":{},\"signature\":\"{}\"}}\n",
        hex(&entry.author),
        hex(&link),
        Value::from(log_id),
        hex(&sha(&entry.preimage)),
        STANDARD.encode(&entry.preimage),
        json!(heads),
        hex(&entry.signature),
    );
    Ok((text.into_bytes(), link))
}

/// A checkpoint's bytes up to the link of the last record it covers.
fn checkpoint_start(
    log_id: &str,
    recorder: &[u8; 32],
    last: u64,
    head: &[u8; 32],
) -> io::Result<Vec<u8>> {
    let mut out = CHECKPOINT.to_vec();
    out.push(1);
    bytes(&mut out, log_id.as_bytes())?;
    out.extend_from_slice(recorder);
    out.extend_from_slice(&last.to_be_bytes());
    out.extend_from_slice(head);
    Ok(out)
}

/// The bytes of the checkpoint over the first `last` records, whose chain ends in `head`.
pub fn checkpoint_bytes(
    log_id: &str,
    recorder: &[u8; 32],
    last: u64,
    head: &[u8; 32],
    context: &CheckpointContext,
) -> io::Result<Vec<u8>> {
    if last == 0 || context.gov_heads.is_empty() {
        return Err(invalid("a checkpoint without records or governance heads"));
    }
    let mut out = checkpoint_start(log_id, recorder, last, head)?;
    let mut frontier = context.frontier.clone();
    frontier.retain(|(_, n)| *n > 0);
    frontier.sort_unstable();
    if frontier.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(invalid("a checkpoint with one key twice"));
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
    Ok(out)
}

/// A new file for its owner only, whatever the umask.
fn new_file(path: &Path) -> io::Result<File> {
    let mut new = OpenOptions::new();
    let file = new.write(true).create_new(true).mode(0o600).open(path)?;
    file.set_permissions(Permissions::from_mode(0o600))?;
    Ok(file)
}

/// A new file with these bytes, or none.
fn write_new(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = new_file(path)?;
    file.write_all(bytes).inspect_err(|_| {
        let _ = fs::remove_file(path);
    })
}

fn bin_of(dir: &Path, last: u64) -> PathBuf {
    dir.join(format!("checkpoint-{last}.bin"))
}

fn sig_of(dir: &Path, last: u64) -> PathBuf {
    dir.join(format!("checkpoint-{last}.sig"))
}

/// Writes one log's history. After one failure it writes nothing more.
#[derive(Debug)]
pub struct HistoryWriter {
    dir: PathBuf,
    log_id: String,
    recorder: [u8; 32],
    records: File,
    last: u64,
    head: [u8; 32],
    broken: bool,
}

impl HistoryWriter {
    /// Starts the history of a log in `dir`, which is made here.
    pub fn create(dir: &Path, log_id: &str, recorder: &[u8; 32]) -> io::Result<Self> {
        DirBuilder::new().mode(0o700).create(dir)?;
        fs::set_permissions(dir, Permissions::from_mode(0o700))?;
        Ok(Self {
            dir: dir.to_owned(),
            log_id: log_id.to_owned(),
            recorder: *recorder,
            records: new_file(&dir.join(RECORDS))?,
            last: 0,
            head: chain_start(log_id, recorder),
            broken: false,
        })
    }

    /// Writes the line of the next record and answers its number; `None` once broken. An entry
    /// whose signature does not verify breaks it, and its bytes are kept beside the lines.
    pub fn capture(&mut self, entry: &Entry) -> io::Result<Option<u64>> {
        if self.broken {
            return Ok(None);
        }
        let written = self.write_line(entry);
        self.broken = !matches!(written, Ok(Some(_)));
        written
    }

    fn write_line(&mut self, entry: &Entry) -> io::Result<Option<u64>> {
        let index = self.last + 1;
        if !entry.verifies() {
            let kept = self.dir.join(format!("capture-mismatch-{index}.bin"));
            write_new(&kept, &entry.preimage)?;
            return Ok(None);
        }
        let (text, head) = line(&self.log_id, index, &self.head, entry)?;
        self.records.write_all(&text)?;
        (self.last, self.head) = (index, head);
        Ok(Some(index))
    }

    /// Writes the checkpoint over the first `last` records, all of them written, and answers
    /// `last`; `None` once broken. The signature is written after what it signs.
    pub fn checkpoint(&mut self, last: u64, bin: &[u8], sig: &[u8; 64]) -> io::Result<Option<u64>> {
        if self.broken {
            return Ok(None);
        }
        let written = self.write_checkpoint(last, bin, sig);
        self.broken = written.is_err();
        written.map(|()| Some(last))
    }

    fn write_checkpoint(&self, last: u64, bin: &[u8], sig: &[u8; 64]) -> io::Result<()> {
        let start = checkpoint_start(&self.log_id, &self.recorder, last, &self.head)?;
        if last != self.last || !bin.starts_with(&start) {
            let written = self.last;
            return Err(invalid(format!(
                "checkpoint-{last} is not over the {written} records written"
            )));
        }
        let path = bin_of(&self.dir, last);
        write_new(&path, bin)?;
        write_new(&sig_of(&self.dir, last), sig).inspect_err(|_| {
            let _ = fs::remove_file(&path);
        })
    }

    pub fn is_broken(&self) -> bool {
        self.broken
    }
}

/// Completes the history that `key` wrote in `dir` from the `entries` of its log, all of them in
/// order: the missing lines, a torn last one, and the signature of a checkpoint
/// that fits them as far as [`sign`] can tell.
/// A line that is not its entry's is refused, and nothing is written from there on.
pub fn complete(
    dir: &Path,
    log_id: &str,
    key: &ReplicaKeypair,
    session: &[u8; 32],
    entries: impl IntoIterator<Item = io::Result<Entry>>,
) -> io::Result<()> {
    let recorder = *key.key().as_bytes();
    let path = dir.join(RECORDS);
    let mut records = OpenOptions::new();
    let mut records = records
        .read(true)
        .append(true)
        .create(true)
        .mode(0o600)
        .open(&path)?;
    records.set_permissions(Permissions::from_mode(0o600))?;
    let mut lines = BufReader::new(File::open(&path)?);
    let mut unsigned = unsigned(dir)?;
    let (mut index, mut head, mut at) = (0, chain_start(log_id, &recorder), 0);
    let mut counts: BTreeMap<[u8; 32], u64> = BTreeMap::new();
    let mut ended = false;
    for entry in entries {
        let entry = entry?;
        index += 1;
        let (text, link) = line(log_id, index, &head, &entry)?;
        let mut found = Vec::new();
        if !ended {
            lines.read_until(b'\n', &mut found)?;
        }
        if found != text {
            // Less of it, so up to the end of the file: a line's only line feed is its last byte.
            if !text.starts_with(&found) {
                return Err(invalid(format!("line {index} is not its row's")));
            }
            if !entry.verifies() {
                return Err(invalid(format!(
                    "line {index}: the signature of its row does not verify"
                )));
            }
            records.set_len(at)?;
            records.write_all(&text)?;
            ended = true;
        }
        at += text.len() as u64;
        head = link;
        *counts.entry(entry.author).or_default() += 1;
        if unsigned.remove(&index) {
            let frontier: Vec<([u8; 32], u64)> = counts.iter().map(|(k, n)| (*k, *n)).collect();
            sign(dir, log_id, key, session, (index, &head), frontier)?;
        }
    }
    if !ended && !lines.fill_buf()?.is_empty() {
        return Err(invalid(format!("line {} has no row", index + 1)));
    }
    match unsigned.first() {
        Some(last) => Err(invalid(format!("checkpoint-{last}.bin covers no row"))),
        None => Ok(()),
    }
}

/// The checkpoints without a whole signature.
fn unsigned(dir: &Path) -> io::Result<BTreeSet<u64>> {
    let mut found = BTreeSet::new();
    for file in fs::read_dir(dir)? {
        let name = file?.file_name();
        let number = name.to_str().and_then(|name| {
            let number = name.strip_prefix("checkpoint-")?.strip_suffix(".bin")?;
            number.parse().ok()
        });
        if let Some(last) = number
            && fs::metadata(sig_of(dir, last)).map_or(0, |sig| sig.len()) != 64
        {
            found.insert(last);
        }
    }
    Ok(found)
}

/// Signs the checkpoint over the first `last` records when its log, recorder, number, link,
/// `frontier` and session are theirs. Its version, rules and heads are signed as they are found:
/// making them again needs a replay. Only who can read the node's key can write in its directory.
fn sign(
    dir: &Path,
    log_id: &str,
    key: &ReplicaKeypair,
    session: &[u8; 32],
    (last, head): (u64, &[u8; 32]),
    frontier: Vec<([u8; 32], u64)>,
) -> io::Result<()> {
    let recorder = key.key();
    let (path, sig) = (bin_of(dir, last), sig_of(dir, last));
    let bin = fs::read(&path)?;
    // Past the frontier: three digests, then the heads, at least one, after their count.
    let start = checkpoint_start(log_id, recorder.as_bytes(), last, head)?.len();
    let digests = start + 4 + 40 * frontier.len();
    let heads = digests + 3 * 32 + 4;
    if bin.len() < heads + 32 {
        // Torn by a kill before it was signed: it says nothing.
        let _ = fs::remove_file(&sig);
        return fs::remove_file(&path);
    }
    let digest = |at: usize| -> [u8; 32] { bin[at..at + 32].try_into().expect("32 bytes") };
    let context = CheckpointContext {
        frontier,
        version_digest: digest(digests),
        rules_digest: digest(digests + 32),
        session: *session,
        gov_heads: bin[heads..]
            .chunks_exact(32)
            .map(|head| head.try_into().expect("32 bytes"))
            .collect(),
    };
    if checkpoint_bytes(log_id, recorder.as_bytes(), last, head, &context)? != bin {
        return Err(invalid(format!(
            "checkpoint-{last}.bin is not the one of record {last}"
        )));
    }
    // A torn signature, if any.
    let _ = fs::remove_file(&sig);
    write_new(&sig, &key.sign(&bin).to_bytes())
}
