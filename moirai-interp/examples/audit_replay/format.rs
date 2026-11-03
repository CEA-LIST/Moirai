//! Strict readers for note 28's frozen history format and v2 signing bytes.

use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};

pub type Bytes32 = [u8; 32];
type Parsed<T> = Result<T, ()>;
const CHECKPOINT: &[u8] = b"cea-crdt/detune-history-checkpoint\n";
const RECORD: &[u8] = b"cea-crdt/detune-history-record\n";
const MODEL: &[u8] = b"moirai/model/v2\0";
const CHAIN: &[u8] = b"cea-crdt/detune-history-chain\n";

pub fn sha(bytes: &[u8]) -> Bytes32 {
    Sha256::digest(bytes).into()
}

pub fn unhex<const N: usize>(text: &str) -> Parsed<[u8; N]> {
    if text.len() != N * 2 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(());
    }
    let mut out = [0; N];
    for (byte, pair) in out.iter_mut().zip(text.as_bytes().chunks_exact(2)) {
        let digit = |b: u8| (b as char).to_digit(16).ok_or(());
        *byte = ((digit(pair[0])? << 4) | digit(pair[1])?) as u8;
    }
    Ok(out)
}

fn ascending<T: Ord>(items: &[T]) -> bool {
    items.windows(2).all(|w| w[0] < w[1])
}

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Parsed<&'a [u8]> {
        let out = self.0.get(..n).ok_or(())?;
        self.0 = &self.0[n..];
        Ok(out)
    }
    fn fixed<const N: usize>(&mut self) -> Parsed<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| ())
    }
    fn u32(&mut self) -> Parsed<usize> {
        usize::try_from(u32::from_be_bytes(self.fixed()?)).map_err(|_| ())
    }
    fn u64(&mut self) -> Parsed<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }
    fn bytes(&mut self) -> Parsed<&'a [u8]> {
        let n = self.u32()?;
        self.take(n)
    }
    fn text(&mut self) -> Parsed<String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| ())
    }
    fn tag(&mut self, tag: &[u8]) -> Parsed<()> {
        if self.take(tag.len())? != tag || self.take(1)? != [1] {
            return Err(());
        }
        Ok(())
    }
    fn hashes(&mut self, nonempty: bool) -> Parsed<Vec<Bytes32>> {
        let n = self.u32()?;
        let raw = self.take(n.checked_mul(32).ok_or(())?)?;
        let hashes: Vec<Bytes32> = raw
            .chunks_exact(32)
            .map(|h| h.try_into().map_err(|_| ()))
            .collect::<Parsed<_>>()?;
        if !ascending(&hashes) || (nonempty && hashes.is_empty()) {
            return Err(());
        }
        Ok(hashes)
    }
    fn end(self) -> Parsed<()> {
        if self.0.is_empty() { Ok(()) } else { Err(()) }
    }
}

pub struct Checkpoint {
    pub log_id: String,
    pub recorder: Bytes32,
    pub last: u64,
    pub head: Bytes32,
    pub frontier: Vec<(Bytes32, u64)>,
    pub version_digest: Bytes32,
    pub rules_digest: Bytes32,
    pub session: Bytes32,
    pub gov_heads: Vec<Bytes32>,
}
impl Checkpoint {
    pub fn parse(bytes: &[u8]) -> Parsed<Self> {
        let mut r = Reader(bytes);
        r.tag(CHECKPOINT)?;
        let log_id = r.text()?;
        let recorder = r.fixed()?;
        let last = r.u64()?;
        let head = r.fixed()?;
        let n = r.u32()?;
        // Check the encoded size before allocating, including on hostile counts.
        let mut f = Reader(r.take(n.checked_mul(40).ok_or(())?)?);
        let mut frontier = Vec::new();
        for _ in 0..n {
            let key = f.fixed()?;
            let count = f.u64()?;
            if count == 0 {
                return Err(());
            }
            frontier.push((key, count));
        }
        if !frontier.windows(2).all(|w| w[0].0 < w[1].0) {
            return Err(());
        }
        let out = Self {
            log_id,
            recorder,
            last,
            head,
            frontier,
            version_digest: r.fixed()?,
            rules_digest: r.fixed()?,
            session: r.fixed()?,
            gov_heads: r.hashes(true)?,
        };
        r.end()?;
        Ok(out)
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Issue {
    Remote,
    Local,
}
#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum Admission {
    GateAdmit,
    LocalUngated,
    FenceAdmit,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    admission: Admission,
    author: String,
    index: u64,
    issue: Issue,
    link: String,
    log_id: String,
    op_digest: String,
    preimage: String,
    receiver_heads: Vec<String>,
    signature: String,
}
pub struct Record {
    pub issue: Issue,
    pub admission: Admission,
    pub author: Bytes32,
    pub index: u64,
    pub link: Bytes32,
    pub log_id: String,
    pub op_digest: Bytes32,
    pub preimage: Vec<u8>,
    pub receiver_heads: Vec<Bytes32>,
    pub signature: [u8; 64],
}
impl Record {
    pub fn parse(line: &[u8]) -> Parsed<Self> {
        let text = line.strip_suffix(b"\n").ok_or(())?;
        let v: Line = serde_json::from_slice(text).map_err(|_| ())?;
        let preimage = STANDARD.decode(&v.preimage).map_err(|_| ())?;
        if STANDARD.encode(&preimage) != v.preimage {
            return Err(());
        }
        let receiver_heads: Vec<Bytes32> = v
            .receiver_heads
            .iter()
            .map(|h| unhex(h))
            .collect::<Parsed<_>>()?;
        if receiver_heads.is_empty() || !ascending(&receiver_heads) {
            return Err(());
        }
        Ok(Self {
            issue: v.issue,
            admission: v.admission,
            author: unhex(&v.author)?,
            index: v.index,
            link: unhex(&v.link)?,
            log_id: v.log_id,
            op_digest: unhex(&v.op_digest)?,
            preimage,
            receiver_heads,
            signature: unhex(&v.signature)?,
        })
    }

    pub fn next_link(&self, previous: &Bytes32) -> Parsed<Bytes32> {
        fn bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Parsed<()> {
            out.extend_from_slice(&u32::try_from(bytes.len()).map_err(|_| ())?.to_be_bytes());
            out.extend_from_slice(bytes);
            Ok(())
        }
        let mut out = CHAIN.to_vec();
        out.extend_from_slice(&[1, 1]);
        out.extend_from_slice(previous);
        out.extend_from_slice(RECORD);
        out.push(1);
        bytes(&mut out, self.log_id.as_bytes())?;
        out.extend_from_slice(&self.index.to_be_bytes());
        out.push(match self.issue {
            Issue::Remote => 1,
            Issue::Local => 2,
        });
        out.push(match self.admission {
            Admission::GateAdmit => 1,
            Admission::LocalUngated => 2,
            Admission::FenceAdmit => 3,
        });
        out.extend_from_slice(&self.author);
        out.extend_from_slice(&self.signature);
        bytes(&mut out, &self.preimage)?;
        // Hash the recorded digest here. Its equality to SHA-256(preimage)
        // is a later, separate check (step 9), after the chain (step 8).
        out.extend_from_slice(&self.op_digest);
        out.extend_from_slice(
            &u32::try_from(self.receiver_heads.len())
                .map_err(|_| ())?
                .to_be_bytes(),
        );
        for head in &self.receiver_heads {
            out.extend_from_slice(head);
        }
        Ok(sha(&out))
    }
}

pub struct Preimage {
    pub log_id: String,
    pub origin: String,
    pub sequence: u64,
    pub lamport: u64,
    pub version: BTreeMap<String, u64>,
    pub gref: Vec<Bytes32>,
    pub predecessors: Vec<Bytes32>,
    pub op: Vec<u8>,
}
impl Preimage {
    pub fn parse(bytes: &[u8]) -> Parsed<Self> {
        let mut r = Reader(bytes);
        r.tag(MODEL)?;
        let log_id = r.text()?;
        let origin = r.text()?;
        let sequence = r.u64()?;
        let lamport = r.u64()?;
        let n = r.u32()?;
        let mut version = BTreeMap::new();
        for _ in 0..n {
            let id = r.text()?;
            let count = r.u64()?;
            if count == 0
                || version
                    .last_key_value()
                    .is_some_and(|(last, _)| last >= &id)
            {
                return Err(());
            }
            version.insert(id, count);
        }
        let out = Self {
            log_id,
            origin,
            sequence,
            lamport,
            version,
            gref: r.hashes(false)?,
            predecessors: r.hashes(false)?,
            op: r.bytes()?.to_vec(),
        };
        r.end()?;
        Ok(out)
    }
}
