//! The export of saved rows: for each captured log, its signed history (moirai_audit::history) in
//! a directory of its own. A line is written once its row is committed, and read back from there.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry as Slot;
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use moirai_audit::history::{Entry, HistoryWriter, RECORDS, complete, line};
use moirai_audit::version::is_model_id;
use moirai_governance::ReplicaKeypair;
use moirai_netstack_governed::OpRow;
use rusqlite::Connection;

use crate::{COLUMNS, Failure, Shared, op_row};

/// Makes the record of a saved operation from its row.
pub type Render = fn(&OpRow) -> Result<Entry, String>;

/// A checkpoint comes after so many records, or so long after the first one it covers.
const RECORDS_COVERED: u64 = 64;
const COVERED_WITHIN: Duration = Duration::from_secs(10);

/// Where the histories go, who records them, and how a row becomes a record.
#[derive(Clone)]
pub(crate) struct History {
    pub dir: PathBuf,
    pub recorder: [u8; 32],
    pub render: Render,
}

/// A captured log as its node counts it: its records and their last link.
pub(crate) struct Chain {
    pub last: u64,
    pub head: [u8; 32],
    /// The last record a checkpoint was made for, and when the first one after it was counted.
    pub covered: u64,
    pub since: Option<Instant>,
    /// Why its export has stopped.
    pub broken: Option<String>,
}

impl Chain {
    /// Counts one more record.
    pub fn add(&mut self, render: Render, op: &OpRow) -> Result<(), String> {
        let entry = render(op)?;
        let next = line(&op.log, self.last + 1, &self.head, &entry);
        self.head = next.map_err(|e| e.to_string())?.1;
        self.last += 1;
        self.since.get_or_insert_with(Instant::now);
        Ok(())
    }

    pub fn due(&self, all: bool) -> bool {
        let open = self.last - self.covered;
        let late = |since: Instant| since.elapsed() >= COVERED_WITHIN;
        self.broken.is_none()
            && open > 0
            && (all || open >= RECORDS_COVERED || self.since.is_some_and(late))
    }
}

/// A signed checkpoint, to be written once its last record is.
pub(crate) struct Checkpoint {
    pub log: String,
    pub last: u64,
    pub bin: Vec<u8>,
    pub sig: [u8; 64],
}

/// What the writer thread has exported.
#[derive(Default)]
pub(crate) struct Export {
    /// Each log's files, and its last line.
    logs: BTreeMap<String, (HistoryWriter, u64)>,
    /// The checkpoints not written yet, by log and last record.
    waiting: BTreeMap<(String, u64), Checkpoint>,
    /// The last row read back.
    row: u64,
}

impl Export {
    /// Writes the lines of the rows committed since the last call, and the checkpoints they let go.
    pub fn pass(&mut self, file: &Connection, shared: &Shared, made: Vec<Checkpoint>) {
        let state = shared.lock();
        let Some(history) = state.history.clone() else {
            return;
        };
        let whole = state.captured.iter().filter(|(_, c)| c.broken.is_none());
        let mut whole: Vec<String> = whole.map(|(log, _)| log.clone()).collect();
        drop(state);
        let made = made.into_iter().map(|c| ((c.log.clone(), c.last), c));
        self.waiting.extend(made);
        let stop = |whole: &mut Vec<String>, log: &str, why: String| {
            whole.retain(|other| other != log);
            shared.break_off(log, &why);
        };
        for log in whole.clone() {
            if let Err(why) = self.checkpoint(&log) {
                stop(&mut whole, &log, why);
            }
        }
        let read = self.each_row(file, |export, op| {
            if whole.contains(&op.log)
                && let Err(why) = export.write(&history, &op)
            {
                stop(&mut whole, &op.log, why);
            }
        });
        if let Err(e) = read {
            for log in whole.clone() {
                stop(&mut whole, &log, format!("the saved rows do not read: {e}"));
            }
        }
    }

    fn each_row(
        &mut self,
        file: &Connection,
        mut each: impl FnMut(&mut Self, OpRow),
    ) -> rusqlite::Result<()> {
        let sql = format!("SELECT {COLUMNS} FROM entries WHERE kind = 'op' AND n > ?1 ORDER BY n");
        let mut all = file.prepare_cached(&sql)?;
        let mut rows = all.query([self.row as i64])?;
        while let Some(row) = rows.next()? {
            self.row = row.get::<_, i64>(0)? as u64;
            each(self, op_row(row)?);
        }
        Ok(())
    }

    /// Writes one line, and the checkpoint that ends there.
    fn write(&mut self, history: &History, op: &OpRow) -> Result<(), String> {
        let entry = (history.render)(op)?;
        let (writer, last) = match self.logs.entry(op.log.clone()) {
            Slot::Occupied(log) => log.into_mut(),
            Slot::Vacant(log) => {
                let dir = history.dir.join(&op.log);
                let writer = HistoryWriter::create(&dir, &op.log, &history.recorder);
                log.insert((writer.map_err(|e| e.to_string())?, 0))
            }
        };
        let written = writer.capture(&entry).map_err(|e| e.to_string())?;
        *last = written.ok_or_else(|| {
            let (author, seq) = (&op.author, op.seq);
            format!("the signature of {author}'s op {seq} does not verify over its saved row")
        })?;
        self.checkpoint(&op.log)
    }

    /// Writes the checkpoint over the lines that are there, if it waits.
    fn checkpoint(&mut self, log: &str) -> Result<(), String> {
        let Some((writer, last)) = self.logs.get_mut(log) else {
            return Ok(());
        };
        let Some(made) = self.waiting.remove(&(log.to_string(), *last)) else {
            return Ok(());
        };
        let written = writer.checkpoint(made.last, &made.bin, &made.sig);
        written.map(|_| ()).map_err(|e| e.to_string())
    }

    /// The last row read back.
    pub fn row(&self) -> u64 {
        self.row
    }
}

/// Completes each log's history in `dir` from its rows in `file`; refuses records without rows.
pub(crate) fn complete_all(
    dir: &Path,
    file: Option<&Connection>,
    key: &ReplicaKeypair,
    session: &[u8; 32],
    render: Render,
) -> Result<(), Failure> {
    let mut logs = Vec::new();
    for log in fs::read_dir(dir)? {
        let log = log?;
        let Some(name) = log.file_name().to_str().map(String::from) else {
            continue;
        };
        if !is_model_id(&name) || !log.file_type()?.is_dir() {
            continue;
        }
        let records = match fs::metadata(log.path().join(RECORDS)) {
            Ok(records) => records.len(),
            Err(e) if e.kind() == ErrorKind::NotFound => 0,
            Err(e) => return Err(format!("{name}: {e}").into()),
        };
        let saved = match file {
            Some(file) => file.query_row(
                "SELECT count(*) FROM entries WHERE kind = 'op' AND log = ?1",
                [&name],
                |row| row.get::<_, i64>(0),
            )?,
            None => 0,
        };
        if saved == 0 && records > 0 {
            let why = "holds records, and this node has no rows for them; give an empty directory";
            return Err(format!("{name} {why}").into());
        }
        if saved > 0 {
            logs.push(name);
        }
    }
    let Some(file) = file else { return Ok(()) };
    let sql = format!("SELECT {COLUMNS} FROM entries WHERE kind = 'op' AND log = ?1 ORDER BY n");
    let mut all = file.prepare(&sql)?;
    for log in logs {
        let entries = all.query_map([&log], op_row)?.map(|op| {
            let op = op.map_err(io::Error::other)?;
            render(&op).map_err(io::Error::other)
        });
        complete(&dir.join(&log), &log, key, session, entries)
            .map_err(|e| format!("{log}: {e}"))?;
    }
    Ok(())
}
