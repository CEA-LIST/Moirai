//! What a node delivered, in one SQLite file: rows are queued in memory, in order, and a
//! thread of its own saves what has accumulated, as one transaction per interval.

use std::collections::BTreeSet;
use std::error::Error;
use std::fs::{self, DirBuilder, File, OpenOptions, Permissions, TryLockError};
use std::io::ErrorKind;
use std::mem;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use moirai_netstack_governed::{OpRow, Recorder, Row, Saving, SharedRecorder};
use rusqlite::types::Type;
use rusqlite::{Connection, ErrorCode, OpenFlags, Transaction, TransactionBehavior, params};

const FILE: &str = "store.sqlite";

/// SQLite's application id of this file ("MoiS"), and the version of its schema.
const APPLICATION: i64 = 0x4d6f_6953;
const VERSION: i64 = 1;

/// One numbering for all kinds of rows. `name` is an op's name, a member's id or a governance
/// op's hash; `body` an op's frame, a governance op or a saved state; `heads` one per line.
const SCHEMA: &str = "
    CREATE TABLE owner (id TEXT NOT NULL);
    CREATE TABLE entries (
        n        INTEGER PRIMARY KEY,
        kind     TEXT NOT NULL,
        log      TEXT,
        author   TEXT,
        seq      INTEGER,
        local    INTEGER,
        survived INTEGER,
        heads    TEXT,
        name     TEXT,
        body     BLOB
    );
    CREATE UNIQUE INDEX ops ON entries (log, author, seq) WHERE kind = 'op';
    CREATE UNIQUE INDEX names ON entries (kind, name) WHERE kind IN ('member', 'gov');
";

/// The shortest wait before a failed commit is tried again.
const RETRY: Duration = Duration::from_millis(100);

/// Past so many unsaved rows, or bytes of their bodies, a node takes no model ops of others.
pub const UNSAVED_ROWS: u64 = 100_000;
pub const UNSAVED_BYTES: u64 = 256 * 1024 * 1024;

type Failure = Box<dyn Error>;

#[derive(Default)]
struct State {
    queue: Vec<Row>,
    last: u64,
    saved: u64,
    /// Every row recorded, and those the writer is done with: a repeat counts in both.
    recorded: u64,
    done: u64,
    /// The bytes of the unsaved rows' bodies.
    bytes: u64,
    max_rows: u64,
    max_bytes: u64,
    error: Option<String>,
    stop: bool,
}

impl State {
    /// The limit passed, if any.
    fn full(&self) -> Option<String> {
        if self.recorded - self.done > self.max_rows {
            return Some(format!("past the limit of {} unsaved rows", self.max_rows));
        }
        (self.bytes > self.max_bytes)
            .then(|| format!("past the limit of {} unsaved bytes", self.max_bytes))
    }
}

#[derive(Default)]
struct Shared {
    owner: String,
    state: Mutex<State>,
    wake: Condvar,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn saving(&self) -> Saving {
        let state = self.lock();
        Saving {
            recorded: state.recorded,
            saved: state.done,
            full: state.full(),
        }
    }
}

fn body_len(row: &Row) -> u64 {
    let len = match row {
        Row::Op(op) => op.frame.len(),
        Row::Member { .. } => 0,
        Row::Gov { op, .. } => op.len(),
        Row::State { body, .. } => body.len(),
    };
    len as u64
}

struct Queue(Arc<Shared>);

impl Recorder for Queue {
    fn record(&self, row: Row) {
        let mut state = self.0.lock();
        let was_full = state.full().is_some();
        state.bytes += body_len(&row);
        state.queue.push(row);
        state.last += 1;
        state.recorded += 1;
        self.0.wake.notify_one();
        let full = state.full();
        drop(state);
        if !was_full && let Some(full) = full {
            eprintln!(
                "[{}] not taking operations from others: {full}",
                self.0.owner
            );
        }
    }

    fn saving(&self) -> Option<Saving> {
        Some(self.0.saving())
    }
}

/// One node's store, open for saving. Dropping it saves what is queued.
pub struct Store {
    shared: Arc<Shared>,
    writer: Option<JoinHandle<()>>,
    /// Held until the writer has ended.
    _lock: File,
}

impl Store {
    /// Opens `owner`'s store in `dir`, making both when absent, and saves every `every` from
    /// then on (zero: as soon as the commit before has ended).
    pub fn open(dir: &Path, owner: &str, every: Duration) -> Result<Self, String> {
        start(dir, owner, every).map_err(|e| format!("{}: {e}", dir.display()))
    }

    /// Sets the limits in place of [`UNSAVED_ROWS`] and [`UNSAVED_BYTES`].
    pub fn limit(&self, rows: u64, bytes: u64) {
        let mut state = self.shared.lock();
        (state.max_rows, state.max_bytes) = (rows, bytes);
    }

    pub fn saving(&self) -> Saving {
        self.shared.saving()
    }

    pub fn recorder(&self) -> SharedRecorder {
        Rc::new(Queue(self.shared.clone()))
    }

    /// The number of the last row queued. It is lower again once a repeat was saved, which is
    /// no row.
    pub fn last(&self) -> u64 {
        self.shared.lock().last
    }

    /// The number of the last row on disk.
    pub fn saved(&self) -> u64 {
        self.shared.lock().saved
    }

    /// Why the last commit failed, until one succeeds.
    pub fn error(&self) -> Option<String> {
        self.shared.lock().error.clone()
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        self.shared.lock().stop = true;
        self.shared.wake.notify_one();
        if let Some(writer) = self.writer.take() {
            // A writer that panicked has said so.
            let _ = writer.join();
        }
    }
}

fn start(dir: &Path, owner: &str, every: Duration) -> Result<Store, Failure> {
    prepare(dir)?;
    let lock = File::open(dir)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Err("it is locked: a node has it open".into()),
        Err(TryLockError::Error(e)) => return Err(e.into()),
    }
    let (file, saved) = open(&dir.join(FILE), owner)?;
    let shared = Arc::new(Shared {
        owner: owner.to_string(),
        ..Shared::default()
    });
    {
        let mut state = shared.lock();
        (state.last, state.saved) = (saved, saved);
        (state.max_rows, state.max_bytes) = (UNSAVED_ROWS, UNSAVED_BYTES);
    }
    let writer = Writer {
        shared: shared.clone(),
        file,
        place: format!("[{owner}] cannot save to {}", dir.display()),
        every,
    };
    Ok(Store {
        shared,
        writer: Some(
            thread::Builder::new()
                .name("moirai-store".into())
                .spawn(move || writer.run())?,
        ),
        _lock: lock,
    })
}

/// Makes the directory, for its owner only, or checks that it is one for its owner only.
fn prepare(dir: &Path) -> Result<(), Failure> {
    match fs::metadata(dir) {
        Ok(meta) if !meta.is_dir() => Err("it is not a directory".into()),
        Ok(meta) => match meta.permissions().mode() & 0o777 {
            mode if mode & 0o077 == 0 => Ok(()),
            mode => Err(format!("its mode is {mode:04o}: group or others can enter it").into()),
        },
        Err(e) if e.kind() == ErrorKind::NotFound => {
            DirBuilder::new().mode(0o700).create(dir)?;
            // The umask may have taken the owner's own bits.
            Ok(fs::set_permissions(dir, Permissions::from_mode(0o700))?)
        }
        Err(e) => Err(e.into()),
    }
}

/// The file at `path`, made when absent, and the number of its last row.
fn open(path: &Path, owner: &str) -> Result<(Connection, u64), Failure> {
    // SQLite gives its other files the mode of this one.
    let mut made = OpenOptions::new();
    match made.write(true).create_new(true).mode(0o600).open(path) {
        Ok(_) => fs::set_permissions(path, Permissions::from_mode(0o600))?,
        // SQLite would open a file it cannot write for reading only.
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let file = OpenOptions::new().write(true).open(path);
            file.map_err(|e| format!("{FILE}: {e}"))?;
        }
        Err(e) => return Err(e.into()),
    }
    let mut file = connect(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    if identity(&file)? == (0, 0, 0) {
        // Whole or not at all, so that a kill here leaves no half-made store.
        let tx = file.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;
        tx.execute("INSERT INTO owner (id) VALUES (?1)", [owner])?;
        tx.pragma_update(None, "application_id", APPLICATION)?;
        tx.pragma_update(None, "user_version", VERSION)?;
        tx.commit()?;
    }
    let held = owner_of(&file)?;
    if held != owner {
        return Err(format!("it belongs to {held}, and this node is {owner}").into());
    }
    let mode: String = file.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if mode != "wal" {
        return Err(format!("{FILE} stays in {mode} mode, not in WAL mode").into());
    }
    file.pragma_update(None, "synchronous", "FULL")?;
    let last: i64 = file.query_row("SELECT coalesce(max(n), 0) FROM entries", [], |row| {
        row.get(0)
    })?;
    Ok((file, last as u64))
}

fn connect(path: &Path, access: OpenFlags) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NO_MUTEX)
}

/// The application id, the schema's version and how many tables and indexes there are.
fn identity(file: &Connection) -> Result<(i64, i64, i64), Failure> {
    let read = |sql| file.query_row(sql, [], |row| row.get::<_, i64>(0));
    let all = || {
        Ok((
            read("PRAGMA application_id")?,
            read("PRAGMA user_version")?,
            read("SELECT count(*) FROM sqlite_schema")?,
        ))
    };
    all().map_err(|e: rusqlite::Error| match e.sqlite_error_code() {
        Some(ErrorCode::NotADatabase) => format!("{FILE} is not a store: {e}").into(),
        _ => e.into(),
    })
}

/// The owner, or that this is not a store.
fn owner_of(file: &Connection) -> Result<String, Failure> {
    match identity(file)? {
        (APPLICATION, VERSION, _) => {
            Ok(file.query_row("SELECT id FROM owner", [], |row| row.get(0))?)
        }
        (APPLICATION, version, _) => {
            Err(format!("{FILE} is not a store of version {VERSION}, but of {version}").into())
        }
        _ => Err(format!("{FILE} is not a store: another program's database").into()),
    }
}

struct Writer {
    shared: Arc<Shared>,
    file: Connection,
    /// How a line about a failure starts.
    place: String,
    every: Duration,
}

impl Writer {
    fn run(mut self) {
        let mut rows: Vec<Row> = Vec::new();
        let mut logged = BTreeSet::new();
        let mut wait = self.every;
        loop {
            let stop = {
                let idle =
                    |state: &mut State| state.queue.is_empty() && rows.is_empty() && !state.stop;
                let state = self.shared.wake.wait_while(self.shared.lock(), idle);
                let state = state.unwrap_or_else(PoisonError::into_inner);
                let timed = self
                    .shared
                    .wake
                    .wait_timeout_while(state, wait, |state| !state.stop);
                let (mut state, _) = timed.unwrap_or_else(PoisonError::into_inner);
                rows.append(&mut mem::take(&mut state.queue));
                state.stop
            };
            let saved = save(&mut self.file, &rows);
            let freed: u64 = rows.drain(..saved.taken).map(|row| body_len(&row)).sum();
            match &saved.error {
                None => logged.clear(),
                Some(e) if logged.insert(e.clone()) => eprintln!("{}: {e}", self.place),
                Some(_) => {}
            }
            wait = match saved.error {
                None => self.every,
                Some(_) => self.every.max(RETRY),
            };
            {
                let mut state = self.shared.lock();
                state.saved += saved.added;
                state.last -= saved.taken as u64 - saved.added;
                state.done += saved.taken as u64;
                state.bytes -= freed;
                state.error = saved.error;
            }
            if stop {
                if !rows.is_empty() {
                    eprintln!("{}: closed with {} rows not saved", self.place, rows.len());
                }
                return;
            }
        }
    }
}

/// What one transaction did: the rows that need no other try, how many of them are new rows,
/// and what went wrong.
struct Saved {
    taken: usize,
    added: u64,
    error: Option<String>,
}

fn save(file: &mut Connection, rows: &[Row]) -> Saved {
    commit(file, rows).unwrap_or_else(|e| Saved {
        taken: 0,
        added: 0,
        error: Some(e.to_string()),
    })
}

/// Saves the rows up to the first that another row's key refuses.
fn commit(file: &mut Connection, rows: &[Row]) -> rusqlite::Result<Saved> {
    let tx = file.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut saved = Saved {
        taken: 0,
        added: 0,
        error: None,
    };
    for row in rows {
        let added = insert(&tx, row)?;
        if let (0, Row::Op(op)) = (added, row)
            && !holds(&tx, op)?
        {
            let OpRow {
                log, author, seq, ..
            } = op;
            saved.error = Some(format!(
                "another op is saved under log {log}, author {author}, number {seq}"
            ));
            break;
        }
        saved.taken += 1;
        saved.added += added;
    }
    tx.commit()?;
    Ok(saved)
}

/// How many rows `row` adds: none when its key is there already.
fn insert(tx: &Transaction, row: &Row) -> rusqlite::Result<u64> {
    let mut add = tx.prepare_cached(
        "INSERT INTO entries (kind, log, author, seq, local, survived, heads, name, body)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) ON CONFLICT DO NOTHING",
    )?;
    const NONE: Option<&str> = None;
    let added = match row {
        Row::Op(op) => add.execute(params![
            "op",
            op.log,
            op.author,
            op.seq as i64,
            op.local,
            op.survived,
            op.heads.join("\n"),
            op.name,
            op.frame
        ])?,
        Row::Member { id } => add.execute(params![
            "member", NONE, NONE, NONE, NONE, NONE, NONE, id, NONE
        ])?,
        Row::Gov { hash, op } => {
            add.execute(params!["gov", NONE, NONE, NONE, NONE, NONE, NONE, hash, op])?
        }
        Row::State { log, body } => add.execute(params![
            "state", log, NONE, NONE, NONE, NONE, NONE, NONE, body
        ])?,
    };
    Ok(added as u64)
}

/// Whether the row under `op`'s key is `op`.
fn holds(tx: &Transaction, op: &OpRow) -> rusqlite::Result<bool> {
    tx.prepare_cached(
        "SELECT body = ?4 FROM entries WHERE kind = 'op' AND log = ?1 AND author = ?2 AND seq = ?3",
    )?
    .query_row(params![op.log, op.author, op.seq as i64, op.frame], |row| {
        row.get(0)
    })
}

/// What a store holds: its owner, and its rows with their numbers.
#[derive(Debug)]
pub struct Stored {
    pub owner: String,
    pub rows: Vec<(u64, Row)>,
}

/// Reads the store in `dir`, which a node may have open.
pub fn read(dir: &Path) -> Result<Stored, String> {
    read_file(&dir.join(FILE)).map_err(|e| format!("{}: {e}", dir.display()))
}

fn read_file(path: &Path) -> Result<Stored, Failure> {
    let file = connect(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let owner = owner_of(&file)?;
    let mut all = file.prepare(
        "SELECT n, kind, log, author, seq, local, survived, heads, name, body FROM entries ORDER BY n",
    )?;
    let rows = all.query_map([], |row| {
        let kind: String = row.get(1)?;
        let read = match kind.as_str() {
            "op" => Row::Op(OpRow {
                log: row.get(2)?,
                author: row.get(3)?,
                seq: row.get::<_, i64>(4)? as u64,
                local: row.get(5)?,
                survived: row.get(6)?,
                heads: row.get::<_, String>(7)?.lines().map(String::from).collect(),
                name: row.get(8)?,
                frame: row.get(9)?,
            }),
            "member" => Row::Member { id: row.get(8)? },
            "gov" => Row::Gov {
                hash: row.get(8)?,
                op: row.get(9)?,
            },
            "state" => Row::State {
                log: row.get(2)?,
                body: row.get(9)?,
            },
            other => {
                let why = format!("{other} is no kind of row").into();
                return Err(rusqlite::Error::FromSqlConversionFailure(
                    1,
                    Type::Text,
                    why,
                ));
            }
        };
        Ok((row.get::<_, i64>(0)? as u64, read))
    })?;
    Ok(Stored {
        owner,
        rows: rows.collect::<Result<_, _>>()?,
    })
}
