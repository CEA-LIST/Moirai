//! ST.27 oracle (vault spec/items/ST.27.md), the store alone: rows come back as given, under one
//! numbering; the writer saves what has accumulated once per interval; recording never waits for it;
//! and a directory that cannot be this node's store is refused, with the cause.

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant};

use moirai_netstack_governed::{OpRow, Row};
use moirai_netstack_store::{Store, read};

const HOUR: Duration = Duration::from_secs(3600);
const SOON: Duration = Duration::from_millis(20);

/// An empty place for one test, under the target folder (on the disk, not in memory).
fn place(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("st27-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("a place");
    dir
}

/// A directory that does not exist yet.
fn fresh(name: &str) -> PathBuf {
    place(name).join("data")
}

fn op(log: &str, author: &str, seq: u64, text: &str) -> Row {
    Row::Op(OpRow {
        log: log.into(),
        author: author.into(),
        seq,
        local: author == "a",
        survived: false,
        heads: vec![],
        name: None,
        frame: text.as_bytes().to_vec(),
    })
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}: not after 20 s");
        sleep(Duration::from_millis(5));
    }
}

fn saved_all(store: &Store) {
    until("everything is saved", || store.saved() == store.last());
}

fn refused(dir: &Path, owner: &str, words: &[&str]) {
    let cause = match Store::open(dir, owner, HOUR) {
        Ok(_) => panic!("{} opened", dir.display()),
        Err(e) => e.to_string(),
    };
    for word in words.iter().chain(&[dir.to_str().expect("text")]) {
        assert!(cause.contains(word), "{word:?} is not in {cause:?}");
    }
}

/// Every file below, with its bytes.
fn files(dir: &Path) -> BTreeSet<(PathBuf, Vec<u8>)> {
    let entry = |e: std::io::Result<fs::DirEntry>| e.expect("an entry").path();
    let paths = fs::read_dir(dir).expect("a directory").map(entry);
    paths.map(|p| (p.clone(), fs::read(&p).expect("a file"))).collect()
}

#[test]
fn st27_rows_come_back_in_order_under_one_numbering() {
    let dir = fresh("rows");
    let mut governed = op("m1", "b", 1, "{\"f\":2}");
    if let Row::Op(op) = &mut governed {
        (op.survived, op.heads, op.name) = (true, vec!["h1".into(), "h2".into()], Some("n1".into()));
    }
    let rows = vec![
        Row::Member { id: "a".into() },
        Row::Gov { hash: "h1".into(), op: b"{\"g\":1}".to_vec() },
        op("m1", "a", 1, "{\"f\":1}"),
        governed,
        Row::Gov { hash: "h2".into(), op: vec![0, 255, 10] },
        op("m2", "a", 1, "another log, the same number"),
        Row::State { log: "m1".into(), body: vec![1; 100_000] },
        op("m1", "a", 2, ""),
        op("m1", "a", 1 << 40, "a large number"),
    ];
    let store = Store::open(&dir, "a", SOON).expect("opens");
    assert_eq!((store.last(), store.saved(), store.error()), (0, 0, None));
    let recorder = store.recorder();
    for row in &rows {
        recorder.record(row.clone());
    }
    assert_eq!(store.last(), rows.len() as u64);
    saved_all(&store);
    let want: Vec<(u64, Row)> = (1..).zip(rows.clone()).collect();
    let got = read(&dir).expect("reads while it is open");
    assert_eq!((got.owner.as_str(), &got.rows), ("a", &want));
    drop((recorder, store));
    // The numbering goes on where it was.
    let store = Store::open(&dir, "a", SOON).expect("opens again");
    assert_eq!((store.last(), store.saved()), (9, 9));
    store.recorder().record(op("m1", "b", 2, "later"));
    saved_all(&store);
    let mut want = want;
    want.push((10, op("m1", "b", 2, "later")));
    assert_eq!(read(&dir).expect("reads").rows, want);
}

/// A row every 5 ms for about 3 s, 400 ms between saves: a reader sees the file grow in a few steps of
/// many rows, not row by row, and never holds fewer rows than the saved mark says.
#[test]
fn st27_one_transaction_holds_what_accumulated() {
    let dir = fresh("interval");
    let every = Duration::from_millis(400);
    let store = Store::open(&dir, "a", every).expect("opens");
    let recorder = store.recorder();
    let (start, mut seen) = (Instant::now(), BTreeSet::new());
    for seq in 1..=400 {
        recorder.record(op("m", "a", seq, "x"));
        sleep(Duration::from_millis(5));
        if seq % 4 == 0 {
            let mark = store.saved();
            let rows = read(&dir).expect("reads").rows;
            assert!(rows.len() as u64 >= mark, "saved says {mark}, the file holds {}", rows.len());
            assert!(rows.iter().zip(1..).all(|((n, _), want)| *n == want), "a gap");
            seen.insert(rows.len());
        }
    }
    let most = (start.elapsed().as_millis() / every.as_millis()) as usize + 2;
    assert!(seen.len() <= most, "{} sizes seen, at most {most}: {seen:?}", seen.len());
    assert!(seen.len() >= 3, "the file does not grow in the meantime: {seen:?}");
    saved_all(&store);
    assert_eq!(read(&dir).expect("reads").rows.len(), 400);
}

/// Another connection holds SQLite's write lock: the writer cannot commit, and recording goes on.
#[test]
fn st27_a_held_writer_delays_no_record() {
    let dir = fresh("held");
    let store = Store::open(&dir, "a", SOON).expect("opens");
    let recorder = store.recorder();
    recorder.record(op("m", "a", 1, "x"));
    saved_all(&store);
    let hold = rusqlite::Connection::open(dir.join("store.sqlite")).expect("the file is store.sqlite");
    hold.execute_batch("BEGIN IMMEDIATE").expect("the write lock");
    let start = Instant::now();
    for seq in 2..=5000 {
        recorder.record(op("m", "a", seq, "x"));
    }
    let took = start.elapsed();
    sleep(Duration::from_millis(300));
    assert_eq!((store.last(), store.saved()), (5000, 1), "nothing is saved meanwhile");
    assert_eq!(read(&dir).expect("reads").rows.len(), 1);
    assert!(took < Duration::from_secs(5), "recording took {took:?}");
    hold.execute_batch("ROLLBACK").expect("let go");
    until("it is saved later", || store.saved() == 5000);
    assert_eq!(read(&dir).expect("reads").rows.len(), 5000);
}

#[test]
fn st27_nothing_is_saved_before_the_interval_and_dropping_saves() {
    let dir = fresh("drop");
    let store = Store::open(&dir, "a", HOUR).expect("opens");
    let recorder = store.recorder();
    for seq in 1..=100 {
        recorder.record(op("m", "a", seq, "x"));
    }
    sleep(Duration::from_millis(500));
    assert_eq!((store.saved(), read(&dir).expect("reads").rows.len()), (0, 0));
    drop((recorder, store));
    assert_eq!(read(&dir).expect("reads").rows.len(), 100);
}

#[test]
fn st27_another_op_under_a_held_key_is_refused_and_a_repeat_is_no_row() {
    let dir = fresh("key");
    let store = Store::open(&dir, "a", SOON).expect("opens");
    let recorder = store.recorder();
    recorder.record(op("m", "b", 7, "first"));
    recorder.record(op("m", "b", 7, "first"));
    saved_all(&store);
    assert_eq!(store.error(), None, "the same op again is no error");
    let one = vec![op("m", "b", 7, "first")];
    let rows = || -> Vec<Row> { read(&dir).expect("reads").rows.into_iter().map(|(_, row)| row).collect() };
    assert_eq!(rows(), one);
    let mark = store.saved();
    recorder.record(op("m", "b", 7, "second"));
    until("the error shows", || store.error().is_some());
    let cause = store.error().expect("shown");
    for word in ["m", "b", "7"] {
        assert!(cause.contains(word), "{word:?} is not in {cause:?}");
    }
    sleep(Duration::from_millis(100));
    assert_eq!((rows(), store.saved()), (one, mark), "the first op stays, and the mark does not pass the second");
}

#[test]
fn st27_another_nodes_directory_is_refused_by_name() {
    let dir = fresh("owner");
    let store = Store::open(&dir, "anna", SOON).expect("opens");
    store.recorder().record(op("m", "anna", 1, "x"));
    saved_all(&store);
    drop(store);
    let before = read(&dir).expect("reads").rows;
    refused(&dir, "bert", &["anna", "bert"]);
    let after = read(&dir).expect("reads");
    assert_eq!((after.owner.as_str(), after.rows), ("anna", before));
    Store::open(&dir, "anna", SOON).expect("its own node still opens it");
}

#[test]
fn st27_a_directory_in_use_is_refused() {
    let dir = fresh("lock");
    let store = Store::open(&dir, "a", SOON).expect("opens");
    refused(&dir, "a", &["locked"]);
    store.recorder().record(op("m", "a", 1, "x"));
    saved_all(&store);
    drop(store);
    Store::open(&dir, "a", SOON).expect("free again");
}

/// Text, another program's database and an unknown version are refused and stay as they were; so is a
/// path that is a file, and one whose parent is missing.
#[test]
fn st27_what_is_not_a_store_is_refused_and_left_as_it_is() {
    for kind in ["text", "database"] {
        let dir = fresh(kind);
        fs::create_dir(&dir).expect("made");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("set");
        let file = dir.join("store.sqlite");
        if kind == "text" {
            fs::write(&file, "this is a letter, and it is long enough to be a file header. ".repeat(40)).expect("written");
        } else {
            let other = rusqlite::Connection::open(&file).expect("a database");
            other.execute_batch("CREATE TABLE letters (text TEXT); INSERT INTO letters VALUES ('dear');").expect("made");
        }
        let before = fs::read(&file).expect("read");
        refused(&dir, "a", &["not a store"]);
        assert_eq!(fs::read(&file).expect("read"), before, "{kind}: left as it was");
        assert!(read(&dir).is_err(), "{kind}");
    }
    let file = place("file").join("data");
    fs::write(&file, "a file").expect("written");
    refused(&file, "a", &[]);
    refused(&place("parent").join("missing").join("data"), "a", &[]);
}

/// Made by the store: the directory 0700, every file 0600, while it is open and after. A directory
/// that others can read is refused, and nothing is put in it.
#[test]
fn st27_only_the_owner_can_read_it() {
    let mode = |path: &Path| fs::metadata(path).expect("there").permissions().mode() & 0o777;
    let dir = fresh("modes");
    let store = Store::open(&dir, "a", SOON).expect("opens");
    store.recorder().record(op("m", "a", 1, "x"));
    saved_all(&store);
    let check = || {
        assert_eq!(mode(&dir), 0o700);
        for (file, _) in files(&dir) {
            assert_eq!(mode(&file), 0o600, "{}", file.display());
        }
    };
    check();
    assert!(dir.join("store.sqlite").exists());
    drop(store);
    check();
    for open in [0o755, 0o750, 0o707] {
        let dir = fresh("open");
        fs::create_dir(&dir).expect("made");
        fs::set_permissions(&dir, fs::Permissions::from_mode(open)).expect("set");
        refused(&dir, "a", &[&format!("{open:04o}"), "group or others"]);
        assert_eq!(files(&dir).len(), 0, "nothing is put in it");
    }
}

/// Run by a user who is not root.
#[test]
fn st27_a_directory_that_cannot_be_written_is_refused() {
    let dir = fresh("unwritable");
    fs::create_dir(&dir).expect("made");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).expect("set");
    refused(&dir, "a", &["Permission denied"]);
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("set back");
    let inner = place("parent-ro");
    fs::set_permissions(&inner, fs::Permissions::from_mode(0o500)).expect("set");
    refused(&inner.join("data"), "a", &["Permission denied"]);
    fs::set_permissions(&inner, fs::Permissions::from_mode(0o700)).expect("set back");
}

/// A report, with no threshold: how long one row takes from being recorded to being saved, with no
/// interval, on the disk that holds the target folder.
#[test]
fn st27_cost() {
    let dir = fresh("cost");
    let store = Store::open(&dir, "a", Duration::ZERO).expect("opens");
    let recorder = store.recorder();
    let mut took: Vec<u128> = (1..=200)
        .map(|seq| {
            let start = Instant::now();
            recorder.record(op("m", "a", seq, &"x".repeat(500)));
            while store.saved() < seq {
                assert!(start.elapsed() < Duration::from_secs(20), "row {seq} is not saved");
                std::thread::yield_now();
            }
            start.elapsed().as_micros()
        })
        .collect();
    took.sort();
    println!("ST27 COST one row to saved, us: p50 {} p95 {} max {}", took[100], took[190], took[199]);
}
