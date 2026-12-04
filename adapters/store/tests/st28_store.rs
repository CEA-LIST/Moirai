//! ST.28 oracle (vault spec/items/ST.28.md), the store alone: a store file that cannot be written is
//! refused when it is opened, an unknown kind of row is an error that names it, and the two limits.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use moirai_netstack_governed::Row;
use moirai_netstack_store::{Store, UNSAVED_BYTES, UNSAVED_ROWS, read};

const HOUR: Duration = Duration::from_secs(3600);

/// A store of "a" with one member row, closed.
fn made(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("st28-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let store = Store::open(&dir, "a", HOUR).expect("opens");
    store.recorder().record(Row::Member { id: "a".into() });
    drop(store);
    dir
}

/// Run by a user who is not root.
#[test]
fn st28_a_store_file_that_cannot_be_written_is_refused() {
    let dir = made("file");
    let file = dir.join("store.sqlite");
    let before = fs::read(&file).expect("read");
    fs::set_permissions(&file, fs::Permissions::from_mode(0o400)).expect("set");
    let cause = match Store::open(&dir, "a", HOUR) {
        Ok(_) => panic!("it opened"),
        Err(e) => e.to_string(),
    };
    for word in [dir.to_str().expect("text"), "store.sqlite", "Permission denied"] {
        assert!(cause.contains(word), "{word:?} is not in {cause:?}");
    }
    assert_eq!(fs::read(&file).expect("read"), before, "left as it was");
    assert_eq!(read(&dir).expect("still reads").rows.len(), 1);
}

#[test]
fn st28_an_unknown_kind_of_row_is_an_error_that_names_it() {
    let dir = made("kind");
    let file = rusqlite::Connection::open(dir.join("store.sqlite")).expect("opens");
    file.execute("INSERT INTO entries (kind, log, body) VALUES ('parcel', 'm', x'00')", []).expect("added");
    drop(file);
    let cause = read(&dir).expect_err("an unknown kind is read as something else").to_string();
    assert!(cause.contains("parcel"), "{cause:?} does not name the kind");
}

#[test]
fn st28_the_limits() {
    assert_eq!((UNSAVED_ROWS as u64, UNSAVED_BYTES as u64), (100_000, 256 * 1024 * 1024));
}
