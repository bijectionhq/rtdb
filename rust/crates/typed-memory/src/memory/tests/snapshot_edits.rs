use super::{MemoryDatabase, Mutation, apply, complete, definition, erase_unit, put, table, text};
use crate::memory::snapshot::encode_cut;
use rtdb_typed::{model::Value, query::{Answer, Projection, Query, Shape}, read::AdapterRow};
use {rtdb_value::{place::row_key, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};

const KEY: [u8; 32] = [9; 32];
const GENESIS: u64 = 2;

fn bodies(db: &MemoryDatabase, at: u64) -> Answer<AdapterRow> {
    let shape = Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false };
    let query = Query { shape, ..text() };
    let read = complete(db.read(&[query], Some(at), &ScopeFilter::Unrestricted, 4 << 20, Timestamp(250), None)).unwrap();
    read.result.answers.into_iter().next().unwrap().answer
}

fn holds(bytes: &[u8], text: &str) -> bool { bytes.windows(text.len()).any(|window| window == text.as_bytes()) }

fn reopened(db: &MemoryDatabase) -> MemoryDatabase {
    let bytes = db.export_full_snapshot_bytes().unwrap();
    let reopened = MemoryDatabase::from_full_snapshot_bytes(KEY, &bytes).unwrap();
    assert!(reopened.export_full_snapshot_bytes().unwrap() == bytes, "a reopened history is written as it was read");
    reopened
}

#[test]
fn a_full_snapshot_grows_with_the_changed_rows_and_not_with_the_table() {
    let mut db = MemoryDatabase::create([1; 16], KEY);
    let genesis = "genesis ".repeat(32 << 10);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, &genesis, b"unit/genesis")]);
    for update in 1..=200u8 {
        apply(&mut db, 2 + update, vec![put(2, &format!("update {update}"), b"unit/updates")]);
    }

    let bytes = db.export_full_snapshot_bytes().unwrap();
    let mut whole = Vec::new();
    for entry in db.history.values() { encode_cut(None, entry, &mut whole).unwrap(); }
    assert!(whole.len() > 50 << 20, "each cut on its own holds the table: {}", whole.len());
    assert!(bytes.len() < 2 << 20, "the history holds the table once: {}", bytes.len());

    let restored = MemoryDatabase::from_full_snapshot_bytes(KEY, &bytes).unwrap();
    assert!(restored.export_full_snapshot_bytes().unwrap() == bytes);
    for update in [1, 100, 200] {
        let answer = bodies(&restored, GENESIS + update);
        assert!(answer == bodies(&db, GENESIS + update), "the rows after update {update}");
        let Answer::Rows { rows, .. } = &answer else { panic!("primary rows") };
        let held: Vec<_> = rows.iter().map(|(row, _)| row.columns["body"].clone()).collect();
        assert!(held == [Value::Utf8(genesis.clone()), Value::Utf8(format!("update {update}"))]);
    }
    let genesis_at = |at: u64| restored.history[&at].state.tables[&table()].rows.get(&row_key(b"one", &[1])).unwrap();
    assert!(genesis_at(GENESIS).ptr_eq(genesis_at(GENESIS + 200)), "the restored cuts share the row that no update changed");
}

#[test]
fn a_snapshot_names_no_erased_content_in_any_edit() {
    let mut db = MemoryDatabase::create([1; 16], KEY);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox kept", b"unit/kept"), put(2, "fox secretone", b"unit/subject")]);
    apply(&mut db, 3, vec![put(2, "fox secrettwo", b"unit/subject")]);
    apply(&mut db, 4, vec![put(1, "fox later", b"unit/kept")]);
    assert!(holds(&db.export_full_snapshot_bytes().unwrap(), "secretone"));
    apply(&mut db, 5, vec![erase_unit(b"unit/subject")]);
    apply(&mut db, 6, vec![put(3, "fox last", b"unit/kept")]);

    for bytes in [db.export_full_snapshot_bytes().unwrap(), db.export_snapshot_bytes().unwrap()] {
        assert!(!holds(&bytes, "secret"));
        assert!(holds(&bytes, "fox later"));
    }
    let restored = reopened(&db);
    for at in 2..=6 { assert_eq!(bodies(&restored, at), bodies(&db, at), "{at}"); }
}

#[test]
fn edits_follow_deletes_new_definitions_and_restores() {
    let mut db = MemoryDatabase::create([1; 16], KEY);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "one", b"unit/a"), put(2, "two", b"unit/b")]);
    apply(&mut db, 3, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![2], units: Default::default() }]);
    apply(&mut db, 4, vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    apply(&mut db, 5, vec![definition(), put(3, "three", b"unit/a")]);
    let marker = db.restore(2, Timestamp(30)).unwrap().basis.position();
    apply(&mut db, 40, vec![put(1, "one again", b"unit/a")]);
    let head = db.cut().basis.position();

    let restored = reopened(&db);
    for at in [2, marker, head] { assert_eq!(bodies(&restored, at), bodies(&db, at), "{at}"); }
}
