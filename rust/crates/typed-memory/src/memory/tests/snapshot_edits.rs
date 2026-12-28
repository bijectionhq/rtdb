use super::{MemoryDatabase, Mutation, apply, complete, definition, erase_unit, erased_everywhere::holds, put, table, text};
use crate::memory::{family::{Families, ManagedFamilies}, snapshot::encode_cut};
use crate::durable::{FamilyDirectory, FamilyMetadata, ManagedCheckpoint};
use std::{collections::BTreeMap, io};
use rtdb_typed_model::{model::Value, query::{Answer, Projection, Query, Shape}, read::AdapterRow};
use {rtdb_storage_encoding::{coord::Version, row_key::row_key}, rtdb_value::timestamp::Timestamp, rtdb_domain::scope::ScopeFilter};

const KEY: [u8; 32] = [9; 32];
const GENESIS: u64 = 2;

fn bodies(db: &MemoryDatabase, at: u64) -> Answer<AdapterRow> {
    let shape = Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false };
    let query = Query { shape, ..text() };
    let read = complete(db.read(&[query], Some(at), &ScopeFilter::Database, 4 << 20, Timestamp(250), None)).unwrap();
    read.result.answers.into_iter().next().unwrap().answer
}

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

fn publish(owner: &mut FamilyDirectory, families: &mut Families, members: &[&MemoryDatabase]) -> io::Result<()> {
    let mut turn = families.begin().unwrap();
    for &db in members { turn.observe(db.id, db.head, db.retained_floor().0).unwrap(); }
    let metadata = FamilyMetadata::changes(families, Vec::new(), BTreeMap::new());
    owner.publish(families, members.iter().map(|&db| (db.id, db)), &metadata, || Timestamp(250))?;
    Ok(())
}

#[test]
fn family_journal_shares_retained_rows_and_removes_erased_content_from_base_and_edits() -> io::Result<()> {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let directory = || rtdb_local_log::Directory::new(&path);
    let id = [1; 16];
    let storage_key = [7; 32];
    let genesis = "genesis ".repeat(32 << 10);
    let unit = "unit/erasedsubject";
    let mut db = MemoryDatabase::create(id, KEY);
    apply(&mut db, 1, vec![
        definition(), put(1, &genesis, b"unit/genesis"), put(2, "update 1", b"unit/updates"),
        put(3, "basesecret", unit.as_bytes()),
    ]);
    let mut families = Families::default();
    families.register_root(&db, None).unwrap();
    let mut owner = FamilyDirectory::create(
        directory(), id, &storage_key, &families, [(id, &db)], &FamilyMetadata::default(), || Timestamp(1),
    )?;
    db.reclaim(Version(1)).unwrap();
    for at in 2..=201u8 {
        apply(&mut db, at, vec![put(2, &format!("update {at}"), b"unit/updates")]);
    }
    apply(&mut db, 202, vec![put(3, "editsecret", unit.as_bytes())]);
    apply(&mut db, 203, vec![Mutation::Delete {
        table: table(), key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![3] }, units: [unit.as_bytes().to_vec()].into(),
    }]);
    publish(&mut owner, &mut families, &[&db])?;
    drop(owner);

    let (mut owner, state) = FamilyDirectory::open(directory(), id, &storage_key, || Timestamp(203))?;
    let (mut families, mut members, _, _) = state.into_parts();
    let db = members.get_mut(&id).unwrap();
    assert_eq!(db.retained_floor(), Version(1));
    assert!(db.retained_count() * genesis.len() > 50 << 20);
    let before = owner.journal_bytes()?;
    assert!(before.len() < 2 << 20, "journal before erase: {}", before.len());
    let erased = ["basesecret", "editsecret", unit];
    for marker in erased { assert!(holds(&before, marker), "{marker}"); }
    apply(db, 204, vec![erase_unit(unit.as_bytes())]);
    publish(&mut owner, &mut families, &[db])?;
    apply(db, 205, vec![put(2, "update 205", b"unit/updates")]);
    publish(&mut owner, &mut families, &[db])?;
    let exported = families.export_full_snapshot_bytes([&*db]).unwrap();
    drop(owner);

    let (owner, state) = FamilyDirectory::open(directory(), id, &storage_key, || Timestamp(250))?;
    let journal = owner.journal_bytes()?;
    for bytes in [&journal, &exported] {
        assert!(bytes.len() < 2 << 20, "family history: {}", bytes.len());
        assert!(holds(bytes, "genesis "));
        for marker in erased { assert!(!holds(bytes, marker), "{marker}"); }
    }
    let keys = BTreeMap::from([(id, KEY)]);
    let (_, offline) = Families::from_full_snapshot_bytes(&keys, &exported).unwrap();
    for restored in [state.member(id).unwrap(), &offline[&id]] {
        for at in [1, 100, 200, 201, 205] {
            let answer = bodies(restored, at);
            assert!(answer == bodies(db, at), "the rows at commit {at}");
            let Answer::Rows { rows, .. } = answer else { panic!("primary rows") };
            assert_eq!(rows.len(), 2);
            assert!(rows[0].0.columns["body"] == Value::Utf8(genesis.clone()));
            assert_eq!(rows[1].0.columns["body"], Value::Utf8(format!("update {at}")));
        }
        let key = row_key(b"one", &[1]);
        let row = |at: u64| restored.history[&at].state.tables[&table()].rows.get(&key).unwrap();
        assert!(row(1).ptr_eq(row(205)));
    }
    drop(owner);
    std::fs::remove_dir_all(path)
}

#[test]
fn a_fork_retires_its_journal_payloads_and_keys_while_the_issuer_still_holds_keys() -> io::Result<()> {
    use crate::memory::family::ForkChild;

    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let directory = || rtdb_local_log::Directory::new(&path);
    let (parent, child) = ([1; 16], [2; 16]);
    let unit = "unit/linkedsubject";
    let child_key = "privatechildkey";
    let mut root = MemoryDatabase::create(parent, KEY);
    apply(&mut root, 1, vec![definition(), put(1, "inheritedsecret", unit.as_bytes())]);
    let mut families = Families::default();
    families.register_root(&root, None).unwrap();
    let mut branch = families.fork(
        &root, root.head, ForkChild { id: child, token_key: [8; 32] },
    ).unwrap();
    let Mutation::Put { table, mut row } = put(2, "childsecret", unit.as_bytes()) else { unreachable!() };
    row.key.suffix = child_key.as_bytes().to_vec();
    apply(&mut branch, 3, vec![Mutation::Put { table, row }]);
    families.begin().unwrap().observe(child, branch.head, branch.retained_floor().0).unwrap();
    let mut owner = FamilyDirectory::create(
        directory(), parent, &[7; 32], &families, [(parent, &root), (child, &branch)], &FamilyMetadata::default(), || Timestamp(3),
    )?;
    let before = owner.journal_bytes()?;
    for marker in ["inheritedsecret", "childsecret", unit, child_key] { assert!(holds(&before, marker), "{marker}"); }
    apply(&mut root, 4, vec![erase_unit(unit.as_bytes())]);
    publish(&mut owner, &mut families, &[&root, &branch])?;
    assert!(branch.has_pending_settlement());
    branch.purge(Timestamp(5)).unwrap();
    publish(&mut owner, &mut families, &[&root, &branch])?;
    let purged = owner.journal_bytes()?;
    for marker in ["inheritedsecret", "childsecret", unit] { assert!(!holds(&purged, marker), "{marker}"); }
    assert!(holds(&purged, child_key));
    branch.reclaim(Version(branch.head)).unwrap();
    publish(&mut owner, &mut families, &[&root, &branch])?;
    assert!(root.ready_for_publication().is_empty());
    assert!(!holds(&owner.journal_bytes()?, child_key));
    drop(owner);

    let (owner, state) = FamilyDirectory::open(directory(), parent, &[7; 32], || Timestamp(6))?;
    let restored = state.member(child).unwrap();
    assert_eq!(restored.retained_floor(), Version(branch.head));
    assert_eq!(bodies(restored, branch.head), bodies(&branch, branch.head));
    drop(owner);
    std::fs::remove_dir_all(path)
}

#[test]
fn a_family_image_refuses_the_previous_format_before_opening_members() {
    let db = MemoryDatabase::create([1; 16], KEY);
    let mut families = Families::default();
    families.register_root(&db, None).unwrap();
    let mut bytes = families.export_full_snapshot_bytes([&db]).unwrap();
    assert_eq!(&bytes[..8], b"RTDBFAMS");
    assert_eq!(&bytes[8..10], &18u16.to_le_bytes());
    bytes[8..10].copy_from_slice(&17u16.to_le_bytes());
    let keys = BTreeMap::from([(db.id, KEY)]);
    let error = Families::from_full_snapshot_bytes(&keys, &bytes).err().unwrap();
    assert_eq!(error.code, rtdb_typed_model::errors::EMBEDDED_FORMAT);
}

#[test]
fn a_detached_journal_rebases_the_cut_after_a_collected_tombstone() -> io::Result<()> {
    let id = [1; 16];
    let mut db = MemoryDatabase::create(id, KEY);
    apply(&mut db, 1, vec![definition(), put(1, "secret", b"unit/subject")]);
    apply(&mut db, 2, vec![erase_unit(b"unit/subject")]);
    apply(&mut db, 3, vec![put(1, "reused", b"unit/kept")]);
    let mut families = ManagedFamilies::default();
    families.register_root(&db, None).unwrap();
    let empty = ManagedCheckpoint::default();
    let (base, first) = empty.stage(&families, [&db], Vec::new())?;
    db.reclaim(Version(2)).unwrap();
    families.trim_member(&db).unwrap();
    let (_, change) = base.stage(&families, [&db], Vec::new())?;
    let (_, fresh) = empty.stage(&families, [&db], Vec::new())?;
    for bytes in [&first, &change, &fresh] {
        assert!(!holds(bytes, "secret"));
        assert!(!holds(bytes, "unit/subject"));
    }
    let (prior, _) = empty.reopen(&first)?;
    let (next, state) = prior.reopen(&change)?;
    assert_eq!(next.checkpoint_len(), fresh.len());
    let restored = &state.members[&id];
    assert_eq!(restored.retained_floor(), Version(2));
    for at in [2, 3] {
        assert_eq!(restored.journal_entry(at).unwrap(), db.journal_entry(at).unwrap());
        assert_eq!(bodies(restored, at), bodies(&db, at));
    }
    Ok(())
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
    apply(&mut db, 3, vec![Mutation::Delete { table: table(), key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![2] }, units: Default::default() }]);
    apply(&mut db, 4, vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    apply(&mut db, 5, vec![definition(), put(3, "three", b"unit/a")]);
    let marker = db.restore(2, Timestamp(30)).unwrap().basis.position();
    apply(&mut db, 40, vec![put(1, "one again", b"unit/a")]);
    let head = db.cut().basis.position();

    let restored = reopened(&db);
    for at in [2, marker, head] { assert_eq!(bodies(&restored, at), bodies(&db, at), "{at}"); }
}
