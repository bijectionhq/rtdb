//! A copy of one place, kept in a journal of its own, over the archive of an embedded database.
mod common;

use std::sync::Arc;

use common::*;
use rtdb_client_api::{Database, Decision, archive::{
    Advance, ArchiveError, ArchiveHandle, ArchiveJournal, ArchiveScope, ArchivedEdit, JournalState, Publication, inspect_journal,
}};
use rtdb_embedded::{Bound, Directory, DirectoryJournal, EmbeddedDatabase};
use rtdb_typed_model::{model::{TableDef, Value}, submit::Mutation};
use {rtdb_value::coord::Version, rtdb_domain::scope::ScopeFilter};

const COPY: [u8; 16] = [3; 16];

fn open() -> (tempfile::TempDir, EmbeddedDatabase<Bound>, ArchiveHandle) {
    let parent = tempfile::tempdir().unwrap();
    let database = EmbeddedDatabase::open_local(parent.path().join("db"), config()).unwrap();
    let session = database.bind(PRINCIPAL, ScopeFilter::Unrestricted).unwrap();
    let archive = ArchiveHandle::new(Arc::new(session.with_authority(PRINCIPAL, ScopeFilter::Unrestricted)));
    (parent, session, archive)
}

/// A row that the clock can remove leaves no edit, so the table of a copy has none.
fn define_lasting() -> Mutation {
    let Mutation::Define(def) = define() else { unreachable!() };
    Mutation::Define(TableDef { expires: false, ..def })
}

fn commit(session: &EmbeddedDatabase<Bound>, tag: u8, ops: Vec<Mutation>) -> Version {
    match wait(session.submit(&request(tag, ops))) {
        Ok(Decision::Applied(applied)) => applied.head.cut.through,
        other => panic!("{other:?}"),
    }
}

fn scope() -> ArchiveScope { ArchiveScope::of([(&table(), PLACE)]) }

#[test]
fn a_copy_follows_its_source_and_ends_with_the_unit_that_it_depends_on() {
    let (parent, session, archive) = open();
    let first = commit(&session, 1, vec![define_lasting(), put_of(1, "a", b"unit/ada")]);
    let (cursor, texts) = wait(archive.snapshot(&scope(), |copy| {
        assert!(copy.schema.tables().eq([&table()]));
        let texts = copy.rows.iter().map(|row| row.decode().unwrap().1.columns["text"].clone()).collect::<Vec<_>>();
        (copy.cursor, texts)
    })).unwrap();
    assert_eq!(cursor.version(), first);
    assert_eq!(texts, [Value::Utf8("a".into())]);
    assert_eq!(cursor.dependencies().len(), 1);
    assert!(matches!(wait(archive.advance(&cursor, None, |told| told)), Ok(Advance::Current)));

    let directory = || Directory::new(parent.path().join("copy"));
    let mut journal = DirectoryJournal::create(directory(), COPY, KEY).unwrap();
    assert!(matches!(inspect_journal(&mut journal).unwrap(), JournalState::Empty));
    assert!(matches!(wait(archive.publish(&mut journal, None, &cursor, b"image of a")), Ok(Publication::Stored(_))));

    let second = commit(&session, 2, vec![put_of(2, "b", b"unit/bob")]);
    let Advance::Changes { cursor: next, turns } = wait(archive.advance(&cursor, None, |told| told)).unwrap() else { panic!("changes") };
    assert_eq!((next.version(), turns.len(), next.dependencies().len()), (second, 1, 2));
    assert!(matches!(turns[0].edits[..], [ArchivedEdit::Put { before: None, .. }]));
    assert!(matches!(wait(archive.publish(&mut journal, Some(&cursor), &next, b"image of a and b")), Ok(Publication::Stored(_))));
    drop(journal);

    let mut journal = DirectoryJournal::open(directory(), COPY, KEY).unwrap();
    let JournalState::Active { cursor: kept, image } = inspect_journal(&mut journal).unwrap() else { panic!("active") };
    assert!(kept == next && image == b"image of a and b");
    assert!(wait(archive.reconcile(&mut journal)).unwrap().is_none());

    let before = wait(archive.standing()).unwrap();
    let third = commit(&session, 3, vec![erase(b"unit/ada")]);
    let after = wait(archive.standing()).unwrap();
    assert_eq!((before.0, after.0), (second, third));
    assert_ne!(before.1, after.1);
    assert!(matches!(wait(archive.advance(&kept, None, |told| told)), Ok(Advance::Erased(units)) if units.len() == 1));
    assert!(matches!(wait(archive.publish(&mut journal, Some(&kept), &kept, b"again")), Ok(Publication::Erased(units)) if units.len() == 1));
    let retired = wait(archive.reconcile(&mut journal)).unwrap().unwrap();
    assert_eq!(retired.predecessor, kept.commitment());
    drop(journal);
    let mut journal = DirectoryJournal::open(directory(), COPY, KEY).unwrap();
    assert!(matches!(inspect_journal(&mut journal).unwrap(), JournalState::Retired(again) if again == retired));
    assert!(!journal.image().unwrap().windows(5).any(|bytes| bytes == b"image"));
}

#[test]
fn only_an_unrestricted_authority_reads_the_archive() {
    let (_parent, session, _) = open();
    commit(&session, 1, vec![define_lasting(), put(1, "a")]);
    let archive = ArchiveHandle::new(Arc::new(session.with_authority(PRINCIPAL, ScopeFilter::PublicOnly)));
    assert_eq!(wait(archive.snapshot(&scope(), |_| ())), Err(ArchiveError::GrantRevoked));
}
