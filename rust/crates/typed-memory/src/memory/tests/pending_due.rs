use super::{MemoryDatabase, Mutation, ScopeTagColumn, apply, census_put, definition, erase_unit, expiring_at, table};
use crate::memory::{ForkShare, pending::{PendingOutcome, PendingPage}};
use rtdb_history::row_deadline::{Edit, RowRange};
use rtdb_typed_engine::pending::{PendingCut, PendingScope};
use rtdb_typed_model::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};
use {rtdb_domain::scope::{ScopeGrant, ScopeFilter}, rtdb_value::{place::row_key, timestamp::Timestamp}};

fn arm(place: &[u8], id: u8, role: &str, at_micros: i64) -> Mutation {
    Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress {
            key: Key { table: table().table_ref(), bytes: row_key(place, &[id]).into() },
            role: role.to_owned(),
        },
        edit: Edit::Set { at_micros },
    })
}

fn page(db: &MemoryDatabase, scope: PendingScope<'_>, after: Option<&[u8]>, limit: u32) -> PendingPage {
    let PendingOutcome::Page(page) = db.pending_deadlines(scope, after, limit, Timestamp(6)).unwrap() else { panic!("unexpected rewind") };
    page
}

#[test]
fn pending_watermarks_disclose_only_the_selected_winning_rows() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::DefineGoverned {
        def, visibility: ScopeTagColumn { column: rtdb_typed_model::model::PLACE.into() },
    }]);
    apply(&mut db, 2, vec![
        census_put(b"a", 1, b"unit/hidden"), arm(b"a", 1, "first", 3),
        census_put(b"b", 1, b"unit/b"), arm(b"b", 1, "one", 4), arm(b"b", 1, "two", 4),
        census_put(b"z", 1, b"unit/hidden"), arm(b"z", 1, "last", 3),
        expiring_at(b"b", &[2], Some(5)), arm(b"b", 2, "expires", 4),
    ]);
    let table = table().table_ref();
    let reader = ScopeFilter::scoped(ScopeGrant { read: [b"b".to_vec()].into(), ..Default::default() });
    let rows = RowRange { table: Some(&table), start: &[], end: None };
    let restricted = PendingScope { reader: &reader, ..PendingScope::of_rows(rows) };
    assert_eq!(db.next_deadline().unwrap(), Some(Timestamp(3)));
    assert_eq!(db.next_deadline_for(&reader).unwrap(), Some(Timestamp(4)));
    assert_eq!(db.next_deadline_for(&ScopeFilter::PublicOnly).unwrap(), None);
    let read = db.prepare_pending(restricted, None, 1, Timestamp(6)).unwrap();
    let PendingOutcome::Page(parked) = read.suspended_page(&db, Timestamp(4)).unwrap() else { panic!() };
    assert_eq!(parked.dues.len(), 1);
    assert!(page(&db, restricted, None, 1).dues.is_empty());
    db.fire_due_deadlines(Timestamp(4)).unwrap();
    apply(&mut db, 6, vec![census_put(b"a", 2, b"unit/hidden")]);
    let first = page(&db, restricted, None, 1);
    assert!(first.cut == PendingCut::Restricted && !first.terminal && first.last_restore.is_none());
    assert_eq!(first.dues.len(), 1);
    let token = first.next.unwrap();
    let second = page(&db, restricted, Some(&token), 1);
    assert_eq!(second.dues.len(), 1);
    assert!(second.next.is_none(), "a hidden tail cannot add an empty page");
    assert!(first.dues[0].key() < second.dues[0].key());
    let mut both = first.dues;
    both.extend(second.dues);
    assert_eq!(page(&db, restricted, None, 0).dues, both);
    assert!(both.iter().all(|due| due.row.row_key == row_key(b"b", &[1])));
    let hashes = rtdb_domain::cell::KeyHashRange::new(1, 1u64 << 32);
    for other in [
        PendingScope::of_rows(rows), PendingScope { hashes, ..restricted },
        PendingScope { owner: Some(1), ..restricted },
        PendingScope { rows: RowRange { start: b"a", ..rows }, ..restricted },
    ] {
        assert!(db.pending_deadlines(other, Some(&token), 1, Timestamp(6)).is_err());
    }
    assert!(page(&db, PendingScope { hashes, ..restricted }, None, 1).dues.is_empty());
    assert!(page(&db, PendingScope { owner: Some(1), ..restricted }, None, 1).dues.is_empty());
    assert!(db.pending_deadlines(restricted, None, 129, Timestamp(6)).is_err());
    let mut changed = token.clone();
    changed[0] ^= 1;
    assert!(db.pending_deadlines(restricted, Some(&changed), 1, Timestamp(6)).is_err());
    let fork = db.fork([2; 16], db.cut().basis.position(), [9; 32], ForkShare::Continue).unwrap();
    assert!(fork.pending_deadlines(restricted, Some(&token), 1, Timestamp(6)).is_err());
    apply(&mut db, 7, vec![erase_unit(b"unit/b")]);
    assert!(db.pending_deadlines(restricted, Some(&token), 1, Timestamp(6)).is_err());
    assert!(page(&db, restricted, None, 128).dues.is_empty());
}

#[test]
fn only_an_undone_page_loses_its_watermark_and_a_terminal_image_cannot_fire() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![
        census_put(b"a", 1, b"unit/a"), arm(b"a", 1, "one", 3),
        census_put(b"a", 2, b"unit/b"), arm(b"a", 2, "two", 3),
        census_put(b"a", 3, b"unit/c"), arm(b"a", 3, "future", 50),
    ]);
    db.fire_due_deadlines(Timestamp(3)).unwrap();
    let scope = PendingScope::of_rows(RowRange { table: None, start: &[], end: None });
    let public = PendingScope { reader: &ScopeFilter::PublicOnly, ..scope };
    let before = page(&db, scope, None, 1).next.unwrap();
    let prepared = db.prepare_pending(scope, Some(&before), 1, Timestamp(6)).unwrap();
    let cap = db.cut().basis.position();
    apply(&mut db, 4, vec![census_put(b"z", 1, b"unit/d")]);
    assert!(prepared.page(&db).is_err());
    let lost = page(&db, scope, None, 1).next.unwrap();
    let hidden = page(&db, public, None, 1).next.unwrap();
    db.restore(cap, Timestamp(5)).unwrap();
    assert!(!db.prepare_pending(scope, Some(&lost), 1, Timestamp(6)).unwrap().may_fire());
    assert!(db.prepare_pending(scope, Some(&before), 1, Timestamp(6)).unwrap().may_fire());
    let link = db.restore_history().next_back().unwrap();
    assert_eq!(page(&db, scope, Some(&before), 1).last_restore, Some(link));
    assert!(matches!(db.pending_deadlines(scope, Some(&lost), 1, Timestamp(6)).unwrap(),
        PendingOutcome::Restored(Some(mark)) if mark == link));
    assert!(matches!(db.pending_deadlines(public, Some(&hidden), 1, Timestamp(6)).unwrap(), PendingOutcome::Restored(None)));
    db.fire_due_deadlines(Timestamp(6)).unwrap();
    let mut families = crate::memory::family::Families::default();
    families.register_root(&db, None).unwrap();
    let closing = db.family_cut();
    let next = crate::memory::family::KeptCopy { id: [2; 16], token_key: [8; 32] };
    let child = families.fork(&db, closing.position, next, ForkShare::Continue).unwrap();
    let inherited = page(&child, scope, None, 1);
    assert_eq!(inherited.cut, PendingCut::Inherited(child.cut()));
    assert_eq!(inherited.inherited_restore, Some(link.span()));
    assert_eq!(db.next_deadline().unwrap(), Some(Timestamp(50)));
    let unsealed = db.prepare_pending(scope, None, 128, Timestamp(6)).unwrap();
    let hold = crate::memory::family::transition::TerminalRetention::new(
        Timestamp(6), std::time::Duration::from_micros(45), 45,
    ).unwrap();
    families.attach_fork(&child).unwrap();
    let branch = families.fork(&db, closing.position,
        crate::memory::family::KeptCopy { id: [3; 16], token_key: [7; 32] }, ForkShare::Branch(None)).unwrap();
    families.attach_fork(&branch).unwrap();
    let (mut reopened, members) = families.fork_members([&db, &child, &branch]).unwrap();
    let parent = || members[&db.id].standalone_writer();
    assert!(matches!(reopened.seal_successor(parent(), closing, members[&branch.id].standalone_writer(), hold),
        Err(crate::memory::family::transition::SealError::OutstandingWork)));
    assert!(!members[&db.id].is_terminal());
    reopened.seal_successor(parent(), closing, members[&child.id].standalone_writer(), hold).unwrap();
    families.seal_successor(db.standalone_writer(), closing, child.standalone_writer(), hold).unwrap();
    assert!(db.prepare_pending(scope, None, 128, Timestamp(50)).is_ok());
    assert!(db.prepare_pending(scope, None, 128, Timestamp(51)).is_err());
    assert!(unsealed.suspended_page(&db, Timestamp(51)).is_err());
    let frozen = page(&db, scope, None, 128);
    let terminal = db.prepare_pending(scope, None, 128, Timestamp(6)).unwrap();
    assert!(!terminal.may_fire());
    let PendingOutcome::Page(parked) = terminal.suspended_page(&db, Timestamp(51)).unwrap() else { panic!() };
    assert_eq!(parked.dues, frozen.dues);
    assert!(frozen.terminal && frozen.dues.len() == 2);
    assert_eq!(frozen.cut, PendingCut::Exact(db.terminal_cut().unwrap()));
    assert_eq!(db.next_deadline().unwrap(), None);
    assert!(db.fire_due_deadlines(Timestamp(51)).is_err());
    assert!(db.journal_firing().is_err());
    assert_eq!(page(&db, scope, None, 128).dues, frozen.dues);
    let scoped = page(&db, public, None, 128);
    assert!(!scoped.terminal && scoped.last_restore.is_none() && scoped.cut == PendingCut::Restricted);
}
