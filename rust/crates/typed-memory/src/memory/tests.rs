use super::*;
use rtdb_typed::{
    changes::{FeedEnd, HeldFeed, PinnedChanges},
    filter::ValidSelect,
    generation_floor::GenerationLease,
    interest::ChangeProjection,
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef},
    query::{AggregateFragment, Answer, Projection, Shape},
    submit::{Branch, EraseUnits, Instant, PutRow, SWEEP_PRINCIPAL, Term},
};
use rtdb_index::total::TotalFrame;
use rtdb_value::{scope::ScopeGrant, key_id::GenerationUnit};
use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};

mod cleared_places;
mod decided_submits;
mod erased_everywhere;
mod keyed_lane_law;
mod pending_due;
mod relational_reads;
mod stepped_pages;

fn complete<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the memory source has no outstanding effects"),
    }
}

#[test]
fn section_continuations_belong_to_one_writer_and_selected_cut() {
    use rtdb_typed::query::{SectionCursor, SectionPosition};
    let db = MemoryDatabase::create([1; 16], [9; 32]);
    let other = MemoryDatabase::create([2; 16], [9; 32]);
    let cut = db.cut().basis;
    let cursor = SectionCursor {
        cut, context: [3; 32], position: SectionPosition::Aggregate { next: vec![1] },
    };
    let token = db.seal_section_cursor(cut, &cursor).unwrap();
    assert_eq!(db.open_section_cursor(cut, &token).unwrap(), cursor);
    for different in [Cut::new([1; 16], 1), other.cut().basis] {
        assert!(db.seal_section_cursor(different, &cursor).is_err());
        assert!(db.open_section_cursor(different, &token).is_err());
    }
    assert!(other.seal_section_cursor(cut, &cursor).is_err());
    assert!(other.open_section_cursor(other.cut().basis, &token).is_err());
    assert!(db.open_section_cursor(cut, &token[1..]).is_err());
}

#[test]
fn retained_window_follows_the_surviving_prefix_and_never_uses_a_marker_as_a_clock() {
    use CollectionPace::{First, Through};
    let policy = |micros, pace| RetentionPolicy::Window { micros, pace };
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    db.witness_time(Timestamp(0));
    apply(&mut db, 1, vec![definition(), put(1, "body", b"unit/one")]);
    apply(&mut db, 2, vec![put(2, "second", b"unit/two")]);
    apply(&mut db, 3, vec![put(3, "third", b"unit/three")]);
    db.witness_time(Timestamp(8));
    assert_eq!(db.retention_target(RetentionPolicy::Keep), Version(0));
    assert_eq!(db.retention_target(policy(6, Through)), Version(2));
    assert_eq!(db.retention_target(policy(6, First)), Version(1));
    let marker = db.restore(1, Timestamp(30)).unwrap();
    assert_eq!(db.retention_target(policy(0, Through)), Version(1));
    db.reclaim(Version(1)).unwrap();
    db.witness_time(Timestamp(35));
    assert_eq!(db.retention_target(policy(6, Through)), Version(1));
    db.witness_time(Timestamp(36));
    db.witness_time(Timestamp(5));
    assert_eq!(db.retention_target(policy(6, First)), marker.basis.version());
    assert!(!retention_step::window_elapsed(i64::MIN, i64::MIN, 1));
    assert!(retention_step::window_elapsed(i64::MIN, i64::MAX, u64::MAX));
    assert!(!retention_step::window_elapsed(0, i64::MAX, u64::MAX));
}

mod managed_writers {
    use super::{ForkShare, MemoryDatabase, Timestamp, Version, apply, definition};
    use super::family::{self, ManagedFamilies, KeptCopy, register::WriterRegister, transition::{
        DropOrder, LifecycleWriter, MemberWriter, SealError, SealWriter, TerminalRetention,
    }};
    use rtdb_history::disposal::{Coverage, Custody, Statement};
    use rtdb_typed::suspension::{Lift, Standing, Writer, WriterImage};

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    struct Epoch([u8; 16], u64);
    impl Writer for Epoch {
        fn epoch(self) -> u64 { self.1 }
        fn at_epoch(self, epoch: u64) -> Option<Self> { Some(Self(self.0, epoch)) }
    }
    impl MemberWriter for Epoch {
        fn database(self) -> [u8; 16] { self.0 }
    }

    #[test]
    fn register_versions_are_local_and_only_exact_receipts_reopen() {
        use super::{DatabaseId, DecisionScope, LogId, Submit, perpetual_key};
        use std::collections::BTreeMap;

        let id = [1; 16];
        let key = [9; 32];
        let mut db = MemoryDatabase::create(id, key);
        let mut directory = ManagedFamilies::default();
        directory.register_root(&db, None).unwrap();
        let writer = Epoch(id, 1);
        let mut live = WriterRegister::detached(Standing::<_, u64, ()>::serving(writer));
        live.bind(&db).unwrap();
        let mut stale = live.clone();
        assert!(stale.bind(&db).is_err());
        assert!(stale.write_permit(&db, writer).is_err());
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(id)).bytes(),
            retry_key: perpetual_key(1), guards: Vec::new(), alternative: None, within: None, ops: vec![definition()],
        };
        let visibility = DecisionScope::unrestricted();
        assert!(db.submit(&request, [4; 32], &visibility, Timestamp(1)).is_err());
        use family::transaction::{Admission, Attempt};
        use super::{LocalClock, SubmitOrder};
        let mut members = BTreeMap::from([(id, db)]);
        for fresh in [true, false] {
            let permit = live.write_permit(&members[&id], writer).unwrap();
            let attempt = Attempt { principal: [4; 32], key: &request.retry_key, clock: LocalClock::Logical };
            let (answer, _) = directory.transact_registered(
                permit, id, &mut members, attempt, Ok::<_, ()>(&request), |route| match route {
                    Admission::Fresh(turn) if fresh => turn.execute(&visibility).unwrap(),
                    Admission::Retained(_, replay) if !fresh => replay.answer(false, None, |_, answer| answer).unwrap(),
                    _ => panic!("unexpected admission"),
                },
            ).unwrap();
            assert!(matches!(answer, SubmitOrder::Settled(_)));
            assert_eq!(members[&id].family_cut().position, 1);
        }
        let mut db = members.remove(&id).unwrap();
        assert!(db.volatile_register(|_| Ok(())).is_err());
        let permit = live.write_permit(&db, writer).unwrap();
        directory.control_registered(permit, &mut db, |db| db.volatile_register(|_| Ok(())).unwrap().0).unwrap().unwrap();
        assert!(db.volatile_register(|_| Ok(())).is_err());
        assert!(db.journal_firing().is_err());
        assert!(db.fire_due_deadlines(Timestamp(2)).is_err());
        let firing = directory.firing_permit(&db, live.write_permit(&db, writer).unwrap()).unwrap();
        db.fire_registered(firing, Timestamp(2)).unwrap();
        let witness = db.storage_witness();
        let parked = directory.firing_permit(&db, live.write_permit(&db, writer).unwrap()).unwrap();
        let prior = live.write_permit(&db, writer).unwrap();
        let current = db.family_cut();
        let other = family::transition::FamilyCut { database: [5; 16], ..current };
        assert!(live.suspend(&directory, &mut db, writer, other, 42).is_err());
        assert!(live.write_permit(&db, writer).is_ok());
        live.suspend(&directory, &mut db, writer, current, 42).unwrap();
        assert!(db.fire_registered(parked, Timestamp(3)).is_err());
        assert_eq!(db.storage_witness(), witness);
        assert!(directory.control_registered(prior, &mut db, |_| panic!("retired control")).is_err());
        assert!(live.write_permit(&db, writer).is_err());
        let bytes = directory.export_full_snapshot_bytes([&db]).unwrap();
        let (opened, mut members) = ManagedFamilies::from_full_snapshot_bytes(&BTreeMap::from([(id, key)]), &bytes).unwrap();
        let copy = members.get_mut(&id).unwrap();
        assert!(LifecycleWriter::from_standing(copy, &mut live, writer).is_err());
        assert!(stale.bind(copy).is_err());
        let mut altered = stale.into_image();
        altered.suspend(writer, 41).unwrap();
        assert!(WriterRegister::detached(altered).bind(copy).is_err());
        let mut restored = live.clone();
        restored.bind(copy).unwrap();
        for wrong in [
            other,
            family::transition::FamilyCut { position: 0, ..current },
            family::transition::FamilyCut { time: None, ..current },
        ] {
            let request = Lift { writer, head: &wrong, suspension: [1; 32] };
            assert!(matches!(restored.resume(&opened, copy, request, |_| [1; 32], |_, _| panic!("stale lift")),
                Err(rtdb_typed::suspension::Refused::HeadMoved)));
            assert_eq!(restored.held(), Some(&42));
        }
        let request = || Lift { writer, head: &current, suspension: [1; 32] };
        assert!(restored.resume(&directory, copy, request(), |_| [1; 32], |_, _| ()).is_err());
        restored.resume(&opened, copy, request(), |_| [1; 32], |_, _| ()).unwrap();
        assert!(restored.write_permit(copy, writer).is_err());
        assert!(restored.write_permit(copy, Epoch(id, 2)).is_ok());
        assert_eq!(live.held(), Some(&42));
        assert!(live.write_permit(&db, writer).is_err());
    }

    #[test]
    fn only_a_rewind_consumes_the_exact_held_writer() {
        let id = [1; 16];
        let mut db = MemoryDatabase::create(id, [9; 32]);
        let genesis = db.family_cut();
        apply(&mut db, 1, vec![definition()]);
        let head = db.family_cut();
        let mut families = ManagedFamilies::default();
        families.register_root(&db, None).unwrap();
        let epoch = families.epoch();
        let current = Epoch(id, 1);
        let mut register = WriterRegister::detached(Standing::<_, u64, ()>::serving(current));
        register.bind(&db).unwrap();
        assert!(db.restore(0, Timestamp(2)).is_err());
        assert!(db.drop_database().is_err());
        let mut detached = db.fork_snapshot();
        assert!(detached.restore(0, Timestamp(2)).is_err());
        assert!(detached.drop_database().is_err());
        assert!(LifecycleWriter::from_standing(&mut db, &mut register, Epoch(id, 3)).is_err());
        let mut other = WriterRegister::detached(Standing::<_, u64, ()>::serving(Epoch([2; 16], 4)));
        assert!(other.bind(&db).is_err());
        assert!(LifecycleWriter::from_standing(&mut db, &mut other, Epoch([2; 16], 4)).is_err());
        let writer = LifecycleWriter::from_standing(&mut db, &mut register, current).unwrap();
        assert!(families.restore_registered(writer, |_| true, genesis, None).is_err());
        register.suspend(&families, &mut db, current, head, 42).unwrap();
        let writer = LifecycleWriter::from_standing(&mut db, &mut register, current).unwrap();
        assert!(families.restore_registered(writer, |held| *held == 41, genesis, None).is_err());
        assert_eq!(db.family_cut(), head);
        assert_eq!(families.epoch(), epoch);

        let writer = LifecycleWriter::from_standing(&mut db, &mut register, current).unwrap();
        let copy = KeptCopy { id: [3; 16], token_key: [7; 32] };
        let copied = families.restore_registered(writer, |held| *held == 42, head, Some(copy)).unwrap();
        assert!(copied.copy.is_some() && copied.marker.is_none());
        assert_eq!(families.epoch(), epoch + 1);
        assert_eq!(register.held(), Some(&42));
        let writer = LifecycleWriter::from_standing(&mut db, &mut register, current).unwrap();
        let rewound = families.restore_registered(writer, |held| *held == 42, genesis, None).unwrap();
        assert!(rewound.marker.is_some());
        assert_eq!(families.epoch(), epoch + 2);
        assert_eq!(register.writer(), Epoch(id, 2));
        assert!(register.held().is_none());
        assert!(LifecycleWriter::from_standing(&mut db, &mut register, current).is_err());
    }

    #[test]
    fn exhausted_epoch_preserves_the_fence_until_an_authorized_drop() {
        let id = [1; 16];
        let mut db = MemoryDatabase::create(id, [9; 32]);
        let genesis = db.family_cut();
        apply(&mut db, 1, vec![definition()]);
        let head = db.family_cut();
        let last = Epoch(id, u64::MAX);
        let mut register = WriterRegister::detached(Standing::<_, Version, ()>::serving(last));
        db.publication = family::Publication::from_image(Some(WriterImage::Registered(register.stamp().unwrap())));
        let mut families = ManagedFamilies::default();
        families.register_root(&db, None).unwrap();
        let epoch = families.epoch();
        register.bind(&db).unwrap();
        register.suspend(&families, &mut db, last, head, Version(1)).unwrap();
        let writer = LifecycleWriter::from_standing(&mut db, &mut register, last).unwrap();
        assert!(families.restore_registered(writer, |_| true, genesis, Some(KeptCopy {
            id: [3; 16], token_key: [7; 32],
        })).is_err());
        let writer = LifecycleWriter::from_standing(&mut db, &mut register, last).unwrap();
        assert!(families.restore_registered(writer, |_| true, head, None).unwrap().marker.is_none());
        assert_eq!(db.family_cut(), head);
        assert_eq!(register.held(), Some(&Version(1)));
        assert!(families.fresh([3; 16]));

        let target = uuid::Uuid::from_bytes(id);
        let order = |coverage| DropOrder {
            custody: Custody::Managed, fence: Some(Version(1)),
            statement: Statement { dropped: target, listed: target, restore: None, coverage },
        };
        let family = |at| Coverage::Family { statement: [7; 32], fence_version: Some(Version(at)) };
        for coverage in [Coverage::TargetOnly, family(0), family(2), Coverage::EndedBranch { parent: target }] {
            let writer = LifecycleWriter::from_standing(&mut db, &mut register, last).unwrap();
            assert!(families.drop_registered(writer, order(coverage), |at| *at).is_err());
            assert_eq!(families.epoch(), epoch);
            assert!(families.published(id));
        }
        let writer = LifecycleWriter::from_standing(&mut db, &mut register, last).unwrap();
        families.drop_registered(writer, order(family(1)), |at| *at).unwrap();
        assert_eq!(families.epoch(), epoch + 1);
        assert!(families.retired_by_drop(id));
        assert!(db.require_live().is_err());
    }

    #[test]
    fn succession_returns_only_the_fence_of_an_eligible_writer() {
        let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut parent, 1, vec![definition()]);
        let mut families = ManagedFamilies::default();
        families.register_root(&parent, None).unwrap();
        let head = parent.family_cut();
        let serving = |db: &MemoryDatabase| {
            let mut register = WriterRegister::detached(Standing::<Epoch, u64, ()>::serving(Epoch(db.id, 1)));
            register.bind(db).unwrap();
            register
        };
        let mut live = serving(&parent);
        let detached = live.clone();
        assert!(SealWriter::from_standing(&parent, &detached, detached.writer()).is_err());
        let prior = live.writer();
        live.suspend(&families, &mut parent, prior, head, 43).unwrap();
        let order = || family::transition::ForkOrder {
            child: KeptCopy { id: [2; 16], token_key: [8; 32] }, feed_key: None,
            preparation: family::Preparation { key: None, began_millis: 0 },
        };
        let stopped_parent = SealWriter::from_standing(&parent, &live, prior).unwrap();
        assert!(families.fork_registered(stopped_parent, head.position, order(), ForkShare::Continue, Timestamp(1)).is_err());
        let hold = TerminalRetention::NONE;
        let fenced = SealWriter::from_standing(&parent, &live, prior).unwrap();
        assert!(matches!(families.seal_split(fenced, head, None, &[], hold), Err(SealError::Suspended(&43))));
        let lift = |writer| Lift { writer, head: &head, suspension: [1; 32] };
        live.resume(&families, &mut parent, lift(prior), |_| [1; 32], |_, _| ()).unwrap();
        let active = SealWriter::from_standing(&parent, &live, live.writer()).unwrap();
        let mut child = families.fork_registered(active, head.position, order(), ForkShare::Continue, Timestamp(1)).unwrap();
        let mut unrelated = MemoryDatabase::create([3; 16], [7; 32]);
        families.register_root(&unrelated, None).unwrap();
        let mut stopped = serving(&child);
        let child_cut = child.family_cut();
        assert!(stopped.suspend(&families, &mut child, stopped.writer(), child_cut, 42).is_err());
        let mut foreign = serving(&unrelated);
        let other_head = unrelated.family_cut();
        foreign.suspend(&families, &mut unrelated, foreign.writer(), other_head, 44).unwrap();
        assert!(SealWriter::from_standing(&parent, &stopped, stopped.writer()).is_err());
        assert!(SealWriter::from_standing(&child, &live, live.writer()).is_err());
        assert!(!parent.is_terminal() && !child.is_terminal());
        assert!(SealWriter::from_standing(&parent, &live, prior).is_err());
        assert!(!parent.is_terminal());
        let stale = family::transition::FamilyCut { time: None, ..head };
        let writer = || SealWriter::from_standing(&parent, &live, live.writer()).unwrap();
        let candidate = || SealWriter::from_standing(&child, &stopped, stopped.writer()).unwrap();

        assert!(matches!(families.seal_successor(writer(), stale, candidate(), hold),
            Err(SealError::HeadMoved(actual)) if actual == head));
        assert!(matches!(families.seal_successor(writer(), head, SealWriter::from_standing(&unrelated, &foreign, foreign.writer()).unwrap(), hold),
            Err(SealError::WrongParent(None))));
        assert!(matches!(families.seal_successor(writer(), head, candidate(), hold),
            Err(SealError::WrongParent(Some(actual))) if actual == head));
        families.attach_fork(&child).unwrap();
        stopped.suspend(&families, &mut child, stopped.writer(), child_cut, 42).unwrap();
        let candidate = || SealWriter::from_standing(&child, &stopped, stopped.writer()).unwrap();
        assert!(matches!(families.seal_successor(writer(), head, candidate(), hold),
            Err(SealError::Suspended(&42))));
        assert!(!parent.is_terminal() && !child.is_terminal());
        let child_lift = Lift { writer: stopped.writer(), head: &child_cut, suspension: [1; 32] };
        stopped.resume(&families, &mut child, child_lift, |_| [1; 32], |_, _| ()).unwrap();
        let candidate = || SealWriter::from_standing(&child, &stopped, stopped.writer()).unwrap();
        assert_eq!(families.seal_successor(writer(), head, candidate(), hold).unwrap(), parent.cut());
        assert!(matches!(families.seal_successor(writer(), stale, candidate(), hold),
            Err(SealError::Database(_))));
    }
}

#[test]
fn an_advanced_child_cannot_succeed_even_at_the_same_parent_head() {
    use super::family::{Families, KeptCopy, transition::{SealError, TerminalRetention}};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let mut families = Families::default();
    families.register_root(&db, None).unwrap();
    let cut = db.family_cut();
    let mut child = families.fork(&db, cut.position,
        KeptCopy { id: [2; 16], token_key: [8; 32] }, ForkShare::Continue).unwrap();
    families.attach_fork(&child).unwrap();
    apply(&mut child, 3, vec![put(1, "body", b"unit/one")]);
    families.begin().unwrap().observe(child.id, child.head, child.retained_floor().0).unwrap();
    assert!(matches!(families.seal_successor(db.standalone_writer(), cut, child.standalone_writer(), TerminalRetention::NONE),
        Err(SealError::ChildAdvanced)));
    assert!(!db.is_terminal());
}

#[test]
fn ordinary_history_is_closed_on_a_successor_even_when_its_image_is_still_held() {
    use super::family::{Families, KeptCopy, transition::TerminalRetention};
    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "body", b"unit/one")]);
    let mut families = Families::default();
    families.register_root(&db, None).unwrap();
    let cut = db.family_cut();
    let copy = families.fork(&db, cut.position, KeptCopy { id: [2; 16], token_key: [8; 32] }, ForkShare::Continue).unwrap();
    families.attach_fork(&copy).unwrap();
    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: ChangeProjection::Full };
    let changes = |db: &MemoryDatabase| db.changes(ChangeCursor::Commit(Version(0)), None, ChangeLimits::default(), &selection, &scope);
    assert!(changes(&db).is_ok());
    let hold = TerminalRetention::new(Timestamp(10), std::time::Duration::from_micros(5), 5).unwrap();
    families.seal_successor(db.standalone_writer(), cut, copy.standalone_writer(), hold).unwrap();
    assert!(changes(&db).is_err());
    assert!(db.feed_span(Version(0), None, Some(Version(1)), &scope).is_err());
    assert!(db.named_global_changes(&BTreeSet::new(), None, &scope).is_err());
    assert!(db.expired_keys(1, Timestamp(10), None).is_err());
    assert!(db.enroll_cursor(ChangeCursor::Commit(Version(1)), 4, b"reader", Timestamp(12), None).is_err());
    assert!(db.release_feed_pin(4, b"reader", Timestamp(12)).is_err());
    assert_eq!(db.family_cut(), cut);
    for (time, admitted) in [(14, true), (15, false), (16, false)] {
        assert_eq!(complete(db.read(&[], Some(1), &scope, 1 << 20, Timestamp(time), None)).is_ok(), admitted);
    }
    let mut frozen = MemoryDatabase::create([3; 16], [6; 32]);
    apply(&mut frozen, 1, vec![definition()]);
    frozen.seal().unwrap();
    assert!(changes(&frozen).is_ok());
}

#[test]
fn visible_rows_borrow_the_event_until_the_read_shape_changes() {
    use rtdb_typed::model::WRITTEN_COLUMN;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "body", b"unit/one")]);
    let data = &db.state.tables[&table()];
    let events = data.rows.values().next().unwrap();
    let (row, event) = data.visible(events, |_| false).next().unwrap();
    let raw = event.row().unwrap();
    assert!(matches!(row, Cow::Borrowed(value) if std::ptr::eq(value, raw)));
    assert!(matches!(data.row_versions(events, &BTreeSet::new()), Cow::Borrowed([value]) if std::ptr::eq(value, raw)));

    let mut def = data.def.clone();
    def.def.columns.push(ColumnDef {
        name: "extra".into(), ty: ColumnType::Utf8, nullable: true, backfill: Some(Value::Utf8("default".into())),
    });
    def.added.insert("extra".into(), event.at);
    assert!(matches!(event.read_row(&def), Some(Cow::Borrowed(_))));
    assert_eq!(event.stored_row(&def).as_ref(), Some(raw));
    assert_eq!(event.image(&def).unwrap().row.columns[WRITTEN_COLUMN], Value::Int64(event.at as i64));
    def.added.insert("extra".into(), event.at + 1);
    def.def.indexes.push(IndexDef { name: "by_commit".into(), kind: IndexKind::Ordered { columns: vec![WRITTEN_COLUMN.into()] } });
    let copied = event.stored_row(&def).unwrap();
    assert_eq!(event.read_row(&def).unwrap().as_ref(), &copied);
    assert_eq!(event.image(&def).unwrap().row, copied);
    let slice = ValidTime { from: 4, to: Some(7) };
    let Cow::Owned(shaped) = event.stored_slice(&def, slice).unwrap() else { panic!("changed row") };
    assert_eq!(shaped.valid, slice);
    assert_eq!(shaped.columns["extra"], Value::Utf8("default".into()));
    assert_eq!(shaped.columns[WRITTEN_COLUMN], Value::Int64(event.at as i64));
    assert_eq!(raw.valid, ValidTime::ALWAYS);
    assert!(!raw.columns.contains_key("extra"));
    assert!(!raw.columns.contains_key(WRITTEN_COLUMN));
}

#[test]
fn an_expired_winner_masks_its_predecessor_without_charging_the_page() {
    use rtdb_typed::read::{Admission, SectionSource};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def), put(1, "old", b"unit/one")]);
    let Mutation::Put { table: name, mut row } = put(1, "new", b"unit/one") else { unreachable!() };
    row.expires = Some(Instant::At(5));
    apply(&mut db, 2, vec![Mutation::Put { table: name, row }]);
    let data = &db.state.tables[&table()];
    let erased = BTreeSet::new();
    let source = source::MemorySections::new(&db, db.cut(), &ScopeFilter::Unrestricted, &db.state, &db.state.carries, &erased);
    let point = rtdb_typed::seek::row_point(&rtdb_value::place::row_key(b"one", &[1]));
    let mut budget = source::Budget::new(4096);
    let expired = complete(source.rows(&data.def, vec![point.clone()], Some(Timestamp(5)), &mut budget)).unwrap();
    assert!(expired[0].is_empty());
    assert_eq!(budget.charged(), 0);
    let live = complete(source.rows(&data.def, vec![point], None, &mut budget)).unwrap();
    assert_eq!(live[0].len(), 1);
    let (_, (row, _)) = &live[0][0];
    assert_eq!(row.columns["body"], Value::Utf8("new".into()));
    assert_eq!(budget.charged(), row.held_bytes() as u64);
}

#[test]
fn indexed_history_matches_scanned_windows_across_overwrites_and_gaps() {
    use rtdb_typed::changes::{ScannedVersions, window_closure};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "body", b"unit/one")]);
    let data = &db.state.tables[&table()];
    let seed = &data.rows.values().next().unwrap()[0];
    let mut events = EventList::default();
    let mut times = Vec::new();
    for at in 0..137 {
        let from = (at * 37) % 191 - 50;
        let valid = match at {
            0 => ValidTime::ALWAYS,
            17 => ValidTime { from, to: None },
            _ => ValidTime { from, to: Some(from + 1 + at % 11) },
        };
        let mut event = seed.clone();
        event.valid = valid;
        event.version.ordinal = at as u64;
        if at % 7 == 1 { event.operation = EventOperation::Delete(BTreeSet::new()); }
        if at % 13 == 4 { event.operation = EventOperation::Erased; }
        events.push(event);
        times.push(valid);
    }
    times.reverse();
    let all: Vec<_> = data.visible(&events, |_| false).collect();
    let scanned: ScannedVersions = times.iter().copied().collect();
    for from in (-55..155).step_by(3) {
        for to in [from + 1, from + 19, i64::MAX] {
            assert_eq!(window_closure(&events, from, to), window_closure(&scanned, from, to));
            let valid = ValidTime { from, to: (to != i64::MAX).then_some(to) };
            let actual: Vec<_> = data.overlapping(&events, valid, &BTreeSet::new()).collect();
            let expected = all.iter().filter(|(row, _)| row.valid.overlaps(&valid));
            assert!(actual.iter().map(|(row, event)| (row, event.version))
                .eq(expected.map(|(row, event)| (row, event.version))));
        }
    }
}

fn table() -> TableName { TableName::new("app", "notes").unwrap() }

fn perpetual_key(tag: u8) -> rtdb_value::retry_identity::RetryIdentity {
    let mut payload = [tag; 16];
    payload[0] = 1;
    payload[1] = tag;
    rtdb_value::retry_identity::RetryIdentity::perpetual(payload).unwrap()
}

fn put(id: u8, text: &str, unit: &[u8]) -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        bound_debits: Default::default(),
        id: vec![id], place: b"one".to_vec(), units: BTreeSet::from([unit.to_vec()]),
        valid_from: None, valid_to: None, expires: None,
        columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(text.into())))]),
    } }
}

fn apply(db: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>) -> Evidence {
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: Vec::new(), alternative: None, within: None, ops,
    };
    db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time))).unwrap()
}

fn apply_with_generations(
    db: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>, observations: impl IntoIterator<Item = GenerationUnit>,
) -> Evidence {
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: Vec::new(), alternative: None, within: None, ops,
    };
    let lease = GenerationLease::new(db.id, u64::from(time), Timestamp(1000), observations).unwrap();
    let SubmitOrder::Settled(evidence) = db.submit_ordered_with_erasure(
        &request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)),
        &reservation::Order { attempt: None }, None, Some(&lease),
    ) else { panic!("submission with current generations must settle") };
    evidence
}

fn cover(version: u64) -> u64 {

    version
}

#[test]
fn stamped_submits_bind_receipts_and_reads_to_the_erasure_dependency() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let before = db.cut().basis.position();
    let visibility = DecisionScope::unrestricted();
    let order = reservation::Order { attempt: None };
    let mut request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
        guards: Vec::new(), alternative: None, within: None, ops: vec![put(1, "body", b"unit/subject")],
    };
    let read = |db: &MemoryDatabase, at| complete(db.read(
        &[Query { shape: Shape::Count, ..text() }], Some(at), &ScopeFilter::Unrestricted,
        1 << 20, db.cut().system_time, None,
    )).unwrap();
    let survivor = cover(11);
    let SubmitOrder::Settled(recorded @ Evidence::Applied { .. }) = db.submit_ordered_with_erasure(
        &request, [4; 32], &visibility, Timestamp(2), &order, Some(survivor), None,
    ) else { panic!("the stamped submission must apply") };
    let committed = db.cut().basis.position();
    assert_eq!(db.custody_at(before).unwrap(), None);
    assert_eq!(db.custody_at(committed).unwrap(), Some(survivor));
    assert!(db.custody_at(committed + 1).is_err());
    assert_eq!(read(&db, before).custody_edep, None);
    assert_eq!(read(&db, committed).custody_edep, Some(survivor));
    assert!(matches!(db.submit_ordered_with_erasure(&request, [4; 32], &visibility, Timestamp(3), &order, Some(survivor), None),
        SubmitOrder::Settled(replay) if replay == recorded));
    let inherited = cover(41);
    assert!(matches!(db.submit_ordered_with_erasure(&request, [4; 32], &visibility, Timestamp(3), &order, Some(inherited), None),
        SubmitOrder::Refused(Refusal::KeyConflict)));
    assert_eq!(db.cut().basis.position(), committed);

    request.retry_key = perpetual_key(3);
    request.ops = vec![put(2, "other", b"unit/other")];
    assert!(matches!(db.submit_ordered_with_erasure(&request, [4; 32], &visibility, Timestamp(3), &order, Some(inherited), None),
        SubmitOrder::Settled(Evidence::Applied { .. })));
    assert_eq!(read(&db, db.cut().basis.position()).custody_edep, Some(inherited));
    assert_eq!(read(&db, committed).custody_edep, Some(survivor));

    request.retry_key = perpetual_key(4);
    request.ops = vec![Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None })];
    let erase = cover(90);
    assert!(matches!(db.submit_ordered_with_erasure(&request, [4; 32], &visibility, Timestamp(4), &order, Some(erase), None),
        SubmitOrder::Settled(Evidence::Applied { .. })));
    let masked = read(&db, committed);
    assert_eq!(db.custody_at(committed).unwrap(), masked.custody_edep);
    assert_eq!(db.custody_at(before).unwrap(), Some(erase));
    assert_eq!(masked.custody_edep, Some(erase));
    assert_eq!(masked.result.answers[0].answer, Answer::Count(0));

    use rtdb_typed::place_census::Start;
    let census = complete(db.place_census(rtdb_typed::place_census::Request {
        table: table(), start: Start::At(committed), limit: 1usize.try_into().unwrap(), hold: None,
    }, &ScopeFilter::Unrestricted)).unwrap();
    assert_eq!(census.custody_edep, Some(erase.clone()));
    let unknown = Query {
        predicate: Predicate { table: TableName::new("app", "missing").unwrap(), ..text().predicate },
        shape: Shape::Count, ..text()
    };
    let refused = complete(db.read(&[unknown], Some(committed), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(4), None))
        .err().expect("unknown table");
    assert_eq!(refused.reason.code, rtdb_typed::errors::UNKNOWN_TABLE);
    assert_eq!(refused.cover, Some(erase.clone()));
    assert_eq!(complete(db.read(&[], Some(committed), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(4), None)).unwrap().custody_edep, None);
}

#[test]
fn retained_custody_follows_ancestor_masks_without_importing_sibling_decisions() {
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    apply(&mut parent, 2, vec![put(1, "body", b"unit/subject")]);
    let at = parent.cut().basis.position();
    let mut child = parent.fork([2; 16], at, [8; 32], ForkShare::Branch(None)).unwrap();
    let sibling = parent.fork([3; 16], at, [7; 32], ForkShare::Branch(None)).unwrap();
    let close = |db: &mut MemoryDatabase, time: u8, cover| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![], alternative: None, within: None, ops: vec![erase_unit(b"unit/subject")],
        };
        assert!(matches!(db.submit_ordered_with_erasure(
            &request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)),
            &reservation::Order { attempt: None }, Some(cover), None,
        ), SubmitOrder::Settled(Evidence::Applied { .. })));
    };
    close(&mut child, 3, 0);
    assert_eq!(child.custody_at(at).unwrap(), Some(0));
    assert_eq!(parent.custody_at(at).unwrap(), None);
    assert_eq!(sibling.custody_at(at).unwrap(), None);
    close(&mut parent, 4, 17);
    for member in [&parent, &child, &sibling] {
        assert_eq!(member.custody_at(at).unwrap(), Some(17));
    }
}

#[test]
fn r97_a_short_unit_leaves_the_embedded_retry_key_available() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let before = db.head;
    let mut request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(),
        retry_key: perpetual_key(2), guards: vec![], alternative: None, within: None,
        ops: vec![put(1, "body", &[0; 7])],
    };
    let visibility = DecisionScope::unrestricted();
    assert_eq!(db.submit(&request, [4; 32], &visibility, Timestamp(2)), Err(Refusal::UnitIdTooShort));
    assert_eq!(db.head, before);

    request.ops = vec![put(1, "body", &[0; 8])];
    assert!(matches!(db.submit(&request, [4; 32], &visibility, Timestamp(2)), Ok(Evidence::Applied { .. })));
}

#[test]
fn embedded_ordered_binding_uses_the_caller_unit_and_refuses_a_closed_proposal() {
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};
    use rtdb_value::scope::WriteLabels;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    db.witness_time(Timestamp(0));
    apply(&mut db, 1, vec![definition(), Mutation::DefineGoverned {
        def: binding::definition(), visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() },
    }]);
    let place = b"singleton".to_vec();
    let subject = [7; 32];
    let cell = db.binding_cell(&place, &subject);
    let old = BoundUnit::new_dated(cell, 0, [1; 10]).unwrap();
    let next = BoundUnit::new_dated(cell, 0, [2; 10]).unwrap();
    let scope = ScopeFilter::PublicOnly.for_decision().with_write_labels(WriteLabels::Only([place.clone()].into()));
    let submit = |db: &mut MemoryDatabase, time: u8, unit| {
        let Mutation::Put { table, mut row } = put(time, "body", b"fixture!") else { unreachable!() };
        row.units.clear();
        let binding = BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(unit) };
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![], alternative: None, within: None,
            ops: vec![Mutation::PutBound { table, row, bindings: vec![binding] }],
        };
        db.submit(&request, [4; 32], &scope, Timestamp(i64::from(time)))
    };
    assert!(matches!(submit(&mut db, 2, old), Ok(Evidence::Applied { .. })));
    assert!(matches!(submit(&mut db, 3, old), Ok(Evidence::Applied { .. })));
    assert_eq!(submit(&mut db, 4, next), Err(Refusal::BindingConflict {
        mutation: 0, current: old, binding_ref_index: 0,
        binding_ref: BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(next) },
    }));
    apply(&mut db, 5, vec![Mutation::Erase(EraseUnits { units: [old.bytes()].into(), permit: [1; 32], hold: None, requested_at: None })]);
    assert_eq!(submit(&mut db, 6, old), Err(Refusal::BindingClosed {
        mutation: 0, binding_ref_index: 0,
        binding_ref: BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(old) },
    }));
    assert!(matches!(submit(&mut db, 7, next), Ok(Evidence::Applied { .. })));
}

#[test]
fn embedded_binding_enforces_the_inherited_proposal_horizon_and_witnessed_lower_bound() {
    use std::time::Duration;
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};

    let mut parent = MemoryDatabase::create([1; 16], [9; 32])
        .with_binding_proposal_window(Duration::from_secs(12), Duration::from_secs(2));
    apply(&mut parent, 1, vec![definition(), Mutation::DefineGoverned {
        def: binding::definition(), visibility: ScopeTagColumn { column: "_place".into() },
    }]);
    let mut db = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let place = b"point".to_vec();
    let subject = [7; 32];
    let cell = db.binding_cell(&place, &subject);
    let bound_put = |mint_ms| {
        let Mutation::Put { table, mut row } = put(2, "body", b"fixture") else { unreachable!() };
        row.units.clear();
        Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId([2; 16])).bytes(),
            retry_key: perpetual_key(2),
            guards: vec![], alternative: None, within: None,
            ops: vec![Mutation::PutBound {
                table, row, bindings: vec![BindingRef {
                    place: place.clone(), subject,
                    intent: BindingIntent::Propose(BoundUnit::new_dated(cell, mint_ms, [1; 10]).unwrap()),
                }],
            }],
        }
    };
    let submit = |db: &mut MemoryDatabase, mint_ms| {
        db.submit(&bound_put(mint_ms), [4; 32], &DecisionScope::unrestricted(), Timestamp(40_000_000))
    };
    assert_eq!(submit(&mut db, 35_000), Err(Refusal::InvalidMutation { mutation: 0 }));
    db.witness_time(Timestamp(39_000_000));
    assert_eq!(submit(&mut db, 34_999), Err(Refusal::BindingProposalExpired { mutation: 0, binding_ref_index: 0 }));
    assert_eq!(submit(&mut db, 44_001), Err(Refusal::InvalidMutation { mutation: 0 }));
    assert!(matches!(submit(&mut db, 35_000), Ok(Evidence::Applied { .. })));
}

#[test]
fn embedded_family_subject_hits_keep_the_members_exact_labels_and_ceiling() {
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit, SubjectHit};
    use rtdb_value::scope::{ScopeGrant, ProtectedRowUnreadable};

    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition(), Mutation::DefineGoverned {
        def: binding::definition(), visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() },
    }]);
    let subject = [7; 32];
    let issue = |db: &mut MemoryDatabase, time, place: &[u8]| {
        db.witness_time(Timestamp(0));
        let unit = BoundUnit::new_dated(db.binding_cell(place, &subject), 0, [time; 10]).unwrap();
        let binding = BindingRef { place: place.to_vec(), subject, intent: BindingIntent::Propose(unit) };
        let Mutation::Put { table, mut row } = put(time, "body", b"fixture") else { unreachable!() };
        row.units.clear();
        assert!(matches!(apply(db, time, vec![
            Mutation::PutBound { table, row, bindings: vec![binding] },
        ]), Evidence::Applied { .. }));
        unit
    };
    let inherited_place = b"family\0inherited";
    let own_place = b"family\0own";
    let inherited = issue(&mut parent, 2, inherited_place);
    let mut directory = family::Families::default();
    directory.register_root(&parent, None).unwrap();
    let copy = family::KeptCopy { id: [2; 16], token_key: [8; 32] };
    let mut child = directory.fork(&parent, parent.head, copy, ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&child).unwrap();
    let own = directory.control(&mut child, |child| issue(child, 4, own_place)).unwrap();
    let routes = Predicate {
        table: binding::table(), places: BTreeSet::new(), families: [b"family".to_vec()].into(),
        valid: ValidSelect::All, filter: None,
    };
    let unrestricted = ScopeFilter::Unrestricted;

    let scan = |directory: &family::Families, db: &MemoryDatabase, scope: &ScopeFilter, after: Option<&[u8]>| {
        let request = family::SubjectRequest {
            routes: &routes, scope, subject, after,
            grant: binding::SubjectGrant::new(8, 1, 4).unwrap(), member_bytes: 1 << 20, cursor_bytes: 8192,
        };
        complete(directory.subjects(&parent, request, |id, _| {
            if id == parent.id { Ok(&parent) } else if id == db.id { Ok(db) } else { Err(()) }
        }))
    };
    let intake = scan(&directory, &child, &unrestricted, None).unwrap();
    let token = intake.next.as_deref().unwrap();
    assert_eq!((intake.hits.len(), intake.rows_scanned), (1, 1));
    assert!(matches!(scan(&directory, &child, &ScopeFilter::PublicOnly, Some(token)),
        Err(family::ScanFailure { error: family::ScanError::InvalidCursor, .. })));
    let mut retired = directory.clone();
    assert!(retired.retire(child.id));
    assert!(matches!(scan(&retired, &child, &unrestricted, Some(token)),
        Err(family::ScanFailure { error: family::ScanError::Retired(_), .. })));
    let member_database_id = DatabaseId([2; 16]);
    let first = complete(child.family_subject_member_page(
        &routes, subject, None, 4, None, &unrestricted, 1 << 20, std::num::NonZeroU32::MIN,
    )).unwrap();
    assert_eq!(first.hits, [SubjectHit { member_database_id, unit: inherited, place: inherited_place.to_vec() }]);
    assert_eq!(first.hits[0].label(), inherited_place);
    assert_eq!(first.rows_scanned, 1);
    assert!(child.answers.lock().unwrap().is_empty());

    directory.control(&mut child, |child| issue(child, 5, b"family\0later")).unwrap();
    let mut after = Some(token.to_vec());
    let mut hits = vec![];
    while let Some(token) = after {
        let resumed = scan(&directory, &child, &unrestricted, Some(&token)).unwrap();
        assert!(resumed.rows_scanned <= 1 && resumed.hits.len() <= resumed.rows_scanned as usize);
        assert_ne!(resumed.next.as_ref(), Some(&token));
        hits.extend(resumed.hits);
        after = resumed.next;
    }
    let previous = first.hits[0].clone();
    let current = SubjectHit { member_database_id, unit: own, place: own_place.to_vec() };
    assert_eq!(hits, [previous.clone(), current.clone()]);
    assert!(child.answers.lock().unwrap().is_empty());

    let scoped = ScopeFilter::scoped(ScopeGrant {
        read: [own_place.to_vec()].into(), write: BTreeSet::new(),
    });
    let refusal = complete(child.family_subject_member_page(
        &routes, subject, None, 2, None, &scoped, 1 << 20, std::num::NonZeroU32::MIN,
    )).err().unwrap();
    assert_eq!(refusal.reason.kind, Anomaly::from(ProtectedRowUnreadable).kind);
    let exact = Predicate { places: [own_place.to_vec()].into(), families: BTreeSet::new(), ..routes };
    let exact_page = complete(child.family_subject_member_page(
        &exact, subject, None, 2, None, &scoped, 1 << 20, std::num::NonZeroU32::MIN,
    )).unwrap();
    assert_eq!(exact_page.hits, [current.clone()]);

    let places = [own_place.to_vec(), inherited_place.to_vec()].into();
    let scoped = ScopeFilter::scoped(ScopeGrant { read: places, write: BTreeSet::new() });
    let exact = Predicate { places: [own_place.to_vec(), inherited_place.to_vec()].into(), ..exact };
    let mut position = None;
    let mut hits = vec![];
    loop {
        let page = complete(child.family_subject_member_page(
            &exact, subject, Some(first.ceiling), 3, position, &scoped, 1 << 20, std::num::NonZeroU32::MIN,
        )).unwrap();
        hits.extend(page.hits);
        position = page.next;
        if position.is_none() { break; }
    }
    assert_eq!(hits, [previous, current]);
    assert!(child.answers.lock().unwrap().is_empty());

}

#[test]
fn lineage_attach_journals_child_units_and_adoption_replaces_only_its_attachment() {
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};
    use rtdb_value::scope::WriteLabels;

    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    parent.witness_time(Timestamp(0));
    let governed = |def| Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "_place".into() } };
    apply(&mut parent, 1, vec![definition(), governed(binding::definition()), governed(binding::attachment_definition())]);
    let birth = parent.cut().basis.position();
    let mut child = parent.fork([2; 16], birth, [8; 32], ForkShare::Branch(None)).unwrap();
    child.witness_time(Timestamp(0));
    let descendant = DatabaseId(child.id);
    let subject = [7; 32];
    let place = |n: u8| vec![n];
    let unit = |n| BoundUnit::new_dated(parent.binding_cell(&place(n), &subject), 0, [n; 10]).unwrap();
    let [first, second] = [unit(1), unit(2)];
    let bound_put = |id, place, intent| {
        let Mutation::Put { table, mut row } = put(id, "journal", b"fixture") else { unreachable!() };
        row.units.clear();
        Mutation::PutBound { table, row, bindings: vec![BindingRef { place, subject, intent }] }
    };
    apply(&mut child, 2, vec![
        bound_put(1, place(1), BindingIntent::Propose(first)),
        bound_put(2, place(2), BindingIntent::Propose(second)),
    ]);
    let attach = |id, unit| bound_put(id, place(id), BindingIntent::Attach { unit, descendant });
    let adopt = |id, unit| bound_put(id, place(id), BindingIntent::Adopt { unit, descendant });
    let submit = |db: &mut MemoryDatabase, time: u8, ops, visibility: &DecisionScope| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![], alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], visibility, Timestamp(i64::from(time)))
    };
    let no_write = DecisionScope::unrestricted().with_write_labels(WriteLabels::Only(BTreeSet::new()));
    assert_eq!(submit(&mut parent, 2, vec![attach(1, first)], &no_write), Err(Refusal::ProtectedRowUnreadable));
    assert_eq!(parent.cut().basis.position(), birth);

    apply(&mut parent, 2, vec![attach(1, first), attach(2, second)]);
    apply(&mut parent, 3, vec![attach(1, first)]);
    assert!(parent.state.tables[&binding::table()].rows.is_empty());
    let attachment = &parent.state.tables[&binding::attachment_table()];
    assert_eq!(attachment.rows.len(), 2);
    assert!(attachment.rows.values().all(|events| events.len() == 1));

    let routes = Predicate { table: binding::table(), places: [place(1), place(2)].into(),
        families: BTreeSet::new(), valid: ValidSelect::All, filter: None };
    let page = |db: &MemoryDatabase, mut ceiling, mut next| loop {
        let result = complete(db.family_subject_member_page(
            &routes, subject, ceiling, 1, next, &ScopeFilter::Unrestricted, 1 << 20, std::num::NonZeroU32::MIN,
        )).unwrap();
        assert!(result.rows_scanned <= 1);
        if !result.hits.is_empty() || result.next.is_none() { break result; }
        ceiling = Some(result.ceiling);
        next = result.next;
    };
    let native = DecisionScope::unrestricted();
    let raw_delete = Mutation::Delete { table: binding::attachment_table(), place: place(1), id: first.anchor().digest().0.to_vec(), units: Default::default() };
    assert_eq!(submit(&mut parent, 4, vec![raw_delete], &native), Err(Refusal::InvalidMutation { mutation: 0 }));
    let intake = parent.cut().basis.position();
    apply(&mut parent, 4, vec![adopt(1, first)]);
    let prior = page(&parent, Some(intake), None);
    let remaining = page(&parent, Some(intake), prior.next);
    assert_eq!([prior.hits[0].unit, remaining.hits[0].unit].into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([first, second]));
    let live_binding = &parent.state.tables[&binding::table()];
    assert_eq!(live_binding.rows.len(), 1);
    let one = page(&parent, None, None);
    assert_eq!(one.hits[0].unit, first);
    let two = page(&parent, Some(one.ceiling), one.next);
    assert_eq!(two.hits[0].unit, second);

    child.restore(birth, Timestamp(3)).unwrap();
    assert!(matches!(submit(&mut parent, 5, vec![adopt(2, second)], &native), Err(Refusal::BindingClosed { .. })));
    child.drop_database().unwrap();
    assert_eq!(submit(&mut parent, 5, vec![attach(2, second)], &native), Err(Refusal::InvalidMutation { mutation: 0 }));
    let one = page(&parent, None, None);
    assert_eq!(page(&parent, Some(one.ceiling), one.next).hits[0].unit, second);

    apply(&mut parent, 5, vec![Mutation::Erase(EraseUnits { units: [second.bytes()].into(), permit: [1; 32], hold: None, requested_at: None })]);
    let one = page(&parent, None, None);
    assert_eq!(one.hits[0].unit, first);
    assert!(page(&parent, Some(one.ceiling), one.next).hits.is_empty());
}

#[test]
fn named_global_generation_mismatch_refuses_before_advancing_the_head() {
    use rtdb_typed::submit::GlobalRef;

    let mut database = MemoryDatabase::create([1; 16], [2; 32]);
    let principal = [3; 32];
    let scope = DecisionScope::unrestricted();
    let key = b"installed-program".to_vec();
    let request = |retry, expected: Option<Version>| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(retry),
        guards: expected.into_iter().map(|generation| Guard::Global {
            record: GlobalRef::Named(key.clone()), generation,
        }).collect(),
        ops: vec![Mutation::SetGlobal { key: key.clone(), value_digest: [retry; 32] }],
        alternative: None,
        within: None,
    };
    let mut request_without_expectation = request(1, None::<Version>);
    let other = b"serving-generation".to_vec();
    request_without_expectation.ops.push(Mutation::SetGlobal { key: other.clone(), value_digest: [8; 32] });
    let first = database.submit(&request_without_expectation, principal, &scope, Timestamp(10)).unwrap();
    let Evidence::Applied { head, .. } = first else { panic!("the named global is installed") };
    let first_generation = head.cut.through;
    assert!(database.submit(&request(2, Some(first_generation)), principal, &scope, Timestamp(20)).is_ok());
    let latest = database.head;
    let mut stale = request(3, Some(first_generation));
    stale.guards.insert(0, Guard::Global { record: GlobalRef::Named(other), generation: first_generation });
    assert_eq!(database.submit(&stale, principal, &scope, Timestamp(30)), Err(Refusal::GlobalChangedAt { guard: 1 }));
    assert_eq!(database.head, latest);
    assert!(matches!(database.submit(&request_without_expectation, principal, &scope, Timestamp(40)), Ok(Evidence::Applied { .. })));
    assert_eq!(database.head, latest);
}

#[test]
fn a_lost_window_refusal_replays_at_its_original_cut_after_another_commit() {
    use rtdb_typed::submit::{HistoryWindow, WindowSide};
    let mut db = MemoryDatabase::create([1; 16], [2; 32]);
    let principal = [4; 32];
    let scope = DecisionScope::unrestricted();
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(),
        retry_key: perpetual_key(1), guards: Vec::new(), alternative: None,
        ops: vec![Mutation::SetGlobal { key: b"refused".to_vec(), value_digest: [1; 32] }],
        within: Some(HistoryWindow::Before(Timestamp(10))),
    };
    let order = reservation::Order::default();
    let _lost = db.submit_ordered(&request, principal, &scope, Timestamp(10), &order);
    assert_eq!(db.head, 1);
    assert_eq!(db.retry_route([5; 32], &request.retry_key, None), RetryRoute::Fresh);
    apply(&mut db, 20, vec![Mutation::SetGlobal { key: b"later".to_vec(), value_digest: [2; 32] }]);
    let restricted = ScopeFilter::PublicOnly.for_decision();
    assert_eq!(db.submit(&request, principal, &restricted, Timestamp(30)), Ok(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late))),
        "a retained receipt answers its retry under a narrower grant");
    let fresh = Submit { retry_key: perpetual_key(2), within: None, ..request.clone() };
    assert_eq!(db.submit(&fresh, principal, &restricted, Timestamp(30)), Err(Refusal::Unauthorized));
    let mut rebound = request.clone();
    rebound.ops = vec![definition(), definition()];
    assert_eq!(db.submit(&rebound, principal, &scope, Timestamp(30)), Err(Refusal::KeyConflict));
    let mut foreign = request.clone();
    foreign.database_id = LogId::of(DatabaseId([9; 16])).bytes();
    assert!(matches!(db.submit(&foreign, principal, &scope, Timestamp(30)), Err(Refusal::HistoryRegressed { .. })));
    let SubmitOrder::RecordedRefusal { head, cause } =
        db.submit_ordered(&request, principal, &scope, Timestamp(30), &order)
    else { panic!("the lost answer must still occupy its slot") };
    assert_eq!(cause, Refusal::OutsideWindow(WindowSide::Late));
    assert_eq!((head.cut.through, head.time), (Version(1), Some(Timestamp(10))));
    assert_eq!(db.head, 2);
    db.restore(0, Timestamp(40)).unwrap();
    assert_eq!(db.submit(&request, principal, &scope, Timestamp(50)), Err(Refusal::RetryUnverifiable { position: Version(1) }));
}

#[test]
fn a_bounded_key_replays_until_the_witnessed_bound_reaches_its_horizon_and_is_refused_from_there_on() {
    let mut database = MemoryDatabase::create([1; 16], [2; 32]);
    let principal = [3; 32];
    let scope = DecisionScope::unrestricted();
    let request = |horizon, value| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(horizon), [7; 16]).unwrap(),
        guards: vec![],
        ops: vec![Mutation::SetGlobal { key: b"installed-program".to_vec(), value_digest: [value; 32] }],
        alternative: None,
        within: None,
    };
    assert_eq!(database.submit(&request(10, 1), principal, &scope, Timestamp(10)), Err(Refusal::KeyExpired), "a horizon already reached admits nothing");
    let first = database.submit(&request(100, 1), principal, &scope, Timestamp(20)).unwrap();
    database.witness_time(Timestamp(99));
    assert_eq!(database.submit(&request(100, 1), principal, &scope, Timestamp(120)).unwrap(), first);
    let fresh = Submit {
        retry_key: rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(100), [8; 16]).unwrap(),
        ..request(100, 2)
    };
    let second = database.submit(&fresh, principal, &scope, Timestamp(121)).unwrap();
    assert!(matches!(second, Evidence::Applied { .. }));
    assert_eq!(database.submit(&fresh, principal, &scope, Timestamp(122)).unwrap(), second);
    database.witness_time(Timestamp(100));
    database.witness_time(Timestamp(99));
    let head = database.head;
    assert_eq!(database.submit(&fresh, principal, &scope, Timestamp(130)), Err(Refusal::KeyExpired));
    assert_eq!(database.submit(&request(100, 1), principal, &scope, Timestamp(130)), Err(Refusal::KeyExpired));
    assert_eq!(database.submit(&request(100, 2), principal, &scope, Timestamp(130)), Err(Refusal::KeyExpired));
    assert_eq!(database.head, head);
}

#[test]
fn restored_slots_keep_the_original_position_without_erase_dependencies() {
    let mut db = MemoryDatabase::create([1; 16], [2; 32]);
    apply(&mut db, 1, vec![definition()]);
    let at = db.cut().basis.position();
    let principal = [4; 32];
    let key = perpetual_key(7);
    let operation = put(1, "body", b"unit/subject");
    assert!(matches!(apply(&mut db, 7, vec![operation]), Evidence::Applied { .. }));
    let used = db.cut().basis.version();
    let slot = rtdb_typed::submit::receipt_key(&principal, &key);
    assert_eq!(db.receipts[&slot].position(), used);
    assert!(matches!(&db.receipts[&slot], MemoryReceipt::Comparable { units, .. } if !units.is_empty()));
    db.restore(at, Timestamp(8)).unwrap();
    let masked = &db.receipts[&slot];
    assert!(matches!(masked, MemoryReceipt::Redacted { position } if *position == used));
    assert_eq!(masked.read(&BTreeSet::new(), |_, _| panic!("masked slot consulted family history")),
        RetainedReceipt::Redacted { position: used });
    db.undo_receipts(at);
    assert_eq!(db.receipts[&slot].position(), used);
}

#[test]
fn reclamation_and_expiry_are_irreversible_across_restore_and_historical_fork_while_perpetual_stays() {
    let mut database = MemoryDatabase::create([1; 16], [2; 32]);
    let principal = [3; 32];
    let scope = DecisionScope::unrestricted();
    let bounded_key = rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(100), [7; 16]).unwrap();
    let perpetual_key = rtdb_value::retry_identity::RetryIdentity::perpetual([0xff; 16]).unwrap();
    let submit = |db_id: [u8; 16], retry_key: rtdb_value::retry_identity::RetryIdentity, value: u8| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db_id)).bytes(),
        retry_key,
        guards: vec![],
        ops: vec![Mutation::SetGlobal { key: b"k".to_vec(), value_digest: [value; 32] }],
        alternative: None,
        within: None,
    };

    let before_use = database.cut();
    database.submit(&submit([1; 16], bounded_key.clone(), 1), principal, &scope, Timestamp(20)).unwrap();
    let perpetual_res = database.submit(&submit([1; 16], perpetual_key.clone(), 2), principal, &scope, Timestamp(30)).unwrap();
    let perpetual_pos = database.cut().basis.version();

    // Before horizon, nothing reclaims.
    database.witness_time(Timestamp(99));
    assert_eq!(database.reclaim_expired_receipts(), 0);

    // At horizon, only the bounded receipt reclaims; the perpetual receipt stays.
    database.witness_time(Timestamp(100));
    assert_eq!(database.reclaim_expired_receipts(), 1);
    assert_eq!(database.submit(&submit([1; 16], bounded_key.clone(), 1), principal, &scope, Timestamp(110)), Err(Refusal::KeyExpired));
    assert_eq!(database.submit(&submit([1; 16], perpetual_key.clone(), 2), principal, &scope, Timestamp(110)).unwrap(), perpetual_res);

    // H4: A fork at the older cut before the key was ever used still refuses the expired bounded key.
    let mut child = database.fork([9; 16], before_use.basis.position(), [4; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(child.submit(&submit([9; 16], bounded_key.clone(), 9), principal, &scope, Timestamp(110)), Err(Refusal::KeyExpired));

    // H5: Restoring to before the key was used after expiry & reclamation still refuses the expired bounded key
    // and never re-executes it, while the undone perpetual receipt stays occupied (Redacted -> RetryUnverifiable).
    database.restore(before_use.basis.position(), Timestamp(120)).unwrap();
    assert_eq!(database.submit(&submit([1; 16], bounded_key, 1), principal, &scope, Timestamp(130)), Err(Refusal::KeyExpired));
    assert_eq!(database.submit(&submit([1; 16], perpetual_key, 2), principal, &scope, Timestamp(130)), Err(Refusal::RetryUnverifiable { position: perpetual_pos }));
}

#[test]
fn a_fork_inherits_each_recorded_answer_at_its_cut_and_a_filtered_fork_inherits_none() {
    use rtdb_history::fork_scope::ForkScopeFilter;
    use rtdb_value::place::Selector;

    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    apply(&mut parent, 2, vec![put(1, "fox", b"unit/one")]);
    let cut = parent.head;
    apply(&mut parent, 3, vec![put(2, "later", b"unit/two")]);
    // The same caller sends the key again, now to the child.
    let again = |db: &mut MemoryDatabase, key, time| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(key),
            guards: Vec::new(), alternative: None, within: None, ops: vec![put(3, "twice", b"unit/one")],
        };
        let before = db.head;
        (db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(time)), db.head > before)
    };
    for (id, share) in [(2, ForkShare::Continue), (3, ForkShare::Branch(None))] {
        let child = parent.fork([id; 16], cut, [8; 32], share).unwrap();
        let mut reopened = MemoryDatabase::from_full_snapshot_bytes([8; 32], &child.export_full_snapshot_bytes().unwrap()).unwrap();
        let mut grandchild = child.fork([id + 10; 16], cut, [7; 32], share).unwrap();
        let mut child = child;
        for db in [&mut child, &mut reopened, &mut grandchild] {
            let retained = db.evidence_retention();
            assert_eq!(retained.frames_from(), Version(cut));
            assert!(retained.keeps_receipt(Version(1), None));
            let inherited = db.retained_applied_frames()[&Version(1)];
            assert_eq!(inherited, parent.retained_applied_frames()[&Version(1)]);
            assert!(db.local_commit(1).is_none());
            assert!(!retained.keeps_receipt(Version(cut + 1), None));
            // The fingerprint names the database, so the child does not repeat the parent's answer. It applies nothing.
            assert_eq!(again(db, 2, 5), (Err(Refusal::KeyConflict), false));
            assert!(matches!(again(db, 3, 6), (Ok(Evidence::Applied { .. }), true)), "the cut has no decision under this key");
        }
    }

    let filter = ForkScopeFilter::builder().select(table().table_ref(), Selector::Places([b"one".to_vec()].into())).unwrap().build().unwrap();
    let mut filtered = parent.fork([4; 16], cut, [8; 32], ForkShare::Branch(Some(&filter))).unwrap();
    assert!(!filtered.evidence_retention().keeps_receipt(Version(cut), None));
    assert!(matches!(again(&mut filtered, 2, 5), (Ok(Evidence::Applied { .. }), true)));
    let decided = filtered.cut().basis.version();
    assert!(!filtered.evidence_retention().keeps_receipt(Version(cut + 1), None));
    assert!(filtered.evidence_retention().keeps_receipt(decided, None));
    filtered.witness_time(Timestamp(10));
    let retained = filtered.evidence_retention();
    assert!(!retained.keeps_receipt(decided, Some(Timestamp(10))));
    assert!(retained.keeps_receipt(decided, Some(Timestamp(11))));
    assert_eq!(retained.sparse_from(Some(Version(1))), Version(1));
    assert_eq!(retained.sparse_from(None), Version(cut));

    let used = parent.head;
    parent.restore(cut, Timestamp(7)).unwrap();
    let mut child = parent.fork([5; 16], parent.head, [8; 32], ForkShare::Continue).unwrap();
    assert_eq!(again(&mut child, 3, 8), (Err(Refusal::RetryUnverifiable { position: Version(used) }), false),
        "an undone answer stays occupied in the child");

    let mut child = parent.fork([6; 16], cut, [8; 32], ForkShare::Continue).unwrap();
    apply(&mut parent, 9, vec![erase_unit(b"unit/one")]);
    child.purge(Timestamp(10)).unwrap();
    assert_eq!(again(&mut child, 2, 11), (Err(Refusal::RetryUnverifiable { position: Version(cut) }), false),
        "an erase of the parent reaches the answer that the child inherited");
}

#[test]
fn a_restore_ends_each_pin_above_its_cap_and_keeps_the_others() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    for time in 1..=3 { apply(&mut db, time, if time == 1 { vec![definition()] } else { vec![put(time, "fox", b"unit/one")] }); }
    let enroll = |db: &mut MemoryDatabase, after, id, time| {
        db.enroll_cursor(ChangeCursor::Commit(Version(after)), id, b"reader", Timestamp(time), None).unwrap()
    };
    let kept = enroll(&mut db, 2, 1, 4);
    let undone = enroll(&mut db, 3, 2, 5);
    db.pin_feed(FeedPinRequest {
        database: DatabaseId(db.id), client_id: 3, after: Version(3), until: Timestamp(1000), class: PinClass::Read,
    }, b"reader", PinTerms::default(), Timestamp(6)).unwrap();
    db.restore(2, Timestamp(7)).unwrap();
    assert!(db.live_feed_pin(b"reader", 3).is_none());
    assert!(db.release_cursor_pin(undone, Timestamp(8)).is_err(), "the restore ended it");
    let marker = db.head;
    let mut again = enroll(&mut db, 2, 2, 9);
    assert!(again.enrollment().0 > marker, "the name is free for a new enrollment below the old cursor");
    db.advance_cursor_pin(&mut again, ChangeCursor::Commit(Version(marker)), Timestamp(10)).unwrap();
    assert_eq!(db.reclaim(Version(db.head)).unwrap().floor.basis.version(), Version(2), "a pin at the cap still holds it");
    db.release_cursor_pin(kept, Timestamp(11)).unwrap();
    assert_eq!(db.reclaim(Version(db.head)).unwrap().floor.basis.version(), Version(marker), "no undone pin holds the floor");
}

#[test]
fn held_global_generations_follow_the_retained_cut_and_its_incarnation() {
    use rtdb_typed::submit::GlobalRef;

    let mut database = MemoryDatabase::create([1; 16], [2; 32]);
    let register = b"selector".to_vec();
    let records = [GlobalRef::Named(register.clone()), GlobalRef::Named(b"absent".to_vec())];
    let scope = DecisionScope::unrestricted();
    let request = |retry| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(retry), guards: vec![],
        ops: vec![Mutation::SetGlobal { key: register.clone(), value_digest: [retry; 32] }],
        alternative: None, within: None,
    };
    let genesis = database.cut();
    let keys = BTreeSet::from([register.clone()]);
    let start = database.named_global_changes(&keys, None, scope.read_scope()).unwrap().cursor;
    database.submit(&request(1), [3; 32], &scope, Timestamp(10)).unwrap();
    let first = database.cut();
    database.submit(&request(2), [3; 32], &scope, Timestamp(20)).unwrap();
    let undone = database.cut();
    let ordered = database.named_global_changes(&keys, Some(start), scope.read_scope()).unwrap();
    assert_eq!(ordered.changes.iter().map(|change| change.generation).collect::<Vec<_>>(),
        [first.basis.version(), undone.basis.version()]);
    let restored = database.restore(first.basis.position(), Timestamp(30)).unwrap();
    assert!(database.named_global_changes(&keys, Some(ordered.cursor), scope.read_scope()).is_err());
    let mut resume = database.named_global_changes(&keys, None, scope.read_scope()).unwrap().cursor;
    resume.position = first.basis.version();
    let reopened = database.named_global_changes(&keys, Some(resume), scope.read_scope()).unwrap();
    assert!(reopened.changes.is_empty());
    assert_eq!(reopened.cursor.position, restored.basis.version());
    assert!(database.named_global_changes(&keys, None, &ScopeFilter::PublicOnly).is_err());

    let read = |cut| database.global_generations_at(cut, &records, scope.read_scope());
    assert_eq!(read(genesis.basis).unwrap().entries, vec![(records[0].clone(), None), (records[1].clone(), None)]);
    let first_read = read(first.basis).unwrap();
    assert_eq!(first_read.cut, first);
    assert_eq!(first_read.incarnation.marker, Version(0));
    assert_eq!(first_read.entries[0].1, Some(first.basis.version()));
    assert!(read(undone.basis).is_err());
    let restored_read = read(restored.basis).unwrap();
    assert_eq!(restored_read.incarnation.marker, restored.basis.version());
    assert_eq!(restored_read.entries, first_read.entries);
    assert!(read(Cut::new([2; 16], first.basis.position())).is_err());
    assert!(database.global_generations_at(restored.basis, &records, &ScopeFilter::PublicOnly).is_err());
}

fn definition() -> Mutation {
    Mutation::Define(TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "body".into(), kind: IndexKind::Text {
            column: "body".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        } }],
        valid_mode: false.into(), expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    })
}

fn census_put(place: &[u8], id: u8, unit: &[u8]) -> Mutation {
    let Mutation::Put { table, mut row } = put(id, "occupied", unit) else { unreachable!() };
    row.place = place.to_vec();
    Mutation::Put { table, row }
}

#[test]
fn a_wide_predicate_guard_checks_the_last_selected_place() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let places = (0..100u32).map(|id| id.to_be_bytes().to_vec()).collect();
    let predicate = Predicate { table: table(), places, families: BTreeSet::new(), valid: ValidSelect::All, filter: None };
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let request = |retry| Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(retry), guards: vec![Guard::Absent { predicate: predicate.clone() }],
        ops: Vec::new(), alternative: None, within: None,
    };
    let scope = DecisionScope::unrestricted();
    assert!(matches!(db.submit(&request(2), [4; 32], &scope, Timestamp(2)), Ok(Evidence::Validated { .. })));
    apply(&mut db, 3, vec![census_put(&99u32.to_be_bytes(), 1, b"unit/subject")]);
    assert!(matches!(db.submit(&request(4), [4; 32], &scope, Timestamp(4)), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

/// A name that is defined anew can hold a column of another kind. A filter that was admitted under the first definition is
/// then refused by name, and never answers that no row matches.
#[test]
fn a_feed_whose_filter_a_new_definition_cannot_answer_ends_with_a_refusal() {
    use rtdb_typed::{filter::{Column, Compare, Filter}, interest::ChangeProjection};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(first) = definition() else { panic!("a table definition") };
    let with = |ty| {
        let mut def = first.clone();
        def.columns.push(ColumnDef { name: "n".into(), ty, nullable: true, backfill: None });
        Mutation::Define(def)
    };
    apply(&mut db, 1, vec![with(ColumnType::Int64)]);
    apply(&mut db, 2, vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    apply(&mut db, 3, vec![with(ColumnType::Float64), put(1, "new", b"unit/one")]);

    let selection = |filter| Selection {
        table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), filter, projection: ChangeProjection::Full,
    };
    let numbered = |value| Some(Filter::Compare { column: Column::Field("n".into()), op: Compare::Eq, value });
    let read = |after, through, filter| {
        db.changes(ChangeCursor::Commit(Version(after)), through, ChangeLimits::default(), &selection(filter), &ScopeFilter::Unrestricted)
    };
    assert!(read(0, Some(1), numbered(Value::Int64(1))).is_ok(), "the first definition admits it");
    let refused = read(1, None, numbered(Value::Int64(1))).unwrap_err();
    assert!(refused.is(&rtdb_typed::errors::INVALID_PREDICATE.kind));
    assert_eq!(refused.message.as_deref(), Some("The operand for column n must be Float64, and it is Int64"));
    assert!(read(1, None, None).is_ok(), "the other feeds of the table go on");
    assert!(read(1, None, numbered(Value::Float64(rtdb_typed::model::F64(1.0)))).is_ok());
}

#[test]
fn an_exact_destination_union_guards_only_its_named_places() {
    use rtdb_typed::filter::{Filter, PlaceSetSelector, PlaceSetUnion};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let predicate = Predicate {
        table: table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All,
        filter: Some(Filter::PlaceSetUnion {
            union: PlaceSetUnion::new([b"one".as_slice(), b"tenant\0two", b"one"].map(|place| {
                PlaceSetSelector::ExactDestination(place.to_vec())
            })).unwrap(),
            residual: None,
        }),
    };
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let request = |retry, guard| Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(retry), guards: vec![guard], ops: Vec::new(), alternative: None, within: None,
    };
    let scope = DecisionScope::unrestricted();
    apply(&mut db, 2, vec![census_put(b"tenant\0excluded", 1, b"unrelated")]);
    let unchanged = |retry| request(retry, Guard::Unchanged { predicate: predicate.clone(), since: 1 });
    assert!(matches!(db.submit(&unchanged(3), [4; 32], &scope, Timestamp(3)), Ok(Evidence::Validated { .. })));
    apply(&mut db, 4, vec![census_put(b"tenant\0two", 1, b"selected")]);
    assert!(matches!(db.submit(&unchanged(5), [4; 32], &scope, Timestamp(5)), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    let absent = request(6, Guard::Absent { predicate });
    assert!(matches!(db.submit(&absent, [4; 32], &scope, Timestamp(6)), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

fn unchanged_guard(db: &mut MemoryDatabase, time: u8, predicate: &Predicate, since: u64) -> Result<Evidence, Refusal> {
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![Guard::Unchanged { predicate: predicate.clone(), since }], ops: Vec::new(), alternative: None, within: None,
    };
    db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
}

fn erase_unit(unit: &[u8]) -> Mutation {
    Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [1; 32], hold: None, requested_at: None })
}

fn filtered_at(place: &[u8], body: &str) -> Predicate {
    use rtdb_typed::filter::{Column, Compare, Filter};

    Predicate {
        table: table(), places: [place.to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All,
        filter: Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8(body.into()) }),
    }
}

#[test]
fn erased_family_member_retains_the_id_even_when_the_payload_is_gone() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"p\0member", 2, b"unit/other")]);
    let since = db.head;
    let pinned = |id| Predicate {
        table: table(), places: BTreeSet::new(), families: [b"p".to_vec()].into(),
        valid: ValidSelect::All,
        filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) }),
    };
    apply(&mut db, 3, vec![erase_unit(b"unit/other")]);
    let erased = db.head;
    assert!(matches!(unchanged_guard(&mut db, 4, &pinned(1), since), Ok(Evidence::Validated { .. })));
    assert_eq!(unchanged_guard(&mut db, 5, &pinned(2), since),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(erased) }));
}

#[test]
fn recreation_keeps_the_first_competitor_at_each_place_and_basis() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let empty = db.head;
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    let inserted = db.head;
    apply(&mut db, 3, vec![Mutation::Delete {
        table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default(),
    }]);
    let deleted = db.head;
    apply(&mut db, 4, vec![put(1, "fox", b"unit/one")]);
    let recreated = db.head;
    let predicate = filtered_at(b"one", "fox");
    for (time, since, first) in [(5, empty, inserted), (6, inserted, deleted), (7, deleted, recreated)] {
        assert_eq!(unchanged_guard(&mut db, time, &predicate, since),
            Err(Refusal::AssertFailed { guard: 0, competitor: Some(first) }));
    }
    assert!(matches!(unchanged_guard(&mut db, 8, &filtered_at(b"two", "fox"), empty),
        Ok(Evidence::Validated { .. })));
}

#[test]
fn an_overwrite_creates_a_matching_endpoint_on_a_surviving_slice() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = true.into();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let slice = |from, to| {
        let Mutation::Put { table, mut row } = put(1, "fox", b"unit/one") else { unreachable!() };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![slice(10, 40)]);
    let since = db.head;
    apply(&mut db, 3, vec![slice(20, 30)]);
    let edit = db.head;
    let predicate = Predicate {
        valid: ValidSelect::At(15),
        filter: Some(Filter::Compare { column: Column::ValidTo, op: Compare::Eq, value: Value::Timestamp(20) }),
        ..filtered_at(b"one", "fox")
    };
    assert_eq!(unchanged_guard(&mut db, 4, &predicate, since),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(edit) }));
}

#[test]
fn shared_history_keeps_guard_ordinals_bases_and_missing_positions() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let empty = db.head;
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    let first = db.head;
    db.publish_control(first + 1, Timestamp(3));
    apply(&mut db, 4, vec![put(2, "owl", b"unit/two")]);
    let guard = |body, since| Guard::Unchanged { predicate: filtered_at(b"one", body), since };
    let request = |retry, guards| Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(retry), guards, ops: Vec::new(), alternative: None, within: None,
    };
    let guards = vec![guard("owl", empty), guard("fox", first), guard("fox", empty), guard("fox", empty)];
    let scope = DecisionScope::unrestricted();
    assert_eq!(db.submit(&request(5, guards.clone()), [4; 32], &scope, Timestamp(5)),
        Err(Refusal::AssertFailed { guard: 2, competitor: Some(first) }));
    db.history.remove(&(first + 1));
    assert_eq!(db.submit(&request(6, guards), [4; 32], &scope, Timestamp(6)), Err(Refusal::EvidenceUnavailable));
}

#[test]
fn an_omitted_control_cannot_certify_a_quiet_table() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let since = db.head;
    db.publish_control(since + 1, Timestamp(2));
    db.publish_control(since + 2, Timestamp(3));
    let predicate = filtered_at(b"one", "occupied");
    assert!(matches!(unchanged_guard(&mut db, 4, &predicate, since), Ok(Evidence::Validated { .. })));
    db.history.remove(&(since + 1));
    assert_eq!(unchanged_guard(&mut db, 5, &predicate, since), Err(Refusal::EvidenceUnavailable));
}

#[test]
fn sweep_removal_depends_on_liveness_at_each_original_basis() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table, mut row } = put(1, "fox", b"unit/one") else { unreachable!() };
    row.expires = Some(rtdb_typed::submit::Instant::At(3));
    apply(&mut db, 2, vec![Mutation::Put { table, row }]);
    let live = db.head;
    db.publish_control(live + 1, Timestamp(3));
    let expired = db.head;
    let page = db.expired_keys(expired, Timestamp(4), None).unwrap();
    assert_eq!(page.len(), 1);
    let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), perpetual_key(200), page);
    db.submit(&sweep, rtdb_typed::submit::SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), Timestamp(4)).unwrap();
    let removed = db.head;
    let predicate = filtered_at(b"one", "fox");
    assert!(matches!(unchanged_guard(&mut db, 5, &predicate, expired), Ok(Evidence::Validated { .. })));
    assert_eq!(unchanged_guard(&mut db, 6, &predicate, live),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(removed) }));
}

#[test]
fn first_expiry_reports_a_deadline_that_passed_before_its_sweep() {
    use rtdb_typed::query::FirstExpiry;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![expiring_at(b"one", b"a", Some(5)), expiring_at(b"two", b"b", Some(4))]);
    let held = db.head;
    let first = |db: &MemoryDatabase, at, after, through| {
        first_expiry(db, at, &ScopeFilter::Unrestricted, first_expiry_query(&[b"one"], &[], after, through))
    };
    assert_eq!(first(&db, None, 3, Some(4)), FirstExpiry::Absent);
    assert_eq!(first(&db, None, 3, Some(6)), FirstExpiry::At(5));
    assert_eq!(first(&db, None, 3, None), FirstExpiry::At(5));
    assert_eq!(first(&db, None, 5, None), FirstExpiry::Absent);

    // The log's own clock passes the deadline and nothing has swept the row.
    db.publish_control(db.head + 1, Timestamp(6));
    assert_eq!(first(&db, None, 3, Some(6)), FirstExpiry::At(5));

    let page = db.expired_keys(db.head, Timestamp(7), None).unwrap();
    let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), perpetual_key(200), page);
    db.submit(&sweep, rtdb_typed::submit::SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), Timestamp(7)).unwrap();
    assert_eq!(first(&db, None, 3, None), FirstExpiry::Absent);
    assert_eq!(first(&db, Some(held), 3, None), FirstExpiry::At(5));

    let mut filtered = first_expiry_query(&[b"one"], &[], 3, None);
    filtered.predicate.filter = filtered_at(b"one", "fox").filter;
    assert!(complete(db.read(&[filtered], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(7), None)).is_err());
}

#[test]
fn first_expiry_follows_the_stored_row_past_renewal_erasure_and_fork() {
    use rtdb_typed::query::FirstExpiry;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![expiring_at(b"one", b"a", Some(50))]);
    let held = db.head;
    let mut child = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let first = |db: &MemoryDatabase, at| {
        first_expiry(db, at, &ScopeFilter::Unrestricted, first_expiry_query(&[b"one"], &[], 3, None))
    };
    // The renewal leaves the entry at 50 behind until a sweep ends it.
    apply(&mut db, 3, vec![expiring_at(b"one", b"a", Some(90))]);
    assert_eq!(first(&db, None), FirstExpiry::At(90));
    assert_eq!(first(&db, Some(held)), FirstExpiry::At(50));
    assert_eq!(first(&child, None), FirstExpiry::At(50));
    apply(&mut child, 4, vec![expiring_at(b"one", b"b", Some(40))]);
    assert_eq!(first(&child, None), FirstExpiry::At(40));
    assert_eq!(first(&db, None), FirstExpiry::At(90));

    apply(&mut db, 5, vec![erase_unit(b"unit/one")]);
    assert_eq!(first(&db, None), FirstExpiry::Absent);
    assert_eq!(first(&db, Some(held)), FirstExpiry::Absent);
}

#[test]
fn first_expiry_tells_a_restricted_reader_nothing_about_the_rows() {
    use rtdb_typed::query::{ExpiryUnknown, FirstExpiry};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), ..Default::default() });
    let restricted = FirstExpiry::Unknown { reason: ExpiryUnknown::ReaderScope, not_before: None };
    let own = first_expiry_query(&[b"one"], &[], 3, None);
    let wider = [first_expiry_query(&[b"one", b"two"], &[], 3, None), first_expiry_query(&[], &[b"one"], 3, None)];
    let before = db.head;
    apply(&mut db, 2, vec![expiring_at(b"one", b"a", Some(50)), expiring_at(b"two", b"b", Some(40))]);
    for at in [Some(before), None] {
        for query in &wider {
            assert_eq!(first_expiry(&db, at, &scope, query.clone()), restricted);
        }
        assert_eq!(first_expiry(&db, at, &ScopeFilter::PublicOnly, own.clone()), restricted);
    }
    // The scope admits this place whole, so no row there is hidden.
    assert_eq!(first_expiry(&db, None, &scope, own), FirstExpiry::At(50));
}

#[test]
fn first_expiry_states_what_its_bounds_left_open() {
    use rtdb_typed::query::{ExpiryUnknown, FirstExpiry};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let rows = |group: u8, expires| (0..=u8::MAX).map(|id| expiring_at(b"one", &[group, id], expires)).collect::<Vec<_>>();
    for group in 0..5 {
        apply(&mut db, 2 + 2 * group, rows(group, Some(50)));
        apply(&mut db, 3 + 2 * group, rows(group, None));
    }
    let first = |db: &MemoryDatabase, query| first_expiry(db, None, &ScopeFilter::Unrestricted, query);
    let one = first_expiry_query(&[b"one"], &[], 20, None);
    assert_eq!(first(&db, one.clone()), FirstExpiry::Unknown { reason: ExpiryUnknown::Examined, not_before: Some(50) });
    // An instant before the unresolved entries needs none of them.
    apply(&mut db, 20, vec![expiring_at(b"early", b"a", Some(30))]);
    assert_eq!(first(&db, first_expiry_query(&[b"early", b"one"], &[], 20, None)), FirstExpiry::At(30));

    let member = |n: u16| [b"f\0".as_slice(), &n.to_be_bytes()].concat();
    apply(&mut db, 21, (0..256).map(|n| expiring_at(&member(n), b"a", Some(60 + i64::from(n)))).collect());
    let family = first_expiry_query(&[], &[b"f"], 20, None);
    assert_eq!(first(&db, family.clone()), FirstExpiry::At(60));
    apply(&mut db, 22, vec![expiring_at(&member(256), b"a", Some(40))]);
    assert_eq!(first(&db, family), FirstExpiry::Unknown { reason: ExpiryUnknown::Places, not_before: None });
}

fn expiring_at(place: &[u8], id: &[u8], expires: Option<i64>) -> Mutation {
    let Mutation::Put { table, mut row } = put(0, "fox", b"unit/one") else { unreachable!() };
    row.place = place.to_vec();
    row.id = id.to_vec();
    row.expires = expires.map(Instant::At);
    Mutation::Put { table, row }
}

fn first_expiry_query(places: &[&[u8]], families: &[&[u8]], after: i64, through: Option<i64>) -> Query {
    Query {
        predicate: Predicate {
            table: table(), places: places.iter().map(|place| place.to_vec()).collect(),
            families: families.iter().map(|family| family.to_vec()).collect(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::FirstExpiry { after, through }, staged: Default::default(), section_after: None,
    }
}

fn first_expiry(db: &MemoryDatabase, at: Option<u64>, scope: &ScopeFilter, query: Query) -> rtdb_typed::query::FirstExpiry {
    let read = complete(db.read(&[query], at, scope, 1 << 24, db.cut().system_time, None)).unwrap();
    assert!(read.witnesses[0].is_none());
    let Answer::FirstExpiry(first) = read.result.answers[0].answer else { panic!("expected a first expiry") };
    first
}

#[test]
fn a_missing_indexed_change_is_not_a_quiet_window() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let since = db.head;
    apply(&mut db, 2, vec![census_put(b"one", 1, b"unit/subject")]);
    let interrupted = db.head;
    apply(&mut db, 3, vec![census_put(b"two", 2, b"unit/other")]);
    db.history.remove(&interrupted);
    assert_eq!(unchanged_guard(&mut db, 4, &filtered_at(b"one", "occupied"), since),
        Err(Refusal::EvidenceUnavailable));
}

#[test]
fn an_erase_at_a_disjoint_place_leaves_a_filtered_unchanged_guard_holding() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"p1", 1, b"unit/ada"), census_put(b"p2", 2, b"unit/other")]);
    let since = db.head;
    apply(&mut db, 3, vec![erase_unit(b"unit/other")]);
    assert!(matches!(unchanged_guard(&mut db, 4, &filtered_at(b"p1", "occupied"), since), Ok(Evidence::Validated { .. })));
}

#[test]
fn an_erase_at_the_guarded_place_conflicts_an_unfiltered_guard_at_the_erase() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"p1", 1, b"unit/ada"), census_put(b"p2", 2, b"unit/other")]);
    let since = db.head;
    let unfiltered = |place: &[u8]| Predicate {
        table: table(), places: [place.to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
    };
    apply(&mut db, 3, vec![erase_unit(b"unit/ada")]);
    let erase_pos = db.head;
    assert!(matches!(unchanged_guard(&mut db, 4, &unfiltered(b"p2"), since), Ok(Evidence::Validated { .. })));
    assert_eq!(unchanged_guard(&mut db, 5, &unfiltered(b"p1"), since), Err(Refusal::AssertFailed { guard: 0, competitor: Some(erase_pos) }));
}

#[test]
fn an_erase_at_the_guarded_place_conflicts_a_filtered_guard_at_the_erase() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"p1", 1, b"unit/ada")]);
    let since = db.head;
    apply(&mut db, 3, vec![erase_unit(b"unit/ada")]);
    let erase_pos = db.head;
    assert_eq!(unchanged_guard(&mut db, 4, &filtered_at(b"p1", "occupied"), since), Err(Refusal::AssertFailed { guard: 0, competitor: Some(erase_pos) }));
}

#[test]
fn assert_failed_reports_exact_competitor_version_for_unchanged_erasure_and_witness() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes[0].kind = IndexKind::Ordered { columns: vec!["body".into()] };
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![census_put(b"p1", 1, b"unit/ada"), census_put(b"p2", 2, b"unit/other")]);
    let since_write = db.head;
    let query = Query {
        predicate: Predicate {
            table: table(),
            places: [b"p1".to_vec()].into(),
            families: BTreeSet::new(),
            valid: ValidSelect::All,
            filter: None,
        },
        shape: Shape::Count,
        staged: Default::default(),
        section_after: None,
    };
    let witness = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None))
        .unwrap()
        .witnesses[0]
        .clone()
        .unwrap();

    // Conflicting write at p1, followed by an unrelated write at p2 so db.head advances past the competitor.
    apply(&mut db, 3, vec![census_put(b"p1", 3, b"unit/ada2")]);
    let write_competitor = db.head;
    apply(&mut db, 4, vec![census_put(b"p2", 4, b"unit/other2")]);
    assert!(db.head > write_competitor);

    assert_eq!(
        unchanged_guard(&mut db, 5, &filtered_at(b"p1", "occupied"), since_write),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(write_competitor) }),
    );
    let witnessed_request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(),
        retry_key: perpetual_key(6),
        guards: vec![Guard::Witnessed { sealed: witness }],
        ops: Vec::new(),
        alternative: None,
        within: None,
    };
    assert_eq!(
        db.submit(&witnessed_request, [4; 32], &DecisionScope::unrestricted(), Timestamp(6)),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(write_competitor) }),
    );

    // Erasure at p1, followed by an unrelated write at p2 so db.head advances past the erase commit.
    let since_erase = db.head;
    apply(&mut db, 7, vec![erase_unit(b"unit/ada")]);
    let erase_competitor = db.head;
    apply(&mut db, 8, vec![census_put(b"p2", 5, b"unit/other3")]);
    assert!(db.head > erase_competitor);

    assert_eq!(
        unchanged_guard(&mut db, 9, &filtered_at(b"p1", "occupied"), since_erase),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(erase_competitor) }),
    );
}

#[test]
fn an_erase_before_the_basis_is_no_evidence_against_a_later_guard() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"p1", 1, b"unit/ada")]);
    apply(&mut db, 3, vec![erase_unit(b"unit/ada")]);
    let since = db.head;
    apply(&mut db, 4, vec![census_put(b"p2", 2, b"unit/other")]);
    assert!(matches!(unchanged_guard(&mut db, 5, &filtered_at(b"p1", "occupied"), since), Ok(Evidence::Validated { .. })));
}

#[test]
fn a_direct_child_requires_a_retained_history_at_the_exact_parent_cut() {
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    let child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let root = DatabaseId(parent.id);
    let leaf = DatabaseId(child.id);
    {
        let family = parent.erasures.lock().unwrap();
        assert!(family.is_root(root));
        assert!(!family.is_root(leaf));
        assert!(!family.is_root(DatabaseId([3; 16])));
        assert!(family.live_child_of(leaf, root, Version(parent.head)));
        assert!(!family.live_child_of(leaf, root, Version(parent.head - 1)));
        assert!(!family.live_child_of(leaf, leaf, Version(parent.head)));
    }
    drop(child);
    let family = parent.erasures.lock().unwrap();
    assert!(!family.live_child_of(leaf, root, Version(parent.head)));
    assert!(!family.is_root(leaf));
    assert!(family.snapshot_parents().any(|(id, edge, live)|
        id == leaf && edge == Some((root, Version(parent.head))) && !live));
}

#[test]
fn a_member_settling_an_ancestor_erase_retires_the_basis_only_at_the_erased_places() {
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    apply(&mut parent, 2, vec![census_put(b"p1", 1, b"unit/ada"), census_put(b"p2", 2, b"unit/other")]);
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut child, 3, vec![census_put(b"p3", 3, b"unit/child")]);
    let since = child.head;
    let local = child.structural_epochs().erasure;
    apply(&mut parent, 4, vec![erase_unit(b"unit/ada")]);
    assert_eq!(child.structural_epochs().erasure, local);
    assert_eq!(child.head, since);
    child.purge(Timestamp(5)).unwrap();
    assert!(matches!(unchanged_guard(&mut child, 6, &filtered_at(b"p2", "occupied"), since), Ok(Evidence::Validated { .. })));
    // The guard is told a newer basis, and one at that basis holds.
    let refused = unchanged_guard(&mut child, 7, &filtered_at(b"p1", "occupied"), since);
    assert_eq!(refused, Err(Refusal::BasisRetired { guard: 0, floor: Version(child.head) }));
    let head = child.head;
    assert!(matches!(unchanged_guard(&mut child, 7, &filtered_at(b"p1", "occupied"), head), Ok(Evidence::Validated { .. })));
    let clear = Guard::Unchanged { predicate: filtered_at(b"p2", "occupied"), since };
    let affected = Guard::Unchanged { predicate: filtered_at(b"p1", "occupied"), since };
    let future = Guard::Unchanged { predicate: filtered_at(b"p3", "occupied"), since: child.head + 1 };
    let predecessor = Version(child.head);
    let database_id = LogId::of(DatabaseId(child.id)).bytes();
    let request = |retry, guards| Submit {
        fence_lineage: None, blinding: None, database_id, retry_key: perpetual_key(retry), guards,
        ops: Vec::new(), alternative: None, within: None,
    };
    let scope = DecisionScope::unrestricted();
    let expected = rtdb_value::epochs::EpochExpectation::new(None, Some(local), vec![]).unwrap();
    let attempt = request(8, vec![affected.clone()]);
    assert!(matches!(child.submit_ordered_with_epochs(
        &attempt, [4; 32], &scope, Timestamp(8), &reservation::Order::default(), None, None, Some(&expected),
    ), Err(rtdb_value::epochs::EpochRefusal::Refused(_))));
    assert_eq!(child.retry_route([4; 32], &attempt.retry_key, None), RetryRoute::Fresh);
    assert_eq!(child.submit(&request(8, vec![clear.clone(), future.clone(), affected.clone()]), [4; 32], &scope, Timestamp(8)),
        Err(Refusal::BasisAfterPredecessor { guard: 1, predecessor }));
    assert_eq!(child.submit(&request(9, vec![clear, affected, future]), [4; 32], &scope, Timestamp(9)),
        Err(Refusal::BasisRetired { guard: 1, floor: predecessor }));
}

/// An ancestor's erase masks a member's rows at once and takes a place on its history when the member next decides a
/// write. A guard that read one of those rows is then told to read again.
#[test]
fn a_write_settles_a_pending_ancestor_erase_before_it_judges_its_guards() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let scope = ScopeFilter::Unrestricted;
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    apply(&mut parent, 2, vec![put(1, "fox", b"unit/ada"), put(2, "fox", b"unit/other"), census_put(b"p2", 3, b"unit/other")]);
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let birth = child.head;
    apply(&mut child, 3, vec![census_put(b"p3", 4, b"unit/child")]);
    let since = child.head;
    let sealed = |db: &MemoryDatabase| complete(db.read(&[text()], None, &scope, 1 << 20, Timestamp(3), None)).unwrap()
        .witnesses[0].clone().unwrap();
    let witness = sealed(&child);
    assert!(matches!(census_guard(&mut child, 4, witness.clone()), Ok(Evidence::Validated { .. })));

    apply(&mut parent, 4, vec![erase_unit(b"unit/ada")]);
    assert_eq!(child.head, since, "the erase has no position on the member");
    assert_eq!(unchanged_guard(&mut child, 4, &filtered_at(b"p2", "fox"), since),
        Err(Refusal::NotAfterPredecessor { predecessor: Timestamp(4) }), "the write leaves the erase no time before it");
    assert_eq!(child.head, since);
    let pinned = |id: u8| Predicate {
        filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) }),
        ..filtered_at(b"one", "")
    };
    for basis in [birth, since] {
        for predicate in [filtered_at(b"one", "fox"), pinned(1)] {
            let refused = unchanged_guard(&mut child, 5, &predicate, basis);
            assert_eq!(refused, Err(Refusal::BasisRetired { guard: 0, floor: Version(child.head) }));
        }
        assert!(matches!(unchanged_guard(&mut child, 5, &pinned(2), basis), Ok(Evidence::Validated { .. })));
        assert!(matches!(unchanged_guard(&mut child, 5, &filtered_at(b"p2", "fox"), basis), Ok(Evidence::Validated { .. })));
    }
    assert!(matches!(census_guard(&mut child, 5, witness), Err(Refusal::AssertFailed { guard: 0, .. })));

    assert_eq!(child.head, since + 1, "the member settled the erase once");
    child.purge(Timestamp(6)).unwrap();
    let (purged, witness) = (child.head, sealed(&child));
    assert_eq!(purged, since + 1);
    assert!(matches!(unchanged_guard(&mut child, 7, &filtered_at(b"one", "fox"), purged), Ok(Evidence::Validated { .. })));
    assert!(matches!(census_guard(&mut child, 7, witness), Ok(Evidence::Validated { .. })));
}

/// A fork that settles its ancestor's erase gives back what its own erased rows took from a bound, and keeps charging for
/// a row it inherited, which the erase masks rather than ends here.
#[test]
fn a_member_purge_refunds_the_bound_of_its_own_rows_alone() {
    use rtdb_typed::{model::{IndexDef, IndexKind, TotalBound}, submit::{BoundDebit, BoundDebits, BoundDisposition, BoundGroup}};

    let bounded = || {
        let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
        def.indexes = vec![IndexDef { name: "charges".into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
            bound: Some(TotalBound::new(String::new(), 1, vec!["body".into()])),
        } }];
        Mutation::Define(def)
    };
    let seat = |id, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "l", unit) else { panic!("a put") };
        row.bound_debits = BoundDebits::new(vec![BoundDebit {
            group: BoundGroup { table: table.clone(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] },
            disposition: BoundDisposition::Refuse,
        }]).unwrap();
        Mutation::Put { table, row }
    };
    let take = |db: &mut MemoryDatabase, time: u8, id| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops: vec![seat(id, b"unit/other")],
        };
        // A full bound is recorded, so its refusal is evidence too.
        matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time))), Ok(Evidence::Applied { .. }))
    };
    for inherited in [false, true] {
        let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut parent, 1, vec![bounded()]);
        if inherited { apply(&mut parent, 2, vec![seat(1, b"unit/ada")]); }
        let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
        if !inherited { apply(&mut child, 3, vec![seat(1, b"unit/ada")]); }
        assert!(!take(&mut child, 4, 2), "the bound is full");
        apply(&mut parent, 5, vec![erase_unit(b"unit/ada")]);
        child.purge(Timestamp(6)).unwrap();
        assert_eq!(take(&mut child, 7, 2), !inherited);
    }

    // A write over the erased row itself settles the erase first, so the row it ends is refunded and the bound holds one.
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![bounded()]);
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut child, 3, vec![seat(1, b"unit/ada")]);
    apply(&mut parent, 5, vec![erase_unit(b"unit/ada")]);
    assert!(take(&mut child, 7, 1));
    apply(&mut child, 8, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() }]);
    assert!(take(&mut child, 9, 2), "the bound gave back both rows");
}

/// The final rows would hold one tuple twice, which selects the alternative and passes the primary arm over. Its bindings are
/// read before that.
#[test]
fn a_closed_binding_wins_over_a_taken_scoped_tuple() {
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};
    use rtdb_typed::submit::{Alternative, Condition, ScopedFinalHolder, ScopedHolder, ScopedTuple, ScopedUnique};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let projection = TableName::new("sys", "family_claim_handles").unwrap();
    let Mutation::Define(mut claims) = definition() else { panic!("a table definition") };
    claims.table = projection.clone();
    claims.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    let governed = |def| Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } };
    let holder_put = |id, body, unit: &[u8]| {
        let Mutation::Put { row, .. } = put(id, body, unit) else { panic!("a put") };
        Mutation::Put { table: projection.clone(), row }
    };
    apply(&mut db, 1, vec![definition(), governed(claims), governed(binding::definition()), holder_put(1, "fox", b"fixture/a")]);
    let place = b"one".to_vec();
    let subject = [7; 32];
    let unit = BoundUnit::new_dated(db.binding_cell(&place, &subject), 0, [1; 10]).unwrap();
    let custody = |unit: &[u8]| ScopedHolder::custody_digest([unit]);
    let Mutation::Put { table: notes, mut row } = put(5, "bound", b"unit/replaced") else { panic!("a put") };
    row.units.clear();
    let log = LogId::of(DatabaseId(db.id));
    let request = |time| Submit {
        fence_lineage: None, blinding: None, database_id: log.bytes(), retry_key: perpetual_key(time), guards: Vec::new(), within: None,
        ops: vec![
            Mutation::PutBound { table: notes.clone(), row: row.clone(), bindings: vec![BindingRef {
                place: place.clone(), subject, intent: BindingIntent::Propose(unit),
            }] },
            holder_put(3, "fox", b"fixture/c"),
        ],
        alternative: Some(Alternative {
            condition: Condition::ScopedUnique(ScopedUnique::new(projection.clone(), "by_body".into(), place.clone(),
                LogCut { log, through: Version(1) }, vec![ScopedTuple {
                    values: vec![Value::Utf8("fox".into())],
                    holders: vec![ScopedHolder {
                        id: vec![1], database: [1; 16], position: 1, valid_from: i64::MIN, valid_to: None, custody: custody(b"fixture/a"),
                    }],
                    final_holders: vec![
                        ScopedFinalHolder { id: vec![1], custody: custody(b"fixture/a") },
                        ScopedFinalHolder { id: vec![3], custody: custody(b"fixture/c") },
                    ],
                }]).unwrap()),
            on_false: vec![holder_put(9, "receipt", b"fixture/receipt")],
        }),
    };
    let writer = DecisionScope::unrestricted();

    let mut open = db.fork_snapshot();
    assert!(matches!(open.submit(&request(2), [4; 32], &writer, Timestamp(2)), Ok(Evidence::Applied { branch: Branch::Alternative, .. })));

    apply(&mut db, 2, vec![erase_unit(&unit.bytes())]);
    let head = db.head;
    let refused = db.submit(&request(3), [4; 32], &writer, Timestamp(3)).unwrap_err();
    assert!(matches!(refused.site_and_cause().1, Refusal::BindingClosed { mutation: 0, binding_ref_index: 0, .. }), "{refused:?}");
    assert_eq!(db.head, head, "no frame passes the arm over");
}

/// A write planned under a unit, the unit's erase, a bound that then fills, and the write ordered after both: the closed unit
/// wins over the full bound and over a taken tuple, whatever chooses the alternative, and nothing is recorded.
#[test]
fn a_closed_binding_wins_over_a_full_bound_whatever_chooses_the_alternative() {
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};
    use rtdb_typed::submit::{AdmittedBoundFit, Alternative, BoundDebit, BoundDebits, BoundDisposition, BoundGroup, Condition, UniqueCondition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    db.witness_time(Timestamp(0));
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.indexes = vec![
        IndexDef { name: "charges".into(), kind: IndexKind::Total {
            group_by: vec!["body".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
            bound: Some(rtdb_typed::model::TotalBound::new(String::new(), 1, vec!["body".into()])),
        } },
        IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } },
    ];
    apply(&mut db, 1, vec![Mutation::Define(def), Mutation::DefineGoverned {
        def: binding::definition(), visibility: ScopeTagColumn { column: "_place".into() },
    }]);
    let place = b"one".to_vec();
    let subject = [7; 32];
    let unit = BoundUnit::new_dated(db.binding_cell(&place, &subject), 0, [1; 10]).unwrap();
    let group = |scope: &str| BoundGroup { table: table(), index: "charges".into(), scope: vec![Value::Utf8(scope.into())] };
    let seat = |id, scope: &str, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, scope, unit) else { panic!("a put") };
        row.bound_debits = BoundDebits::new(vec![BoundDebit { group: group(scope), disposition: BoundDisposition::Refuse }]).unwrap();
        Mutation::Put { table, row }
    };
    let bound = |id| {
        let Mutation::Put { table, mut row } = seat(id, "alice", b"unit/replaced") else { panic!("a put") };
        row.units.clear();
        Mutation::PutBound { table, row, bindings: vec![BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(unit) }] }
    };
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let planned = |time: u8, condition: &Condition| Submit {
        fence_lineage: None, blinding: None, database_id, retry_key: perpetual_key(time), guards: Vec::new(), within: None, ops: vec![bound(3)],
        alternative: Some(Alternative { condition: condition.clone(), on_false: vec![seat(4, "denied", b"unit/other")] }),
    };
    let order = |db: &mut MemoryDatabase, time: u8, condition| {
        db.submit(&planned(time, condition), [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let conditions = [
        Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![group("alice")]).unwrap()),
        Condition::RequireUnique(UniqueCondition {
            table: table(), index: "by_body".into(), place: place.clone(), values: vec![Value::Utf8("unused".into())],
        }),
    ];

    // While the unit is open the full bound answers.
    let mut open = db.fork_snapshot();
    let fill = seat(2, "alice", b"unit/other");
    apply(&mut open, 2, vec![fill.clone()]);
    assert!(matches!(order(&mut open, 3, &conditions[0]), Ok(Evidence::Applied { branch: Branch::Alternative, .. })));
    let full = order(&mut open, 4, &conditions[1]);
    assert!(matches!(&full, Ok(Evidence::Refused(cause)) if matches!(cause.site_and_cause().1, Refusal::CapacityExceeded(_))), "{full:?}");

    apply(&mut db, 2, vec![erase_unit(&unit.bytes())]);
    apply(&mut db, 3, vec![fill]);
    let head = db.head;
    // A duplicate tuple would choose the alternative too.
    let taken = Condition::RequireUnique(UniqueCondition {
        table: table(), index: "by_body".into(), place: place.clone(), values: vec![Value::Utf8("alice".into())],
    });
    for (time, condition) in (4..).zip(conditions.iter().chain([&taken])) {
        let refused = order(&mut db, time, condition).unwrap_err();
        assert!(matches!(refused.site_and_cause().1, Refusal::BindingClosed { mutation: 0, binding_ref_index: 0, .. }), "{refused:?}");
        assert_eq!(db.head, head, "no frame names the closed unit's scope");
        assert!(!db.receipts.contains_key(&rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(time))), "the retry key stays unused");
    }
}

/// An erase leaves no label by which a scoped reader could be shown the row it held, so that reader's feed ends, and its end
/// says what an expired cursor's says. A reader of another label never could read the row and learns nothing, and a reader from genesis
/// holds nothing. A reader whose label is the row's place is judged by the place.
#[test]
fn a_scoped_feed_ends_at_an_erase_only_for_a_reader_who_may_hold_the_row() {
    use rtdb_value::scope::ScopeGrant;

    let scoped = |label: &[u8]| ScopeFilter::scoped(ScopeGrant { read: [label.to_vec()].into(), ..Default::default() });
    let follow_from = |db: &MemoryDatabase, after: u64, place: &[u8], scope: &ScopeFilter| {
        let selection = Selection { table: table(), places: [place.to_vec()].into(), families: BTreeSet::new(), filter: None,
            projection: rtdb_typed::interest::ChangeProjection::Full };
        match db.changes(ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), &selection, scope).unwrap() {
            Changes::Page { groups, .. } => Ok(groups.into_iter().flat_map(|group| group.events).map(|event| event.change.action).collect::<Vec<_>>()),
            Changes::Expired(ended) => Err(ended),
            Changes::Restored { .. } => panic!("no restore"),
        }
    };
    let follow = |db: &MemoryDatabase, place: &[u8], scope: &ScopeFilter| follow_from(db, 2, place, scope);
    for column in ["label", rtdb_typed::model::PLACE] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
        def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: column.into() } }]);
        let Mutation::Put { table: written, mut row } = put(1, "fox", b"unit/ada") else { panic!("a put") };
        row.columns.insert("label".into(), Term::Value(Value::Binary(b"one".to_vec())));
        apply(&mut db, 2, vec![Mutation::Put { table: written, row }]);
        apply(&mut db, 3, vec![erase_unit(b"unit/ada")]);
        assert_eq!(follow(&db, b"one", &ScopeFilter::Unrestricted).unwrap(), [ChangeAction::Erased]);
        assert_eq!(follow(&db, b"one", &ScopeFilter::PublicOnly).unwrap(), []);
        assert_eq!(follow(&db, b"two", &scoped(b"one")).unwrap(), [], "the erase is outside the interest");
        if column == rtdb_typed::model::PLACE {
            assert_eq!(follow(&db, b"one", &scoped(b"one")).unwrap(), [ChangeAction::Erased]);
            assert_eq!(follow(&db, b"one", &scoped(b"other")).unwrap(), []);
        } else {
            let ended = follow(&db, b"one", &scoped(b"one")).unwrap_err();
            assert_eq!(ended, ExpiredFeed { end: FeedEnd::Anew { at: 3 }, time: None, last_restore: None });
            assert_eq!(follow_from(&db, ended.end.at(), b"one", &scoped(b"one")).unwrap(), [], "the feed goes on from there");
            assert_eq!(follow(&db, b"one", &scoped(b"other")).unwrap(), [], "a reader of another label learns nothing");
            assert_eq!(follow_from(&db, 0, b"one", &scoped(b"one")).unwrap(), [ChangeAction::Schema], "a reader from genesis holds nothing");
            let reopened = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
            assert_eq!(follow(&reopened, b"one", &scoped(b"one")).unwrap_err(), ended);
            let mut collected = reopened;
            collected.reclaim(Version(3)).unwrap();
            assert_eq!(follow(&collected, b"one", &scoped(b"one")).unwrap_err(), ended, "a lost history says no more than the erase");
            assert_eq!(follow(&collected, b"one", &ScopeFilter::Unrestricted).unwrap_err().end, FeedEnd::Retired { floor: 3 });
        }
    }
}

/// A put can take a row from one label to another, and an erase can then remove that put. The erase names the second label
/// alone. A reader of the first one, who comes late, still learns that his row ended, and as a plain delete.
#[test]
fn a_reader_learns_that_a_row_left_his_label_by_a_put_that_an_erase_removed() {
    use rtdb_typed::filter::{Column, Compare, Filter};
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }]);
    let labelled = |label: &[u8], unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(1, "fox", unit) else { panic!("a put") };
        row.columns.insert("label".into(), Term::Value(Value::Binary(label.to_vec())));
        Mutation::Put { table, row }
    };
    let told_of = |db: &MemoryDatabase, label: &[u8], filter| {
        let scope = ScopeFilter::scoped(ScopeGrant { read: [label.to_vec()].into(), ..Default::default() });
        let rows = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter,
            projection: rtdb_typed::interest::ChangeProjection::Full };
        match db.changes(ChangeCursor::Commit(Version(2)), None, ChangeLimits::default(), &rows, &scope).unwrap() {
            Changes::Page { groups, .. } => Some(groups.into_iter().flat_map(|group| group.events.into_iter()
                .map(move |event| (group.at.0, event.change.action, event.change.before.len()))).collect::<Vec<_>>()),
            Changes::Expired(_) => None,
            Changes::Restored { .. } => panic!("no restore"),
        }
    };
    let told = |db: &MemoryDatabase, label: &[u8]| told_of(db, label, None);
    let body = |text: &str| Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8(text.into()) });
    // The selection of one body takes the image that the put ended, and the other takes none.
    let selected = |db: &MemoryDatabase| [body("fox"), body("owl")].map(|filter| told_of(db, b"first", filter));
    apply(&mut db, 2, vec![labelled(b"first", b"unit/one")]);
    apply(&mut db, 3, vec![labelled(b"second", b"unit/two")]);
    let left = Some(vec![(3, ChangeAction::Delete, 1)]);
    assert_eq!(told(&db, b"first"), left);
    assert_eq!(selected(&db), [left.clone(), Some(Vec::new())]);
    apply(&mut db, 4, vec![erase_unit(b"unit/two")]);
    assert_eq!(told(&db, b"first"), left, "the erase changes nothing of what he is told");
    assert_eq!(selected(&db), [left.clone(), Some(Vec::new())], "nor of what a selection is told");
    assert_eq!(told(&db, b"second"), None, "his feed ends, because he may hold the erased row");
    assert_eq!(told(&db, b"third"), Some(Vec::new()));
    let reopened = MemoryDatabase::from_full_snapshot_bytes([9; 32], &db.export_full_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(told(&reopened, b"first"), left);
    assert_eq!(selected(&reopened), [left, Some(Vec::new())]);
}

#[test]
fn the_native_feed_catalog_names_retained_drops_and_excludes_private_ledgers() {
    use rtdb_typed::changes::assembly::{ASSEMBLY_ITEMS, Refused, Work};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "one", b"unit/one")]);
    db.reclaim(Version(2)).unwrap();
    apply(&mut db, 3, vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    let reopened = MemoryDatabase::from_full_snapshot_bytes([9; 32], &db.export_full_snapshot_bytes().unwrap()).unwrap();
    for db in [&db, &reopened] {
        assert!(matches!(db.feed_span(Version(1), None, None, &scope).unwrap(), FeedSpan::Expired(_)));
        let FeedSpan::Covered(catalog) = db.feed_span(Version(2), None, None, &scope).unwrap() else { panic!("catalog") };
        assert_eq!(catalog.through(), db.cut());
        assert_eq!(catalog.tables(&mut Work::default()).unwrap(), [table(), retention_hold_definition().table].into());
        let mut exhausted = Work::default();
        exhausted.charge(0, ASSEMBLY_ITEMS).unwrap();
        assert_eq!(catalog.tables(&mut exhausted), Err(Refused::Items));
    }
}

#[test]
fn whole_feeds_drain_split_commits_in_receipt_order_before_releasing_ranges() {
    use feeds::{Source, Window};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "one", b"unit/one"), put(2, "two", b"unit/two")]);
    apply(&mut db, 3, vec![put(3, "three", b"unit/three")]);
    let rows = || Source::Rows(Selection {
        table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), filter: None, projection: ChangeProjection::Full,
    });
    let window = Window {
        after: Version(1), through: Version(3), sources: vec![rows(), rows()],
        limits: ChangeLimits { groups: 1, events: 1, ..ChangeLimits::default() }, work: Default::default(),
        scope: &ScopeFilter::Unrestricted, now: Timestamp(3), holds_nothing: false,
    };
    let merged = db.merged_changes(window, |source, stamp, event| {
        assert_eq!(stamp.basis, event.receipt.commit);
        Ok::<_, ()>(Some((event.receipt.ordinal.get(), source)))
    }).unwrap();
    let FeedSpan::Covered(feeds::Delivery::Page(page)) = merged else { panic!("whole prefix") };
    assert_eq!(page.through.basis.version(), Version(2));
    assert_eq!(page.groups.len(), 1);
    assert_eq!(page.groups[0].events, [(1, 0), (1, 1), (2, 0), (2, 1)]);
    assert_eq!(page.ranges.len(), 2);
    assert!(page.ranges.iter().all(|(_, range)| range.complete_through == Version(2)));
}

/// A definition that changes what a reader is shown is told to every reader, before the rows of its commit and on every
/// kind of page. A page ends before a drop, so a feed reads each table that took the name under its own definition.
#[test]
fn an_embedded_feed_tells_each_new_definition_and_goes_on_over_a_drop() {
    use rtdb_domain::cell::KeyHashRange;
    use rtdb_typed::interest::ChangeProjection;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(first) = definition() else { panic!("a table definition") };
    let mut wider = first.clone();
    wider.columns.push(ColumnDef { name: "more".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    apply(&mut db, 1, vec![Mutation::Define(first.clone())]);
    apply(&mut db, 2, vec![Mutation::DefineGoverned { def: first.clone(), visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut db, 3, vec![put(1, "old", b"unit/one")]);
    apply(&mut db, 4, vec![Mutation::Define(wider.clone()), put(2, "wide", b"unit/one")]);
    apply(&mut db, 5, vec![Mutation::Define(wider), Mutation::SetGlobal { key: b"cfg".to_vec(), value_digest: [1; 32] }]);
    apply(&mut db, 6, vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    apply(&mut db, 7, vec![Mutation::Define(first)]);
    apply(&mut db, 8, vec![put(1, "new", b"unit/one")]);

    let selection = |projection| Selection { table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), filter: None, projection };
    let shown = |page: Changes| {
        let Changes::Page { groups, cursor, .. } = page else { panic!("no restore") };
        let events = groups.into_iter().flat_map(|group| group.events.into_iter().map(move |event| {
            (group.at.0, matches!(event.change.action, ChangeAction::Schema), event.change.id, event.change.before.len())
        })).collect::<Vec<_>>();
        (events, cursor)
    };
    let limits = ChangeLimits::default();
    let start = ChangeCursor::Commit(Version(0));
    let full = selection(ChangeProjection::Full);
    let schema = |at| (at, true, Vec::new(), 0);
    let row = |at, id: u8| (at, false, vec![id], 0);
    let (events, cursor) = shown(db.changes(start, None, limits, &full, &ScopeFilter::Unrestricted).unwrap());
    assert_eq!(events, [schema(1), schema(2), row(3, 1), schema(4), row(4, 2)], "the same definition again tells nothing");
    assert_eq!(cursor, ChangeCursor::Commit(Version(5)), "the page ends before the drop");
    let (events, cursor) = shown(db.changes(cursor, None, limits, &full, &ScopeFilter::Unrestricted).unwrap());
    assert_eq!(events, [schema(6), schema(7), row(8, 1)], "a row of the dropped table is not replaced");
    assert_eq!(cursor, ChangeCursor::Commit(Version(8)));

    let narrow = selection(ChangeProjection::Columns(["more".into()].into()));
    let (events, cursor) = shown(db.changes(start, None, limits, &narrow, &ScopeFilter::Unrestricted).unwrap());
    assert_eq!(events.len(), 5, "the dropped table had the column");
    let (events, _) = shown(db.changes(cursor, Some(6), limits, &narrow, &ScopeFilter::Unrestricted).unwrap());
    assert_eq!(events, [schema(6)]);
    assert!(db.changes(cursor, None, limits, &narrow, &ScopeFilter::Unrestricted).is_err(), "the new table does not");

    let stranger = ScopeFilter::scoped(ScopeGrant { read: [b"other".to_vec()].into(), ..Default::default() });
    let (events, _) = shown(db.changes(ChangeCursor::Commit(Version(1)), Some(5), limits, &full, &stranger).unwrap());
    assert_eq!(events, [schema(2), schema(4)], "the declaration tells the reader that it excludes");

    let keyed = KeyedSelection::row_id(table(), b"one".to_vec(), KeyHashRange::new(0, 1 << 32).unwrap(), false).unwrap();
    let one = ChangeLimits { events: 1, ..limits };
    let (mut delivered, mut cursor) = (Vec::new(), start);
    while cursor != ChangeCursor::Commit(Version(8)) {
        let (events, next) = shown(db.keyed_changes(cursor, None, one, &keyed, &ScopeFilter::Unrestricted).unwrap());
        assert!(next > cursor);
        delivered.extend(events);
        cursor = next;
    }
    assert_eq!(delivered, [schema(1), schema(2), row(3, 1), schema(4), row(4, 2), schema(6), schema(7), row(8, 1)]);

    let reopened = MemoryDatabase::from_full_snapshot_bytes([9; 32], &db.export_full_snapshot_bytes().unwrap()).unwrap();
    let (events, _) = shown(reopened.changes(ChangeCursor::Commit(Version(5)), None, limits, &full, &ScopeFilter::Unrestricted).unwrap());
    assert_eq!(events, [schema(6), schema(7), row(8, 1)]);
}

/// One commit can delete or erase a row and then drop its table. The feed tells the drop and the erase, and gives no row and
/// no image of the table that is gone.
#[test]
fn a_commit_that_drops_a_table_shows_no_row_that_it_ended_before() {
    use rtdb_typed::interest::ChangeProjection;

    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.valid_mode = true.into();
    let slice = |from, to, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(1, "fox", unit) else { panic!("a put") };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        Mutation::Put { table, row }
    };
    let delete = || Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new() };
    let dropped = || Mutation::DropTable { table: table(), permit: [7; 32] };
    let told = |ops: Vec<Mutation>, projection: ChangeProjection| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![Mutation::Define(def.clone())]);
        apply(&mut db, 2, vec![slice(0, 40, b"unit/one")]);
        apply(&mut db, 3, vec![slice(20, 30, b"unit/two")]);
        apply(&mut db, 4, ops);
        let rows = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection };
        let page = db.changes(ChangeCursor::Commit(Version(3)), None, ChangeLimits::default(), &rows, &ScopeFilter::Unrestricted).unwrap();
        let Changes::Page { groups, cursor, .. } = page else { panic!("a page") };
        assert_eq!(cursor, ChangeCursor::Commit(Version(4)));
        groups.into_iter().flat_map(|group| group.events).map(|event| {
            assert!(event.change.before.is_empty());
            event.change.action
        }).collect::<Vec<_>>()
    };
    let body = || ChangeProjection::Columns(["body".to_owned()].into());
    for projection in [ChangeProjection::Full, body()] {
        assert_eq!(told(vec![delete(), dropped()], projection.clone()), [ChangeAction::Schema]);
        assert_eq!(told(vec![erase_unit(b"unit/two"), dropped()], projection), [ChangeAction::Schema, ChangeAction::Erased]);
    }
    assert_eq!(told(vec![delete(), dropped(), Mutation::Define(def.clone())], body()), [ChangeAction::Schema, ChangeAction::Delete]);
}

#[test]
fn a_visibility_is_declared_before_the_first_row_and_outlives_a_drop() {
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
    let define = || Mutation::Define(def.clone());
    let governed = |column: &str| Mutation::DefineGoverned { def: def.clone(), visibility: ScopeTagColumn { column: column.into() } };
    let place = rtdb_typed::model::PLACE;
    let dropped = || Mutation::DropTable { table: table(), permit: [7; 32] };
    let submit = |db: &mut MemoryDatabase, time: u8, ops| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let refused = |mutation| Err(Refusal::IncompatibleDefinition { mutation, table: table() });
    let column = |db: &MemoryDatabase| db.state.tables[&table()].visibility.as_ref().map(|visibility| visibility.column.clone());

    let mut open = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut open, 1, vec![define(), put(1, "fox", b"unit/one")]);
    assert_eq!(submit(&mut open, 2, vec![governed(place)]), refused(0), "a first declaration over rows");
    assert_eq!((open.cut().basis.position(), column(&open)), (1, None));
    apply(&mut open, 3, vec![dropped(), governed(place)]);
    assert_eq!(column(&open).as_deref(), Some(place), "a dropped table that had none takes one");

    let mut db = MemoryDatabase::create([2; 16], [9; 32]);
    apply(&mut db, 1, vec![define()]);
    assert_eq!(submit(&mut db, 2, vec![put(1, "fox", b"unit/one"), governed(place)]), refused(1), "a row of the same batch");
    apply(&mut db, 3, vec![governed(place)]);
    apply(&mut db, 4, vec![put(1, "fox", b"unit/one"), governed(place)]);
    assert_eq!(submit(&mut db, 5, vec![governed("label")]), refused(0), "another column");
    assert_eq!(submit(&mut db, 6, vec![dropped(), governed("label")]), refused(1), "another column after a drop");
    apply(&mut db, 7, vec![dropped()]);

    let mut reopened = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
    for db in [&mut db, &mut reopened] {
        assert_eq!(submit(db, 8, vec![governed("label")]), refused(0), "the name keeps its declaration");
        apply(db, 9, vec![define()]);
        assert_eq!(column(db).as_deref(), Some(place));
        assert!(db.state.dropped.is_empty());
    }
}

#[test]
fn a_placement_outlives_a_drop() {
    let Mutation::Define(home) = definition() else { panic!("a table definition") };
    let placed = TableDef { place_by: Some(rtdb_typed::model::PlaceBy::place()), ..home.clone() };
    let dropped = || Mutation::DropTable { table: table(), permit: [7; 32] };
    let submit = |db: &mut MemoryDatabase, time: u8, ops| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let refused = |mutation| Err(Refusal::IncompatibleDefinition { mutation, table: table() });
    for (first, other) in [(&home, &placed), (&placed, &home)] {
        let (keep, change) = (|| Mutation::Define(first.clone()), || Mutation::Define(other.clone()));
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![keep()]);
        assert_eq!(submit(&mut db, 2, vec![dropped(), change()]), refused(1), "in the batch of the drop");
        apply(&mut db, 3, vec![dropped()]);
        let reopened = [
            MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap(),
            MemoryDatabase::from_full_snapshot_bytes([9; 32], &db.export_full_snapshot_bytes().unwrap()).unwrap(),
        ];
        for mut db in reopened.into_iter().chain([db]) {
            assert_eq!(submit(&mut db, 4, vec![change()]), refused(0), "the name keeps its placement");
            apply(&mut db, 5, vec![keep()]);
            assert!(db.state.dropped.is_empty());
        }
    }
}

mod exempt_from_restores {
    use super::*;

    fn ledger() -> TableName { TableName::new("app", "ledger").unwrap() }

    fn ledger_definition(rewind_exempt: bool) -> Mutation {
        let Mutation::Define(home) = definition() else { panic!("a table definition") };
        Mutation::Define(TableDef {
            table: ledger(), rewind_exempt, indexes: vec![IndexDef { name: "all".into(), kind: IndexKind::Total {
                group_by: Vec::new(), sums: Vec::new(), overflow: Default::default(), keeps_erased: true, on_expire: Default::default(), bound: None,
            } }], ..home
        })
    }

    fn entry(id: u8, unit: &[u8]) -> Mutation {
        let Mutation::Put { row, .. } = put(id, "entry", unit) else { unreachable!() };
        Mutation::Put { table: ledger(), row }
    }

    fn drop_ledger() -> Mutation { Mutation::DropTable { table: ledger(), permit: [7; 32] } }

    fn rows(db: &MemoryDatabase, table: &TableName) -> usize { db.state.tables[table].rows.len() }

    fn sections(db: &MemoryDatabase) -> usize {
        db.state.sections.iter().filter(|(key, section)| key.table == ledger().table_ref() && !section.is_empty()).count()
    }

    fn submit(db: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>) -> Result<Evidence, Refusal> {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    }

    #[test]
    fn a_restore_keeps_the_rows_and_the_carries_and_takes_back_those_of_other_tables() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition(), ledger_definition(true)]);
        apply(&mut db, 2, vec![put(1, "body", b"unit/one"), entry(1, b"unit/one")]);
        let cap = db.cut().basis.position();
        apply(&mut db, 3, vec![put(2, "body", b"unit/two"), entry(2, b"unit/two"), entry(3, b"unit/three")]);
        apply(&mut db, 4, vec![erase_unit(b"unit/three")]);
        let carried = |db: &MemoryDatabase| db.state.carries.settled.keys().filter(|(section, _, _)| section.table == ledger().table_ref()).count();
        let (kept, carries) = (rows(&db, &ledger()), carried(&db));
        db.restore(cap, Timestamp(5)).unwrap();
        assert_eq!((rows(&db, &table()), rows(&db, &ledger())), (1, kept));
        assert_eq!(carried(&db), carries);
        assert!(sections(&db) > 0);
        db.restore(cap, Timestamp(6)).unwrap();
        assert_eq!(rows(&db, &ledger()), kept, "a second restore keeps them too");
        let reopened = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
        assert_eq!(rows(&reopened, &ledger()), kept);
    }

    #[test]
    fn a_branch_starts_without_the_rows_and_a_continuation_with_them() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition(), ledger_definition(true)]);
        apply(&mut db, 2, vec![put(1, "body", b"unit/one"), entry(1, b"unit/one")]);
        let at = db.cut().basis.position();
        let mut branch = db.fork([2; 16], at, [8; 32], ForkShare::Branch(None)).unwrap();
        assert_eq!((rows(&branch, &table()), rows(&branch, &ledger()), sections(&branch)), (1, 0, 0));
        apply(&mut branch, 3, vec![entry(2, b"unit/two")]);
        assert_eq!((rows(&branch, &ledger()), rows(&db, &ledger())), (1, 1));
        let next = db.fork([3; 16], at, [7; 32], ForkShare::Continue).unwrap();
        assert_eq!(rows(&next, &ledger()), 1);
    }

    #[test]
    fn a_restore_below_the_newest_definition_or_drop_is_refused_and_changes_nothing() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        let before = db.cut().basis.position();
        apply(&mut db, 2, vec![ledger_definition(true)]);
        let defined = db.cut().basis.position();
        apply(&mut db, 3, vec![entry(1, b"unit/one")]);
        let refused = |db: &mut MemoryDatabase, cap| {
            let head = db.cut();
            assert_eq!(db.restore(cap, Timestamp(20)).unwrap_err().code, rtdb_history::errors::RESTORE_EXEMPT_DEFINITION);
            assert_eq!(db.cut(), head);
        };
        refused(&mut db, before);
        apply(&mut db, 4, vec![drop_ledger()]);
        refused(&mut db, defined);
        let mut db = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
        refused(&mut db, defined);
    }

    #[test]
    fn the_first_definition_of_a_name_decides_it_across_a_drop() {
        for first in [true, false] {
            let mut db = MemoryDatabase::create([1; 16], [9; 32]);
            let refused = |mutation| Err(Refusal::IncompatibleDefinition { mutation, table: ledger() });
            assert_eq!(submit(&mut db, 1, vec![ledger_definition(first), drop_ledger(), ledger_definition(!first)]), refused(2));
            apply(&mut db, 2, vec![ledger_definition(first)]);
            assert_eq!(submit(&mut db, 3, vec![ledger_definition(!first)]), refused(0));
            apply(&mut db, 4, vec![drop_ledger()]);
            assert_eq!(submit(&mut db, 5, vec![ledger_definition(!first)]), refused(0));
            apply(&mut db, 6, vec![ledger_definition(first)]);
        }
    }

    #[test]
    fn a_row_has_no_deadline() {
        use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![ledger_definition(true)]);
        let arm = Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: ledger().table_ref(), bytes: bytes::Bytes::from(rtdb_value::place::row_key(b"one", &[1])) },
                role: "due".into(),
            },
            edit: rtdb_history::row_deadline::Edit::Set { at_micros: 50 },
        });
        assert_eq!(submit(&mut db, 2, vec![entry(1, b"unit/one"), arm]), Err(Refusal::RowDeadline { mutation: 1 }));
    }
}

/// A row is put at 2, erased at 3, and a restore to 2 undoes the batch of the erase and not the erase. The reader at 2
/// resumes after the marker, where nothing tells of it, so each reader who may hold the row is refused as at the erase.
#[test]
fn a_reader_at_the_cap_of_a_restore_rebuilds_over_an_erase_of_a_row_it_may_hold() {
    use rtdb_value::scope::ScopeGrant;

    let scoped = |label: &[u8]| ScopeFilter::scoped(ScopeGrant { read: [label.to_vec()].into(), ..Default::default() });
    let follow = |db: &MemoryDatabase, after: u64, place: &[u8], scope: &ScopeFilter| {
        let selection = Selection { table: table(), places: [place.to_vec()].into(), families: BTreeSet::new(), filter: None,
            projection: rtdb_typed::interest::ChangeProjection::Full };
        db.changes(ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), &selection, scope)
    };
    let restored = |page: Changes, marker: u64| assert!(
        matches!(&page, Changes::Restored { cap: Version(2), at, .. } if at.0 == marker), "{page:?}");
    for erases in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
        def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }]);
        let labelled = |id, unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, "fox", unit) else { panic!("a put") };
            row.columns.insert("label".into(), Term::Value(Value::Binary(b"one".to_vec())));
            Mutation::Put { table, row }
        };
        apply(&mut db, 2, vec![labelled(1, b"unit/ada")]);
        apply(&mut db, 3, vec![if erases { erase_unit(b"unit/ada") } else { labelled(2, b"unit/bob") }]);
        // The second restore goes back to the same cap, and its marker is the one that the reader gets.
        for (time, marker) in [(4, 4), (5, 5)] {
            db.restore(2, Timestamp(time)).unwrap();
            for holder in [ScopeFilter::Unrestricted, scoped(b"one")] {
                let page = follow(&db, 2, b"one", &holder);
                let witness_only = db.feed_span(Version(2), None, None, &holder).unwrap();
                let read = |places: [&[u8]; 2]| {
                    let sources = places.into_iter().map(|place| feeds::Source::Rows(Selection {
                        table: table(), places: [place.to_vec()].into(), families: BTreeSet::new(),
                        filter: None, projection: ChangeProjection::Full,
                    })).collect();
                    db.merged_changes(feeds::Window {
                        after: Version(2), through: Version(marker), limits: ChangeLimits::default(), sources,
                        scope: &holder, now: Timestamp(time), holds_nothing: false, work: Default::default(),
                    }, |_, _, _| Ok::<_, ()>(Some(()))).unwrap()
                };
                let merged = read([b"two", b"one"]);
                let reversed = read([b"one", b"two"]);
                if erases {
                    let Changes::Expired(ended) = page.unwrap() else { panic!("the reader may hold the erased row") };
                    assert!(matches!(witness_only, FeedSpan::Expired(reason) if reason == ended));
                    assert!(matches!(merged, FeedSpan::Expired(reason) if reason == ended));
                    assert!(matches!(reversed, FeedSpan::Expired(reason) if reason == ended));
                    let told = if holder == ScopeFilter::Unrestricted { FeedEnd::Cut { head: marker } } else { FeedEnd::Anew { at: marker } };
                    assert_eq!((ended.end, ended.last_restore.map(|restore| (restore.cap, restore.at))),
                        (told, Some((Version(2), Version(marker)))));
                } else {
                    assert!(matches!(witness_only, FeedSpan::Restored(last) if last.at == Version(marker)));
                    assert!(matches!(merged, FeedSpan::Restored(last) if last.at == Version(marker)));
                    assert!(matches!(reversed, FeedSpan::Restored(last) if last.at == Version(marker)));
                    restored(page.unwrap(), marker);
                }
            }
            restored(follow(&db, 2, b"one", &scoped(b"other")).unwrap(), marker);
            restored(follow(&db, 2, b"one", &ScopeFilter::PublicOnly).unwrap(), marker);
            restored(follow(&db, 2, b"two", &ScopeFilter::Unrestricted).unwrap(), marker);
            restored(follow(&db, 3, b"one", &ScopeFilter::Unrestricted).unwrap(), marker);
            assert!(matches!(follow(&db, marker, b"one", &ScopeFilter::Unrestricted).unwrap(), Changes::Page { .. }));
        }
    }
}

fn census_page(
    db: &MemoryDatabase, start: rtdb_typed::place_census::Start, limit: usize,
) -> Result<rtdb_typed::place_census::Page, read::ReadRefusal> {
    complete(db.place_census(rtdb_typed::place_census::Request {
        table: table(), limit: limit.try_into().unwrap(), start, hold: None,
    }, &ScopeFilter::Unrestricted)).map(|observed| observed.page)
}

fn census_guard(db: &mut MemoryDatabase, time: u8, sealed: Vec<u8>) -> Result<Evidence, Refusal> {
    let submit = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![Guard::Witnessed { sealed }], ops: Vec::new(), alternative: None, within: None,
    };
    db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
}

#[test]
fn held_census_reports_transient_places_at_fresh_cuts_and_guards_only_the_passed_range() {
    use rtdb_typed::place_census::{Next, Request, Start};
    use rtdb_history::history_pin::{FeedPinRequest, feed_pin_name};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"b", 1, b"fixture/x"), census_put(b"z", 2, b"fixture/y")]);
    let after = db.cut().basis.version();
    let hold = FeedPinRequest { database: DatabaseId(db.id), client_id: 7, after, until: Timestamp(100), class: rtdb_history::history_pin::PinClass::Read };
    db.pin_feed(hold, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(3)).unwrap();
    let page = |db: &MemoryDatabase, start, limit: usize| complete(db.place_census(Request {
        table: table(), start, limit: limit.try_into().unwrap(), hold: Some(feed_pin_name(b"reader", 7)),
    }, &ScopeFilter::Unrestricted)).map(|observed| observed.page);

    let first = page(&db, Start::Head, 1).unwrap();
    assert_eq!(first.places, [b"b".to_vec()]);
    let Next::HeldRange { continuation: Some(cursor), witness: prefix } = first.next else { panic!("expected a continuation") };
    apply(&mut db, 4, vec![census_put(b"b", 3, b"unit/extra"), census_put(b"c", 1, b"transient")]);
    apply(&mut db, 5, vec![Mutation::Delete { table: table(), place: b"c".to_vec(), id: vec![1], units: Default::default() }]);
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), after);
    assert!(matches!(census_guard(&mut db, 6, prefix.clone()), Ok(Evidence::Validated { .. })));

    let last = page(&db, Start::Resume(cursor.clone()), 2).unwrap();
    assert!(last.cut.basis.version() > first.cut.basis.version());
    assert_eq!(last.places, [b"c".to_vec(), b"z".to_vec()]);
    let Next::HeldRange { continuation: None, witness: tail } = last.next else { panic!("expected the final range") };
    apply(&mut db, 7, vec![census_put(b"a", 1, b"unit/prefix")]);
    assert!(matches!(census_guard(&mut db, 8, prefix), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    assert!(matches!(census_guard(&mut db, 9, tail.clone()), Ok(Evidence::Validated { .. })));

    db.pin_feed(FeedPinRequest { until: Timestamp(200), ..hold }, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(10)).unwrap();
    assert!(page(&db, Start::Resume(cursor.clone()), 2).is_ok());
    db.release_feed_pin(7, b"reader", Timestamp(11)).unwrap();
    db.pin_feed(hold, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(12)).unwrap();
    assert!(page(&db, Start::Resume(cursor), 2).is_err());
    assert_eq!(census_guard(&mut db, 13, tail), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));
}

#[test]
fn renewal_replays_the_first_record_only_after_admitting_the_requested_deadline() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms, PIN_EXPIRY};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let hold = FeedPinRequest {
        database: DatabaseId(db.id), client_id: 7, after: db.cut().basis.version(),
        until: Timestamp(100), class: PinClass::Read,
    };
    let place = |db: &mut MemoryDatabase, until: i64, stamp| db.pin_feed(
        FeedPinRequest { until: Timestamp(until), ..hold }, b"reader", PinTerms::default(), Timestamp(stamp),
    );
    let first = place(&mut db, 100, 2).unwrap();
    db.witness_time(Timestamp(20));
    assert_eq!(place(&mut db, 20, 21).unwrap_err().code, PIN_EXPIRY);
    assert_eq!(place(&mut db, 21, 21).unwrap(), first);
    assert_eq!(db.cut(), first);
    assert_eq!(place(&mut db, 120, 22).unwrap(), first);
    assert_eq!(db.live_feed_pin(b"reader", 7).unwrap().expires, Timestamp(120));
}

#[test]
fn early_feed_close_absorbs_replayed_placements_until_the_latest_expiry() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms, feed_pin_name};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let name = feed_pin_name(b"reader", 7);
    let before = db.cut();
    db.release_feed_pin(7, b"reader", Timestamp(1)).unwrap();
    let closed = db.cut();
    assert_eq!(closed.basis.position(), before.basis.position() + 1);
    db.release_feed_pin(7, b"reader", Timestamp(1)).unwrap();
    assert_eq!(db.cut(), closed);
    for until in [50, 80, 50] {
        let request = FeedPinRequest {
            database: DatabaseId(db.id), client_id: 7, after: db.cut().basis.version(),
            until: Timestamp(until), class: PinClass::Read,
        };
        assert!(db.pin_feed(request, b"reader", PinTerms::default(), Timestamp(2)).is_err());
        assert!(db.retention.live_pin(&name).is_none());
    }
    db.release_feed_pin(7, b"reader", Timestamp(3)).unwrap();
    db.witness_time(Timestamp(79));
    assert!(db.retention.is_closed(&name));
    db.witness_time(Timestamp(80));
    assert!(!db.retention.is_closed(&name));
}

#[test]
fn held_census_reserves_its_passed_range_after_one_conflict_on_a_growing_table() {
    use rtdb_typed::place_census::{Next, Request, Start};
    use rtdb_history::history_pin::{FeedPinRequest, feed_pin_name};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(reservation::Limits {
        outstanding: std::num::NonZeroU32::new(1).unwrap(), attempt_lease_micros: std::num::NonZeroU64::new(100).unwrap(),
    });
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"b", 1, b"unit/base"), census_put(b"z", 2, b"unit/tail")]);
    let hold = FeedPinRequest { database: DatabaseId(db.id), client_id: 7, after: db.cut().basis.version(), until: Timestamp(100), class: rtdb_history::history_pin::PinClass::Read };
    db.pin_feed(hold, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(3)).unwrap();
    let page = |db: &MemoryDatabase, limit: usize| complete(db.place_census(Request {
        table: table(), start: Start::Head, limit: limit.try_into().unwrap(), hold: Some(feed_pin_name(b"reader", 7)),
    }, &ScopeFilter::Unrestricted)).unwrap().page;
    let Next::HeldRange { witness, continuation: Some(_) } = page(&db, 1).next else { panic!("expected a passed prefix") };
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let guarded = |retry, sealed| Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(retry), guards: vec![Guard::Witnessed { sealed }],
        ops: vec![census_put(b"b", 10, b"publication")], alternative: None, within: None,
    };
    let visibility = DecisionScope::unrestricted();
    let holder = [4; 32];
    apply(&mut db, 4, vec![census_put(b"a", 3, b"first conflict")]);
    let SubmitOrder::Conflict { refusal: Refusal::AssertFailed { guard: 0, competitor: Some(_) }, previous } = db.submit_ordered(
        &guarded(5, witness), holder, &visibility, Timestamp(5), &reservation::Order::default(),
    ) else { panic!("expected a census conflict") };
    let grant = db.reserve_after_conflict(previous, Timestamp(5), Timestamp(50)).unwrap();
    assert_eq!(grant.count, 1);

    apply(&mut db, 6, vec![Mutation::Delete { table: table(), place: b"b".to_vec(), id: vec![1], units: Default::default() }]);
    apply(&mut db, 7, vec![census_put(b"b", 4, b"different row at a retained place")]);
    apply(&mut db, 8, vec![census_put(b"a", 5, b"occupied since the original page"), census_put(b"d", 6, b"unit/unread")]);
    let fresh = page(&db, 2);
    assert_eq!(fresh.places, [b"a".to_vec(), b"b".to_vec()]);
    let Next::HeldRange { witness, continuation: Some(_) } = fresh.next else { panic!("expected a refreshed prefix") };
    apply(&mut db, 9, vec![census_put(b"e", 7, b"still growing")]);

    let competitor = Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(10), guards: Vec::new(),
        ops: vec![census_put(b"aa", 8, b"inside the prefix")], alternative: None, within: None,
    };
    let before = db.cut();
    assert_eq!(db.submit(&competitor, [6; 32], &visibility, Timestamp(10)), Err(Refusal::ReservationDeferred { until: grant.lapse }));
    assert_eq!(db.cut(), before);
    let order = reservation::Order { attempt: Some(&grant.ticket) };
    assert!(matches!(db.submit_ordered(&guarded(11, witness), holder, &visibility, Timestamp(11), &order),
        SubmitOrder::Settled(Evidence::Applied { .. })));
    assert!(matches!(db.submit(&competitor, [6; 32], &visibility, Timestamp(12)), Ok(Evidence::Applied { .. })));
}

#[test]
fn embedded_place_census_pages_retained_history_and_guards_the_ordered_predecessor() {
    use rtdb_typed::place_census::{Next, Start};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes.clear();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let empty = census_page(&db, Start::Head, 1).unwrap();
    assert!(empty.places.is_empty());
    assert!(matches!(empty.next, Next::Witness(_)));

    apply(&mut db, 2, vec![census_put(b"a", 1, b"fixture/x"), census_put(b"b", 2, b"fixture/y")]);
    apply(&mut db, 3, vec![Mutation::Delete { table: table(), place: b"a".to_vec(), id: vec![1], units: Default::default() }]);
    let first = census_page(&db, Start::Head, 1).unwrap();
    assert_eq!(first.places, vec![b"a".to_vec()]);
    let Next::Continuation(cursor) = first.next else { panic!("expected a continuation") };

    apply(&mut db, 4, vec![census_put(b"b", 3, b"fixture/y")]);
    let second = census_page(&db, Start::Resume(cursor.clone()), 1).unwrap();
    assert_eq!(second.cut, first.cut);
    assert_eq!(second.places, vec![b"b".to_vec()]);
    let Next::Witness(sealed) = second.next else { panic!("expected a witness") };
    assert!(matches!(census_guard(&mut db, 5, sealed.clone()), Ok(Evidence::Validated { .. })));

    apply(&mut db, 6, vec![census_put(b"c", 1, b"fixture/z")]);
    let repeated = census_page(&db, Start::Resume(cursor), 2).unwrap();
    assert_eq!(repeated.cut, first.cut);
    assert_eq!(repeated.places, vec![b"b".to_vec()]);
    assert!(matches!(census_guard(&mut db, 7, sealed), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    assert_eq!(census_page(&db, Start::Head, 3).unwrap().places,
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn embedded_place_census_on_a_fork_includes_its_inherited_cap_and_own_history() {
    use rtdb_typed::place_census::Start;
    use rtdb_value::place::Selector;

    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    apply(&mut parent, 2, vec![census_put(b"a", 1, b"unit/subject"), census_put(b"b", 2, b"unit/other")]);
    apply(&mut parent, 3, vec![Mutation::Delete { table: table(), place: b"a".to_vec(), id: vec![1], units: Default::default() }]);
    let cap = parent.cut().basis.position();
    apply(&mut parent, 4, vec![census_put(b"parent-later", 3, b"unit/other")]);

    let filter = ForkScopeFilter::builder().select(table().table_ref(), Selector::Places([b"a".to_vec()].into())).unwrap().build().unwrap();
    let mut child = parent.fork([2; 16], cap, [8; 32], ForkShare::Branch(Some(&filter))).unwrap();
    apply(&mut child, 5, vec![census_put(b"c", 4, b"unit/other")]);
    assert_eq!(census_page(&child, Start::At(cap), 8).unwrap().places, vec![b"a".to_vec()]);
    assert_eq!(census_page(&child, Start::Head, 8).unwrap().places, vec![b"a".to_vec(), b"c".to_vec()]);

    let first = census_page(&child, Start::Head, 1).unwrap();
    let rtdb_typed::place_census::Next::Continuation(cursor) = first.next else { panic!("expected a continuation") };
    let last = census_page(&child, Start::Resume(cursor.clone()), 1).unwrap();
    let rtdb_typed::place_census::Next::Witness(sealed) = last.next else { panic!("expected a witness") };

    apply(&mut parent, 6, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None,
        requested_at: None,
    })]);
    assert!(census_page(&child, Start::Resume(cursor), 1).is_err());
    assert_eq!(census_guard(&mut child, 7, sealed), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));
    assert_eq!(census_page(&child, Start::At(cap), 8).unwrap().places, Vec::<Vec<u8>>::new());
    assert_eq!(census_page(&child, Start::Head, 8).unwrap().places, vec![b"c".to_vec()]);
}

#[test]
fn embedded_place_census_authenticates_the_cursor_and_binds_the_read_scope() {
    use rtdb_typed::place_census::{Next, Request, Start};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"a", 1, b"fixture/x"), census_put(b"b", 2, b"fixture/y")]);
    let Next::Continuation(cursor) = census_page(&db, Start::Head, 1).unwrap().next else {
        panic!("expected a continuation")
    };
    let wrong_scope = complete(db.place_census(Request {
        table: table(), start: Start::Resume(cursor.clone()), limit: 1usize.try_into().unwrap(), hold: None,
    }, &ScopeFilter::PublicOnly));
    assert!(wrong_scope.is_err());

    let mut tampered = cursor;
    let byte = tampered.last_mut().unwrap();
    *byte ^= 1;
    assert!(census_page(&db, Start::Resume(tampered), 1).is_err());

    let governed = complete(db.place_census(Request {
        table: retention_hold_definition().table, start: Start::Head, limit: 1usize.try_into().unwrap(), hold: None,
    }, &ScopeFilter::PublicOnly));
    assert_eq!(governed.err().unwrap().reason.kind, Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
}

#[test]
fn a_unit_read_seeks_retained_members_and_masks_only_its_candidate_rows() {
    use rtdb_typed::filter::{Column, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/subject"), put(2, "other", b"unit/other")]);
    let basis = db.cut().basis.position();
    apply(&mut db, 3, vec![put(1, "replacement", b"unit/other"), put(3, "new", b"unit/subject")]);

    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.places.clear();
    query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/subject".to_vec()) });
    let read = |at| complete(db.read(std::slice::from_ref(&query), at, &ScopeFilter::Unrestricted, 4096, Timestamp(3), None))
        .unwrap().result.answers.remove(0).answer;
    assert_eq!(read(Some(basis)), Answer::Count(1));
    assert_eq!(read(None), Answer::Count(1));

    let state = db.retained(basis).unwrap();
    let erased = BTreeSet::from([KeyId::of(b"unit/subject")]);
    let source = source::MemorySections::new(&db, db.timed_cut(basis, state), &ScopeFilter::Unrestricted, state, &state.carries, &erased);
    let mut budget = source::Budget::new(4096);
    let range = rtdb_typed::seek::unit_entries(b"unit/subject");
    let keys = complete(read::SectionSource::keys(&source, read::KeyIndex::Units, &table(), vec![range], None, &mut budget)).unwrap();
    assert_eq!(keys, vec![rtdb_typed::seek::units_key(b"unit/subject", &rtdb_value::place::row_key(b"one", &[1]))]);
    let rows = complete(read::SectionSource::rows(
        &source, &state.tables[&table()].def,
        vec![rtdb_typed::seek::row_point(&rtdb_value::place::row_key(b"one", &[1]))], None, &mut budget,
    )).unwrap();
    assert!(rows.into_iter().flatten().next().is_none());
}

/// A row of many small columns holds several times the bytes its submit envelope charges. The read counts what it holds.
#[test]
fn a_read_charges_a_row_by_what_it_holds_and_not_by_its_envelope() {
    let table = TableName::new("app", "wide").unwrap();
    let names: Vec<String> = (0..64).map(|column| format!("c{column}")).collect();
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(TableDef {
        table: table.clone(),
        columns: names.iter().map(|name| ColumnDef { name: name.clone(), ty: ColumnType::Int64, nullable: true, backfill: None }).collect(),
        indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    })]);
    apply(&mut db, 2, vec![Mutation::Put { table: table.clone(), row: PutRow {
        bound_debits: Default::default(),
        id: vec![1], place: b"one".to_vec(), units: BTreeSet::new(), valid_from: None, valid_to: None, expires: None,
        columns: names.iter().map(|name| (name.clone(), Term::Value(Value::Int64(1)))).collect(),
    } }]);
    let query = Query {
        predicate: Predicate { table, places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
        shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 1, after: None },
        staged: Default::default(), section_after: None,
    };
    let read = |budget| complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, budget, Timestamp(3), None));
    let Answer::Rows { rows, .. } = read(1 << 20).unwrap().result.answers.remove(0).answer else { panic!("rows") };
    let (held, envelope) = (rows[0].0.held_bytes(), rows[0].0.charged_bytes());
    assert!(held > 4 * envelope, "{held} held, {envelope} in the envelope");
    let refused = read(held - 1).err().expect("one byte short of the row");
    assert!(refused.reason.is(&rtdb_budget::errors::READ_OVER_MEMORY.kind), "the budget never holds this row");
}

#[test]
fn a_unit_read_keeps_its_seek_in_a_mixed_batch_and_when_recording_the_answer() {
    use rtdb_typed::filter::{Column, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "kept", b"unit/subject"), put(2, &"unrelated".repeat(1024), b"unit/other")]);
    let mut named = Query { shape: Shape::Count, ..text() };
    named.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/subject".to_vec()) });
    let mut broad = named.clone();
    broad.predicate.places.clear();
    broad.predicate.filter = None;
    let now = std::time::Instant::now();
    let clock = || now;
    let read = |queries: &[Query], bytes| {
        complete(db.read(queries, None, &ScopeFilter::Unrestricted, bytes, Timestamp(2), Some(&clock))).unwrap()
    };
    let single = read(std::slice::from_ref(&named), 4096);
    assert!(single.recorded_answers[0].is_some());
    assert_eq!(single.result.answers[0].answer, Answer::Count(1));
    let mixed = read(&[named, broad], 1 << 20);
    assert_eq!(mixed.result.answers[1].answer, Answer::Count(2));
    assert_eq!(mixed.result.work[0].access, read::AccessPath::UnitsSeek);
    assert_eq!(mixed.result.work[0].rows_examined, 1);
}

#[test]
fn an_answer_is_recorded_over_a_place_whose_rows_do_not_fit_the_memory_of_the_read() {
    use rtdb_typed::read::SectionSource;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let body = "large ".repeat(1024);
    apply(&mut db, 2, (0..40).map(|id| put(id, &body, &[b'u', id])).collect());
    // A staged edit keeps the count from giving the versions itself.
    let query = Query {
        shape: Shape::Count, staged: rtdb_typed::query::Staged::new(Vec::new(), vec![(b"one".to_vec(), vec![99])]).unwrap(), ..text()
    };
    let data = &db.state.tables[&table()];
    let answer = read::TypedAnswer {
        def: data.def.def.clone().into(), visibility_column: None, uncovered_fields: BTreeSet::new(), answer: Answer::Count(40),
        section_footprint: None, series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    };
    let (cut, scope, erased) = (db.cut(), ScopeFilter::Unrestricted, BTreeSet::new());
    let source = source::MemorySections::new(&db, cut, &scope, &db.state, &db.state.carries, &erased);
    let place = || vec![rtdb_typed::seek::place_rows(b"one")];
    assert!(complete(source.rows(&data.def, place(), None, &mut source::Budget::new(64 << 10))).unwrap_err().is_memory_exhausted());

    let recorded = complete(RecordedAnswer::record(
        &source, &mut source::Budget::new(64 << 10), &BTreeMap::from([(table(), data.def.clone())]), cut, 0, &scope, &query, &answer,
    )).unwrap().expect("a count of a named place is recorded");
    for id in 0..40 {
        let unit = KeyId::of(&[b'u', id]);
        assert!(recorded.erasure().intersects(|closed| *closed == unit, |_, _| false), "the erase of row {id} ends the answer");
    }
    assert!(!recorded.erasure().intersects(|closed| *closed == KeyId::of(b"other"), |_, _| false));
    for (version, _) in complete(source.rows(&data.def, place(), None, &mut source::Budget::new(usize::MAX))).unwrap().remove(0) {
        assert!(recorded.erasure().intersects(|_| false, |_, held| *held == version));
    }
}

#[test]
fn protected_writes_need_a_live_generation_lease_but_retries_replay() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let before = db.cut();
    let unit = GenerationUnit { protection: [8; 32], generation: 4 };
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
        guards: Vec::new(), alternative: None, within: None,
        ops: vec![put(1, "protected", &unit.to_unit())],
    };
    let visibility = DecisionScope::unrestricted();
    let order = reservation::Order { attempt: None };
    let expired = GenerationLease::new(db.id, 2, Timestamp(2), [unit]).unwrap();
    let lease = GenerationLease::new(db.id, 2, Timestamp(3), [unit]).unwrap();

    assert!(matches!(db.submit_ordered(&request, [4; 32], &visibility, Timestamp(2), &order),
        SubmitOrder::Refused(Refusal::EvidenceUnavailable)));
    assert!(matches!(db.submit_ordered_with_erasure(&request, [4; 32], &visibility, Timestamp(2), &order, None, Some(&expired)),
        SubmitOrder::Refused(Refusal::EvidenceUnavailable)));
    assert_eq!(db.cut(), before);

    let SubmitOrder::Settled(recorded @ Evidence::Applied { .. }) = db.submit_ordered_with_erasure(
        &request, [4; 32], &visibility, Timestamp(2), &order, None, Some(&lease),
    ) else { panic!("submission before the lease cutoff must apply") };
    let committed = db.cut();
    assert!(matches!(db.submit_ordered_with_erasure(&request, [4; 32], &visibility, Timestamp(3), &order, None, Some(&lease)),
        SubmitOrder::Settled(replay) if replay == recorded));
    assert_eq!(db.cut(), committed);
}

#[test]
fn closing_a_protection_generation_preserves_its_resealed_successor_at_the_unit_cap() {
    use rtdb_typed::filter::{Column, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let old = GenerationUnit { protection: [3; 32], generation: 8 };
    let successor = GenerationUnit { generation: 9, ..old };
    let other_protections = (0..rtdb_typed::model::MAX_ROW_UNITS - 1).map(|id| {
        let mut protection = [4; 32];
        protection[0] = id as u8;
        GenerationUnit { protection, generation: 12 }
    }).collect::<Vec<_>>();
    let put_generation = |generation: GenerationUnit| {
        let Mutation::Put { table, mut row } = put(1, "protected", b"unit/subject") else { unreachable!() };
        row.units = (0..rtdb_typed::model::MAX_ROW_UNITS).map(|id| (id as u64).to_be_bytes().to_vec()).collect();
        row.units.extend(other_protections.iter().map(|unit| unit.to_unit()));
        row.units.insert(generation.to_unit());
        Mutation::Put { table, row }
    };
    apply(&mut db, 1, vec![definition()]);
    apply_with_generations(&mut db, 2, vec![put_generation(old)], other_protections.iter().copied().chain([old]));
    apply_with_generations(&mut db, 3, vec![put_generation(successor)], other_protections.iter().copied().chain([successor]));
    apply(&mut db, 4, vec![Mutation::Erase(EraseUnits {
        units: [old.to_unit()].into(), permit: [1; 32], hold: None,
        requested_at: None,
    })]);
    let read = |generation: GenerationUnit, at| {
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(generation.to_unit()) });
        complete(db.read(&[query], at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(4), None))
            .unwrap().result.answers.remove(0).answer
    };
    assert_eq!(read(old, Some(2)), Answer::Count(0));
    assert_eq!(read(successor, None), Answer::Count(1));
}

#[test]
fn exact_generation_purge_reaches_held_images_in_a_fork_without_removing_a_successor() {
    use rtdb_typed::{filter::{Column, Filter}, submit::{HeldUnit, Hold, HoldAt}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let old = GenerationUnit { protection: [8; 32], generation: 1 };
    let next = GenerationUnit { generation: 2, ..old };
    let independent = GenerationUnit { protection: [7; 32], generation: 3 };
    let image = |id, subject, generation: GenerationUnit| {
        let Mutation::Put { table, mut row } = put(id, "protected", subject) else { unreachable!() };
        row.units.extend([independent.to_unit(), generation.to_unit()]);
        Mutation::Put { table, row }
    };
    let erase = |unit, hold| Mutation::Erase(EraseUnits { units: [unit].into(), permit: [1; 32], hold, requested_at: None });
    let hold = |id: &[u8]| Some(Hold { id: id.to_vec(), at: HoldAt::Source, on: [b"old-subject", b"new-subject"].map(|unit| (unit.to_vec(), HeldUnit::MayBeGone)).into(), rows: [].into() });
    apply(&mut db, 1, vec![definition()]);
    apply_with_generations(&mut db, 2, vec![image(1, b"old-subject", old)], [independent, old]);
    apply_with_generations(&mut db, 3, vec![image(2, b"new-subject", next)], [independent, next]);
    apply(&mut db, 4, vec![
        erase(b"old-subject".to_vec(), hold(b"old-hold")),
        erase(b"new-subject".to_vec(), hold(b"new-hold")),
    ]);
    let mut child = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();

    let inherited = child.head;
    apply(&mut child, 5, vec![put(3, "unrelated", b"unrelated")]);
    let count_held = |db: &MemoryDatabase| {
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.table = retention_hold_definition().table;
        complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None))
            .unwrap().result.answers.remove(0).answer
    };
    assert_eq!(count_held(&child), Answer::Count(2));
    let observe = |hold: &[u8]| {
        let mut query = Query { shape: Shape::Count, ..text() };
        query.predicate.table = retention_hold_definition().table;
        query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(rtdb_typed::erase::hold_unit(hold)) });
        let mut read = complete(child.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, child.cut().system_time, None)).unwrap();
        assert_eq!(read.result.answers[0].answer, Answer::Count(1));
        read.recorded_answers.pop().unwrap().unwrap()
    };
    let before = observe(b"old-hold");
    let successor = observe(b"new-hold");
    let open = |observation: &AnswerObservation| {
        let closed = child.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(child.id));
        child.open_recorded_answer(&observation.sealed, &observation.recipe, &closed)
    };
    assert!(open(&before).is_ok());
    assert!(open(&successor).is_ok());
    apply(&mut db, 5, vec![erase(old.to_unit(), None)]);
    assert_eq!(count_held(&db), Answer::Count(1));
    assert_eq!(count_held(&child), Answer::Count(1));
    assert!(open(&before).is_err());
    assert!(open(&successor).is_ok());
    child.restore(inherited, Timestamp(6)).unwrap();
    assert_eq!(count_held(&child), Answer::Count(1));
    child.purge(Timestamp(7)).unwrap();
    let held = &child.state.tables[&retention_hold_definition().table];
    let remaining: Vec<_> = held.rows.values().flatten().filter_map(Event::row).collect();
    assert_eq!(remaining.len(), 1);
    assert!(remaining[0].units.contains(&next.to_unit()));
}

#[test]
fn a_fusion_sibling_cannot_remove_the_ordinary_pages_byte_limit() {
    use rtdb_typed::{model::F64, query::{FuseComponent, FuseRank}};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let mut def = match definition() { Mutation::Define(def) => def, _ => unreachable!() };
    def.columns.push(ColumnDef { name: "notes".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    apply(&mut db, 2, vec![Mutation::Define(def)]);
    apply(&mut db, 3, (1..=4).map(|id| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/one") else { unreachable!() };
        row.columns.insert("notes".into(), Term::Value(Value::Utf8("x".repeat(8192))));
        Mutation::Put { table, row }
    }).collect());
    let mut fusion = text();
    let leg = FuseComponent {
        project: Projection::Columns(["body".into()].into()), predicate: fusion.predicate.clone(),
        rank: FuseRank::Text { index: "body".into(), query: "fox".into() }, weight: F64(1.0), staged: Default::default(),
    };
    fusion.shape = Shape::Fuse { components: vec![leg.clone(), leg], limit: 1, after: None };
    let read = |queries: &[Query]| complete(db.read_bounded(queries, None, &ScopeFilter::Unrestricted,
        1 << 22, Some(14 << 10), db.cut().system_time, None)).unwrap();
    let ordinary = read(&[text()]);
    let mixed = read(&[text(), fusion, text()]);
    let Answer::Ranked(expected) = &ordinary.result.answers[0].answer else { unreachable!() };
    assert_eq!(expected.rows.len(), 1);
    assert!(expected.resume.is_some());
    for slot in [0, 2] {
        let Answer::Ranked(actual) = &mixed.result.answers[slot].answer else { unreachable!() };
        assert_eq!(actual, expected);
    }
    assert_eq!(mixed.result.fuse_inputs[&1].len(), 2);
    for input in &mixed.result.fuse_inputs[&1] {
        let Answer::Ranked(page) = &input.answer else { unreachable!() };
        assert_eq!(page.rows.len(), 4);
    }
}

#[test]
fn repeated_text_legs_share_the_complete_definition_and_keep_the_corpus() {
    use rtdb_typed::{model::F64, query::{FuseComponent, FuseRank}};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one"), put(2, "oak", b"unit/one")]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef {
        name: "notes".into(), ty: ColumnType::Utf8, nullable: true,
        backfill: Some(Value::Utf8("x".repeat(16384))),
    });
    apply(&mut db, 3, vec![Mutation::Define(def)]);
    let mut query = text();
    let component = FuseComponent {
        project: Projection::Columns(["body".into()].into()), predicate: query.predicate.clone(),
        rank: FuseRank::Text { index: "body".into(), query: "fox".into() },
        weight: F64(1.0), staged: Default::default(),
    };
    query.shape = Shape::Fuse { components: vec![component.clone(), component], limit: 1, after: None };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
    let answer = &read.result.answers[0];
    let Answer::Fused { page, .. } = &answer.answer else { unreachable!() };
    assert_eq!(page.rows[0].0.ranks, [Some(1), Some(1)]);
    assert!(!page.rows[0].0.row.0.columns.contains_key("notes"));
    let inputs = &read.result.fuse_inputs[&0];
    assert_eq!(inputs.len(), 2);
    for input in inputs {
        assert!(std::sync::Arc::ptr_eq(&input.def, &answer.def));
        let Answer::Ranked(page) = &input.answer else { unreachable!() };
        assert_eq!(page.rows[0].0.0.columns["notes"], Value::Utf8("x".repeat(16384)));
        let text = page.meta.as_ref().unwrap().text_served.as_ref().unwrap();
        assert_eq!(text.statistics.documents, 2);
    }
}

#[test]
fn an_embedded_read_proves_no_frame_and_judges_through_the_one_verifier() {
    use rtdb_history::certificate::{ClientState, ReadKind, Selection, Verdict, judge};
    use rtdb_typed::{model::F64, query::{FuseComponent, FuseRank}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/subject")]);
    let mut query = text();
    let component = FuseComponent {
        project: Projection::All,
        predicate: query.predicate.clone(),
        rank: FuseRank::Text { index: "body".into(), query: "fox".into() },
        weight: F64(1.0),
        staged: Default::default(),
    };
    query.shape = Shape::Fuse { components: vec![component.clone(), component], limit: 4, after: None };
    let count = Query { shape: Shape::Count, ..text() };
    let read = complete(db.read(&[count, query], None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
    assert!(matches!(&read.result.answers[1].answer, Answer::Fused { page, .. } if page.rows.len() == 1));
    assert_eq!(read.evidence, CutEvidence::Embedded { cut: read.cut });
    assert_eq!(db.admit_read(&read).unwrap().cut(), read.cut);
    let mut state = ClientState::default();
    let verdict = judge(&read.evidence, [1; 16], read.cut.basis.position(), &Selection::default(), &ReadKind::Head, &mut state, None);
    assert_eq!(verdict, Ok(Verdict::Embedded { cut: read.cut }));
    let mut other = MemoryDatabase::create([1; 16], [8; 32]);
    apply(&mut other, 1, vec![definition()]);
    apply(&mut other, 2, vec![put(1, "fox", b"unit/subject")]);
    assert_eq!(other.cut(), read.cut);
    assert!(other.admit_read(&read).is_err());
    let mut changed = read;
    changed.cut.system_time = Timestamp(changed.cut.system_time.0.wrapping_add(1));
    assert!(db.admit_read(&changed).is_err());
    changed.cut = db.cut();
    changed.cut_token.clear();
    assert!(db.admit_read(&changed).is_err());
    assert_eq!(state, ClientState::default());
}

fn held_count(db: &MemoryDatabase) -> Answer<rtdb_typed::read::AdapterRow> {
    use rtdb_typed::filter::{Column, Filter};
    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.table = retention_hold_definition().table;
    query.predicate.filter = Some(Filter::Contains {
        column: Column::Units, value: Value::Binary(rtdb_typed::erase::hold_unit(b"legal")),
    });
    complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None))
        .unwrap().result.answers.remove(0).answer
}

#[test]
fn a_held_erase_captures_distinct_fork_versions_and_a_dropped_tables_retained_version() {
    use rtdb_typed::filter::{Column, Filter};
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};
    use rtdb_value::scope::ScopeGrant;

    let mut issuer = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut issuer, 1, vec![definition()]);
    apply(&mut issuer, 2, vec![put(1, "inherited", b"unit/subject")]);
    let mut left = issuer.fork([2; 16], issuer.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let mut right = issuer.fork([3; 16], issuer.head, [7; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut left, 3, vec![put(2, "left", b"unit/subject")]);
    apply(&mut right, 3, vec![put(2, "right", b"unit/subject")]);
    let left_birth = left.fork([4; 16], left.head, [6; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut left, 4, vec![put(3, "dropped", b"unit/subject")]);
    let before_drop = left.head;
    let images = [&issuer, &left, &right].into_iter().zip([issuer.head, before_drop, right.head])
        .flat_map(|(db, at)| db.history[&at].state.tables[&table()].rows.values().flatten())
        .filter_map(Event::row)
        .map(|row| Value::Binary(rtdb_typed::erase::held_image(row)))
        .collect::<BTreeSet<_>>();
    assert_eq!(images.len(), 4);
    apply(&mut left, 5, vec![Mutation::DropTable { table: table(), permit: [1; 32] }]);

    apply(&mut issuer, 6, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(),
        permit: [2; 32],
        hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    })]);
    for (db, at) in [(&left, before_drop), (&right, right.head), (&left_birth, left_birth.head)] {
        let query = Query { shape: Shape::Count, ..text() };
        let answer = complete(db.read(&[query], Some(at), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(6), None))
            .unwrap().result.answers.remove(0).answer;
        assert_eq!(answer, Answer::Count(0));
    }

    let hold_unit = rtdb_typed::erase::hold_unit(b"legal");
    let mut held = Query { shape: Shape::UnitRows { project: Projection::All, limit: 10, after: None }, ..text() };
    held.predicate.table = retention_hold_definition().table;
    held.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(hold_unit.clone()) });
    let read = |scope: &ScopeFilter| {
        let answer = complete(issuer.read(std::slice::from_ref(&held), None, scope, 1 << 20, Timestamp(6), None))
            .unwrap().result.answers.remove(0).answer;
        let Answer::Rows { rows, resume: None } = answer else { panic!("held rows") };
        rows
    };
    assert!(read(&ScopeFilter::PublicOnly).is_empty());
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"legal".to_vec()].into(), ..Default::default() });
    let rows = read(&scope);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows.iter().map(|(row, _)| row.columns[rtdb_typed::erase::HELD_IMAGE].clone()).collect::<BTreeSet<_>>(), images);
    for (row, _) in rows {
        assert_eq!(row.place.as_slice(), b"one");
        assert_eq!(row.units, BTreeSet::from([
            hold_unit.clone(), rtdb_value::key_id::held_unit(b"unit/subject"), rtdb_value::key_id::held_source(&[1]),
        ]));
    }
}

#[test]
fn a_hold_captures_undone_rows_once_even_when_the_table_generation_survives() {
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "kept", b"unit/subject")]);
    let cap = db.head;
    apply(&mut db, 3, vec![put(2, "undone", b"unit/subject")]);
    db.restore(cap, Timestamp(4)).unwrap();
    apply(&mut db, 5, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32],
        hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    })]);
    assert_eq!(held_count(&db), Answer::Count(2));
}

/// Unrun. A restore to a cut before an erase under a hold undoes no erase, so it keeps the copy, which is all that is left of
/// the source, and a hold released before a restore gives nothing back.
#[test]
fn a_restore_keeps_a_held_copy_until_its_release_and_brings_none_back() {
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "protected", b"unit/subject")]);
    let cap = db.head;
    let erase = |unit: &[u8], hold| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [1; 32], hold, requested_at: None });
    let hold = Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() };
    apply(&mut db, 3, vec![erase(b"unit/subject", Some(hold))]);
    let held = retention_hold_definition().table;
    let sections = |db: &MemoryDatabase| db.state.sections.iter().filter(|(key, _)| key.table == held.table_ref())
        .map(|(key, section)| (key.clone(), section.clone())).collect::<BTreeMap<_, _>>();
    let before = sections(&db);

    db.restore(cap, Timestamp(4)).unwrap();
    let source = complete(db.read(&[Query { shape: Shape::Count, ..text() }], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(4), None))
        .unwrap().result.answers.remove(0).answer;
    assert_eq!(source, Answer::Count(0), "the erase stays applied");
    assert_eq!(held_count(&db), Answer::Count(1));
    assert_eq!(sections(&db), before, "its index entries stay with it");
    let child = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(held_count(&child), Answer::Count(1));

    apply(&mut db, 5, vec![erase(&rtdb_typed::erase::hold_unit(b"legal"), None)]);
    assert_eq!(held_count(&db), Answer::Count(0));
    db.restore(cap, Timestamp(6)).unwrap();
    assert_eq!(held_count(&db), Answer::Count(0), "a release is final");
}

#[test]
fn a_held_erase_checks_a_fork_versions_source_label_before_closing_the_unit() {
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};
    use rtdb_value::scope::ScopeGrant;

    let mut issuer = MemoryDatabase::create([1; 16], [9; 32]);
    let mut child = issuer.fork([2; 16], issuer.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let Mutation::Define(def) = definition() else { unreachable!() };
    apply(&mut child, 1, vec![
        Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } },
        put(1, "fork", b"unit/subject"),
    ]);
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(issuer.id)).bytes(),
        retry_key: perpetual_key(2),
        guards: Vec::new(),
        alternative: None,
        within: None,
        ops: vec![Mutation::Erase(EraseUnits {
            units: [b"unit/subject".to_vec()].into(),
            permit: [1; 32],
            hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
            requested_at: None,
        })],
    };
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"legal".to_vec()].into(), ..Default::default() });
    assert_eq!(issuer.submit(&request, [4; 32], &scope.for_decision(), Timestamp(2)), Err(Refusal::ProtectedRowUnreadable));
    assert_eq!(issuer.head, 0);
    assert_eq!(held_count(&issuer), Answer::Count(0));
    let query = Query { shape: Shape::Count, ..text() };
    let answer = complete(child.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None))
        .unwrap().result.answers.remove(0).answer;
    assert_eq!(answer, Answer::Count(1));
}

#[test]
fn generation_purge_exhausts_protection_in_a_live_fork() {
    use rtdb_typed::generation_floor::GenerationFloor;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let mut child = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let last = GenerationUnit { protection: [5; 32], generation: u64::MAX };
    apply(&mut db, 2, vec![Mutation::Erase(EraseUnits { units: [last.to_unit()].into(), permit: [1; 32], hold: None, requested_at: None })]);
    let request = Submit { fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(child.id)).bytes(), retry_key: perpetual_key(3), guards: vec![],
        ops: vec![put(1, "stale", &last.to_unit())], alternative: None, within: None };
    assert_eq!(child.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(3)),
        Err(Refusal::GenerationBelowFloor { mutation: 0, protection: last.protection, generation: u64::MAX, floor: GenerationFloor::Exhausted }));
}

#[test]
fn generation_floor_joins_exact_purges_and_spares_held_images() {
    use rtdb_typed::{generation_floor::GenerationFloor, submit::{HeldUnit, Hold, HoldAt}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let old = GenerationUnit { protection: [6; 32], generation: 2 };
    let Mutation::Put { table, mut row } = put(1, "protected", b"unit/subject") else { unreachable!() };
    row.units.insert(old.to_unit());
    apply_with_generations(&mut db, 2, vec![Mutation::Put { table, row }], [old]);
    let original = db.head;
    // An exact purge of a later generation closes the protection through it.
    let purged = GenerationUnit { generation: 6, ..old };
    apply(&mut db, 3, vec![Mutation::Erase(EraseUnits { units: [purged.to_unit()].into(), permit: [3; 32], hold: None, requested_at: None })]);
    let mut child = db.fork([2; 16], original, [8; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(child.state.generation_floors.get(&old.protection), GenerationFloor::AtLeast(7));
    apply(&mut db, 4, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32],
        hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    })]);
    assert_eq!(held_count(&db), Answer::Count(1));
    let held = &db.state.tables[&retention_hold_definition().table];
    let stored = held.rows.values().flatten().find_map(|event| event.stored_row(&held.def)).unwrap();
    let explicit = Mutation::Put { table: retention_hold_definition().table, row: PutRow {
        bound_debits: Default::default(),
        id: vec![2], place: stored.place, units: stored.units, valid_from: None, valid_to: None, expires: None,
        columns: stored.columns.into_iter().map(|(column, value)| (column, Term::Value(value))).collect(),
    } };
    assert!(matches!(apply(&mut db, 5, vec![explicit]), Evidence::Applied { .. }));
    assert_eq!(held_count(&db), Answer::Count(2));
    apply(&mut db, 6, vec![Mutation::Erase(EraseUnits { units: [old.to_unit()].into(), permit: [2; 32], hold: None, requested_at: None })]);
    assert_eq!(held_count(&db), Answer::Count(0));
    db.restore(original, Timestamp(7)).unwrap();
    assert_eq!(db.state.generation_floors.get(&old.protection), GenerationFloor::AtLeast(7));
    let below = GenerationUnit { generation: 6, ..old };
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(child.id)).bytes(), retry_key: perpetual_key(7), guards: vec![],
        ops: vec![put(2, "stale", &below.to_unit())], alternative: None, within: None,
    };
    assert_eq!(child.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(7)),
        Err(Refusal::GenerationBelowFloor { mutation: 0, protection: old.protection, generation: 6, floor: GenerationFloor::AtLeast(7) }));
}

#[test]
fn a_held_copy_survives_the_subject_erase_that_creates_it_and_disappears_on_hold_erase() {
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "protected", b"unit/subject")]);
    apply(&mut db, 3, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32],
        hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    })]);
    assert_eq!(held_count(&db), Answer::Count(1));
    let mut child = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();
    db.purge(Timestamp(4)).unwrap();
    assert_eq!(held_count(&db), Answer::Count(1));
    apply(&mut db, 5, vec![Mutation::Erase(EraseUnits {
        units: [rtdb_typed::erase::hold_unit(b"legal")].into(), permit: [2; 32], hold: None,
        requested_at: None,
    })]);
    assert_eq!(held_count(&db), Answer::Count(0));
    assert_eq!(held_count(&child), Answer::Count(0));
    child.purge(Timestamp(6)).unwrap();
    assert!(child.state.tables[&retention_hold_definition().table].rows.values().flatten().all(|event| event.row().is_none()));
}

/// The unit of a record finds its copies under every hold and at every place, page by page, and no copy of another record.
/// After a lift the pages of that hold are gone, and a restore brings none back.
#[test]
fn the_copies_of_one_record_are_found_at_every_place_and_under_every_hold() {
    use rtdb_typed::{filter::{Column, Filter}, submit::{HeldUnit, Hold, HoldAt}};

    let erase = |unit: Vec<u8>, hold: Option<&[u8]>| Mutation::Erase(EraseUnits {
        units: [unit].into(), permit: [1; 32], hold: hold.map(|id| Hold { id: id.to_vec(), at: HoldAt::Source, on: [b"unit/ada", b"unit/bob"].map(|unit| (unit.to_vec(), HeldUnit::MayBeGone)).into(), rows: [].into() }), requested_at: None,
    });
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![census_put(b"one", 1, b"unit/ada"), census_put(b"two", 1, b"unit/bob"), census_put(b"one", 2, b"unit/ada")]);
    let before = db.head;
    apply(&mut db, 3, vec![erase(b"unit/ada".to_vec(), Some(b"first")), erase(b"unit/bob".to_vec(), Some(b"second"))]);

    let copies = |db: &MemoryDatabase, id: u8| {
        let mut query = Query { shape: Shape::UnitRows { project: Projection::All, limit: 1, after: None }, ..text() };
        query.predicate.table = retention_hold_definition().table;
        query.predicate.places = Default::default();
        query.predicate.filter = Some(Filter::Contains {
            column: Column::Units, value: Value::Binary(rtdb_value::key_id::held_source(&[id])),
        });
        let mut found = BTreeSet::new();
        loop {
            let answer = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None))
                .unwrap().result.answers.remove(0).answer;
            let Answer::Rows { rows, resume } = answer else { panic!("held rows") };
            for (row, _) in rows {
                assert_eq!(row.columns["source_id"], Value::Id(vec![id]));
                assert!(found.insert((row.place.clone(), row.columns["hold"].clone())), "no copy comes twice");
            }
            let Some(next) = resume else { return found };
            let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!("a page of unit rows") };
            *after = Some(next);
        }
    };
    let copy = |place: &[u8], hold: &[u8]| (place.to_vec(), Value::Id(hold.to_vec()));
    assert_eq!(copies(&db, 1), [copy(b"one", b"first"), copy(b"two", b"second")].into());
    assert_eq!(copies(&db, 2), [copy(b"one", b"first")].into());
    assert_eq!(copies(&db, 3), BTreeSet::new());

    apply(&mut db, 4, vec![erase(rtdb_typed::erase::hold_unit(b"first"), None)]);
    assert_eq!(copies(&db, 1), [copy(b"two", b"second")].into());
    assert_eq!(copies(&db, 2), BTreeSet::new());
    db.restore(before, Timestamp(5)).unwrap();
    assert_eq!(copies(&db, 1), [copy(b"two", b"second")].into());
}

/// The erase of a second person of a row whose copy a hold of the first person keeps: naming the plain unit alone leaves
/// the copy until the lift, and naming the held unit too leaves none, whichever erase comes first or in one commit.
#[test]
fn a_copy_outlasts_a_plain_erase_until_its_lift_and_no_copy_outlasts_an_erase_of_its_held_unit() {
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};
    use rtdb_value::key_id::held_unit;

    let shared = || {
        let Mutation::Put { table, mut row } = put(1, "shared", b"unit/ada") else { unreachable!() };
        row.units.insert(b"unit/bob".to_vec());
        Mutation::Put { table, row }
    };
    let erase = |units: Vec<Vec<u8>>, permit, hold: Option<&[u8]>| Mutation::Erase(EraseUnits {
        units: units.into_iter().collect(), permit: [permit; 32],
        hold: hold.map(|id| Hold { id: id.to_vec(), at: HoldAt::Source, on: [(b"unit/ada".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    });
    let ada = || erase(vec![b"unit/ada".to_vec()], 1, Some(b"legal"));
    let leaves = || erase(vec![b"unit/bob".to_vec()], 2, None);
    let takes = || erase(vec![b"unit/bob".to_vec(), held_unit(b"unit/bob")], 2, None);
    for (batches, kept) in [
        (vec![vec![ada()], vec![leaves()]], 1),
        (vec![vec![ada(), leaves()]], 1),
        (vec![vec![ada()], vec![takes()]], 0),
        (vec![vec![takes()], vec![ada()]], 0),
        (vec![vec![ada(), takes()]], 0),
        (vec![vec![takes(), ada()]], 0),
    ] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![shared()]);
        let mut request = 3;
        for batch in batches {
            apply(&mut db, request, batch);
            request += 1;
        }
        assert_eq!(held_count(&db), Answer::Count(kept));
        apply(&mut db, request, vec![erase(vec![rtdb_typed::erase::hold_unit(b"legal")], 3, None)]);
        assert_eq!(held_count(&db), Answer::Count(0), "no copy outlives the lift");
    }
}

#[test]
fn a_generation_erase_keeps_the_exact_source_images_only_for_the_receiving_hold() {
    use rtdb_typed::filter::{Column, Filter};
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let closed_generation = GenerationUnit { protection: [8; 32], generation: 1 };
    let open_generation = GenerationUnit { protection: [9; 32], generation: 1 };
    let closed = closed_generation.to_unit();
    let open = open_generation.to_unit();
    let version = |id, body, subject| {
        let Mutation::Put { table, mut row } = put(id, body, subject) else { unreachable!() };
        row.units.extend([closed.clone(), open.clone()]);
        Mutation::Put { table, row }
    };
    let on = [(b"unit/subject".to_vec(), HeldUnit::MayBeGone), (b"previous".to_vec(), HeldUnit::MayBeGone)];
    let hold = |id: &[u8]| Some(Hold { id: id.to_vec(), at: HoldAt::Source, on: on.clone().into(), rows: [].into() });
    let erase = |unit, hold| Mutation::Erase(EraseUnits { units: [unit].into(), permit: [1; 32], hold, requested_at: None });
    let scope = |label: &[u8]| ScopeFilter::scoped(ScopeGrant { read: [label.to_vec()].into(), ..Default::default() });

    apply(&mut db, 1, vec![definition()]);
    apply_with_generations(&mut db, 2, vec![version(1, "first", b"unit/subject"), version(2, "previously held", b"previous")],
        [closed_generation, open_generation]);
    apply(&mut db, 3, vec![erase(b"previous".to_vec(), hold(b"other-hold"))]);
    apply_with_generations(&mut db, 4, vec![version(1, "second", b"unit/subject")], [closed_generation, open_generation]);
    let source = &db.state.tables[&table()];
    let images = source.rows[&rtdb_value::place::row_key(b"one", &[1])].iter()
        .filter_map(|event| event.read_row(&source.def))
        .map(|row| Value::Binary(rtdb_typed::erase::held_image(&row))).collect::<BTreeSet<_>>();

    let hold_unit = rtdb_typed::erase::hold_unit(b"legal");
    let mut held = Query { shape: Shape::UnitRows { project: Projection::All, limit: 10, after: None }, ..text() };
    held.predicate.table = retention_hold_definition().table;
    held.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(hold_unit.clone()) });
    let read = |db: &MemoryDatabase, query: &Query, scope: &ScopeFilter, at| {
        complete(db.read(std::slice::from_ref(query), at, scope, 1 << 20, db.cut().system_time, None))
            .unwrap().result.answers.remove(0).answer
    };
    let held_rows = |db: &MemoryDatabase, scope: &ScopeFilter| {
        let Answer::Rows { rows, resume: None } = read(db, &held, scope, None) else { panic!("held rows") };
        rows
    };
    let mut previous = held.clone();
    previous.predicate.filter = Some(Filter::Contains {
        column: Column::Units, value: Value::Binary(rtdb_typed::erase::hold_unit(b"other-hold")),
    });

    let before = db.cut().basis.position();
    let ordinary = Query { shape: Shape::Count, ..text() };
    assert_eq!(read(&db, &ordinary, &scope(b"one"), Some(before)), Answer::Count(1));
    let Answer::Rows { rows, .. } = read(&db, &previous, &scope(b"other-hold"), None) else { panic!("held rows") };
    assert_eq!(rows.len(), 1);

    assert!(held_rows(&db, &scope(b"legal")).is_empty());
    apply(&mut db, 5, vec![erase(closed, hold(b"legal"))]);
    assert_eq!(read(&db, &ordinary, &scope(b"one"), None), Answer::Count(0));
    assert_eq!(read(&db, &ordinary, &scope(b"one"), Some(before)), Answer::Count(0));
    assert!(held_rows(&db, &ScopeFilter::PublicOnly).is_empty());
    assert!(held_rows(&db, &scope(b"one")).is_empty());
    assert!(held_rows(&db, &scope(b"other-hold")).is_empty());

    db.purge(Timestamp(6)).unwrap();
    let rows = held_rows(&db, &scope(b"legal"));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.iter().map(|(row, _)| row.columns[rtdb_typed::erase::HELD_IMAGE].clone()).collect::<BTreeSet<_>>(), images);
    for (row, _) in rows {
        assert_eq!(row.units, BTreeSet::from([
            hold_unit.clone(), open.clone(), rtdb_value::key_id::held_unit(b"unit/subject"), rtdb_value::key_id::held_source(&[1]),
        ]));
    }
    let Answer::Rows { rows, .. } = read(&db, &previous, &scope(b"other-hold"), None) else { panic!("held rows") };
    assert!(rows.is_empty());

    apply(&mut db, 7, vec![erase(hold_unit, None)]);
    assert!(held_rows(&db, &scope(b"legal")).is_empty());
}

#[test]
fn a_unit_page_resumes_exclusively_at_a_new_cut() {
    use rtdb_typed::filter::{Column, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/subject"), put(3, "third", b"unit/subject"), put(4, "other", b"unit/other")]);
    let mut query = Query { shape: Shape::UnitRows { project: Projection::All, limit: 1, after: None }, ..text() };
    query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/subject".to_vec()) });
    let read = |db: &MemoryDatabase, query: &Query| {
        let mut read = complete(db.read(std::slice::from_ref(query), None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
        let Answer::Rows { rows, resume } = read.result.answers.remove(0).answer else { panic!("unit rows") };
        (read.cut.basis.position(), rows.into_iter().map(|(row, _)| row.id).collect::<Vec<_>>(), resume)
    };
    let (first_cut, ids, resume) = read(&db, &query);
    assert_eq!(ids, vec![vec![1]]);
    assert!(resume.is_some());
    apply(&mut db, 3, vec![put(0, "before the cursor", b"unit/subject"), put(2, "second", b"unit/subject")]);
    let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!() };
    *after = resume;
    let (next_cut, ids, resume) = read(&db, &query);
    assert!(next_cut > first_cut);
    assert_eq!(ids, vec![vec![2]]);
    let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!() };
    *after = resume;
    assert_eq!(read(&db, &query), (next_cut, vec![vec![3]], None));
}

#[test]
fn a_unit_page_passes_the_windows_that_hold_none_of_its_rows() {
    use rtdb_typed::filter::{Column, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let other = |id| put(id, "other", b"unit/subject");
    // Each window of the walk holds two entries, and the first two windows hold no row that the filter selects.
    apply(&mut db, 2, vec![other(1), other(2), other(3), other(4), put(5, "last", b"unit/subject")]);
    let mut query = Query { shape: Shape::UnitRows { project: Projection::All, limit: 1, after: None }, ..text() };
    query.predicate.filter = Some(Filter::And(vec![
        Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/subject".to_vec()) },
        Filter::Compare { column: Column::Field("body".into()), op: rtdb_typed::filter::Compare::Eq, value: Value::Utf8("last".into()) },
    ]));
    let mut read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
    let Answer::Rows { rows, resume } = read.result.answers.remove(0).answer else { panic!("unit rows") };
    assert_eq!(rows.into_iter().map(|(row, _)| row.id).collect::<Vec<_>>(), vec![vec![5]]);
    assert_eq!(resume, None);
}

/// The pages of a unit at some places give the same rows, cursors and work, whatever stands at the other places.
#[test]
fn a_unit_page_reads_nothing_of_a_place_that_it_does_not_select() {
    use rtdb_typed::filter::{Column, Filter, Keyset};

    let database = |elsewhere: u8| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        // The order of the storage keys is z, zz, team, team\0a, which is not the order of the names.
        let mut ops: Vec<_> = [b"team".as_slice(), b"team\0a", b"z", b"zz"].into_iter()
            .flat_map(|place| [1, 2].map(|id| census_put(place, id, b"unit/subject"))).collect();
        for place in [b"aa".as_slice(), b"tean", b"teams\0a", b"zzz"] {
            ops.extend((0..elsewhere).map(|id| census_put(place, id, b"unit/subject")));
        }
        apply(&mut db, 2, ops);
        db
    };
    let pages = |db: &MemoryDatabase, places: &[&[u8]], families: &[&[u8]], budget: usize| {
        let mut query = Query { shape: Shape::UnitRows { project: Projection::All, limit: 1, after: None }, ..text() };
        query.predicate.places = places.iter().map(|place| place.to_vec()).collect();
        query.predicate.families = families.iter().map(|family| family.to_vec()).collect();
        query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/subject".to_vec()) });
        let mut found = Vec::<((Vec<u8>, Vec<u8>), Option<Keyset>)>::new();
        loop {
            let mut read = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, budget, db.cut().system_time, None)).ok()?;
            let Answer::Rows { rows, resume } = read.result.answers.remove(0).answer else { panic!("unit rows") };
            let [(row, _)] = rows.as_slice() else { panic!("a page of one row") };
            found.push(((row.place.clone(), row.id.clone()), resume.clone()));
            let Some(next) = resume else { return Some(found) };
            let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!() };
            *after = Some(next);
        }
    };
    let (alone, among) = (database(0), database(200));
    let at = |place: &[u8]| [1, 2].map(|id| (place.to_vec(), vec![id]));
    let cases: [(&[&[u8]], &[&[u8]], Vec<(Vec<u8>, Vec<u8>)>); 3] = [
        (&[b"z", b"team"], &[], [at(b"z"), at(b"team")].concat()),
        (&[], &[b"team"], [at(b"team"), at(b"team\0a")].concat()),
        (&[b"zz"], &[b"team"], [at(b"zz"), at(b"team"), at(b"team\0a")].concat()),
    ];
    for (places, families, expected) in cases {
        let rows = pages(&alone, places, families, 1 << 20).unwrap();
        assert_eq!(rows.iter().map(|(row, _)| row.clone()).collect::<Vec<_>>(), expected);
        for budget in (0..=20).map(|bits| 1 << bits) {
            assert_eq!(pages(&among, places, families, budget), pages(&alone, places, families, budget), "{places:?} {families:?} {budget}");
        }
    }
}

#[test]
fn analytical_page_requires_one_place_a_bounded_projection_and_the_issuing_cut() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let at = db.cut().basis;
    apply(&mut db, 2, vec![put(1, "fox", b"unit/subject")]);
    let read = |q: &Query, cut, bytes| complete(db.read_primary_page(
        q, cut, &ScopeFilter::Unrestricted, 1 << 20, bytes, db.cut().system_time,
    ));
    let mut query = text();
    assert!(read(&query, at, 4096).is_err());
    query.shape = Shape::PrimaryRows {
        project: Projection::Columns(["body".to_owned()].into()), limit: 1, after: None, include_system_from: false,
    };
    let page = read(&query, at, 1 << 20).unwrap();
    assert_eq!(page.cut.basis, at);
    assert!(matches!(&page.result.answers[0].answer, Answer::Rows { rows, .. } if rows.is_empty()));
    assert!(read(&query, Cut::new([2; 16], at.position()), 4096).is_err());
    assert!(read(&query, at, 0).is_err());
    assert!(read(&query, at, (1 << 20) + 1).is_err());
    query.predicate.places.clear();
    assert!(read(&query, at, 4096).is_err());
}

#[test]
fn primary_rows_resume_in_storage_order_at_fresh_and_pinned_cuts() {
    use rtdb_typed::filter::Keyset;
    use rtdb_value::place::row_key;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let with_place = |id, place: &[u8]| {
        let mut mutation = put(id, "row", b"unit/subject");
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.place = place.to_vec();
        mutation
    };
    apply(&mut db, 2, vec![with_place(1, b"aa"), with_place(3, b"z"), with_place(5, b"z")]);
    let read = |db: &MemoryDatabase, at, after| {
        let mut query = Query { shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after, include_system_from: false }, ..text() };
        query.predicate.places.clear();
        let instant = std::time::Instant::now();
        let clock = || instant;
        let mut read = complete(db.read(&[query], at, &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, Some(&clock)))
            .unwrap();
        let Answer::Rows { rows, resume } = read.result.answers.remove(0).answer else { panic!("primary rows") };
        assert_eq!(read.result.work[0].access, read::AccessPath::PrimaryKeySeek);
        assert_eq!(read.result.work[0].rows_examined, 2);
        (read.cut.basis.position(), rows[0].0.key(), resume)
    };
    let (cut, key, resume) = read(&db, None, None);
    assert_eq!(key, row_key(b"z", &[3]));
    assert_eq!(resume, Some(Keyset(vec![Value::Binary(key)])));
    apply(&mut db, 3, vec![with_place(0, b"z"), with_place(4, b"z")]);
    let pinned = read(&db, Some(cut), resume.clone());
    assert_eq!(pinned.1, row_key(b"z", &[5]));
    assert_eq!(read(&db, None, resume.clone()).1, row_key(b"z", &[4]));
    let marker = db.restore(cut, Timestamp(4)).unwrap();
    let restored = read(&db, None, resume);
    assert_eq!(restored.0, marker.basis.position());
    assert_ne!(restored.0, pinned.0);
    assert_eq!((restored.1, restored.2), (pinned.1, pinned.2));
}

#[test]
fn primary_rows_seek_past_deleted_prefixes_to_the_first_live_row() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, (1..=4).map(|id| put(id, "row", b"fixture/primary")).collect());
    apply(&mut db, 3, (1..=3).map(|id| Mutation::Delete {
        table: table(), place: b"one".to_vec(), id: vec![id], units: Default::default(),
    }).collect());
    let query = Query { shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false }, ..text() };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(3), None)).unwrap();
    let Answer::Rows { rows, resume } = &read.result.answers[0].answer else { panic!("expected a primary page"); };
    assert_eq!(rows.iter().map(|(row, _)| row.id.as_slice()).collect::<Vec<_>>(), [b"\x04".as_slice()]);
    assert!(resume.is_none());
    assert!(read.recorded_answers[0].is_some());
}

#[test]
fn single_place_rows_resume_with_a_primary_key_and_refuse_the_retired_id_cursor() {
    use rtdb_typed::filter::{Column, Keyset, OrderKey};
    use rtdb_value::{error::{IncorrectKind, Kind}, place::row_key};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![
        put(1, "first", b"fixture/primary"),
        put(2, "middle", b"fixture/primary"),
        put(3, "last", b"fixture/primary"),
    ]);
    let read = |shape| {
        let query = Query { shape, ..text() };
        complete(db.read(&[query], Some(2), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None))
    };
    let rows = |descending, after| Shape::Rows {
        project: Projection::All,
        order: vec![OrderKey { column: Column::Id, descending }],
        limit: 1,
        after,
    };
    let primary = read(Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false }).unwrap();
    let ascending = read(rows(false, None)).unwrap();
    assert_eq!(ascending.result.answers[0].answer, primary.result.answers[0].answer);

    let descending = read(rows(true, None)).unwrap();
    let Answer::Rows { rows: page, resume } = &descending.result.answers[0].answer
    else { panic!("expected a row page"); };
    assert_eq!(page[0].0.id, [3]);
    assert_eq!(*resume, Some(Keyset(vec![Value::Binary(row_key(b"one", &[3]))])));
    let next = read(rows(true, resume.clone())).unwrap();
    let Answer::Rows { rows: page, .. } = &next.result.answers[0].answer
    else { panic!("expected a row page"); };
    assert_eq!(page[0].0.id, [2]);

    let retired = Keyset(vec![Value::Id(vec![3]), Value::Id(vec![3])]);
    let refused = read(rows(true, Some(retired))).err().unwrap();
    assert_eq!(refused.reason.kind, Kind::Incorrect(IncorrectKind::InvalidPredicate));
}

#[test]
fn primary_row_continuation_does_not_require_a_second_match_in_the_window() {
    use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![
        put(1, "match", b"fixture/primary"),
        put(2, "skip", b"fixture/primary"),
        put(3, "match", b"fixture/primary"),
    ]);
    let read = |shape| {
        let mut query = Query { shape, ..text() };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()),
            op: Compare::Eq,
            value: Value::Utf8("match".into()),
        });
        complete(db.read(&[query], Some(2), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap()
    };
    let ordered = |after| Shape::Rows {
        project: Projection::All,
        order: vec![OrderKey { column: Column::Id, descending: false }],
        limit: 1,
        after,
    };
    let primary = read(Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false });
    let first = read(ordered(None));
    assert_eq!(first.result.answers[0].answer, primary.result.answers[0].answer);
    assert!(first.recorded_answers[0].is_some(), "the answer covers the ids up to its cursor");
    let Answer::Rows { resume: Some(resume), .. } = &first.result.answers[0].answer else { panic!("continuation") };
    let second = read(ordered(Some(resume.clone())));
    let Answer::Rows { rows, resume: None } = &second.result.answers[0].answer else {
        panic!("the last key drained the range")
    };
    assert_eq!(rows.iter().map(|(row, _)| row.id.as_slice()).collect::<Vec<_>>(), [b"\x03".as_slice()]);
    assert!(second.recorded_answers[0].is_some());
}

#[test]
fn empty_primary_window_needs_the_end_of_the_sparse_key_range() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "skip", b"fixture/primary"), put(127, "skip", b"fixture/primary")]);
    let mut query = Query { shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false }, ..text() };
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("match".into()),
    });
    let read = |db: &MemoryDatabase, at| complete(db.read(std::slice::from_ref(&query), Some(at), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(3), None));
    let drained = read(&db, 2).unwrap();
    assert!(matches!(&drained.result.answers[0].answer, Answer::Rows { rows, resume: None } if rows.is_empty()));
    assert!(drained.recorded_answers[0].is_some());
    apply(&mut db, 3, vec![put(250, "match", b"fixture/primary")]);
    let early = read(&db, 3).unwrap();
    assert!(matches!(&early.result.answers[0].answer, Answer::Rows { rows, resume: Some(_) } if rows.is_empty()));
    assert!(early.recorded_answers[0].is_some(), "the answer covers the ids up to its cursor");
}

#[test]
fn a_page_behind_deleted_rows_is_empty_with_a_cursor_that_goes_on() {
    use rtdb_typed::filter::{Column, OrderKey};

    let key = |n: u16| n.to_be_bytes().to_vec();
    let write = |n: u16| {
        let mut op = put(1, "due", b"fixture/primary");
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.id = key(n);
        op
    };
    let delete = |n: u16| Mutation::Delete { table: table(), place: b"one".to_vec(), id: key(n), units: Default::default() };
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let finished: Vec<u16> = (1..=2_100).collect();
    let mut step = 2;
    for ids in finished.chunks(250) {
        apply(&mut db, step, ids.iter().map(|&n| write(n)).collect());
        apply(&mut db, step + 1, ids.iter().map(|&n| delete(n)).collect());
        step += 2;
    }
    apply(&mut db, step, vec![write(0), write(3_000)]);
    for descending in [false, true] {
        let (mut after, mut found, mut empty) = (None, Vec::new(), 0);
        loop {
            let query = Query {
                shape: Shape::Rows {
                    project: Projection::All, order: vec![OrderKey { column: Column::Id, descending }], limit: 1, after: after.take(),
                },
                ..text()
            };
            let page = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(1_000), None)).unwrap();
            let Answer::Rows { rows, resume } = &page.result.answers[0].answer else { panic!("expected rows") };
            empty += usize::from(rows.is_empty());
            found.extend(rows.iter().map(|(row, _)| row.id.clone()));
            after.clone_from(resume);
            if after.is_none() { break; }
            assert!(empty < 8, "each page goes further than the one before it");
        }
        let mut expected = vec![key(0), key(3_000)];
        if descending { expected.reverse(); }
        assert_eq!(found, expected);
        assert!(empty > 0, "a page passed over deleted rows alone");
    }
}

#[test]
fn the_recorded_answer_of_an_early_page_guards_the_ids_up_to_its_cursor() {
    let key = |n: u16| n.to_be_bytes().to_vec();
    let write = |id: Vec<u8>| {
        let mut op = put(1, "due", b"fixture/primary");
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.id = id;
        op
    };
    let delete = |n: u16| Mutation::Delete { table: table(), place: b"one".to_vec(), id: key(n), units: Default::default() };
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let finished: Vec<u16> = (1..=2_100).collect();
    let mut step = 2;
    for ids in finished.chunks(250) {
        apply(&mut db, step, ids.iter().map(|&n| write(key(n))).collect());
        apply(&mut db, step + 1, ids.iter().map(|&n| delete(n)).collect());
        step += 2;
    }
    apply(&mut db, step, vec![write(key(3_000))]);
    let query = Query { shape: Shape::Rows { project: Projection::All, order: vec![], limit: 1, after: None }, ..text() };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(100), None)).unwrap();
    let Answer::Rows { rows, resume: Some(cursor) } = &read.result.answers[0].answer else { panic!("expected an early page") };
    assert!(rows.is_empty());
    let (last, _) = read::primary_position(cursor).unwrap();
    let (_, last) = rtdb_value::place::split_key(last).unwrap();
    let last = last.to_vec();
    assert!(last < key(2_999));
    let sealed = read.recorded_answers.into_iter().next().flatten().expect("an early page has a recorded answer");
    let check = |db: &mut MemoryDatabase, time: u8| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![sealed.clone().guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 101, vec![write(key(2_999))]);
    assert!(matches!(check(&mut db, 102), Ok(Evidence::Validated { .. })), "a row after the cursor is another page's");
    apply(&mut db, 103, vec![write(last)]);
    assert!(matches!(check(&mut db, 104), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn primary_rows_resume_empty_window_and_system_from_on_plain_and_timeline_tables() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    // Plain table: two non-matching rows form an empty window before a matching row.
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "skip-1", b"fixture/primary"), put(2, "skip-2", b"fixture/primary")]);
    apply(&mut db, 3, vec![put(3, "match", b"fixture/primary")]);
    let mut after = None;
    let mut pages = 0usize;
    let mut hits = Vec::new();
    let mut times = Vec::new();
    loop {
        let mut query = Query {
            shape: Shape::PrimaryRows {
                project: Projection::All,
                limit: 1,
                after: after.take(),
                include_system_from: true,
            },
            ..text()
        };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("match".into()),
        });
        let read = complete(db.read(std::slice::from_ref(&query), Some(3), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(3), None)).unwrap();
        pages += 1;
        let answer = &read.result.answers[0];
        let Answer::Rows { rows, resume } = &answer.answer else { panic!("expected rows") };
        if rows.is_empty() && resume.is_some() {
            assert!(read.recorded_answers[0].is_none(), "empty partial window carries no answer witness");
            assert_eq!(answer.row_system_from.as_deref(), Some(&[][..]));
        } else {
            hits.extend(rows.iter().map(|(row, _)| row.id.clone()));
            times.extend(answer.row_system_from.clone().expect("row_system_from present"));
        }
        after = resume.clone();
        if after.is_none() { break; }
        assert!(pages <= 4, "must advance strictly without stalling");
    }
    assert!(pages >= 2, "must cross an empty window page before reaching row 3");
    assert_eq!(hits, vec![vec![3]]);
    assert_eq!(times, vec![Some(3)]);

    // Timeline table: non-matching valid slices form an empty window; frontier uses i64::MAX and advances strictly.
    let mut tdb = MemoryDatabase::create([2; 16], [9; 32]);
    let Mutation::Define(mut tdef) = definition() else { unreachable!() };
    tdef.valid_mode = true.into();
    apply(&mut tdb, 10, vec![Mutation::Define(tdef)]);
    let mut p1 = put(1, "skip", b"fixture/primary");
    if let Mutation::Put { row, .. } = &mut p1 {
        row.valid_from = Some(Instant::At(100));
        row.valid_to = Some(Instant::At(200));
    }
    let mut p2 = put(2, "skip", b"fixture/primary");
    if let Mutation::Put { row, .. } = &mut p2 {
        row.valid_from = Some(Instant::At(100));
        row.valid_to = Some(Instant::At(200));
    }
    let mut p3 = put(3, "match", b"fixture/primary");
    if let Mutation::Put { row, .. } = &mut p3 {
        row.valid_from = Some(Instant::At(150));
        row.valid_to = Some(Instant::At(250));
    }
    apply(&mut tdb, 20, vec![p1, p2]);
    apply(&mut tdb, 30, vec![p3]);
    let mut after = None;
    let mut tpages = 0usize;
    let mut thits = Vec::new();
    let mut ttimes = Vec::new();
    loop {
        let mut query = Query {
            shape: Shape::PrimaryRows {
                project: Projection::All,
                limit: 1,
                after: after.take(),
                include_system_from: true,
            },
            ..text()
        };
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("match".into()),
        });
        let read = complete(tdb.read(std::slice::from_ref(&query), Some(3), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(30), None)).unwrap();
        tpages += 1;
        let answer = &read.result.answers[0];
        let Answer::Rows { rows, resume } = &answer.answer else { panic!("expected rows") };
        thits.extend(rows.iter().map(|(row, _)| (row.id.clone(), row.valid.from)));
        ttimes.extend(answer.row_system_from.clone().expect("row_system_from present"));
        after = resume.clone();
        if after.is_none() { break; }
        assert!(tpages <= 4, "timeline empty window must advance strictly");
    }
    assert!(tpages >= 2);
    assert_eq!(thits, vec![(vec![3], 150)]);
    assert_eq!(ttimes, vec![Some(30)]);
}

#[test]
fn hidden_winners_and_staged_rows_cross_only_a_drained_primary_frontier() {
    use rtdb_typed::filter::{Column, Keyset, OrderKey};
    use rtdb_typed::query::Staged;
    use rtdb_value::scope::ScopeGrant;

    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"public".to_vec()].into(), ..Default::default() });
    for descending in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let id = |n: u8| if descending { 255 - n } else { n };
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes.clear();
        def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
        let committed = |n, label: &[u8]| {
            let mut op = put(id(n), "committed", b"fixture/primary");
            let Mutation::Put { row, .. } = &mut op else { unreachable!() };
            row.columns.insert("label".into(), Term::Value(Value::Binary(label.to_vec())));
            op
        };
        apply(&mut db, 1, vec![
            Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } },
            committed(1, b"public"), committed(2, b"public"), committed(3, b"public"),
        ]);
        apply(&mut db, 2, vec![committed(1, b"hidden")]);
        let staged = |n, label: &[u8]| Row {
            id: vec![id(n)], place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: None,
            units: [b"fixture/primary".to_vec()].into(),
            columns: [("label".into(), Value::Binary(label.to_vec()))].into(),
        };
        let mut query = Query {
            shape: Shape::Rows {
                project: Projection::All, order: vec![OrderKey { column: Column::Id, descending }], limit: 1, after: None,
            },
            staged: Staged::new(vec![staged(2, b"hidden"), staged(3, b"hidden"), staged(250, b"public")], vec![]).unwrap(),
            ..text()
        };
        let read = |db: &MemoryDatabase, query: &Query| complete(db.read(
            std::slice::from_ref(query), None, &scope, 1 << 20, Timestamp(3), None,
        ));
        let page = read(&db, &query).unwrap();
        let Answer::Rows { rows, resume: None } = &page.result.answers[0].answer else { panic!("terminal staged row") };
        assert_eq!(rows, &vec![(staged(250, b"public"), AdapterOrigin::Staged)]);
        apply(&mut db, 3, vec![committed(127, b"public")]);
        let page = read(&db, &query).unwrap();
        let Answer::Rows { rows, resume: Some(shown) } = &page.result.answers[0].answer else { panic!("a full page") };
        assert_eq!(rows[0].0.id, vec![id(127)], "a restricted page reads on past the window that found no row");
        assert!(page.recorded_answers[0].is_some());
        assert_eq!(shown, &Keyset(vec![Value::Binary(rtdb_value::place::row_key(b"one", &[id(127)]))]));
        query.staged = Staged::new(vec![staged(2, b"hidden"), staged(3, b"public"), staged(250, b"public")], vec![]).unwrap();
        let page = read(&db, &query).unwrap();
        let Answer::Rows { rows, resume: Some(bound) } = &page.result.answers[0].answer else { panic!("frontier replacement") };
        assert_eq!(rows, &vec![(staged(3, b"public"), AdapterOrigin::Staged)]);
        assert!(page.recorded_answers[0].is_some());
        let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
        *after = Some(bound.clone());
        let pinned = read(&db, &query).unwrap();
        let Answer::Rows { rows, resume: Some(next) } = &pinned.result.answers[0].answer else { panic!("lookahead") };
        assert_eq!(rows[0].0.id, vec![id(127)]);
        let mut tail = query.clone();
        let Shape::Rows { after, .. } = &mut tail.shape else { unreachable!() };
        *after = Some(next.clone());
        let last = read(&db, &tail).unwrap();
        let Answer::Rows { rows, resume: None } = &last.result.answers[0].answer else { panic!("staged suffix") };
        assert_eq!(rows, &vec![(staged(250, b"public"), AdapterOrigin::Staged)]);

        apply(&mut db, 4, vec![
            Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![id(127)], units: Default::default() },
            committed(2, b"public"), committed(42, b"public"),
        ]);
        let changed = complete(db.read(
            std::slice::from_ref(&query), None, &scope, 1 << 20, Timestamp(4), None,
        )).unwrap();
        let Answer::Rows { rows, resume: Some(_) } = &changed.result.answers[0].answer else { panic!("changed suffix") };
        assert_eq!(rows[0].0.id, vec![id(42)]);
    }
}

/// Two databases that differ only in rows which the reader may not read give it the same pages, cursors and refusals. The
/// hidden rows fill more than one window, so a page that ended with its window would name one of them.
#[test]
fn hidden_rows_change_no_page_cursor_or_refusal_of_a_restricted_reader() {
    use rtdb_typed::filter::{Column, Keyset, OrderKey};
    use rtdb_value::scope::ScopeGrant;

    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"public".to_vec()].into(), ..Default::default() });
    let id = |n: u16| n.to_be_bytes().to_vec();
    let world = |hidden: bool| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes.clear();
        def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
        let row = |n: u16, label: &[u8]| {
            let mut op = put(0, "committed", b"fixture/primary");
            let Mutation::Put { row, .. } = &mut op else { unreachable!() };
            row.id = id(n);
            row.columns.insert("label".into(), Term::Value(Value::Binary(label.to_vec())));
            op
        };
        apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }]);
        apply(&mut db, 2, vec![row(1500, b"public"), row(3000, b"public"), row(4500, b"public")]);
        // The later commits stand in both databases, so that only the hidden rows tell them apart.
        for at in 0..24u8 {
            let first = if at < 12 { 1501 } else { 3001 - 1200 } + u16::from(at) * 100;
            let secret = (first..first + 100).filter(|_| hidden).map(|n| row(n, b"secret"));
            apply(&mut db, at + 3, std::iter::once(row(4500, b"public")).chain(secret).collect());
        }
        db
    };
    let (without, with) = (world(false), world(true));
    let read = |db: &MemoryDatabase, query: &Query| complete(db.read(
        std::slice::from_ref(query), None, &scope, 1 << 24, Timestamp(30), None,
    )).map(|page| page.result.answers[0].answer.clone()).map_err(|refused| refused.reason.code);
    let pages = |db: &MemoryDatabase, shape: &dyn Fn(Option<Keyset>) -> Shape| {
        let (mut pages, mut after) = (Vec::new(), None);
        loop {
            let answer = read(db, &Query { shape: shape(after.take()), ..text() }).unwrap();
            let Answer::Rows { rows, resume } = answer else { panic!("a page of rows") };
            let shown: Vec<_> = rows.iter().map(|(row, _)| row.id.clone()).collect();
            if let Some(resume) = &resume {
                let last = rtdb_value::place::row_key(b"one", shown.last().expect("a page before the last holds a row"));
                assert_eq!(resume, &Keyset(vec![Value::Binary(last)]), "the cursor is the last row shown");
            }
            pages.push((shown, resume.clone()));
            match resume {
                Some(resume) => after = Some(resume),
                None => return pages,
            }
        }
    };
    for limit in [1, 2, 3] {
        for descending in [false, true] {
            let ordered = move |after| Shape::Rows {
                project: Projection::All, order: vec![OrderKey { column: Column::Id, descending }], limit, after,
            };
            let told = pages(&with, &ordered);
            assert_eq!(told, pages(&without, &ordered));
            assert_eq!(told.iter().map(|(rows, _)| rows.len()).sum::<usize>(), 3);
        }
        let primary = move |after| Shape::PrimaryRows { project: Projection::All, limit, after, include_system_from: false };
        assert_eq!(pages(&with, &primary), pages(&without, &primary));
        // An order over places holds what one window holds of the rows that the reader may see, or refuses.
        let mut across = Query {
            shape: Shape::Rows {
                project: Projection::All, order: vec![OrderKey { column: Column::Id, descending: false }], limit, after: None,
            },
            ..text()
        };
        across.predicate.places.insert(b"two".to_vec());
        let told = read(&with, &across);
        assert_eq!(told, read(&without, &across));
        assert_eq!(told.is_ok(), limit > 1, "{told:?}");
    }
}

#[test]
fn unindexed_rows_refuse_an_order_that_needs_a_full_sort() {
    use rtdb_typed::filter::{Column, OrderKey};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "z", b"unit/subject"), put(2, "a", b"unit/subject")]);
    let query = Query {
        shape: Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Field("body".into()), descending: false }],
            limit: 1, after: None,
        },
        ..text()
    };
    let refused = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None))
        .err().expect("unindexed order refuses");
    assert_eq!(refused.reason.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
}

#[test]
fn arm_observations_preserve_the_condition_in_the_reservation_footprint() {
    use rtdb_typed::{filter::{Column, Compare, Filter}, submit::{Alternative, AssertionGroup, Branch, Condition}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(2, "taken", b"fixture/selected")]);
    let absent = |id| Guard::Absent {
        predicate: Predicate {
            table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) }),
        }
    };
    let condition = absent(1);
    let occupied = absent(2);
    let request = |retry, primary: Guard, fallback: Guard| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(retry),
        guards: vec![],
        ops: vec![Mutation::Observe(primary), put(5, "primary", b"fixture/primary")],
        alternative: Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![condition.clone()]).unwrap()),
            on_false: vec![Mutation::Observe(fallback), put(6, "fallback", b"fixture/fallback")],
        }),
        within: None,
    };
    let visibility = DecisionScope::unrestricted();
    assert!(matches!(
        db.submit(&request(3, absent(3), occupied.clone()), [4; 32], &visibility, Timestamp(3)),
        Ok(Evidence::Applied { branch: Branch::Primary, .. }),
    ));

    apply(&mut db, 4, vec![put(1, "choose fallback", b"fixture/condition")]);
    let candidate = request(5, Guard::Witnessed { sealed: vec![0] }, occupied.clone());
    let order = reservation::Order::default();
    let SubmitOrder::Conflict { refusal, previous } = db.submit_ordered(&candidate, [4; 32], &visibility, Timestamp(5), &order)
        else { panic!("the selected observation conflicts") };
    assert!(matches!(refusal, Refusal::AssertFailed { guard: 2, competitor: Some(_) }));
    assert_eq!(
        previous.footprint().unwrap().iter().map(reservation::Footprint::predicate).collect::<Vec<_>>(),
        vec![condition.predicate().unwrap(), occupied.predicate().unwrap()],
    );
    assert!(matches!(
        db.submit(&request(6, Guard::Witnessed { sealed: vec![0] }, absent(3)), [4; 32], &visibility, Timestamp(6)),
        Ok(Evidence::Applied { branch: Branch::Alternative, .. }),
    ));
}

#[test]
fn a_conflicted_batch_above_one_part_keeps_its_reservation_footprint() {
    use rtdb_typed::{filter::{Column, Compare, Filter}, submit::SUBMIT_ENVELOPE};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(2, "taken", b"fixture/selected")]);
    let absent = |id| Guard::Absent {
        predicate: Predicate {
            table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![id]) }),
        }
    };
    let mut guards = vec![absent(1); SUBMIT_ENVELOPE.max_guards as usize];
    guards.push(absent(2));
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(3),
        guards,
        ops: vec![put(5, "wide", b"fixture/primary")],
        alternative: None,
        within: None,
    };
    let order = reservation::Order::default();
    let SubmitOrder::Conflict { previous, .. } =
        db.submit_ordered(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(3), &order)
        else { panic!("the last guard conflicts") };
    assert!(previous.footprint().is_ok());
}

#[test]
fn arm_observations_follow_the_late_unique_selection() {
    use rtdb_typed::submit::{Alternative, Branch, Condition, UniqueCondition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![put(1, "taken", b"fixture/holder")]);

    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(3), guards: vec![], within: None,
        ops: vec![Mutation::Observe(Guard::Witnessed { sealed: vec![0] }), put(2, "taken", b"fixture/unused")],
        alternative: Some(Alternative {
            condition: Condition::RequireUnique(UniqueCondition {
                table: table(), index: "by_body".into(), place: b"one".to_vec(),
                values: vec![Value::Utf8("taken".into())],
            }),
            on_false: vec![put(3, "fallback", b"fixture/selected")],
        }),
    };
    assert!(matches!(
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(3)),
        Ok(Evidence::Applied { branch: Branch::Alternative, .. }),
    ));
}

#[test]
fn late_unique_selection_records_only_the_winning_wakeup() {
    use rtdb_typed::submit::{Alternative, Branch, Condition, UniqueCondition, wakeup_lane::{WakeupInterest, WakeupMutation}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![put(1, "taken", b"fixture/holder")]);
    let interest = WakeupInterest::new(uuid::Uuid::from_u128(17), table(), None, None).unwrap();
    let enroll = Mutation::Wakeup(WakeupMutation::Enroll(interest));
    let mut request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(3), guards: vec![], within: None,
        ops: vec![put(2, "taken", b"fixture/loser"), enroll.clone()],
        alternative: Some(Alternative {
            condition: Condition::RequireUnique(UniqueCondition {
                table: table(), index: "by_body".into(), place: b"one".to_vec(),
                values: vec![Value::Utf8("taken".into())],
            }),
            on_false: vec![],
        }),
    };
    let scope = DecisionScope::unrestricted();
    assert!(matches!(db.submit(&request, [4; 32], &scope, Timestamp(3)),
        Ok(Evidence::Validated { branch: Branch::Alternative, .. })));
    assert_eq!(db.cut().basis.position(), 2);
    assert!(db.state.wakeups.is_empty());

    request.ops.pop();
    let fallback = &mut request.alternative.as_mut().unwrap().on_false;
    fallback.push(enroll);
    fallback.push(Mutation::Observe(Guard::Absent { predicate: filtered_at(b"one", "taken") }));
    assert!(matches!(db.submit(&request, [4; 32], &scope, Timestamp(4)),
        Err(Refusal::AssertFailed { guard: 0, .. })));
    assert_eq!(db.cut().basis.position(), 2);
    assert!(db.state.wakeups.is_empty());

    request.alternative.as_mut().unwrap().on_false.pop();
    let receipt = db.submit(&request, [4; 32], &scope, Timestamp(5)).unwrap();
    assert!(matches!(&receipt, Evidence::Applied { branch: Branch::Alternative, condition_adds, .. } if condition_adds.is_empty()));
    assert!(!db.state.wakeups.is_empty());
    assert_eq!(db.submit(&request, [4; 32], &scope, Timestamp(6)), Ok(receipt));
    assert_eq!(db.cut().basis.position(), 3);
}

#[test]
fn an_alternative_zero_delta_records_its_own_ordinal_and_no_condition_results() {
    use rtdb_index::total::Overflow;
    use rtdb_typed::submit::{AddResult, Alternative, BoundedAdd, BoundedAddGroup, Condition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns = vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None }];
    def.indexes.clear();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let add = BoundedAdd {
        table: table(), place: b"one".to_vec(), id: vec![1], column: "n".into(),
        delta: 1, min: 0, max: 1, overflow: Overflow::Refuse, expires: None,
        units_on_create: BTreeSet::from([b"unit/counter".to_vec()]), bindings: Vec::new(), bound_debits: Default::default(),
    };
    let mut request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(2), guards: vec![], within: None, ops: vec![],
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![add.clone()]).unwrap()),
            on_false: vec![Mutation::Add(BoundedAdd { overflow: Overflow::Clamp, ..add })],
        }),
    };
    let scope = DecisionScope::unrestricted();
    let first = db.submit(&request, [4; 32], &scope, Timestamp(2)).unwrap();
    assert!(matches!(first, Evidence::Applied { branch: Branch::Primary, adds, condition_adds, .. }
        if adds.is_empty() && condition_adds == [AddResult { mutation_ordinal: 0, effective_delta: 1 }]));
    request.retry_key = perpetual_key(3);
    let second = db.submit(&request, [4; 32], &scope, Timestamp(3)).unwrap();
    assert!(matches!(&second, Evidence::Applied { branch: Branch::Alternative, adds, condition_adds, .. }
        if condition_adds.is_empty() && adds.as_slice() == [AddResult { mutation_ordinal: 0, effective_delta: 0 }]));
    assert_eq!(db.submit(&request, [4; 32], &scope, Timestamp(4)), Ok(second));
    assert_eq!(db.cut().basis.position(), 3);
}

#[test]
fn identical_empty_arms_disclose_absence_only_with_decision_authority() {
    use rtdb_typed::submit::{Alternative, AssertionGroup, Branch, Condition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(def) = definition() else { unreachable!() };
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    let absent = Guard::Absent { predicate: filtered_at(b"one", "taken") };
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(2), guards: vec![], within: None, ops: vec![],
        alternative: Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![absent]).unwrap()), on_false: vec![],
        }),
    };
    let hidden = ScopeFilter::PublicOnly.for_decision();
    let visible = DecisionScope::unrestricted();
    assert_eq!(db.submit(&request, [4; 32], &hidden, Timestamp(2)), Err(Refusal::ProtectedRowUnreadable));
    assert!(matches!(db.submit(&request, [4; 32], &visible, Timestamp(2)),
        Ok(Evidence::Validated { branch: Branch::Primary, .. })));
    apply(&mut db, 3, vec![put(1, "taken", b"fixture/holder")]);
    assert_eq!(db.submit(&request, [4; 32], &hidden, Timestamp(4)), Err(Refusal::ProtectedRowUnreadable));
    assert!(matches!(db.submit(&request, [4; 32], &visible, Timestamp(4)),
        Ok(Evidence::Validated { branch: Branch::Alternative, .. })));
    assert_eq!(db.cut().basis.position(), 2);
}

#[test]
fn uniqueness_uses_the_final_overlay_and_checks_its_domain() {
    use rtdb_typed::submit::UniqueCondition;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    let condition = Mutation::RequireUnique(UniqueCondition {
        table: table(), index: "by_body".into(), place: b"one".to_vec(), values: vec![Value::Utf8("fox".into())],
    });
    let submit = |db: &mut MemoryDatabase, time, ops, visibility: &DecisionScope| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], visibility, Timestamp(i64::from(time)))
    };
    let writer = DecisionScope::unrestricted();
    assert_eq!(
        submit(&mut db, 2, vec![condition.clone(), put(1, "fox", b"fixture/u1"), put(2, "fox", b"fixture/u2")], &writer),
        Err(Refusal::Duplicate { table: table(), index: "by_body".into(), mutation: Some(0) }),
    );
    assert_eq!(db.cut().basis.position(), 1);

    apply(&mut db, 3, vec![put(1, "fox", b"fixture/u1")]);
    assert_eq!(submit(&mut db, 4, vec![condition.clone()], &ScopeFilter::PublicOnly.for_decision()), Err(Refusal::ConstraintAboveWriter));
    let remove = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() };
    assert!(matches!(submit(&mut db, 5, vec![condition.clone(), put(2, "fox", b"fixture/u2"), remove], &writer), Ok(Evidence::Applied { .. })));
    assert!(matches!(submit(&mut db, 6, vec![condition, put(3, "fox", b"fixture/u3")], &writer), Err(Refusal::Duplicate { .. })));
}

/// Each condition counts the keys of its own tuple: a row that moves off it, one that moves onto it, and one that the batch
/// changes twice, which counts once by what it held before and holds after.
#[test]
fn many_unique_conditions_of_one_batch_each_count_the_rows_that_it_moved() {
    use rtdb_typed::submit::UniqueCondition;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut db, 2, vec![put(1, "fox", b"fixture/u1"), put(2, "owl", b"fixture/u2")]);
    let unique = |body: &str| Mutation::RequireUnique(UniqueCondition {
        table: table(), index: "by_body".into(), place: b"one".to_vec(), values: vec![Value::Utf8(body.into())],
    });
    let submit = |db: &mut MemoryDatabase, time, ops| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let duplicate = |mutation| Err(Refusal::Duplicate { table: table(), index: "by_body".into(), mutation: Some(mutation) });

    assert_eq!(submit(&mut db, 3, vec![unique("fox"), unique("owl"), put(1, "owl", b"fixture/u1")]), duplicate(1));
    assert_eq!(submit(&mut db, 4, vec![
        unique("fox"), unique("owl"), put(1, "hawk", b"fixture/u1"), put(1, "owl", b"fixture/u1"),
    ]), duplicate(1));
    assert!(matches!(submit(&mut db, 5, vec![
        unique("fox"), unique("owl"), unique("hawk"),
        put(1, "hawk", b"fixture/u1"), put(1, "owl", b"fixture/u1"), put(2, "fox", b"fixture/u2"),
    ]), Ok(Evidence::Applied { .. })));
    assert_eq!(submit(&mut db, 6, vec![unique("hawk"), unique("fox"), put(3, "fox", b"fixture/u3")]), duplicate(1));
}

#[test]
fn uniqueness_enforces_covered_live_staged_ordered_index_and_checks_visibility() {
    use rtdb_typed::submit::UniqueCondition;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut current) = definition() else { unreachable!() };
    current.indexes.clear();
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def: current.clone(), visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut db, 2, vec![put(1, "fox", b"fixture/u1")]);

    let unique_of = |body: &str| Mutation::RequireUnique(UniqueCondition {
        table: table(), index: "by_body".into(), place: b"one".to_vec(), values: vec![Value::Utf8(body.into())],
    });
    let submit = |db: &mut MemoryDatabase, time, ops, visibility: &DecisionScope| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], visibility, Timestamp(i64::from(time)))
    };
    let writer = DecisionScope::unrestricted();

    // Unstaged index is rejected before PrepareIndex.
    assert_eq!(submit(&mut db, 3, vec![unique_of("fox")], &writer), Err(Refusal::InvalidMutation { mutation: 0 }));

    // Stage `by_body` with a live lease through time 10 (covered in MemoryDatabase).
    let mut target = current;
    target.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    let stage = Mutation::PrepareIndex {
        def: target, lease: rtdb_index::lifecycle::StageLease { owner: b"builder".to_vec(), expires_at_micros: 10 },
    };
    assert!(matches!(apply(&mut db, 4, vec![stage]), Evidence::Applied { .. }));

    // Visibility enforcement applies to staged unique checks just like active indexes.
    assert_eq!(
        submit(&mut db, 5, vec![unique_of("fox")], &ScopeFilter::PublicOnly.for_decision()),
        Err(Refusal::ConstraintAboveWriter),
    );
    // Duplicate against committed row refuses with Duplicate.
    assert_eq!(
        submit(&mut db, 6, vec![unique_of("fox"), put(2, "fox", b"fixture/u2")], &writer),
        Err(Refusal::Duplicate { table: table(), index: "by_body".into(), mutation: Some(0) }),
    );
    // Distinct value commits cleanly against the covered staged index.
    assert!(matches!(
        submit(&mut db, 7, vec![unique_of("owl"), put(2, "owl", b"fixture/u2")], &writer),
        Ok(Evidence::Applied { .. }),
    ));
    // In-batch duplicate refuses with Duplicate.
    assert_eq!(
        submit(&mut db, 8, vec![unique_of("hawk"), put(3, "hawk", b"fixture/u3"), put(4, "hawk", b"fixture/u4")], &writer),
        Err(Refusal::Duplicate { table: table(), index: "by_body".into(), mutation: Some(0) }),
    );
    // Atomic handoff (delete existing holder + insert replacement) commits cleanly.
    let remove = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() };
    assert!(matches!(
        submit(&mut db, 9, vec![unique_of("fox"), put(5, "fox", b"fixture/u5"), remove], &writer),
        Ok(Evidence::Applied { .. }),
    ));
    // Expired stage lease (time >= 10) refuses as InvalidMutation.
    assert_eq!(
        submit(&mut db, 10, vec![unique_of("fox")], &writer),
        Err(Refusal::InvalidMutation { mutation: 0 }),
    );
}

#[test]
fn uniqueness_selects_and_replays_the_receipt_arm_at_ordering() {
    use rtdb_typed::submit::{Alternative, Branch, Condition, SubmitSite, UniqueCondition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    let unique = UniqueCondition {
        table: table(), index: "by_body".into(), place: b"one".to_vec(), values: vec![Value::Utf8("fox".into())],
    };
    let request = |retry, id| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(),
        retry_key: perpetual_key(retry),
        guards: vec![],
        ops: vec![put(id, "fox", b"registration")],
        alternative: Some(Alternative {
            condition: Condition::RequireUnique(unique.clone()),
            on_false: vec![put(9, "registered", b"unit/receipt")],
        }),
        within: None,
    };
    let writer = DecisionScope::unrestricted();
    let first = request(2, 1);
    assert!(matches!(db.submit(&first, [4; 32], &writer, Timestamp(2)),
        Ok(Evidence::Applied { branch: Branch::Primary, .. })));
    let duplicate = request(3, 2);
    let receipt = db.submit(&duplicate, [4; 32], &writer, Timestamp(3)).unwrap();
    assert!(matches!(receipt, Evidence::Applied { branch: Branch::Alternative, .. }));
    let probe = |id| Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![id], units: Default::default() };
    assert!(matches!(apply(&mut db, 4, vec![probe(2)]), Evidence::Validated { .. }));
    assert!(matches!(apply(&mut db, 5, vec![probe(9)]), Evidence::Applied { .. }));
    apply(&mut db, 6, vec![probe(1)]);
    assert_eq!(db.submit(&duplicate, [4; 32], &writer, Timestamp(7)), Ok(receipt));
    let blind = ScopeFilter::PublicOnly.for_decision();
    assert_eq!(db.submit(&request(8, 3), [4; 32], &blind, Timestamp(8)), Err(Refusal::ProtectedRowUnreadable));
    let blind = blind.with_write_labels(rtdb_value::scope::WriteLabels::Only([b"one".to_vec()].into()));
    assert_eq!(db.submit(&request(8, 3), [4; 32], &blind, Timestamp(8)),
        Err(Refusal::ConstraintAboveWriter.at(SubmitSite::Condition)));
}

#[test]
fn a_uniqueness_group_checks_every_tuple_before_selecting_and_recording_an_arm() {
    use rtdb_typed::submit::{Alternative, Branch, Condition, SubmitSite, UniqueCondition, UniqueGroup};
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut db, 2, vec![put(1, "fox", b"fixture/u1")]);
    let tuple = |place: &[u8], body: &str| UniqueCondition {
        table: table(), index: "by_body".into(), place: place.to_vec(), values: vec![Value::Utf8(body.into())],
    };
    let remove = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() };
    let request = |retry, tuples, ops| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: perpetual_key(retry), guards: vec![], ops,
        alternative: Some(Alternative {
            condition: Condition::RequireUniqueAll(UniqueGroup::new(tuples).unwrap()),
            on_false: vec![put(9, "registered", b"unit/receipt")],
        }),
        within: None,
    };
    let writer = DecisionScope::unrestricted();
    let request_denied = request(3, vec![tuple(b"one", "fox"), tuple(b"other", "fox")], vec![put(2, "fox", b"fixture/u2")]);
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: [b"one".to_vec()].into() });
    assert_eq!(db.submit(&request_denied, [4; 32], &scope.for_decision(), Timestamp(3)),
        Err(Refusal::ConstraintAboveWriter.at(SubmitSite::Condition)));
    assert_eq!(db.cut().basis.position(), 2);

    let tuples = vec![tuple(b"one", "owl"), tuple(b"one", "fox")];
    let duplicate = request(4, tuples.clone(), vec![put(2, "fox", b"fixture/u2")]);
    let recorded = db.submit(&duplicate, [4; 32], &writer, Timestamp(4)).unwrap();
    assert!(matches!(recorded, Evidence::Applied { branch: Branch::Alternative, .. }));
    let replacement = request(5, tuples, vec![put(2, "fox", b"fixture/u2"), remove]);
    assert!(matches!(db.submit(&replacement, [4; 32], &writer, Timestamp(5)),
        Ok(Evidence::Applied { branch: Branch::Primary, .. })));
    assert_eq!(db.submit(&duplicate, [4; 32], &writer, Timestamp(6)), Ok(recorded));
}

#[test]
fn mandatory_duplicate_precedes_selectable_uniqueness_and_arm_observations() {
    use rtdb_typed::submit::{Alternative, Condition, SubmitSite, UniqueCondition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    let tuple = |body: &str| UniqueCondition {
        table: table(), index: "by_body".into(), place: b"one".to_vec(),
        values: vec![Value::Utf8(body.into())],
    };
    apply(&mut db, 1, vec![Mutation::Define(def), put(1, "local", b"fixture/local"), put(2, "shared", b"fixture/shared")]);

    for (time, selected) in [(2, "shared"), (3, "free")] {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: perpetual_key(time), guards: vec![], within: None,
            ops: vec![
                put(3, selected, b"fixture/candidate-shared"),
                Mutation::RequireUnique(tuple("local")),
                put(4, "local", b"fixture/candidate-local"),
            ],
            alternative: Some(Alternative {
                condition: Condition::RequireUnique(tuple(selected)),
                on_false: vec![
                    Mutation::Observe(Guard::Witnessed { sealed: vec![0] }),
                    put(5, "receipt", b"fixture/receipt"),
                ],
            }),
        };
        assert_eq!(
            db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time))),
            Err(Refusal::Duplicate { table: table(), index: "by_body".into(), mutation: Some(1) }.at(SubmitSite::Primary)),
        );
        assert_eq!(db.cut().basis.position(), 1);
    }
}

#[test]
fn scoped_preflight_only_reaches_preparation_after_local_uniqueness() {
    use rtdb_typed::submit::{Alternative, Condition, ScopedUnique, SubmitSite, UniqueCondition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    let projection = TableName::new("sys", "family_claim_handles").unwrap();
    let mut shared = def.clone();
    shared.table = projection.clone();
    apply(&mut db, 1, vec![
        Mutation::Define(def),
        Mutation::DefineGoverned { def: shared, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } },
        put(1, "taken", b"fixture/local"),
    ]);

    let invalid_settlement = {
        let Mutation::Put { mut row, .. } = put(3, "audit", b"fixture/audit") else { unreachable!() };
        row.columns.clear();
        Mutation::Put { table: TableName::new("sys", "shared_settlement").unwrap(), row }
    };
    for (time, body) in [(2, "taken"), (3, "free")] {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: perpetual_key(time), guards: vec![], within: None,
            ops: vec![
                invalid_settlement.clone(),
                put(2, body, b"fixture/candidate"),
                Mutation::RequireUnique(UniqueCondition {
                    table: table(), index: "by_body".into(), place: b"one".to_vec(),
                    values: vec![Value::Utf8(body.into())],
                }),
            ],
            alternative: Some(Alternative {
                condition: Condition::ScopedUnique(ScopedUnique::awaiting(projection.clone(), "by_body".into(), b"one".to_vec()).unwrap()),
                on_false: vec![],
            }),
        };
        let expected = if body == "taken" {
            Refusal::Duplicate { table: table(), index: "by_body".into(), mutation: Some(2) }.at(SubmitSite::Primary)
        } else {
            Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition)
        };
        assert_eq!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time))), Err(expected));
        assert_eq!(db.cut().basis.position(), 1);
    }
}

#[test]
fn scoped_uniqueness_checks_exact_holders_and_admits_a_swap() {
    use rtdb_typed::submit::{Alternative, Condition, ScopedFinalHolder, ScopedHolder, ScopedTuple, ScopedUnique, SubmitSite};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.table = TableName::new("sys", "family_claim_handles").unwrap();
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    let projection = def.table.clone();
    let holder_put = |id, body, unit: &[u8]| {
        let Mutation::Put { row, .. } = put(id, body, unit) else { unreachable!() };
        Mutation::Put { table: projection.clone(), row }
    };
    apply(&mut db, 1, vec![
        Mutation::DefineGoverned { def: def.clone(), visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } },
        holder_put(1, "fox", b"fixture/a"), holder_put(2, "owl", b"fixture/b"),
    ]);
    let final_holder = |id, unit: &[u8]| ScopedFinalHolder {
        id: vec![id], custody: ScopedHolder::custody_digest([unit]),
    };
    let tuple = |id, value: &str, position, unit: &[u8], final_holders| ScopedTuple {
        values: vec![Value::Utf8(value.into())],
        holders: vec![ScopedHolder {
            id: vec![id], database: [1; 16], position, valid_from: i64::MIN, valid_to: None,
            custody: ScopedHolder::custody_digest([unit]),
        }],
        final_holders,
    };
    let log = LogId::of(DatabaseId([1; 16]));
    let request = |time, held, tuples, ops| Submit {
        fence_lineage: None, blinding: None,
        database_id: log.bytes(),
        retry_key: perpetual_key(time), guards: vec![], within: None, ops,
        alternative: Some(Alternative {
            condition: Condition::ScopedUnique(ScopedUnique::new(projection.clone(), "by_body".into(), b"one".to_vec(),
                LogCut { log, through: Version(held) }, tuples).unwrap()),
            on_false: vec![holder_put(9, "receipt", b"fixture/receipt")],
        }),
    };
    let held = vec![
        tuple(1, "fox", 1, b"fixture/a", vec![final_holder(2, b"fixture/b")]),
        tuple(2, "owl", 1, b"fixture/b", vec![final_holder(1, b"fixture/a")]),
    ];
    let writer = DecisionScope::unrestricted();
    let swap_writes = vec![holder_put(1, "owl", b"fixture/a"), holder_put(2, "fox", b"fixture/b")];
    let mut stale_selection = held.clone();
    stale_selection[0].final_holders = vec![final_holder(1, b"fixture/a")];
    stale_selection[1].final_holders = vec![final_holder(2, b"fixture/b")];
    let wrong = request(7, 1, stale_selection, swap_writes.clone());
    assert_eq!(db.submit(&wrong, [4; 32], &writer, Timestamp(2)),
        Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition)));
    assert_eq!(db.cut().basis.position(), 1);
    let swap = request(2, 1, held.clone(), swap_writes);
    assert!(matches!(db.submit(&swap, [4; 32], &writer, Timestamp(2)), Ok(Evidence::Applied { branch: Branch::Primary, .. })));
    let stale = request(3, 1, held, vec![holder_put(3, "fox", b"fixture/c")]);
    assert_eq!(db.submit(&stale, [4; 32], &writer, Timestamp(3)), Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition)));
    assert_eq!(db.cut().basis.position(), 2);

    let held = vec![tuple(2, "fox", 2, b"fixture/b",
        vec![final_holder(2, b"fixture/b"), final_holder(3, b"fixture/c")])];
    let duplicate = request(4, 2, held, vec![holder_put(3, "fox", b"fixture/c")]);
    assert!(matches!(db.submit(&duplicate, [4; 32], &writer, Timestamp(4)), Ok(Evidence::Applied { branch: Branch::Alternative, .. })));

    let vacant = vec![ScopedTuple { values: vec![Value::Utf8("vacant".into())], holders: vec![], final_holders: vec![final_holder(4, b"fixture/d")] }];
    let before_replacement = request(6, db.cut().basis.position(), vacant, vec![holder_put(4, "vacant", b"fixture/d")]);
    apply(&mut db, 5, vec![
        Mutation::DropTable { table: projection.clone(), permit: [1; 32] },
        Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } },
    ]);
    assert_eq!(db.submit(&before_replacement, [4; 32], &writer, Timestamp(6)),
        Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition)));
}

#[test]
fn describe_reports_stage_coverage_at_the_selected_cut() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(target) = definition() else { unreachable!() };
    let mut current = target.clone();
    current.indexes.clear();
    apply(&mut db, 1, vec![Mutation::Define(current.clone()), put(1, "fox", b"unit/subject")]);
    let stage = Mutation::PrepareIndex {
        def: target.clone(), lease: rtdb_index::lifecycle::StageLease { owner: b"builder".to_vec(), expires_at_micros: 4 },
    };
    assert!(matches!(apply(&mut db, 2, vec![stage]), Evidence::Applied { .. }));
    apply(&mut db, 4, vec![put(2, "fox", b"unit/subject")]);

    let describe: Query = read::Read::Describe { table: table() }.into();
    let at = |cut| {
        let answers = complete(db.read(std::slice::from_ref(&describe), cut, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None))
            .unwrap().result.answers;
        let Answer::Described(answer) = answers.into_iter().next().unwrap().answer else { panic!("described") };
        answer
    };
    let historical = at(Some(2));
    assert_eq!(historical.def, current);
    assert!(historical.added.is_empty());
    assert_eq!(historical.staged, vec![read::DescribedStage {
        name: "body".into(), identity: rtdb_typed::index_projection::projection(&target, &target.indexes[0], &[]).unwrap().identity(),
        owner: b"builder".to_vec(), expires_at_micros: 4, coverage: SectionCoverage { held: 1, missing: 0, owners: 1 },
        failure: None,
    }]);
    assert!(at(None).staged.is_empty());
    assert!(complete(db.read(&[describe], None, &ScopeFilter::PublicOnly, 1 << 20, Timestamp(20), None)).is_err());
}

fn text() -> Query {
    Query {
        predicate: Predicate { table: table(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
        shape: Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 20, after: None },
        staged: Default::default(),
        section_after: None,
    }
}

fn hits(db: &MemoryDatabase, at: Option<u64>) -> Vec<(Vec<u8>, rtdb_typed::model::F64)> {
    let read = complete(db.read(&[text()], at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
    let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("ranked page") };
    page.rows.iter().map(|((row, _), score)| (row.id.clone(), *score)).collect()
}

#[test]
fn report_work_changes_no_answers_cuts_cursors_witnesses_or_admission() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one"), put(2, "fox", b"unit/two")]);
    let mut query = text();
    let Shape::Text { limit, .. } = &mut query.shape else { unreachable!() };
    *limit = 1;
    let mut count = query.clone();
    count.shape = Shape::Count;
    let queries = [query, count];
    let at = Some(db.cut().basis.position());
    let tick = std::time::Instant::now();
    let clock = || tick;
    let read = |budget, clock: Option<read::WorkClock<'_>>| complete(db.read(&queries, at, &ScopeFilter::Unrestricted, budget, Timestamp(20), clock));

    let plain = read(1 << 20, None).unwrap();
    let profiled = read(1 << 20, Some(&clock)).unwrap();
    assert_eq!(profiled.cut, plain.cut);
    assert_eq!(profiled.result.answers, plain.result.answers);
    assert_eq!(profiled.witnesses, plain.witnesses);
    assert_eq!(profiled.recorded_answers, plain.recorded_answers);
    let Answer::Ranked(page) = &profiled.result.answers[0].answer else { panic!("expected text results") };
    assert!(page.resume.is_some());
    assert_eq!(
        read(0, None).err().unwrap().reason.code.name,
        read(0, Some(&clock)).err().unwrap().reason.code.name,
    );
    let [text, count] = profiled.result.work.as_slice() else { panic!("expected reports in request order") };
    assert_eq!((text.access, text.index.as_deref()), (read::AccessPath::Text, Some("body")));
    assert_eq!((text.rows_examined, text.rows_returned), (2, 1));
    assert_eq!(text.member_roots, 0);
    assert_eq!((count.access, count.index.as_deref()), (read::AccessPath::PlaceSeek, None));
    assert_eq!((count.rows_examined, count.rows_returned), (2, 0));
    assert_eq!(count.member_roots, 0);
}

#[test]
fn report_work_counts_distinct_admitted_place_set_roots_without_matching_rows() {
    use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};
    use rtdb_typed::submit::Instant;
    use rtdb_value::scope::{ScopeGrant, ScopeTagColumn};

    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut data) = definition() else { unreachable!() };
    data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
    let registry = TableName::new("app", "registry").unwrap();
    let def = TableDef {
        table: registry.clone(),
        columns: vec![
            ColumnDef { name: "rank".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ColumnDef { name: "destination".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
            ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "destination".into()] } }],
        valid_mode: true.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    apply(&mut root, 1, vec![Mutation::Define(data), Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }]);
    let grant = |member: &[u8], label: &[u8], unit: &[u8], rank, from| Mutation::Put {
        table: registry.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: format!("grant-{rank}").into_bytes(), place: b"registry".to_vec(), units: BTreeSet::from([unit.to_vec()]),
            valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(from + 10)), expires: None,
            columns: BTreeMap::from([
                ("rank".into(), Term::Value(Value::Int64(rank))),
                ("destination".into(), Term::Value(Value::Binary(member.to_vec()))),
                ("label".into(), Term::Value(Value::Binary(label.to_vec()))),
            ]),
        },
    };
    let Mutation::Put { table: data_table, mut row } = put(1, "fox", b"unit/data") else { unreachable!() };
    row.place = b"tenant\0data".to_vec();
    apply(&mut root, 2, vec![
        Mutation::Put { table: data_table, row },
        grant(b"tenant\0data", b"clear", b"unit/one", 1, 0),
        grant(b"tenant\0empty", b"clear", b"unit/two", 2, 0),
        grant(b"tenant\0hidden", b"private", b"unit/three", 3, 0),
        grant(b"tenant\0erased", b"clear", b"unit/erase", 4, 0),
    ]);
    apply(&mut root, 3, vec![grant(b"tenant\0empty", b"clear", b"unit/two", 5, 10)]);
    let query = Query {
        predicate: Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]),
            valid: ValidSelect::All,
            filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: registry, index: "ordered".into(), place: b"registry".to_vec(),
                    valid: Some(ValidSelect::All), member_column: "destination".into(),
                },
                selector: MembershipSelector::Range { lower: None, upper: None },
            }, residual: None }),
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([b"clear".to_vec()]), write: BTreeSet::new() });
    let fork = root.fork([2; 16], root.cut().basis.position(), [8; 32], ForkShare::Branch(None)).unwrap();
    let at = Some(fork.cut().basis.position());
    let tick = std::time::Instant::now();
    let clock = || tick;
    let read = |scope: &ScopeFilter| {
        complete(fork.read(std::slice::from_ref(&query), at, scope, 1 << 20, Timestamp(4), Some(&clock)))
            .unwrap().result
    };
    assert_eq!(read(&ScopeFilter::Unrestricted).work[0].member_roots, 4);
    assert_eq!(read(&scope).work[0].member_roots, 3);

    apply(&mut root, 4, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/erase".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    let masked = read(&scope);
    assert_eq!(masked.answers[0].answer, Answer::Count(1));
    assert_eq!(masked.work[0].member_roots, 2);
}

#[test]
fn disabling_work_leaves_the_report_unallocated_and_does_not_read_the_work_clock() {
    use std::{sync::atomic::{AtomicU64, Ordering}, time::{Duration, Instant}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    let reads = AtomicU64::new(0);
    let start = Instant::now();
    let clock = || start + Duration::from_nanos(reads.fetch_add(1, Ordering::Relaxed));
    let query = [text()];
    let read = |enabled: bool| complete(db.read(&query, None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20),
        enabled.then_some(&clock as read::WorkClock<'_>))).unwrap();

    let plain = read(false);
    assert_eq!(plain.result.work.capacity(), 0);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    let profiled = read(true);
    assert!(reads.load(Ordering::Relaxed) >= 2);
    assert_eq!(profiled.result.work[0].serve_ns, 1);
}

// SHARD-v2 R60, RECONCILED-52 T2 (fixtures are guesses, unrun: the answer's rows are `(Row, _)` pairs). The version filled at commit
// and the ordinal a request records within its commit order the requests of two commits.
#[test]
fn a_version_and_ordinal_index_orders_the_requests_of_two_commits() {
    use rtdb_typed::{filter::{Column, OrderKey}, model::WRITTEN_COLUMN};
    let request = |id: u8, ordinal: i64| {
        let Mutation::Put { table, mut row } = put(id, "request", b"unit/subject") else { unreachable!() };
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64(ordinal)));
        Mutation::Put { table, row }
    };
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    def.indexes = vec![IndexDef { name: "by_commit".into(), kind: IndexKind::Ordered { columns: vec![WRITTEN_COLUMN.into(), "ordinal".into()] } }];
    def.validate().unwrap();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![request(1, 1), request(2, 0)]);
    apply(&mut db, 3, vec![request(3, 1), request(4, 0)]);
    let mut query = text();
    let by = |name: &str| OrderKey { column: Column::Field(name.into()), descending: false };
    query.shape = Shape::Rows { project: Projection::All, order: vec![by(WRITTEN_COLUMN), by("ordinal")], limit: 20, after: None };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
    let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
    let ids: Vec<u8> = rows.iter().map(|(row, _)| row.id[0]).collect();
    assert_eq!(ids, vec![2, 1, 4, 3], "the first commit's requests by ordinal, then the second's: (version, ordinal) is the submission order");
}

#[test]
fn held_answer_handles_stay_fixed_width_and_lapse_at_the_floor() {
    use rtdb_typed::filter::{Filter, PlaceSetSelector, PlaceSetUnion};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let visibility = DecisionScope::unrestricted();
    apply(&mut db, 1, vec![definition()]);
    let union = PlaceSetUnion::new((0..2048).map(|id| {
        PlaceSetSelector::ExactDestination(format!("destination-{id:08}").into_bytes())
    })).unwrap();
    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.places.clear();
    query.predicate.filter = Some(Filter::PlaceSetUnion { union, residual: None });
    let capture = |db: &MemoryDatabase, query| {
        complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 24, db.cut().system_time, None))
            .unwrap().recorded_answers.into_iter().next().flatten().unwrap()
    };
    let narrow = capture(&db, Query { shape: Shape::Count, ..text() });
    let broad = capture(&db, query);
    assert_eq!(broad.sealed.len(), narrow.sealed.len());
    assert_eq!(broad.recipe.len(), narrow.recipe.len());
    let handle = TokenSealer::new(db.id).open::<AnswerReadToken>(0, &db.key, GuardToken::open(&broad.sealed).unwrap()).unwrap();
    assert_eq!(handle.len(), AnswerHandle::WIDTH);
    assert!(db.answers.lock().unwrap()[&AnswerHandle::from_bytes(&handle).unwrap()].body.len() > 16 * 1024);
    let live = db.open_recorded_answer(&broad.sealed, &broad.recipe, &BTreeSet::new()).unwrap();
    assert_eq!(live.into_live_witness(|_, _| Ok(())).unwrap().0.selection().places.len(), 2048);

    let submit = |db: &mut MemoryDatabase, retry, observation: AnswerObservation| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: perpetual_key(retry), ops: Vec::new(), alternative: None, within: None,
            guards: vec![observation.guard()],
        };
        db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(retry)))
    };
    assert!(matches!(submit(&mut db, 2, broad.clone()), Ok(Evidence::Validated { .. })));
    let staged = Query {
        shape: Shape::Rows { project: rtdb_typed::query::Projection::All, order: Vec::new(), limit: 1, after: None },
        ..text()
    };
    let unrelated = capture(&db, staged);
    assert_eq!(submit(&mut db, 3, AnswerObservation {
        sealed: broad.sealed.clone(), recipe: unrelated.recipe,
    }), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));

    apply(&mut db, 4, vec![put(1, "unrelated", b"unit/subject")]);
    db.reclaim(db.cut().basis.version()).unwrap();
    assert_eq!(submit(&mut db, 5, broad), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));
}

#[test]
fn a_wide_read_recipe_round_trips_into_an_ordered_memory_guard() {
    use rtdb_typed::filter::{Column, Compare, Filter};
    use rtdb_index::read_token::READ_ENVELOPE_BYTES;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("x".repeat(3 << 20)),
    });
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 24, Timestamp(1), None)).unwrap();
    let answer = read.recorded_answers.into_iter().next().flatten().unwrap();
    assert!(answer.recipe.len() > rtdb_typed::submit::SUBMIT_ENVELOPE.max_bytes_per_operation as usize);
    assert!(answer.recipe.len() <= READ_ENVELOPE_BYTES);
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(),
        retry_key: perpetual_key(2), guards: vec![answer.guard()], ops: Vec::new(), alternative: None, within: None,
    };
    assert!(matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(2)),
        Ok(Evidence::Validated { .. })));
}

#[test]
fn a_held_answer_lapses_only_when_erasure_reaches_its_admitted_units() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let mut outside = put(2, "outside", b"unrelated");
    let Mutation::Put { row, .. } = &mut outside else { unreachable!() };
    row.place = b"two".to_vec();
    apply(&mut db, 2, vec![put(1, "inside", b"selected"), outside]);

    let query = Query { shape: Shape::Count, ..text() };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
    let guard = read.recorded_answers.into_iter().next().flatten().unwrap().guard();
    let erase = |unit: &[u8]| Mutation::Erase(EraseUnits {
        units: BTreeSet::from([unit.to_vec()]), permit: [1; 32], hold: None,
        requested_at: None,
    });
    let submit = |db: &mut MemoryDatabase, time: u8| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![guard.clone()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 3, vec![erase(b"unrelated")]);
    assert!(matches!(submit(&mut db, 4), Ok(Evidence::Validated { .. })));
    apply(&mut db, 5, vec![erase(b"selected")]);
    assert_eq!(submit(&mut db, 6), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));
}

#[test]
fn a_counter_recreated_after_expiry_restores_the_count_but_changes_the_contributor() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns = vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None }];
    def.indexes = vec![IndexDef { name: "by_n".into(), kind: IndexKind::Ordered { columns: vec!["n".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let add = |delta, expires| Mutation::Add(rtdb_typed::submit::BoundedAdd {
        table: table(), place: b"one".to_vec(), id: vec![1], column: "n".into(),
        delta, min: 0, max: i64::MAX, overflow: rtdb_index::total::Overflow::Clamp, expires,
        units_on_create: BTreeSet::from([b"unit/counter".to_vec()]), bindings: Vec::new(), bound_debits: Default::default(),
    });
    apply(&mut db, 2, vec![add(i64::MAX, Some(6))]);
    let query = Query { shape: Shape::Count, ..text() };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
    assert_eq!(read.result.answers[0].answer, Answer::Count(1));
    let count = read.recorded_answers[0].clone().unwrap().guard();
    let contributor = Guard::Witnessed { sealed: read.witnesses[0].clone().unwrap() };
    let judge = |db: &mut MemoryDatabase, time: u8, guards| db.submit(&Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards, ops: Vec::new(), alternative: None, within: None,
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)));

    apply(&mut db, 3, vec![add(1, Some(6))]);
    assert!(matches!(judge(&mut db, 4, vec![count.clone(), contributor.clone()]), Ok(Evidence::Validated { .. })));
    assert!(matches!(judge(&mut db, 6, vec![count.clone()]), Err(Refusal::AssertFailed { guard: 0, .. })));
    apply(&mut db, 7, vec![add(1, None)]);
    assert!(matches!(judge(&mut db, 8, vec![count.clone()]), Ok(Evidence::Validated { .. })));
    assert!(matches!(judge(&mut db, 9, vec![count, contributor]), Err(Refusal::AssertFailed { guard: 1, .. })));
}

#[test]
fn empty_ordered_guards_retain_their_bounds_and_replay_short_projected_pages() {
    use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "by_n".into(), kind: IndexKind::Ordered { columns: vec!["n".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let row = |id, n, body, expires| {
        let mut op = put(id, body, b"unit/stock");
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.columns.insert("n".into(), Term::Value(Value::Int64(n)));
        row.expires = expires;
        op
    };
    let scope = ScopeFilter::Unrestricted;
    let capture = |db: &MemoryDatabase, lower, expected: &[u8]| {
        let column = Column::Field("n".into());
        let order = vec![OrderKey { column: column.clone(), descending: false }];
        let mut query = Query { shape: Shape::Rows { project: Projection::All, order, limit: 3, after: None }, ..text() };
        query.predicate.filter = Some(Filter::And(vec![
            Filter::Compare { column: column.clone(), op: Compare::Ge, value: Value::Int64(lower) },
            Filter::Compare { column, op: Compare::Lt, value: Value::Int64(12) },
        ]));
        let read = complete(db.read(&[query], None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
        let Answer::Rows { rows, resume: None } = &read.result.answers[0].answer else { panic!("exhausted page") };
        assert_eq!(rows.iter().map(|(row, _)| row.id[0]).collect::<Vec<_>>(), expected);
        let observation = read.recorded_answers.into_iter().next().flatten().unwrap();
        let held = db.open_recorded_answer(&observation.sealed, &observation.recipe, &BTreeSet::new()).unwrap();
        let mut ranges = Vec::new();
        held.witness().footprint().visit_ranges(|_, range| ranges.push(range.clone()));
        assert_eq!(ranges.len(), 1);
        (observation, held, ranges)
    };
    let judge = |db: &mut MemoryDatabase, time, answer: &AnswerObservation, reader: &ScopeFilter, ops| {
        db.submit(&Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![answer.clone().guard()], ops, alternative: None, within: None,
        }, [4; 32], &reader.clone().for_decision(), Timestamp(i64::from(time)))
    };
    let (ten, a, wide) = capture(&db, 10, &[]);
    let (eleven, b, narrow) = capture(&db, 11, &[]);
    assert_eq!(a.witness().cut(), b.witness().cut());
    assert!(wide[0].0 < narrow[0].0);
    assert_eq!(wide[0].1, narrow[0].1);
    assert!(db.open_recorded_answer(&ten.sealed, &eleven.recipe, &BTreeSet::new()).is_err());
    assert_eq!(judge(&mut db, 2, &ten, &ScopeFilter::PublicOnly, Vec::new()), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));
    apply(&mut db, 3, vec![row(2, 12, "outside", None)]);
    assert_eq!(db.match_witness(a.witness(), Use::Unchanged, &scope, Timestamp(3), false, &BTreeSet::new()).unwrap(), None);
    apply(&mut db, 4, vec![row(1, 10, "first", None)]);
    assert_eq!(db.match_witness(a.witness(), Use::Unchanged, &scope, Timestamp(4), false, &BTreeSet::new()).unwrap(), Some(Version(db.head)));
    assert_eq!(db.match_witness(b.witness(), Use::Unchanged, &scope, Timestamp(4), false, &BTreeSet::new()).unwrap(), None);
    let (short, _, _) = capture(&db, 10, &[1]);
    let _ = capture(&db, 11, &[]);
    let write = || vec![row(4, 12, "receipt", None)];
    let predecessor = db.head;
    assert!(matches!(judge(&mut db, 5, &ten, &scope, write()), Err(Refusal::AssertFailed { guard: 0, .. })));
    assert_eq!(db.head, predecessor);
    assert!(matches!(judge(&mut db, 6, &eleven, &scope, write()), Ok(Evidence::Applied { .. })));
    apply(&mut db, 7, vec![row(1, 10, "replacement", None)]);
    assert!(matches!(judge(&mut db, 8, &short, &scope, Vec::new()), Err(Refusal::AssertFailed { guard: 0, .. })));
    let (replacement, _, _) = capture(&db, 10, &[1]);
    apply(&mut db, 9, vec![Mutation::Delete {
        table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default(),
    }]);
    assert!(matches!(judge(&mut db, 10, &replacement, &scope, Vec::new()), Err(Refusal::AssertFailed { guard: 0, .. })));
    assert!(matches!(judge(&mut db, 11, &ten, &scope, Vec::new()), Ok(Evidence::Validated { .. })));
    apply(&mut db, 12, vec![row(3, 11, "perishable", Some(Instant::At(14)))]);
    let (live, _, _) = capture(&db, 11, &[3]);
    assert!(matches!(judge(&mut db, 13, &live, &scope, Vec::new()), Ok(Evidence::Validated { .. })));
    assert!(matches!(judge(&mut db, 14, &live, &scope, Vec::new()), Err(Refusal::AssertFailed { guard: 0, .. })));
}

#[test]
fn answer_guard_compares_the_count_after_a_matching_write() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes[0].kind = IndexKind::Ordered { columns: vec!["body".into()] };
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![put(1, "before", b"unit/subject")]);
    let query = Query { shape: Shape::Count, ..text() };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
    let sealed = read.recorded_answers.into_iter().next().flatten().unwrap();
    let check = |db: &mut MemoryDatabase, time, sealed: AnswerObservation| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 3, vec![put(1, "after", b"unit/subject")]);
    assert!(matches!(check(&mut db, 4, sealed.clone()), Ok(Evidence::Validated { .. })));
    apply(&mut db, 5, vec![put(2, "another", b"unit/subject")]);
    assert!(matches!(check(&mut db, 6, sealed.clone()), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    let mut invalid = sealed;
    *invalid.sealed.last_mut().unwrap() ^= 1;
    assert_eq!(check(&mut db, 7, invalid.clone()), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));

    let nowhere = Predicate { places: [b"nowhere".to_vec()].into(), families: BTreeSet::new(), filter: None, ..text().predicate };
    let second = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(8),
        guards: vec![Guard::Absent { predicate: nowhere }, invalid.guard()], ops: Vec::new(), alternative: None, within: None,
    };
    let refused = db.submit(&second, [4; 32], &DecisionScope::unrestricted(), Timestamp(8));
    assert_eq!(refused, Err(Refusal::InvalidReadWitness { guard: 1, answer_floor: None }), "the refusal names the guard");
}

#[test]
fn a_spatial_answer_guard_replays_the_scored_page_after_its_logical_cursor() {
    use rtdb_typed::{model::F64, query::SpatialArea};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let point = |id, lon| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![point(1, 0.0), point(2, 1.0), point(3, 2.0)]);
    let scope = ScopeFilter::Unrestricted;
    let mut query = Query {
        shape: Shape::Spatial {
            index: "by_point".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
            project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 1, after: None,
        },
        ..text()
    };
    let at = db.cut().basis.position();
    let read = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let first = read(&db, query.clone());
    let Answer::Ranked(page) = &first.result.answers[0].answer else { panic!("expected a ranked page") };
    assert_eq!((page.rows[0].0).0.id, vec![1]);
    let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
    *after = page.resume.clone();
    assert!(after.is_some());
    let second = read(&db, query);
    let Answer::Ranked(page) = &second.result.answers[0].answer else { panic!("expected a ranked continuation page") };
    assert_eq!((page.rows[0].0).0.id, vec![2]);
    let seal = second.recorded_answers.into_iter().next().flatten().unwrap();
    let judge = |db: &mut MemoryDatabase, time| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![seal.clone().guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };

    apply(&mut db, 3, vec![point(1, 0.0), point(2, 1.0), point(4, 3.0)]);
    assert!(matches!(judge(&mut db, 4), Ok(Evidence::Validated { .. })));
    apply(&mut db, 5, vec![point(2, 1.5)]);
    assert!(matches!(judge(&mut db, 6), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn a_live_distance_page_over_shapes_or_points_depends_on_no_leaf_past_its_lookahead() {
    use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
    use rtdb_typed::{model::F64, query::SpatialArea};

    let scope = ScopeFilter::Unrestricted;
    for ty in [ColumnType::Geometry, ColumnType::Point] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "place".into(), ty: ty.clone(), nullable: true, backfill: None });
        def.indexes = vec![IndexDef {
            name: "by_place".into(), kind: IndexKind::Spatial { column: "place".into(), partition_fields: Vec::new() },
        }];
        let at = |id: u8, lon: f64| {
            let Mutation::Put { table, mut row } = put(id, "place", b"unit/subject") else { unreachable!() };
            let value = if ty == ColumnType::Point { Value::Point { lon: F64(lon), lat: F64(0.0) } } else {
                Value::Geometry(Geometry::new(Kind::Point, Coords::Point([lon, 0.0]), GeometrySpace::wgs84_xy()).wkb())
            };
            row.columns.insert("place".into(), Term::Value(value));
            Mutation::Put { table, row }
        };
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![at(1, 1.0), at(2, 2.0), at(3, 3.0), at(4, 9.0)]);
        let query = Query {
            shape: Shape::Spatial {
                index: "by_place".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
                project: Projection::All, limit: 2, after: None,
            },
            ..text()
        };
        let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(9), None)).unwrap();
        let interest = db.register_witness(&read.witnesses[0].clone().unwrap(), &scope).unwrap();
        // Row 4 stands in the ring that found the page and past its lookahead, row 3.
        apply(&mut db, 3, vec![at(4, 9.1)]);
        assert!(db.witness_changes(&interest, &scope, Timestamp(9)).unwrap().is_none(), "{ty:?}");
    }
}

#[test]
fn a_live_spatial_page_wakes_for_its_rows_and_lookahead_and_for_nothing_ranked_past_it() {
    use rtdb_typed::{model::F64, query::SpatialArea};

    let point = |id: u8, lon: f64| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
        Mutation::Put { table, row }
    };
    let delete = |id: u8| Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![id], units: Default::default() };
    let scope = ScopeFilter::Unrestricted;
    // The page holds 1 and 2, and 3 is its lookahead. Row 4 stands in the same search ring, well past the lookahead.
    let woken = |area: SpatialArea, limit: u32, change: Mutation| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
        def.indexes = vec![IndexDef {
            name: "by_point".into(),
            kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
        }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![point(1, 1.0), point(2, 2.0), point(3, 3.0), point(4, 9.0)]);
        let query = Query {
            shape: Shape::Spatial { index: "by_point".into(), area, project: Projection::All, limit, after: None },
            ..text()
        };
        let page = |db: &MemoryDatabase| {
            let read = complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, Timestamp(9), None)).unwrap();
            let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("expected a ranked page") };
            let rows = page.rows.iter().map(|((row, _), score)| (row.clone(), *score)).collect::<Vec<_>>();
            (rows, page.resume.as_ref().map(|resume| resume.position.id.clone()), read.witnesses[0].clone().unwrap())
        };
        let (rows, resume, sealed) = page(&db);
        let interest = db.register_witness(&sealed, &scope).unwrap();
        apply(&mut db, 3, vec![change]);
        let woken = db.witness_changes(&interest, &scope, Timestamp(9)).unwrap().is_some();
        let (after, next, _) = page(&db);
        // Silence is a claim about the page, whatever the change was.
        assert!(woken || (rows, resume) == (after, next));
        woken
    };
    let knn = || SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) };
    let near = || SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(5_000_000.0) };
    for area in [knn, near] {
        for (change, expected) in [
            (point(1, 1.5), true),
            (delete(2), true),
            (delete(3), true),
            (point(5, 0.5), true),
            (point(4, 0.5), true),
            // An equal distance is decided by the row id, so it is always judged again.
            (point(5, 3.0), true),
            (point(5, 9.1), false),
            (point(4, 9.1), false),
            (delete(4), false),
        ] {
            assert_eq!(woken(area(), 2, change.clone()), expected, "{change:?}");
        }
        // A short page has no lookahead, so every row of the area can fill it.
        assert!(woken(area(), 10, point(5, 9.1)));
    }
    // A region ranks by leaf cell, which no distance bounds: check only that silence is never wrong.
    for limit in 1..=5 {
        for change in [point(1, 1.5), point(5, 0.5), point(5, 3.5), point(4, 0.5), delete(1), delete(2), delete(3), delete(4)] {
            woken(SpatialArea::Within { west: F64(0.0), south: F64(-1.0), east: F64(40.0), north: F64(1.0) }, limit, change);
        }
    }
}

#[test]
fn exact_vector_footprints_omit_router_sections_while_approximate_fallback_keeps_them() {
    use rtdb_typed::{model::{F32, F64}, query::Nearness};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_vec".into(),
        kind: IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), model: None, recall: Some(F64(0.95)), router: Default::default() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table: tbl, mut row } = put(1, "v1", b"unit/subject") else { unreachable!() };
    row.columns.insert("embedding".into(), Term::Value(Value::Vector(vec![F32(1.0), F32(0.0)])));
    apply(&mut db, 2, vec![Mutation::Put { table: tbl, row }]);

    let read_footprint = |near: Option<Nearness>| {
        let query = Query {
            shape: Shape::Vector {
                index: "by_vec".into(), vector: vec![F32(1.0), F32(0.0)],
                near, within: None, project: Projection::All, limit: 4, after: None,
            },
            ..text()
        };
        let read = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(9), None)).unwrap();
        let Answer::Nearest { page, .. } = &read.result.answers[0].answer else { panic!("expected nearest answer") };
        page.footprint.derived.clone().expect("vector derived footprint")
    };

    let exact = read_footprint(Some(Nearness::Exact));
    assert!(exact.sections().next().is_some());
    assert!(exact.router_sections().next().is_none(), "exact vector read must not watch router transitions");

    let recall_one = read_footprint(Some(Nearness::Approximate { recall: F64(1.0) }));
    assert!(recall_one.router_sections().next().is_none(), "recall 1.0 requires exact and must not watch routers");

    let approx_fallback = read_footprint(Some(Nearness::Approximate { recall: F64(0.95) }));
    assert!(approx_fallback.router_sections().next().is_some(), "NoActiveRouter fallback must still watch router activation");
}

#[test]
fn x13_4_erased_ranked_document_stays_absent_across_erase_restore_and_fork() {
    use rtdb_typed::{model::{F32, F64}, query::{Nearness, SpatialArea}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes.push(IndexDef {
        name: "by_vec".into(),
        kind: IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
    });
    def.indexes.push(IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    });
    apply(&mut db, 1, vec![Mutation::Define(def)]);

    let doc = |id: u8, body: &str, vec: [f32; 2], lon: f64, unit: &[u8]| {
        let Mutation::Put { table: tbl, mut row } = put(id, body, unit) else { unreachable!() };
        row.columns.insert("embedding".into(), Term::Value(Value::Vector(vec![F32(vec[0]), F32(vec[1])])));
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
        Mutation::Put { table: tbl, row }
    };
    // Row 1 ranks #1 in text ("fox fox"), vector ([1, 0]), and spatial (lon 0.1).
    apply(&mut db, 2, vec![
        doc(1, "fox fox rare", [1.0, 0.0], 0.1, b"unit/erased"),
        doc(2, "fox meadow", [0.8, 0.6], 1.0, b"unit/kept"),
        doc(3, "fox valley", [0.6, 0.8], 2.0, b"unit/kept"),
    ]);
    let pre_erase_cap = db.cut().basis.position();
    let fork_before = db.fork([2; 16], pre_erase_cap, [8; 32], ForkShare::Branch(None)).unwrap();

    // Additional write undone later by restore, followed by erasing unit/erased.
    apply(&mut db, 3, vec![doc(4, "other", [0.0, 1.0], 5.0, b"unit/kept")]);
    let text_query = Query {
        shape: Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 2, after: None },
        ..text()
    };
    let vector_query = Query {
        shape: Shape::Vector {
            index: "by_vec".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
            within: None, project: Projection::All, limit: 2, after: None,
        },
        ..text()
    };
    let spatial_query = Query {
        shape: Shape::Spatial {
            index: "by_point".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
            project: Projection::All, limit: 2, after: None,
        },
        ..text()
    };
    let scope = ScopeFilter::Unrestricted;
    let ranked_ids = |target: &MemoryDatabase, query: &Query| -> Vec<Vec<u8>> {
        let read = complete(target.read(std::slice::from_ref(query), None, &scope, 1 << 20, Timestamp(20), None)).unwrap();
        match &read.result.answers[0].answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => page.rows.iter().map(|((row, _), _)| row.id.clone()).collect(),
            other => panic!("expected ranked answer, got {other:?}"),
        }
    };

    assert_eq!(ranked_ids(&db, &text_query), vec![vec![1], vec![2]]);
    assert_eq!(ranked_ids(&db, &vector_query), vec![vec![1], vec![2]]);
    assert_eq!(ranked_ids(&db, &spatial_query), vec![vec![1], vec![2]]);

    // Erase unit/erased: row 1 vanishes from text, vector, and spatial top-2 and row 3 refills slot 2.
    apply(&mut db, 4, vec![erase_unit(b"unit/erased")]);
    let fork_after = db.fork([3; 16], db.cut().basis.position(), [7; 32], ForkShare::Branch(None)).unwrap();

    // Restore primary back to pre_erase_cap (before the erase): closed unit must stay erased.
    db.restore(pre_erase_cap, Timestamp(5)).unwrap();

    for target in [&db, &fork_before, &fork_after] {
        for query in [&text_query, &vector_query, &spatial_query] {
            let ids = ranked_ids(target, query);
            assert!(!ids.contains(&vec![1]), "erased row 1 resurfaced in ranked answer: {ids:?}");
            assert_eq!(ids, vec![vec![2], vec![3]]);
        }
        // A term present only on erased row 1 ("rare") must return empty with no df/idf resurfacing.
        let rare_query = Query {
            shape: Shape::Text { index: "body".into(), query: "rare".into(), project: Projection::All, limit: 2, after: None },
            ..text()
        };
        assert!(ranked_ids(target, &rare_query).is_empty());
    }
}

#[test]
fn covered_spatial_reads_match_an_unpruned_scan_across_the_seam_poles_moves_deletes_and_continuations() {
    use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind, predicates::point_distance};
    use rtdb_typed::{model::F64, query::SpatialArea};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let point = |id: u8, [lon, lat]: [f64; 2]| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(lat) }));
        Mutation::Put { table, row }
    };
    let mut live = BTreeMap::from([
        (1, [179.9, 0.0]), (2, [-179.9, 0.5]), (3, [180.0, -1.0]), (4, [-180.0, 1.0]), (5, [0.0, 90.0]),
        (6, [120.0, 89.99]), (7, [2.35, 48.85]), (8, [-73.98, 40.75]), (9, [151.2, -33.87]), (10, [0.0, -90.0]),
    ]);
    apply(&mut db, 2, live.iter().map(|(&id, &at)| point(id, at)).collect());
    live.insert(7, [2.29, 48.86]);
    live.remove(&9);
    apply(&mut db, 3, vec![point(7, [2.29, 48.86]), Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![9], units: Default::default() }]);

    let scope = ScopeFilter::Unrestricted;
    let at = db.cut().basis.position();
    let served = |area: SpatialArea| {
        let mut query = Query {
            shape: Shape::Spatial {
                index: "by_point".into(), area,
                project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 3, after: None,
            },
            ..text()
        };
        let mut ids = Vec::new();
        loop {
            let read = complete(db.read(&[query.clone()], Some(at), &scope, 1 << 20, Timestamp(3), None)).unwrap();
            let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("expected a ranked page") };
            ids.extend(page.rows.iter().map(|row| (row.0).0.id[0]));
            let Some(resume) = &page.resume else { return ids };
            let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
            *after = Some(resume.clone());
        }
    };
    let ranked = |score: &dyn Fn([f64; 2]) -> Option<f64>| {
        let mut hits: Vec<(f64, u8)> = live.iter().filter_map(|(&id, &at)| score(at).map(|score| (score, id))).collect();
        hits.sort_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)));
        hits.into_iter().map(|(_, id)| id).collect::<Vec<_>>()
    };
    let near = |centre: [f64; 2], radius: f64| move |[lon, lat]: [f64; 2]| {
        let distance = point_distance(centre, [lon, lat]);
        (distance <= radius).then_some(distance)
    };

    // A region's hits keep the order of their leaf cells, so its pages hold each one once in an order of their own.
    let region = |area: SpatialArea| {
        let mut ids = served(area);
        ids.sort_unstable();
        ids
    };
    assert_eq!(region(SpatialArea::Within { west: F64(179.0), south: F64(-2.0), east: F64(-179.0), north: F64(2.0) }), vec![1, 2, 3, 4]);
    assert_eq!(region(SpatialArea::Within { west: F64(-10.0), south: F64(80.0), east: F64(10.0), north: F64(90.0) }), vec![5]);
    assert_eq!(region(SpatialArea::Within { west: F64(-180.0), south: F64(-90.0), east: F64(180.0), north: F64(90.0) }),
        live.keys().copied().collect::<Vec<_>>());
    let ring = vec![[-80.0, 35.0], [10.0, 35.0], [10.0, 55.0], [-80.0, 55.0], [-80.0, 35.0]];
    let atlantic = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring]), GeometrySpace::wgs84_xy()).wkb();
    assert_eq!(region(SpatialArea::Intersects { wkb: atlantic.clone(), distance_m: None }), vec![7, 8]);
    assert_eq!(region(SpatialArea::Intersects { wkb: atlantic, distance_m: Some(F64(1.0)) }), vec![7, 8]);
    for (centre, radius) in [([180.0, 0.0], 200_000.0), ([2.35, 48.85], 10_000.0), ([151.2, -33.87], 1_000.0), ([0.0, 89.0], 1.0e7)] {
        assert_eq!(served(SpatialArea::Near { lon: F64(centre[0]), lat: F64(centre[1]), radius_m: F64(radius) }), ranked(&near(centre, radius)));
    }
    for centre in [[0.0, 89.0], [-179.95, 0.0], [151.2, -33.87]] {
        assert_eq!(served(SpatialArea::Knn { lon: F64(centre[0]), lat: F64(centre[1]) }), ranked(&near(centre, f64::INFINITY)));
    }
}

#[test]
fn a_region_page_merges_its_places_in_one_leaf_order_and_holds_more_than_a_ranking() {
    use rtdb_geometry::cells::leaf_of;
    use rtdb_typed::{model::F64, query::SpatialArea};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let point = |id: u8, place: &[u8], [lon, lat]: [f64; 2]| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(lat) }));
        Mutation::Put { table, row }
    };
    // 200 points over two places, their cells interleaved: one page holds them all, past a ranking's 128.
    let points: Vec<(u8, &[u8], [f64; 2])> = (0..200u8)
        .map(|n| (n, if n % 2 == 0 { &b"one"[..] } else { &b"two"[..] }, [f64::from(n) * 0.5 - 50.0, f64::from(n % 7)]))
        .collect();
    apply(&mut db, 2, points.iter().map(|&(id, place, at)| point(id, place, at)).collect());
    let mut expected: Vec<_> = points.iter().map(|&(id, place, at)| (leaf_of(at).raw(), vec![id], place.to_vec())).collect();
    expected.sort_unstable();

    let scope = ScopeFilter::Unrestricted;
    let at = db.cut().basis.position();
    let mut query = Query {
        shape: Shape::Spatial {
            index: "by_point".into(),
            area: SpatialArea::Within { west: F64(-180.0), south: F64(-90.0), east: F64(180.0), north: F64(90.0) },
            project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 250, after: None,
        },
        ..text()
    };
    query.predicate.places = BTreeSet::from([b"one".to_vec(), b"two".to_vec()]);
    let read = complete(db.read(&[query.clone()], Some(at), &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("expected a ranked page") };
    assert!(page.resume.is_none());
    let served: Vec<_> = page.rows.iter().map(|((row, _), _)| (row.id.clone(), row.place.clone())).collect();
    assert_eq!(served, expected.into_iter().map(|(_, id, place)| (id, place)).collect::<Vec<_>>());

    // Equal distances in a single leaf, including a zero byte in the ID.
    apply(&mut db, 3, points.iter().map(|&(id, place, _)| point(id, place, [0.0, 0.0])).collect());
    let at = db.cut().basis.position();
    for area in [
        SpatialArea::Within { west: F64(0.0), south: F64(0.0), east: F64(0.0), north: F64(0.0) },
        SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(0.0) },
        SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
    ] {
        let Shape::Spatial { area: selected, limit, after, .. } = &mut query.shape else { unreachable!() };
        *selected = area;
        *limit = 17;
        *after = None;
        let mut ids = Vec::new();
        for _ in 0..12 {
            let read = complete(db.read(&[query.clone()], Some(at), &scope, 1 << 20, Timestamp(3), None)).unwrap();
            let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("expected a ranked page") };
            ids.extend(page.rows.iter().map(|row| (row.0).0.id[0]));
            let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
            *after = page.resume.clone();
            assert_eq!(after.is_none(), ids.len() == 200);
        }
        assert_eq!(ids, (0..200u8).collect::<Vec<_>>());
    }
}

#[test]
fn a_region_defers_a_wide_tied_point_until_its_page_needs_it() {
    use rtdb_typed::{model::F64, query::SpatialArea};

    let database = |tail: &str| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
        def.indexes = vec![IndexDef {
            name: "by_point".into(),
            kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
        }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let points = [3, 1, 2].map(|id| {
            let Mutation::Put { table, mut row } = put(id, if id == 3 { tail } else { "hit" }, b"unit/subject") else { unreachable!() };
            row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(0.0), lat: F64(0.0) }));
            Mutation::Put { table, row }
        });
        apply(&mut db, 2, points.into());
        db
    };
    let small = database("hit");
    let wide = database(&"x".repeat(64 << 10));
    let mut query = Query {
        shape: Shape::Spatial {
            index: "by_point".into(),
            area: SpatialArea::Within { west: F64(0.0), south: F64(0.0), east: F64(0.0), north: F64(0.0) },
            project: Projection::All, limit: 1, after: None,
        },
        ..text()
    };
    let scope = ScopeFilter::Unrestricted;
    let mut filtered = query.clone();
    filtered.predicate.filter = Some(rtdb_typed::filter::Filter::Compare {
        column: rtdb_typed::filter::Column::Field("body".into()),
        op: rtdb_typed::filter::Compare::Ne, value: Value::Utf8("hit".into()),
    });
    let only_tail = complete(wide.read(&[filtered], None, &scope, 1 << 22, Timestamp(3), None)).unwrap();
    let Answer::Ranked(page) = &only_tail.result.answers[0].answer else { panic!("ranked page") };
    assert_eq!(page.rows[0].0.0.id, [3]);
    assert!(page.resume.is_none());
    // A recorded answer holds every row of its places, so the read is asked for the page alone.
    let page_of = |db: &MemoryDatabase, query: &Query, budget| complete(db.read_with_options(
        std::slice::from_ref(query), None, &scope, budget, ReadOptions { witness: AnswerWitness::Unasked, ..Default::default() }, Timestamp(3), None,
    ));
    let budget = least_budget_of(|budget| page_of(&small, &query, budget).is_ok());
    let read = page_of(&wide, &query, budget).unwrap();
    let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("ranked page") };
    assert_eq!(page.rows[0].0.0.id, [1]);
    let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
    *after = Some(page.resume.clone().unwrap());
    assert!(page_of(&wide, &query, budget).is_err());
    let read = complete(wide.read(&[query], None, &scope, 1 << 22, Timestamp(3), None)).unwrap();
    let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("ranked page") };
    assert_eq!(page.rows[0].0.0.id, [2]);
    assert!(page.resume.is_some());
}

#[test]
fn stored_lines_and_polygons_are_read_once_through_their_cover_and_follow_updates_and_deletes() {
    use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
    use rtdb_typed::{model::F64, query::SpatialArea};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "shape".into(), ty: ColumnType::Geometry, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_shape".into(),
        kind: IndexKind::Spatial { column: "shape".into(), partition_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let wgs84 = GeometrySpace::wgs84_xy();
    let ring = |w: f64, s: f64, e: f64, n: f64| vec![[w, s], [e, s], [e, n], [w, n], [w, s]];
    let shape = |id: u8, geometry: &Geometry| {
        let Mutation::Put { table, mut row } = put(id, "shape", b"unit/subject") else { unreachable!() };
        row.columns.insert("shape".into(), Term::Value(Value::Geometry(geometry.wkb())));
        Mutation::Put { table, row }
    };
    // A polygon with a hole, a line across the antimeridian, a point and an empty geometry.
    let holed = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring(0.0, 0.0, 20.0, 20.0), ring(5.0, 5.0, 15.0, 15.0).into_iter().rev().collect()]), wgs84.clone());
    let seam = Geometry::new(Kind::LineString, Coords::Points(vec![[170.0, 1.0], [-170.0, 1.0]]), wgs84.clone());
    let point = Geometry::new(Kind::Point, Coords::Point([10.0, 10.0]), wgs84.clone());
    let empty = Geometry::new(Kind::Polygon, Coords::Empty, wgs84.clone());
    apply(&mut db, 2, vec![shape(1, &holed), shape(2, &seam), shape(3, &point), shape(4, &empty)]);

    let scope = ScopeFilter::Unrestricted;
    let region = |geometry: &Geometry, distance_m: Option<f64>, limit: u32| Query {
        shape: Shape::Spatial {
            index: "by_shape".into(),
            area: SpatialArea::Intersects { wkb: geometry.wkb(), distance_m: distance_m.map(F64) },
            project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit, after: None,
        },
        ..text()
    };
    let ids = |db: &MemoryDatabase, query: Query| {
        let at = db.cut().basis.position();
        let read = complete(db.read(&[query], Some(at), &scope, 1 << 20, Timestamp(9), None)).unwrap();
        let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("expected a ranked page") };
        (page.rows.iter().map(|((row, _), _)| row.id[0]).collect::<Vec<_>>(), page.resume.clone())
    };
    // Edges are geodesics, so a wide region takes a vertex every 90 degrees of longitude, short of the antimeridian.
    let world = Geometry::new(Kind::Polygon, Coords::Lines(vec![vec![
        [-179.0, -60.0], [-90.0, -60.0], [0.0, -60.0], [90.0, -60.0], [179.0, -60.0],
        [179.0, 60.0], [90.0, 60.0], [0.0, 60.0], [-90.0, 60.0], [-179.0, 60.0], [-179.0, -60.0],
    ]]), wgs84.clone());
    let (mut every, _) = ids(&db, region(&world, None, 10));
    every.sort_unstable();
    // Each shape is read once, however many of its cells the region meets; the empty geometry meets nothing.
    assert_eq!(every, vec![1, 2, 3]);
    // The hole is outside the polygon, so a region inside it meets only the point.
    let inside_hole = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring(8.0, 8.0, 12.0, 12.0)]), wgs84.clone());
    assert_eq!(ids(&db, region(&inside_hole, None, 10)).0, vec![3]);
    // The line crosses the antimeridian: a box on its far side meets it.
    let east = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring(-179.5, 0.0, -179.0, 2.0)]), wgs84.clone());
    assert_eq!(ids(&db, region(&east, None, 10)).0, vec![2]);
    // A region within a distance of the polygon's edge meets it from outside.
    let beside = Geometry::new(Kind::Point, Coords::Point([20.5, 10.0]), wgs84.clone());
    assert!(ids(&db, region(&beside, Some(10_000.0), 10)).0.is_empty());
    assert_eq!(ids(&db, region(&beside, Some(60_000.0), 10)).0, vec![1]);

    // A page of one resumes after its shape and never repeats it.
    let mut next = region(&world, None, 1);
    let mut paged = Vec::new();
    for index in 0..3 {
        let (page, resume) = ids(&db, next.clone());
        assert_eq!(page.len(), 1);
        assert_eq!(resume.is_none(), index == 2);
        paged.extend(page);
        let Shape::Spatial { after, .. } = &mut next.shape else { unreachable!() };
        *after = resume;
    }
    paged.sort_unstable();
    assert_eq!(paged, every);

    // Distance reads rank shapes by their nearest part.
    let near = |lon, lat, radius_m| Query {
        shape: Shape::Spatial {
            index: "by_shape".into(),
            area: SpatialArea::Near { lon: F64(lon), lat: F64(lat), radius_m: F64(radius_m) },
            project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 10, after: None,
        },
        ..text()
    };
    assert_eq!(ids(&db, near(10.0, 10.0, 600_000.0)).0, vec![3, 1]);

    let mut ranked = near(10.0, 10.0, 600_000.0);
    let Shape::Spatial { limit, .. } = &mut ranked.shape else { unreachable!() };
    *limit = 1;
    let (closest, cursor) = ids(&db, ranked.clone());
    assert_eq!(closest, vec![3]);
    let Shape::Spatial { after, .. } = &mut ranked.shape else { unreachable!() };
    *after = Some(cursor.unwrap());
    assert_eq!(ids(&db, ranked), (vec![1], None));

    // Moving the polygon away and deleting the line retracts every cell posting of their old versions.
    let moved = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring(100.0, 70.0, 110.0, 75.0)]), wgs84);
    apply(&mut db, 3, vec![shape(1, &moved), Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![2], units: Default::default() }]);
    assert_eq!(ids(&db, region(&world, None, 10)).0, vec![3]);
    assert!(ids(&db, region(&east, None, 10)).0.is_empty());

    // A box meets a shape exactly: the moved polygon's northern edge bows to 75.054 degrees between its corners at 75,
    // so a box from 75.02 meets it and one from 75.1 does not. Each shape is read once.
    let boxed = |west: f64, south: f64, east: f64, north: f64| {
        let mut query = region(&world, None, 10);
        let Shape::Spatial { area, .. } = &mut query.shape else { unreachable!() };
        *area = SpatialArea::Within { west: F64(west), south: F64(south), east: F64(east), north: F64(north) };
        query
    };
    assert_eq!(ids(&db, boxed(104.0, 75.02, 106.0, 76.0)).0, vec![1]);
    assert!(ids(&db, boxed(104.0, 75.1, 106.0, 76.0)).0.is_empty());
    assert_eq!(ids(&db, boxed(9.0, 9.0, 11.0, 11.0)).0, vec![3]);
    let (mut both, _) = ids(&db, boxed(0.0, 0.0, 120.0, 80.0));
    both.sort_unstable();
    assert_eq!(both, vec![1, 3]);
    // A non-canonical geometry is refused.
    let mut bad = point_wkb_with_negative_zero();
    bad.push(0);
    assert!(!rtdb_typed::model::canonical_geometry(&bad));
    assert!(!rtdb_typed::model::canonical_geometry(&point_wkb_with_negative_zero()));
}

#[test]
fn a_spatial_join_pairs_each_left_fact_with_its_right_matches_once_and_resumes_inside_dense_matches() {
    use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
    use rtdb_typed::{model::F64, query::{JoinCursor, JoinRight, SpatialArea}};
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "shape".into(), ty: ColumnType::Geometry, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_shape".into(),
        kind: IndexKind::Spatial { column: "shape".into(), partition_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    let wgs84 = GeometrySpace::wgs84_xy();
    let ring = |w: f64, s: f64, e: f64, n: f64| vec![[w, s], [e, s], [e, n], [w, n], [w, s]];
    let polygon = |w, s, e, n| Geometry::new(Kind::Polygon, Coords::Lines(vec![ring(w, s, e, n)]), wgs84.clone());
    let point = |lon, lat| Geometry::new(Kind::Point, Coords::Point([lon, lat]), wgs84.clone());
    let shape = |id: u8, place: &[u8], geometry: &Geometry| {
        let Mutation::Put { table, mut row } = put(id, "shape", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        if id == 16 { row.units = [b"unit/right".to_vec()].into(); }
        row.columns.insert("shape".into(), Term::Value(Value::Geometry(geometry.wkb())));
        Mutation::Put { table, row }
    };
    // Left, in place one: a polygon with a hole, a line across the antimeridian and a point inside the hole.
    let holed = Geometry::new(Kind::Polygon, Coords::Lines(vec![
        ring(0.0, 0.0, 20.0, 20.0), ring(5.0, 5.0, 15.0, 15.0).into_iter().rev().collect(),
    ]), wgs84.clone());
    let seam = Geometry::new(Kind::LineString, Coords::Points(vec![[170.0, 1.0], [-170.0, 1.0]]), wgs84.clone());
    // Right, in place two: two points at one position inside the polygon, a point in the hole, a box on the line's
    // far side, a square that meets both the polygon and the point, and a point 55 km east of the polygon.
    apply(&mut db, 2, vec![
        shape(1, b"one", &holed), shape(2, b"one", &seam), shape(3, b"one", &point(10.0, 10.0)),
        shape(11, b"two", &point(2.0, 2.0)), shape(16, b"two", &point(2.0, 2.0)), shape(12, b"two", &point(10.0, 10.0)),
        shape(13, b"two", &polygon(-179.8, 0.5, -179.2, 1.5)), shape(14, b"two", &polygon(0.0, 0.0, 20.0, 20.0)),
        shape(15, b"two", &point(20.5, 10.0)),
    ]);

    let join = |distance_m: Option<f64>, limit: u32| {
        let mut query = Query {
            shape: Shape::SpatialJoin {
                index: "by_shape".into(),
                area: SpatialArea::Within { west: F64(-180.0), south: F64(-90.0), east: F64(180.0), north: F64(90.0) },
                right: JoinRight {
                    predicate: Predicate { places: BTreeSet::from([b"two".to_vec()]), ..text().predicate },
                    index: "by_shape".into(),
                    project: Projection::Columns(["body".to_owned()].into_iter().collect()),
                    staged: Default::default(),
                },
                distance_m: distance_m.map(F64),
                project: Projection::Columns(["body".to_owned()].into_iter().collect()),
                limit, after: None,
            },
            ..text()
        };
        query.predicate.places = BTreeSet::from([b"one".to_vec()]);
        query
    };
    // Reads every page of a join, checking that no left page fact is repeated within a page.
    let pairs = |db: &MemoryDatabase, scope: &ScopeFilter, mut query: Query| {
        let at = db.cut().basis.position();
        let mut pairs = Vec::new();
        let mut pages = 0;
        loop {
            let read = complete(db.read(&[query.clone()], Some(at), scope, 1 << 20, Timestamp(9), None))
                .map_err(|refusal| format!("{refusal:?}"))?;
            let Answer::Joined { left, right, resume, .. } = &read.result.answers[0].answer else { panic!("expected a join page") };
            assert_eq!(left.rows.len(), right.len());
            assert!(left.resume.is_none());
            assert_eq!(left.footprint.places, query.predicate.places);
            assert!(right.iter().all(|page| page.footprint.places == BTreeSet::from([b"two".to_vec()])));
            assert_eq!(right.last().and_then(|page| page.resume.as_ref()), resume.as_ref().and_then(|next| next.right.as_ref()));
            for (((row, _), _), page) in left.rows.iter().zip(right) {
                assert!(!row.columns.contains_key("shape"));
                pairs.extend(page.rows.iter().map(|((matched, _), _)| (row.id[0], matched.id[0])));
            }
            pages += 1;
            assert!(pages <= 32);
            let Shape::SpatialJoin { after, .. } = &mut query.shape else { unreachable!() };
            match resume.clone() {
                Some(resume) => *after = Some(resume),
                None => return Ok::<_, String>((pairs, pages)),
            }
        }
    };
    let sorted = |mut pairs: Vec<(u8, u8)>| { pairs.sort_unstable(); pairs };
    let unrestricted = ScopeFilter::Unrestricted;
    // Each pair appears once, however many cells the two shapes share. The hole excludes the point inside it from
    // the polygon, the line meets the box across the antimeridian, and equal positions are both paired.
    let expected = vec![(1, 11), (1, 14), (1, 16), (2, 13), (3, 12), (3, 14)];
    let (whole, pages) = pairs(&db, &unrestricted, join(None, 100)).unwrap();
    assert_eq!(pages, 1);
    assert_eq!(sorted(whole.clone()), expected);
    // Within 60 km of each left geometry, the point east of the polygon joins it too.
    let (near, _) = pairs(&db, &unrestricted, join(Some(60_000.0), 100)).unwrap();
    assert_eq!(sorted(near), [expected.clone(), vec![(1, 15)]].concat().into_iter().collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>());
    // One pair a page resumes inside the polygon's dense matches and repeats none, in the same order.
    let (single, pages) = pairs(&db, &unrestricted, join(None, 1)).unwrap();
    assert_eq!(single, whole);
    assert_eq!(pages, expected.len());

    // A later probe can start on a partial pair budget and resume on a full one.
    for limit in 2..=6 {
        assert_eq!(pairs(&db, &unrestricted, join(None, limit)).unwrap().0, whole);
    }
    let mut misses = join(None, 1);
    let Shape::SpatialJoin { right, .. } = &mut misses.shape else { unreachable!() };
    right.staged = rtdb_typed::query::Staged::new(Vec::new(), (11..=16).map(|id| (b"two".to_vec(), vec![id])).collect()).unwrap();
    assert_eq!(pairs(&db, &unrestricted, misses).unwrap(), (Vec::new(), 1));

    // A reader who may not read the right side's place finds no match there, as if the place were empty.
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() });
    let read = complete(db.read(&[join(None, 100)], None, &scoped, 1 << 20, Timestamp(9), None)).unwrap();
    let Answer::Joined { right, resume: None, .. } = &read.result.answers[0].answer else { panic!("a complete join page") };
    assert!(right.iter().all(|page| page.rows.is_empty()));

    // A join cursor names its own left page and refuses a skip past it.
    let mut past = join(None, 100);
    let Shape::SpatialJoin { after, .. } = &mut past.shape else { unreachable!() };
    *after = Some(JoinCursor { cut: db.cut().basis, generation: [0; 32], left: None, skip: 32, right: None });
    assert!(pairs(&db, &unrestricted, past).is_err());
    // A cursor that holds only a skip is still bound to its cut and reader generation.
    let at = db.cut().basis.position();
    let mut stale = join(None, 1);
    let first = complete(db.read(&[stale.clone()], Some(at), &unrestricted, 1 << 20, Timestamp(9), None)).unwrap();
    let Answer::Joined { resume, .. } = &first.result.answers[0].answer else { panic!("expected a join page") };
    let Shape::SpatialJoin { after, .. } = &mut stale.shape else { unreachable!() };
    *after = resume.clone();
    let Some(JoinCursor { generation, .. }) = after.clone() else { panic!("a dense first page resumes") };
    let mut forged = stale.clone();
    let Shape::SpatialJoin { after: Some(cursor), .. } = &mut forged.shape else { unreachable!() };
    cursor.generation = [generation[0] ^ 1; 32];
    assert!(pairs(&db, &unrestricted, forged).is_err());

    for limit in 1..6 {
        let mut next = join(None, limit);
        let read = complete(db.read(&[next.clone()], Some(at), &unrestricted, 1 << 20, Timestamp(9), None)).unwrap();
        let Answer::Joined { resume: Some(cursor), .. } = &read.result.answers[0].answer else { panic!("more pairs") };
        let Shape::SpatialJoin { after, .. } = &mut next.shape else { unreachable!() };
        *after = Some(cursor.clone());
        for change in 0..6 {
            let mut altered = next.clone();
            let Shape::SpatialJoin { right, after: Some(cursor), distance_m, project, limit, .. } = &mut altered.shape else { unreachable!() };
            match change {
                0 => cursor.skip = 3,
                1 => *distance_m = Some(F64(1.0)),
                2 => *project = Projection::All,
                3 => *limit += 1,
                4 => right.staged = rtdb_typed::query::Staged::new(vec![], vec![(b"two".to_vec(), vec![16])]).unwrap(),
                _ => altered.staged = rtdb_typed::query::Staged::new(vec![], vec![(b"one".to_vec(), vec![3])]).unwrap(),
            }
            assert!(pairs(&db, &unrestricted, altered).is_err());
        }
    }

    // Moving the square away and deleting the far box retracts their pairs.
    apply(&mut db, 3, vec![
        shape(14, b"two", &polygon(100.0, 70.0, 110.0, 75.0)),
        Mutation::Delete { table: table(), place: b"two".to_vec(), id: vec![13], units: Default::default() },
    ]);
    let (after_writes, _) = pairs(&db, &unrestricted, join(None, 100)).unwrap();
    assert_eq!(sorted(after_writes), vec![(1, 11), (1, 16), (3, 12)]);
    // The earlier page's cursor names the earlier cut and does not resume at the new one.
    assert!(pairs(&db, &unrestricted, stale.clone()).is_err());
    let historical = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &unrestricted, 1 << 20, Timestamp(9), None));
    assert!(historical(&db, stale.clone()).is_ok());
    let erase = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(4),
        guards: Vec::new(), alternative: None, within: None,
        ops: vec![Mutation::Erase(EraseUnits { units: [b"unit/right".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None })],
    };
    assert!(matches!(db.submit_ordered_with_erasure(
        &erase, [4; 32], &DecisionScope::unrestricted(), Timestamp(4), &reservation::Order { attempt: None }, Some(90), None,
    ), SubmitOrder::Settled(Evidence::Applied { .. })));
    assert!(historical(&db, stale).is_err());
    let masked = historical(&db, join(None, 100)).unwrap();
    assert_eq!(masked.custody_edep, Some(90));
    let Answer::Joined { right, .. } = &masked.result.answers[0].answer else { panic!("join") };
    assert_eq!(right.iter().map(|page| page.rows.len()).sum::<usize>(), 5);
    assert!(right.iter().flat_map(|page| &page.rows).all(|((row, _), _)| row.id != [16]));
}

#[test]
fn a_nearest_join_lists_each_ranked_facts_nearest_right_facts_at_one_cut_and_resumes_only_its_ranking() {
    use rtdb_typed::{model::{F32, F64}, query::{JoinRight, Nearness}};
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "shape".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.columns.push(ColumnDef { name: "area".into(), ty: ColumnType::Geometry, nullable: true, backfill: None });
    def.indexes.push(IndexDef {
        name: "by_shape".into(),
        kind: IndexKind::Spatial { column: "shape".into(), partition_fields: Vec::new() },
    });
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    let point = |lon: f64, lat: f64| Value::Point { lon: F64(lon), lat: F64(lat) };
    let fact = |id: u8, place: &[u8], body: &str, location: Option<&Value>| {
        let Mutation::Put { table, mut row } = put(id, body, b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        if let Some(location) = location { row.columns.insert("shape".into(), Term::Value(location.clone())); }
        Mutation::Put { table, row }
    };
    // Left, in place one, every report matching "fox": one on the antimeridian, one without a location and one
    // with two equidistant right facts east and west of it. Right, in place two: a fact 2.2 km across the
    // antimeridian, the equidistant pair about 1.1 km away and a fact 55 km away.
    apply(&mut db, 2, vec![
        fact(1, b"one", "fox", Some(&point(179.99, 0.0))), fact(2, b"one", "fox", None),
        fact(3, b"one", "fox", Some(&point(10.0, 10.0))),
        fact(11, b"two", "clinic", Some(&point(-179.99, 0.0))), fact(12, b"two", "clinic", Some(&point(10.01, 10.0))),
        fact(13, b"two", "clinic", Some(&point(9.99, 10.0))), fact(14, b"two", "clinic", Some(&point(10.0, 10.5))),
    ]);
    let nearest = |radius_m: f64, per: u32, limit: u32| {
        let Shape::Text { index, query, .. } = text().shape else { unreachable!() };
        Query {
            shape: Shape::NearestJoin {
                left: Box::new(Shape::Text {
                    index, query, project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit, after: None,
                }),
                origin: "shape".into(),
                right: JoinRight {
                    predicate: Predicate { places: BTreeSet::from([b"two".to_vec()]), ..text().predicate },
                    index: "by_shape".into(),
                    project: Projection::Columns(["body".to_owned()].into_iter().collect()),
                    staged: Default::default(),
                },
                radius_m: F64(radius_m), per, after: None,
            },
            ..text()
        }
    };
    // Reads every page, returning each left fact's nearest right facts, metres and has-more evidence, in rank order.
    type Listed = Vec<(u8, Vec<(u8, f64)>, bool)>;
    let pages = |db: &MemoryDatabase, scope: &ScopeFilter, at: u64, mut query: Query| -> Result<(Listed, usize), String> {
        let mut listed = Vec::new();
        let mut pages = 0;
        loop {
            let read = complete(db.read(&[query.clone()], Some(at), scope, 1 << 20, Timestamp(9), None))
                .map_err(|refusal| format!("{refusal:?}"))?;
            let Answer::Joined { left, right, resume, .. } = &read.result.answers[0].answer else { panic!("a nearest page") };
            assert_eq!(left.rows.len(), right.len());
            assert!(left.resume.is_none());
            assert!(resume.as_ref().is_none_or(|resume| resume.skip == 0 && resume.right.is_none()));
            for (((row, _), _), page) in left.rows.iter().zip(right) {
                assert!(!row.columns.contains_key("shape"), "the left projection applies to the returned facts");
                let metres: Vec<_> = page.rows.iter().map(|((near, _), score)| (near.id[0], score.0)).collect();
                assert!(metres.windows(2).all(|pair| pair[0].1 <= pair[1].1), "nearest first");
                listed.push((row.id[0], metres, page.resume.is_some()));
            }
            pages += 1;
            assert!(pages <= 8);
            let Shape::NearestJoin { after, .. } = &mut query.shape else { unreachable!() };
            match resume.clone() {
                Some(resume) => *after = Some(resume),
                None => return Ok((listed, pages)),
            }
        }
    };
    let by_id = |listed: &Listed, id: u8| listed.iter().find(|(left, ..)| *left == id).cloned().expect("every ranked fact is listed");
    let unrestricted = ScopeFilter::Unrestricted;
    let at = db.cut().basis.position();

    let (whole, count) = pages(&db, &unrestricted, at, nearest(5_000.0, 2, 8)).unwrap();
    assert_eq!(count, 1);
    assert_eq!(whole.iter().map(|(id, ..)| *id).collect::<BTreeSet<_>>(), BTreeSet::from([1, 2, 3]));
    // Across the antimeridian, about 2.2 km.
    let (_, across, more) = by_id(&whole, 1);
    assert_eq!(across.iter().map(|(id, _)| *id).collect::<Vec<_>>(), vec![11]);
    assert!(across[0].1 > 2_000.0 && across[0].1 < 2_400.0 && !more);
    // No location is not the same as no neighbour: it holds an empty page with no evidence of more.
    assert_eq!(by_id(&whole, 2), (2, Vec::new(), false));
    // Both equidistant facts, and the 55 km fact lies outside 5 km.
    let (_, pair, more) = by_id(&whole, 3);
    assert_eq!(pair.iter().map(|(id, _)| *id).collect::<BTreeSet<_>>(), BTreeSet::from([12, 13]));
    assert_eq!(pair[0].1, pair[1].1);
    assert!(!more);
    // One per fact: the tie resolves in the index's order, the same on every read, and says more lie within reach.
    let (single, _) = pages(&db, &unrestricted, at, nearest(5_000.0, 1, 8)).unwrap();
    let (_, first, more) = by_id(&single, 3);
    assert!(more && first.len() == 1 && pair.iter().any(|(id, _)| *id == first[0].0));
    assert_eq!(pages(&db, &unrestricted, at, nearest(5_000.0, 1, 8)).unwrap().0, single);
    // A closed radius: exactly the antimeridian distance keeps it, one metre less drops it.
    let (_, exact, _) = by_id(&pages(&db, &unrestricted, at, nearest(across[0].1, 2, 8)).unwrap().0, 1);
    assert_eq!(exact.len(), 1);
    let (_, short, _) = by_id(&pages(&db, &unrestricted, at, nearest(across[0].1 - 1.0, 2, 8)).unwrap().0, 1);
    assert!(short.is_empty());
    // One ranked fact a page lists the same facts in the same order over three pages.
    let (paged, count) = pages(&db, &unrestricted, at, nearest(5_000.0, 2, 1)).unwrap();
    assert_eq!((paged, count), (whole.clone(), 3));

    // A byte ceiling never shortens one fact's list: the page lists its nearest facts whole, or it is refused.
    let (mut listed, mut refused) = (0, 0);
    for ceiling in (256..32_768).step_by(256) {
        match complete(db.read_bounded(&[nearest(5_000.0, 2, 8)], Some(at), &unrestricted, 1 << 20, Some(ceiling), Timestamp(9), None)) {
            Ok(read) => {
                let Answer::Joined { right, .. } = &read.result.answers[0].answer else { panic!("a nearest page") };
                assert!(right.iter().all(|page| page.resume.is_none() || page.rows.len() == 2));
                listed += 1;
            }
            Err(_) => refused += 1,
        }
    }
    assert!(listed > 0 && refused > 0);

    // The cursor binds the radius, per, both projections, both overlays and the cut.
    let first = complete(db.read(&[nearest(5_000.0, 2, 1)], Some(at), &unrestricted, 1 << 20, Timestamp(9), None)).unwrap();
    let Answer::Joined { resume: Some(cursor), .. } = &first.result.answers[0].answer else { panic!("more ranked facts") };
    let mut next = nearest(5_000.0, 2, 1);
    let Shape::NearestJoin { after, .. } = &mut next.shape else { unreachable!() };
    *after = Some(cursor.clone());
    assert!(pages(&db, &unrestricted, at, next.clone()).is_ok());
    for change in 0..7 {
        let mut altered = next.clone();
        let Shape::NearestJoin { right, radius_m, per, after: Some(cursor), .. } = &mut altered.shape else { unreachable!() };
        match change {
            0 => *radius_m = F64(4_000.0),
            1 => *per = 1,
            2 => right.project = Projection::All,
            3 => right.staged = rtdb_typed::query::Staged::new(vec![], vec![(b"two".to_vec(), vec![12])]).unwrap(),
            4 => cursor.skip = 1,
            5 => cursor.generation[0] ^= 1,
            _ => altered.staged = rtdb_typed::query::Staged::new(vec![], vec![(b"one".to_vec(), vec![3])]).unwrap(),
        }
        assert!(pages(&db, &unrestricted, at, altered).is_err(), "change {change} must not resume");
    }

    // Bounds and left rankings the read refuses.
    for refused in [nearest(5_000.0, 0, 8), nearest(5_000.0, 65, 8), nearest(-1.0, 1, 8), nearest(f64::NAN, 1, 8), nearest(5_000.0, 1, 33)] {
        assert!(pages(&db, &unrestricted, at, refused).is_err());
    }
    let mut approximate = nearest(5_000.0, 1, 8);
    let Shape::NearestJoin { left, .. } = &mut approximate.shape else { unreachable!() };
    **left = Shape::Vector {
        index: "by_shape".into(), vector: vec![F32(1.0)], near: Some(Nearness::Approximate { recall: F64(0.9) }),
        project: Projection::All, limit: 1, after: None, within: None,
    };
    assert!(pages(&db, &unrestricted, at, approximate).is_err());
    let mut own_cursor = nearest(5_000.0, 1, 8);
    let Shape::NearestJoin { left, .. } = &mut own_cursor.shape else { unreachable!() };
    let Shape::Text { after, .. } = left.as_mut() else { unreachable!() };
    *after = cursor.left.clone();
    assert!(pages(&db, &unrestricted, at, own_cursor).is_err());

    // A reader who may not read the right side's place finds no neighbour there, as if the place were empty.
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() });
    let (hidden, _) = pages(&db, &scoped, at, nearest(5_000.0, 2, 8)).unwrap();
    assert_eq!(hidden.len(), 3);
    assert!(hidden.iter().all(|(_, near, more)| near.is_empty() && !more));
    // Staged right retractions leave a located fact with no neighbour, still located.
    let mut staged = nearest(5_000.0, 2, 8);
    let Shape::NearestJoin { right, .. } = &mut staged.shape else { unreachable!() };
    right.staged = rtdb_typed::query::Staged::new(Vec::new(), (11..=14).map(|id| (b"two".to_vec(), vec![id])).collect()).unwrap();
    let (none, _) = pages(&db, &unrestricted, at, staged).unwrap();
    assert!(none.iter().all(|(_, near, more)| near.is_empty() && !more));

    // A later write is invisible at the held cut and visible at a fresh one.
    apply(&mut db, 3, vec![fact(15, b"two", "clinic", Some(&point(10.0, 10.001)))]);
    assert_eq!(pages(&db, &unrestricted, at, next.clone()).unwrap().0, whole[1..].to_vec());
    let fresh = db.cut().basis.position();
    let (_, closer, _) = by_id(&pages(&db, &unrestricted, fresh, nearest(5_000.0, 2, 8)).unwrap().0, 3);
    assert_eq!(closer[0].0, 15);
    // A geometry column, which may hold a line or polygon, is refused as an origin before any fact is read, so no
    // one fact's shape can refuse a whole page.
    let mut shaped = nearest(5_000.0, 2, 8);
    let Shape::NearestJoin { origin, .. } = &mut shaped.shape else { unreachable!() };
    *origin = "area".into();
    assert!(pages(&db, &unrestricted, fresh, shaped).is_err());
}

fn point_wkb_with_negative_zero() -> Vec<u8> {
    let mut wkb = vec![1, 1, 0, 0, 0];
    wkb.extend_from_slice(&(-0.0f64).to_le_bytes());
    wkb.extend_from_slice(&3.0f64.to_le_bytes());
    wkb
}

#[test]
fn an_embedded_ranked_guard_resumes_between_valid_slices_in_a_family() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = (true).into();
    let note = |place: &[u8], from, to, body| {
        let Mutation::Put { table, mut row } = put(1, body, b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        Mutation::Put { table, row }
    };
    let place = b"team\0first";
    apply(&mut db, 1, vec![Mutation::Define(def), note(place, 10, 40, "fox")]);
    apply(&mut db, 2, vec![note(place, 20, 30, "owl")]);
    let scope = ScopeFilter::Unrestricted;
    let mut query = text();
    query.predicate.places.clear();
    query.predicate.families.insert(b"team".to_vec());
    let Shape::Text { limit, .. } = &mut query.shape else { unreachable!() };
    *limit = 1;
    let at = Some(db.cut().basis.position());
    let read = |db: &MemoryDatabase, query| complete(db.read(&[query], at, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let first = read(&db, query.clone());
    let Answer::Ranked(page) = &first.result.answers[0].answer else { panic!("ranked page"); };
    assert_eq!(page.rows[0].0.0.valid.from, 10);
    let Shape::Text { after, .. } = &mut query.shape else { unreachable!() };
    *after = page.resume.clone();
    let next = read(&db, query);
    let Answer::Ranked(page) = &next.result.answers[0].answer else { panic!("ranked continuation"); };
    assert_eq!(page.rows[0].0.0.valid.from, 30);
    let guard = next.recorded_answers.into_iter().next().unwrap().unwrap().guard();
    let check = |db: &mut MemoryDatabase, time: u8| {
        let submit = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![guard.clone()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    // Recreate both indexed documents at newer versions without changing the corpus or the ranked slices.
    apply(&mut db, 3, vec![note(place, 10, 40, "fox")]);
    apply(&mut db, 4, vec![note(place, 20, 30, "owl")]);
    assert!(matches!(check(&mut db, 5), Ok(Evidence::Validated { .. })));
    apply(&mut db, 6, vec![note(b"team\0other", 10, 20, "fox fox")]);
    assert!(matches!(check(&mut db, 7), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn an_exact_vector_answer_guard_compares_the_ranked_continuation() {
    vector_answer_guard(rtdb_typed::query::Nearness::Exact, ScopeFilter::Unrestricted);
}

#[test]
fn a_scoped_flat_vector_answer_guard_compares_an_approximate_continuation() {
    use rtdb_value::scope::ScopeGrant;

    vector_answer_guard(
        rtdb_typed::query::Nearness::Approximate { recall: rtdb_typed::model::F64(0.9) },
        ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() }),
    );
}

fn vector_answer_guard(mode: rtdb_typed::query::Nearness, scope: ScopeFilter) {
    use rtdb_typed::{model::F32, query::Nearness};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_vector".into(),
        kind: IndexKind::Vector { column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
    }];
    let definition = if mode == Nearness::Exact {
        Mutation::Define(def)
    } else {
        Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }
    };
    apply(&mut db, 1, vec![definition]);
    let vector = |id, x, y| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.columns.insert("vector".into(), Term::Value(Value::Vector(vec![F32(x), F32(y)])));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![vector(1, 1.0, 0.0), vector(2, 0.0, 1.0), vector(3, -1.0, 0.0)]);
    let at = db.cut().basis.position();
    let mut query = Query {
        shape: Shape::Vector {
            index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(mode),
            project: Projection::Columns(["body".to_owned()].into_iter().collect()), limit: 1, after: None, within: Some(rtdb_typed::model::F64(1.0)),
        },
        ..text()
    };
    let read = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let first = read(&db, query.clone());
    let Answer::Nearest { page, served } = &first.result.answers[0].answer else { panic!("expected an exact vector page") };
    assert!(served.exact);
    assert_eq!((served.examined, served.beyond), (3, 1));
    assert_eq!(served.mode, mode);
    if mode != Nearness::Exact {
        assert!(complete(db.read(&[query.clone()], Some(at), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None))
            .unwrap().recorded_answers[0].is_some());
    }
    assert_eq!((page.rows[0].0).0.id, vec![1]);
    let first_guard = first.recorded_answers[0].clone().unwrap().guard();
    let Shape::Vector { after, .. } = &mut query.shape else { unreachable!() };
    *after = page.resume.clone();
    assert!(after.is_some());
    let next = read(&db, query);
    let Answer::Nearest { page, .. } = &next.result.answers[0].answer else { panic!("expected a continuation") };
    assert_eq!((page.rows[0].0).0.id, vec![2]);
    let seal = next.recorded_answers.into_iter().next().flatten().unwrap();
    let visibility = scope.for_decision();
    let judge = |db: &mut MemoryDatabase, time| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![seal.clone().guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(time)))
    };
    apply(&mut db, 3, vec![vector(1, 2.0, 0.0), vector(2, 0.0, 2.0)]);
    assert!(matches!(judge(&mut db, 4), Ok(Evidence::Validated { .. })));
    // Tie behind id 2. Only the exclusion count on the first page changes.
    apply(&mut db, 5, vec![vector(3, 0.0, 1.0)]);
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(6),
        guards: vec![first_guard], ops: Vec::new(), alternative: None, within: None,
    };
    assert!(matches!(db.submit(&request, [4; 32], &visibility, Timestamp(6)),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    apply(&mut db, 7, vec![vector(3, 1.0, 1.0)]);
    assert!(matches!(judge(&mut db, 8), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

fn scoped_vector_table(visibility: &str) -> Mutation {
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.extend([
        ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None },
        ColumnDef { name: "kind".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
        ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
    ]);
    def.indexes = vec![IndexDef {
        name: "by_vector".into(),
        kind: IndexKind::Vector { column: "vector".into(), filter_fields: vec!["kind".into()], model: None, recall: None, router: Default::default() },
    }];
    Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: visibility.into() } }
}

fn scoped_vector(place: &[u8], id: u8, (x, y): (f32, f32), kind: &str, label: &[u8]) -> rtdb_typed::model::Row {
    use rtdb_typed::model::{F32, Row, ValidTime};

    Row {
        id: vec![id], place: place.to_vec(), valid: ValidTime::ALWAYS, expires: None,
        units: BTreeSet::from([b"unit/subject".to_vec()]),
        columns: BTreeMap::from([
            ("body".into(), Value::Utf8(format!("row {id}"))),
            ("vector".into(), Value::Vector(vec![F32(x), F32(y)])),
            ("kind".into(), Value::Utf8(kind.into())),
            ("label".into(), Value::Binary(label.to_vec())),
        ]),
    }
}

fn put_scoped_vector(row: rtdb_typed::model::Row) -> Mutation {
    Mutation::Put { table: table(), row: PutRow {
        bound_debits: Default::default(),
        id: row.id, place: row.place, units: row.units,
        valid_from: None, valid_to: None, expires: None,
        columns: row.columns.into_iter().map(|(name, value)| (name, Term::Value(value))).collect(),
    } }
}

fn scoped_vector_query(places: &[&[u8]], staged: rtdb_typed::query::Staged) -> Query {
    use rtdb_typed::{filter::{Column, Compare, Filter}, model::{F32, F64}, query::Nearness};

    let mut query = Query {
        shape: Shape::Vector {
            index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)],
            near: Some(Nearness::Approximate { recall: F64(0.9) }),
            project: Projection::All, limit: 2, after: None, within: None,
        },
        staged,
        ..text()
    };
    query.predicate.places = places.iter().map(|place| place.to_vec()).collect();
    query.predicate.filter = Some(Filter::Compare { column: Column::Field("kind".into()), op: Compare::Eq, value: Value::Utf8("keep".into()) });
    query
}

/// Every page of a nearest read, as row ids with scores, and the service report of each page.
fn scoped_vector_pages(
    db: &MemoryDatabase, mut query: Query, at: u64, scope: &ScopeFilter,
) -> Vec<(Vec<(Vec<u8>, rtdb_typed::model::F64)>, rtdb_typed::query::VectorServed)> {
    let mut pages = Vec::new();
    loop {
        let read = complete(db.read(&[query.clone()], Some(at), scope, 1 << 20, Timestamp(9), None)).unwrap();
        let Answer::Nearest { page, served } = &read.result.answers[0].answer else { panic!("expected a nearest page") };
        pages.push((page.rows.iter().map(|((row, _), score)| (row.id.clone(), *score)).collect(), *served));
        let Shape::Vector { after, .. } = &mut query.shape else { unreachable!() };
        match &page.resume {
            Some(resume) => *after = Some(resume.clone()),
            None => return pages,
        }
    }
}

#[test]
fn an_unreturned_contender_can_replace_the_winner_without_editing_it() {
    use rtdb_typed::query::Staged;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![scoped_vector_table(rtdb_typed::model::PLACE)]);
    let point = |id, vector| put_scoped_vector(scoped_vector(b"one", id, vector, "keep", b""));
    apply(&mut db, 2, vec![point(1, (0.0, 1.0)), point(2, (-1.0, 0.0))]);
    let mut query = scoped_vector_query(&[b"one"], Staged::new(vec![], vec![]).unwrap());
    let Shape::Vector { limit, .. } = &mut query.shape else { unreachable!() };
    *limit = 1;
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() });
    let capture = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &scope,
        1 << 20, db.cut().system_time, None)).unwrap();
    let first = capture(&db);
    let Answer::Nearest { page, .. } = &first.result.answers[0].answer else { unreachable!() };
    assert_eq!(page.rows[0].0.0.id, vec![1]);
    let guard = first.recorded_answers[0].clone().unwrap().guard();
    let check = |db: &mut MemoryDatabase, time: u8, visibility: &DecisionScope| db.submit(&Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![guard.clone()], ops: Vec::new(), alternative: None, within: None,
    }, [4; 32], visibility, Timestamp(i64::from(time)));
    let visibility = scope.clone().for_decision();
    assert_eq!(check(&mut db, 3, &DecisionScope::unrestricted()), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None }));
    apply(&mut db, 4, vec![point(2, (-1.0, 1.0))]);
    assert!(matches!(check(&mut db, 5, &visibility), Ok(Evidence::Validated { .. })));
    apply(&mut db, 6, vec![point(2, (1.0, 0.0))]);
    let competitor = db.head;
    assert_eq!(check(&mut db, 7, &visibility), Err(Refusal::AssertFailed { guard: 0, competitor: Some(competitor) }));
    let fresh = capture(&db);
    let Answer::Nearest { page, .. } = &fresh.result.answers[0].answer else { unreachable!() };
    assert_eq!(page.rows[0].0.0.id, vec![2]);
}

#[test]
fn a_delayed_vector_refill_expires_the_staged_winner_without_unmasking_its_base() {
    use rtdb_typed::query::Staged;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut definition = scoped_vector_table(rtdb_typed::model::PLACE);
    let Mutation::DefineGoverned { def, .. } = &mut definition else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![definition]);
    let mut winner = scoped_vector(b"one", 1, (1.0, 0.0), "keep", b"");
    apply(&mut db, 2, vec![
        put_scoped_vector(winner.clone()),
        put_scoped_vector(scoped_vector(b"one", 2, (0.0, 1.0), "keep", b"")),
        put_scoped_vector(scoped_vector(b"two", 3, (1.0, 0.0), "keep", b"")),
    ]);
    winner.expires = Some(5);
    let mut query = scoped_vector_query(&[b"one", b"two"], Staged::new(vec![winner], vec![]).unwrap());
    let Shape::Vector { limit, .. } = &mut query.shape else { unreachable!() };
    *limit = 1;
    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() });
    let capture = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &scope,
        1 << 20, db.cut().system_time, None)).unwrap();
    let first = capture(&db);
    let Answer::Nearest { page, served } = &first.result.answers[0].answer else { unreachable!() };
    assert_eq!((page.rows[0].0.0.id[0], served.examined), (1, 2));
    let guard = first.recorded_answers[0].clone().unwrap().guard();
    let visibility = scope.clone().for_decision();
    let check = |db: &mut MemoryDatabase, time: u8| db.submit(&Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![guard.clone()], ops: Vec::new(), alternative: None, within: None,
    }, [4; 32], &visibility, Timestamp(i64::from(time)));
    assert!(matches!(check(&mut db, 4), Ok(Evidence::Validated { .. })));
    assert!(matches!(check(&mut db, 5), Err(Refusal::AssertFailed { guard: 0, .. })));
    apply(&mut db, 6, vec![put_scoped_vector(scoped_vector(b"two", 4, (1.0, 0.0), "keep", b""))]);
    let fresh = capture(&db);
    let Answer::Nearest { page, served } = &fresh.result.answers[0].answer else { unreachable!() };
    assert_eq!((page.rows[0].0.0.id[0], served.examined), (2, 1));
    assert!(page.resume.is_none());
}

#[test]
fn a_place_scoped_nearest_read_ranks_only_admitted_places_like_its_exact_reference() {
    use rtdb_typed::query::Staged;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![scoped_vector_table(rtdb_typed::model::PLACE)]);
    apply(&mut db, 2, [
        scoped_vector(b"one", 1, (1.0, 0.0), "keep", b""),
        scoped_vector(b"one", 2, (2.0, 0.0), "keep", b""),
        scoped_vector(b"one", 3, (1.0, 0.0), "drop", b""),
        scoped_vector(b"one", 4, (0.0, 1.0), "keep", b""),
        scoped_vector(b"one", 7, (0.5, 0.5), "keep", b""),
        scoped_vector(b"two", 5, (1.0, 0.0), "keep", b""),
        scoped_vector(b"two", 8, (1.0, 0.01), "keep", b""),
    ].into_iter().map(put_scoped_vector).collect());
    let staged = |hidden: bool| {
        let mut additions = vec![scoped_vector(b"one", 4, (1.0, 0.05), "keep", b"")];
        if hidden { additions.push(scoped_vector(b"two", 6, (1.0, 0.0), "keep", b"")); }
        Staged::new(additions, vec![(b"one".to_vec(), vec![7])]).unwrap()
    };
    let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([b"one".to_vec()]), write: BTreeSet::new() });
    let at = db.cut().basis.position();
    let scoped = scoped_vector_pages(&db, scoped_vector_query(&[b"one", b"two"], staged(true)), at, &scope);
    let reference = scoped_vector_pages(&db, scoped_vector_query(&[b"one"], staged(false)), at, &ScopeFilter::Unrestricted);
    assert_eq!(scoped, reference);
    let ids: Vec<_> = scoped.iter().flat_map(|(rows, _)| rows.iter().map(|(id, _)| id[0])).collect();
    assert_eq!(ids, vec![1, 2, 4]);
    assert_eq!(scoped[0].0[0].1, scoped[0].0[1].1);
    assert!(scoped.iter().all(|(_, served)| served.exact && served.examined == 3));

    apply(&mut db, 3, [
        scoped_vector(b"two", 9, (1.0, 0.0), "keep", b""),
        scoped_vector(b"two", 10, (0.9, 0.0), "drop", b""),
    ].into_iter().map(put_scoped_vector).chain([Mutation::Delete { table: table(), place: b"two".to_vec(), id: vec![8], units: Default::default() }]).collect());
    let later = db.cut().basis.position();
    assert_eq!(scoped_vector_pages(&db, scoped_vector_query(&[b"one", b"two"], staged(true)), later, &scope), scoped);

    let revoked = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::new(), write: BTreeSet::new() });
    let pages = scoped_vector_pages(&db, scoped_vector_query(&[b"one", b"two"], staged(true)), later, &revoked);
    assert_eq!(pages.len(), 1);
    assert!(pages[0].0.is_empty());
    assert_eq!(pages[0].1.examined, 0);
}

#[test]
fn a_sparse_label_nearest_read_falls_back_to_exact_ranking_with_hidden_rows_unobservable() {
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![scoped_vector_table("label")]);
    apply(&mut db, 2, [
        scoped_vector(b"one", 1, (1.0, 0.1), "keep", b"seen"),
        scoped_vector(b"one", 2, (1.0, 0.0), "keep", b"secret"),
        scoped_vector(b"one", 3, (1.0, 0.1), "keep", b"seen"),
        scoped_vector(b"one", 4, (1.0, 0.0), "drop", b"seen"),
        scoped_vector(b"one", 5, (0.0, 1.0), "keep", b"seen"),
    ].into_iter().map(put_scoped_vector).collect());
    let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([b"seen".to_vec()]), write: BTreeSet::new() });
    let query = || scoped_vector_query(&[b"one"], Default::default());
    let at = db.cut().basis.position();
    let pages = scoped_vector_pages(&db, query(), at, &scope);
    use rtdb_typed::{query::VectorRoute, read::ExactFallback};
    assert_eq!(pages.len(), 2);
    assert!(pages.iter().all(|(_, served)| served.route == VectorRoute::Fallback(ExactFallback::ReaderScope)));
    let unrestricted = scoped_vector_pages(&db, query(), at, &ScopeFilter::Unrestricted);
    assert_eq!(unrestricted[0].1.route, VectorRoute::Fallback(ExactFallback::NoActiveRouter));
    let ids: Vec<_> = pages.iter().flat_map(|(rows, _)| rows.iter().map(|(id, _)| id[0])).collect();
    assert_eq!(ids, vec![1, 3, 5]);
    assert!(pages.iter().all(|(_, served)| served.exact && served.examined == 3));

    apply(&mut db, 3, [
        scoped_vector(b"one", 6, (1.0, 0.0), "keep", b"secret"),
        scoped_vector(b"one", 7, (1.0, 0.05), "keep", b"secret"),
        scoped_vector(b"one", 2, (0.0, 1.0), "keep", b"secret"),
    ].into_iter().map(put_scoped_vector).collect());
    assert_eq!(scoped_vector_pages(&db, query(), db.cut().basis.position(), &scope), pages);

    apply(&mut db, 4, vec![put_scoped_vector(scoped_vector(b"one", 3, (1.0, 0.1), "keep", b"secret"))]);
    let revoked = scoped_vector_pages(&db, query(), db.cut().basis.position(), &scope);
    let ids: Vec<_> = revoked.iter().flat_map(|(rows, _)| rows.iter().map(|(id, _)| id[0])).collect();
    assert_eq!(ids, vec![1, 5]);
    assert!(revoked.iter().all(|(_, served)| served.exact && served.examined == 2));
}

#[test]
fn a_place_scoped_text_rank_ignores_unadmitted_places_in_its_corpus_and_page() {
    let body = |id: u8| match id { 1 => "fox", 2 => "fox den", 3 => "owl fox fox", _ => "fox" };
    place_scoped_rank(definition(), |place, id| {
        let Mutation::Put { table, mut row } = put(id, body(id), b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    }, Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 2, after: None });
}

#[test]
fn a_place_scoped_vector_rank_ignores_unadmitted_places_in_its_candidates_and_page() {
    use rtdb_typed::{model::F32, query::Nearness};

    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_vector".into(),
        kind: IndexKind::Vector { column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
    }];
    place_scoped_rank(Mutation::Define(def), |place, id| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        let angle = if place == b"one" { f32::from(id) / 2.0 } else { 0.0 };
        row.columns.insert("vector".into(), Term::Value(Value::Vector(vec![F32(angle.cos()), F32(angle.sin())])));
        Mutation::Put { table, row }
    }, Shape::Vector {
        index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
        project: Projection::All, limit: 2, after: None, within: None,
    });
}

#[test]
fn a_place_scoped_spatial_rank_ignores_unadmitted_places_in_its_candidates_and_page() {
    use rtdb_typed::{model::F64, query::SpatialArea};

    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    }];
    place_scoped_rank(Mutation::Define(def), |place, id| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        let lon = if place == b"one" { f64::from(id) } else { 0.0 };
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
        Mutation::Put { table, row }
    }, Shape::Spatial {
        index: "by_point".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
        project: Projection::All, limit: 2, after: None,
    });
}

#[test]
fn an_approximate_request_answered_exactly_names_its_own_reason() {
    use rtdb_typed::query::Nearness;
    use rtdb_value::scope::ScopeGrant;

    let world = |visibility: &str, hidden: u8| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![scoped_vector_table(visibility)]);
        let hidden = (0..hidden).map(|id| scoped_vector(b"two", 10 + id, (1.0, 0.0), "keep", b"secret"));
        apply(&mut db, 2, std::iter::once(scoped_vector(b"one", 1, (1.0, 0.0), "keep", b"one")).chain(hidden).map(put_scoped_vector).collect());
        db
    };
    let approximate = || scoped_vector_query(&[b"one", b"two"], Default::default());
    let mut exact = approximate();
    let Shape::Vector { near, .. } = &mut exact.shape else { unreachable!() };
    *near = Some(Nearness::Exact);
    let tick = std::time::Instant::now();
    let clock = || tick;
    let reason = |db: &MemoryDatabase, query: Query, scope: &ScopeFilter| {
        let work = complete(db.read(&[query], None, scope, 1 << 20, Timestamp(9), Some(&clock))).unwrap().result.work.remove(0);
        assert_eq!((work.access, work.exact), (read::AccessPath::VectorExact, true));
        work.exact_fallback
    };
    let scoped = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([b"one".to_vec()]), write: BTreeSet::new() });
    for hidden in [1, 24] {
        let (places, labels) = (world(rtdb_typed::model::PLACE, hidden), world("label", hidden));
        assert_eq!(reason(&places, approximate(), &ScopeFilter::Unrestricted), Some(read::ExactFallback::NoActiveRouter));
        assert_eq!(reason(&places, approximate(), &scoped), Some(read::ExactFallback::NoActiveRouter));
        assert_eq!(reason(&labels, approximate(), &scoped), Some(read::ExactFallback::ReaderScope));
        assert_eq!(reason(&labels, exact.clone(), &scoped), None);
    }
}

/// Two worlds differ only in the rows at a place the reader's place label does not admit.
fn place_scoped_rank(definition: Mutation, row: impl Fn(&[u8], u8) -> Mutation, shape: Shape) {
    use rtdb_typed::{model::F64, query::RankedCursor};
    use rtdb_value::scope::ScopeGrant;

    let Mutation::Define(def) = definition else { unreachable!() };
    let governed = Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } };
    let world = |hidden: u8| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![governed.clone(), row(b"one", 1), row(b"one", 2), row(b"one", 3)]);
        apply(&mut db, 2, (0..hidden).map(|id| row(b"two", 10 + id)).collect());
        db
    };
    let (quiet, loud) = (world(1), world(24));
    let selected = |places: &[&[u8]]| Query {
        predicate: Predicate { places: places.iter().map(|place| place.to_vec()).collect(), ..text().predicate },
        shape: shape.clone(), ..text()
    };
    let tick = std::time::Instant::now();
    let clock = || tick;
    type Ranked = (Vec<(Vec<u8>, Vec<u8>, F64)>, Option<RankedCursor>);
    let read = |db: &MemoryDatabase, query: Query, scope: &ScopeFilter| -> (Ranked, read::QueryWork) {
        let mut read = complete(db.read(&[query], None, scope, 1 << 20, Timestamp(3), Some(&clock))).unwrap();
        let (Answer::Ranked(page) | Answer::Nearest { page, .. }) = read.result.answers.remove(0).answer else { panic!("ranked page") };
        let rows = page.rows.into_iter().map(|((row, _), score)| (row.place, row.id, score)).collect();
        ((rows, page.resume), read.result.work.remove(0))
    };
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), write: BTreeSet::new() });
    let both = selected(&[b"one", b"two"]);

    let (quiet_scoped, quiet_work) = read(&quiet, both.clone(), &scoped);
    let (loud_scoped, loud_work) = read(&loud, both.clone(), &scoped);
    assert_eq!(quiet_scoped, loud_scoped);
    assert_eq!((quiet_work.ranked_candidates, quiet_work.rows_examined, quiet_work.index_entries),
        (loud_work.ranked_candidates, loud_work.rows_examined, loud_work.index_entries));
    assert!(quiet_scoped.0.iter().all(|(place, _, _)| place == b"one"));
    assert_eq!(quiet_scoped.0.len(), 2);

    let resume = |cursor: RankedCursor, scope: &ScopeFilter| {
        let mut next = both.clone();
        match &mut next.shape {
            Shape::Text { after, .. } | Shape::Vector { after, .. } | Shape::Spatial { after, .. } => *after = Some(cursor),
            _ => unreachable!(),
        }
        complete(loud.read(&[next], Some(loud.head), scope, 1 << 20, Timestamp(3), None))
    };
    let mut cursor = loud_scoped.1.clone().unwrap();
    let next = resume(cursor.clone(), &scoped).unwrap();
    let (Answer::Ranked(page) | Answer::Nearest { page, .. }) = &next.result.answers[0].answer else { unreachable!() };
    assert_eq!(page.rows.len(), 1);
    assert!(page.resume.is_none());
    let wider = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec(), b"absent".to_vec()].into(), write: BTreeSet::new() });
    assert!(resume(cursor.clone(), &wider).is_err());
    let absent = ScopeFilter::scoped(ScopeGrant { read: [b"absent".to_vec()].into(), write: BTreeSet::new() });
    assert!(read(&loud, both.clone(), &absent).0.0.is_empty());
    assert!(resume(cursor.clone(), &absent).is_err());
    cursor.position.ordinal ^= 1;
    assert!(resume(cursor, &scoped).is_err());

    let (admitted, admitted_work) = read(&loud, selected(&[b"one"]), &ScopeFilter::Unrestricted);
    assert_eq!(loud_scoped.0, admitted.0);
    assert_eq!((loud_work.ranked_candidates, loud_work.rows_examined), (admitted_work.ranked_candidates, admitted_work.rows_examined));

    let admits = |db: &MemoryDatabase, budget| complete(db.read(std::slice::from_ref(&both), None, &scoped, budget, Timestamp(3), None)).is_ok();
    let least = (0..=20).rev().fold(1usize << 20, |budget, bit| {
        let lower = budget - (1 << bit).min(budget);
        if admits(&quiet, lower) { lower } else { budget }
    });
    assert!(admits(&loud, least), "the unadmitted place must not consume the scoped read's admission");

    let (quiet_all, _) = read(&quiet, both.clone(), &ScopeFilter::Unrestricted);
    let (loud_all, _) = read(&loud, both, &ScopeFilter::Unrestricted);
    assert_ne!(quiet_all.0, loud_all.0, "the hidden place would change an unrestricted rank");
}

#[test]
fn a_place_scoped_text_rank_never_opens_an_unadmitted_place_between_admitted_ones() {
    between_places_rank(definition(), |place, id| {
        let Mutation::Put { table, mut row } = put(id, if id % 2 == 0 { "fox fox" } else { "fox den" }, b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    }, Shape::Text { index: "body".into(), query: "fox".into(), project: Projection::All, limit: 3, after: None });
}

#[test]
fn a_place_scoped_vector_rank_never_opens_an_unadmitted_place_between_admitted_ones() {
    use rtdb_typed::{model::F32, query::Nearness};

    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_vector".into(),
        kind: IndexKind::Vector { column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
    }];
    between_places_rank(Mutation::Define(def), |place, id| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        let angle = f32::from(id) / 4.0;
        row.columns.insert("vector".into(), Term::Value(Value::Vector(vec![F32(angle.cos()), F32(angle.sin())])));
        Mutation::Put { table, row }
    }, Shape::Vector {
        index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
        project: Projection::All, limit: 3, after: None, within: None,
    });
}

#[test]
fn a_place_scoped_spatial_rank_never_opens_an_unadmitted_place_between_admitted_ones() {
    use rtdb_typed::{model::F64, query::SpatialArea};

    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    }];
    between_places_rank(Mutation::Define(def), |place, id| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(f64::from(id) / 8.0), lat: F64(0.0) }));
        Mutation::Put { table, row }
    }, Shape::Spatial {
        index: "by_point".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
        project: Projection::All, limit: 3, after: None,
    });
}

/// Two worlds differ only in the rows of a place that sorts between the two places the reader's place label admits.
fn between_places_rank(definition: Mutation, row: impl Fn(&[u8], u8) -> Mutation, shape: Shape) {
    use rtdb_typed::{model::F64, query::RankedCursor};
    use rtdb_value::scope::ScopeGrant;

    let Mutation::Define(def) = definition else { unreachable!() };
    let governed = Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } };
    let world = |hidden: u8| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![governed.clone(), row(b"a", 1), row(b"a", 2), row(b"c", 3), row(b"c", 4)]);
        apply(&mut db, 2, (0..hidden).map(|id| row(b"b", 10 + id)).collect());
        db
    };
    let (quiet, loud) = (world(1), world(48));
    let query = Query {
        predicate: Predicate { places: [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into(), ..text().predicate },
        shape, ..text()
    };
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"a".to_vec(), b"c".to_vec()].into(), write: BTreeSet::new() });
    let tick = std::time::Instant::now();
    let clock = || tick;
    type Ranked = (Vec<(Vec<u8>, Vec<u8>, F64)>, Option<RankedCursor>);
    let read = |db: &MemoryDatabase| -> (Ranked, read::QueryWork) {
        let mut read = complete(db.read(std::slice::from_ref(&query), None, &scoped, 1 << 20, Timestamp(3), Some(&clock))).unwrap();
        let (Answer::Ranked(page) | Answer::Nearest { page, .. }) = read.result.answers.remove(0).answer else { panic!("ranked page") };
        let rows = page.rows.into_iter().map(|((row, _), score)| (row.place, row.id, score)).collect();
        ((rows, page.resume), read.result.work.remove(0))
    };
    let ((quiet_page, quiet_work), (loud_page, loud_work)) = (read(&quiet), read(&loud));
    assert_eq!(quiet_page, loud_page);
    assert_eq!(quiet_page.0.len(), 3);
    assert!(quiet_page.0.iter().all(|(place, _, _)| place != b"b"));
    assert_eq!((quiet_work.ranked_candidates, quiet_work.rows_examined, quiet_work.index_entries),
        (loud_work.ranked_candidates, loud_work.rows_examined, loud_work.index_entries));
    assert_eq!(least_budget(&quiet, &query, &scoped), least_budget(&loud, &query, &scoped),
        "the place between the admitted ones must not consume the scoped read's admission");
}

/// The least admission budget under which `query` answers at `db`.
fn least_budget(db: &MemoryDatabase, query: &Query, scope: &ScopeFilter) -> usize {
    least_budget_of(|budget| complete(db.read(std::slice::from_ref(query), None, scope, budget, Timestamp(3), None)).is_ok())
}

fn least_budget_of(admits: impl Fn(usize) -> bool) -> usize {
    assert!(admits(1 << 22));
    (0..=22).rev().fold(1usize << 22, |budget, bit| {
        let lower = budget - (1 << bit).min(budget);
        if admits(lower) { lower } else { budget }
    })
}

#[test]
fn an_unindexed_count_costs_ranges_and_candidates_at_the_cut() {
    use rtdb_typed::filter::{Column, Compare, Filter};
    use rtdb_typed::optimizer::{Estimate, Reason};
    use rtdb_value::scope::ScopeGrant;

    let text_column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Utf8, nullable: true, backfill: None };
    let def = TableDef {
        table: table(),
        columns: vec![text_column("a"), text_column("b")],
        indexes: ["a", "b"].map(|column| IndexDef {
            name: format!("by_{column}"), kind: IndexKind::Ordered { columns: vec![column.into()] },
        }).to_vec(),
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    let row = |id: u8, a: &str, b: &str| Mutation::Put { table: table(), row: PutRow {
        bound_debits: Default::default(),
        id: vec![id], place: b"one".to_vec(), units: BTreeSet::from([b"unit/subject".to_vec()]),
        valid_from: None, valid_to: None, expires: None,
        columns: BTreeMap::from([("a".into(), Term::Value(Value::Utf8(a.into()))), ("b".into(), Term::Value(Value::Utf8(b.into())))]),
    } };
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let mut rows = vec![Mutation::Define(def.clone())];
    rows.extend((1..=38).map(|id| row(id, "hot", "common")));
    rows.extend([row(39, "hot", "rare"), row(40, "hot", "rare"), row(41, "cold", "common"), row(42, "cold", "common")]);
    apply(&mut db, 1, rows);
    let both = |a: &str, b: &str| Query {
        predicate: Predicate {
            filter: Some(Filter::And(["a", "b"].into_iter().zip([a, b]).map(|(column, value)| Filter::Compare {
                column: Column::Field(column.into()), op: Compare::Eq, value: Value::Utf8(value.into()),
            }).collect())),
            ..text().predicate
        },
        shape: Shape::Count, ..text()
    };
    let tick = std::time::Instant::now();
    let clock = || tick;
    let read = |db: &MemoryDatabase, scope: &ScopeFilter| {
        let queries = [both("hot", "rare"), both("cold", "common")];
        let read = complete(db.read(&queries, None, scope, 1 << 20, Timestamp(3), Some(&clock))).unwrap();
        read.result.answers.iter().map(|answer| answer.answer.clone()).zip(read.result.work.iter().map(|work| {
            if matches!(scope, ScopeFilter::Unrestricted) {
                assert_eq!(work.choice.map(|choice| (choice.estimate, choice.reason)), Some((Estimate::Exact(2), Reason::LeastCost)));
            } else {
                assert_eq!(work.choice, None);
            }
            (work.index.clone(), work.rows_examined)
        })).collect::<Vec<_>>()
    };
    assert_eq!(read(&db, &ScopeFilter::Unrestricted), vec![
        (Answer::Count(2), (Some("by_b".to_owned()), 2)),
        (Answer::Count(2), (Some("by_a".to_owned()), 2)),
    ]);

    let choice = |db: &MemoryDatabase, query: Query, at| {
        let read = complete(db.read(&[query], at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(3), Some(&clock))).unwrap();
        (read.result.answers[0].answer.clone(), read.result.work[0].index.clone().unwrap())
    };
    let mut correlated = both("cold", "rare");
    let Some(Filter::And(terms)) = &mut correlated.predicate.filter else { unreachable!() };
    terms[0] = Filter::In { column: Column::Field("a".into()), values: vec![Value::Utf8("cold".into()), Value::Utf8("absent".into())] };
    assert_eq!(choice(&db, correlated, None), (Answer::Count(0), "by_b".into()));
    // Two entries across 42 ranges cost more than 40 entries in one range.
    let mut scattered = both("cold", "common");
    let Some(Filter::And(terms)) = &mut scattered.predicate.filter else { unreachable!() };
    let mut values = vec![Value::Utf8("cold".into())];
    values.extend((0..41).map(|id| Value::Utf8(format!("absent-{id}"))));
    terms[0] = Filter::In { column: Column::Field("a".into()), values };
    let report = complete(db.read(std::slice::from_ref(&scattered), None, &ScopeFilter::Unrestricted,
        1 << 20, Timestamp(3), Some(&clock))).unwrap();
    assert_eq!(report.result.answers[0].answer, Answer::Count(2));
    assert_eq!(report.result.work[0].index.as_deref(), Some("by_b"));
    let chosen = report.result.work[0].choice.expect("an unrestricted costed seek records its choice");
    assert_eq!((chosen.estimate, chosen.reason, chosen.costed, chosen.uncosted), (Estimate::Exact(40), Reason::LeastCost, 2, 0));

    let mut whole = both("cold", "common");
    whole.predicate.places.clear();
    let report = complete(db.read(&[scattered, whole], None, &ScopeFilter::Unrestricted,
        1 << 20, Timestamp(3), Some(&clock))).unwrap();
    assert!(report.result.answers.iter().all(|answer| answer.answer == Answer::Count(2)));
    assert!(report.result.work.iter().all(|work| work.index.is_none() && work.choice.is_none()));

    let mut empty = both("absent", "common");
    let Some(Filter::And(terms)) = &mut empty.predicate.filter else { unreachable!() };
    terms.push(Filter::Compare { column: Column::Field("b".into()), op: Compare::Eq, value: Value::Utf8("rare".into()) });
    assert_eq!(choice(&db, empty, None), (Answer::Count(0), "by_b".into()));

    let mut staged = both("absent", "common");
    staged.staged = rtdb_typed::query::Staged::new(vec![Row {
        id: vec![43], place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: None,
        units: BTreeSet::from([b"unit/draft".to_vec()]),
        columns: BTreeMap::from([("a".into(), Value::Utf8("absent".into())), ("b".into(), Value::Utf8("common".into()))]),
    }], Vec::new()).unwrap();
    let report = complete(db.read(std::slice::from_ref(&staged), None, &ScopeFilter::Unrestricted,
        1 << 20, Timestamp(3), Some(&clock))).unwrap();
    assert_eq!(report.result.work[0].choice.map(|choice| (choice.estimate, choice.reason)), Some((Estimate::Exact(0), Reason::CompleteZero)));
    assert_eq!(choice(&db, staged, None), (Answer::Count(1), "by_a".into()));

    let before = db.cut().basis.position();
    apply(&mut db, 2, (1..=38).map(|id| row(id, "cold", "rare")).collect());
    assert_eq!(choice(&db, both("hot", "rare"), None), (Answer::Count(2), "by_a".into()));
    assert_eq!(choice(&db, both("hot", "rare"), Some(before)), (Answer::Count(2), "by_b".into()));

    // Costing never refuses or changes the answer: at the least admission, a refused alternative is released and the
    // incumbent executes. Both answers equal the unconstrained one.
    let tight = both("cold", "common");
    let least = least_budget(&db, &tight, &ScopeFilter::Unrestricted);
    for budget in [least, 1 << 22] {
        let report = complete(db.read(std::slice::from_ref(&tight), None, &ScopeFilter::Unrestricted, budget,
            Timestamp(3), Some(&clock))).unwrap();
        assert_eq!(report.result.answers[0].answer, Answer::Count(2));
        let chosen = report.result.work[0].choice.expect("an unrestricted costed seek records its choice");
        assert_eq!(chosen.costed + chosen.uncosted, 2);
    }

    // A scoped reader's counts could include rows it cannot see, so it keeps the static choice.
    let mut governed = MemoryDatabase::create([1; 16], [9; 32]);
    let mut def = def;
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
    let mut rows = vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }];
    rows.extend((1..=38).map(|id| row(id, "hot", "common")));
    rows.extend([row(39, "hot", "rare"), row(40, "hot", "rare"), row(41, "cold", "common"), row(42, "cold", "common")]);
    for op in &mut rows {
        if let Mutation::Put { row, .. } = op { row.columns.insert("label".into(), Term::Value(Value::Binary(b"y".to_vec()))); }
    }
    apply(&mut governed, 1, rows);
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"x".to_vec()].into(), write: BTreeSet::new() });
    assert!(read(&governed, &scoped).iter().all(|(answer, (index, _))| *answer == Answer::Count(0) && index.as_deref() == Some("by_a")));
}

/// A database written before a put needed a label can hold a row without one.
#[test]
fn a_row_stored_without_a_label_is_hidden_from_scopes_and_can_be_deleted_and_erased() {
    use rtdb_value::scope::ScopeGrant;

    let count = |db: &MemoryDatabase, scope: &ScopeFilter| {
        let query = Query { shape: Shape::Count, ..text() };
        complete(db.read(&[query], None, scope, 1 << 20, Timestamp(9), None)).unwrap().result.answers[0].answer.clone()
    };
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"team".to_vec()].into(), ..Default::default() });
    let delete = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() };
    for removal in [delete, erase_unit(b"unit/ada")] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
        def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
        let Mutation::Put { table: named, mut row } = put(2, "fox", b"unit/bob") else { panic!("a put") };
        row.columns.insert("label".into(), Term::Value(Value::Binary(b"team".to_vec())));
        apply(&mut db, 1, vec![Mutation::Define(def), put(1, "fox", b"unit/ada"), Mutation::Put { table: named, row }]);
        let stored = Arc::make_mut(&mut db.state).tables.get_mut(&table()).unwrap();
        Arc::make_mut(stored).visibility = Some(ScopeTagColumn { column: "label".into() });
        let head = db.head;
        Arc::make_mut(db.history.get_mut(&head).unwrap()).state = Arc::clone(&db.state);

        assert_eq!((count(&db, &ScopeFilter::Unrestricted), count(&db, &scoped)), (Answer::Count(2), Answer::Count(1)));
        apply(&mut db, 2, vec![removal]);
        assert_eq!((count(&db, &ScopeFilter::Unrestricted), count(&db, &scoped)), (Answer::Count(1), Answer::Count(1)));
    }
}

#[test]
fn a_column_label_count_holds_only_its_admitted_label_ranges() {
    use rtdb_value::scope::ScopeGrant;

    let def = TableDef {
        table: table(),
        columns: vec![
            ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
            ColumnDef { name: "kind".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_label".into(), kind: IndexKind::Ordered { columns: vec!["label".into(), "kind".into()] } }],
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    let governed = Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } };
    let row = |label: &[u8], id: u8| Mutation::Put { table: table(), row: PutRow {
        bound_debits: Default::default(),
        id: vec![id], place: b"one".to_vec(), units: BTreeSet::from([b"unit/subject".to_vec()]),
        valid_from: None, valid_to: None, expires: None,
        columns: BTreeMap::from([
            ("label".into(), Term::Value(Value::Binary(label.to_vec()))),
            ("kind".into(), Term::Value(Value::Utf8(format!("kind-{id}")))),
        ]),
    } };
    let world = |hidden: u8| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![governed.clone(), row(b"a", 1), row(b"a", 2), row(b"c", 3)]);
        apply(&mut db, 2, (0..hidden).map(|id| row(b"b", 10 + id)).collect());
        db
    };
    let (quiet, loud) = (world(1), world(64));
    let query = Query { shape: Shape::Count, ..text() };
    let scoped = ScopeFilter::scoped(ScopeGrant { read: [b"a".to_vec(), b"c".to_vec()].into(), write: BTreeSet::new() });
    let count = |db: &MemoryDatabase| {
        let read = complete(db.read(std::slice::from_ref(&query), None, &scoped, 1 << 20, Timestamp(3), None)).unwrap();
        let typed = &read.result.answers[0];
        assert!(typed.section_footprint.as_ref().is_some_and(|footprint| footprint.derived.is_some()), "an ordered count");
        typed.answer.clone()
    };
    assert_eq!(count(&quiet), Answer::Count(3));
    assert_eq!(count(&loud), Answer::Count(3));
    assert_eq!(least_budget(&quiet, &query, &scoped), least_budget(&loud, &query, &scoped),
        "an unadmitted label between two admitted ones must not consume the scoped count's admission");
}

#[test]
fn ordered_section_guards_track_each_page_at_its_captured_cursor() {
    use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let indexed = |number: usize, body| {
        let Mutation::Put { table, mut row } = put(1, body, b"unit/subject") else { unreachable!() };
        row.id = u32::try_from(number).unwrap().to_be_bytes().to_vec();
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64(i64::try_from(number).unwrap())));
        Mutation::Put { table, row }
    };
    let stop = read::SECTION_PAGE_WORK;
    for (batch, start) in (0..stop).step_by(64).enumerate() {
        let rows = (start..(start + 64).min(stop)).map(|n| indexed(n, "skip")).collect();
        apply(&mut db, u8::try_from(batch + 2).unwrap(), rows);
    }
    let mut query = Query {
        shape: Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Field("ordinal".into()), descending: false }],
            limit: 1, after: None,
        },
        ..text()
    };
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("keep".into()),
    });
    let drained = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted,
        1 << 26, Timestamp(79), None)).unwrap();
    assert!(matches!(&drained.result.answers[0].answer, Answer::Rows { rows, resume: None } if rows.is_empty()));
    apply(&mut db, 80, vec![indexed(stop, "keep")]);
    let at = db.cut().basis.position();
    let read = |db: &MemoryDatabase, query| complete(db.read(&[query], Some(at), &ScopeFilter::Unrestricted, 1 << 26, Timestamp(90), None)).unwrap();
    let first = read(&db, query.clone());
    let Answer::SectionRows { rows, resume } = &first.result.answers[0].answer else { panic!("expected a section page") };
    assert!(rows.is_empty());
    query.section_after = Some(resume.clone());
    let first_seal = first.recorded_answers.into_iter().next().flatten().unwrap();
    let second = read(&db, query);
    let Answer::Rows { rows, resume: None } = &second.result.answers[0].answer else { panic!("expected a complete continuation") };
    let key = u32::try_from(stop).unwrap().to_be_bytes().to_vec();
    assert_eq!(rows[0].0.id, key);
    let second_seal = second.recorded_answers.into_iter().next().flatten().unwrap();
    let judge = |db: &mut MemoryDatabase, time, sealed: AnswerObservation| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 91, vec![indexed(stop, "keep")]);
    assert!(matches!(judge(&mut db, 92, first_seal.clone()), Ok(Evidence::Validated { .. })));
    assert!(matches!(judge(&mut db, 93, second_seal.clone()), Ok(Evidence::Validated { .. })));
    apply(&mut db, 94, vec![indexed(stop, "skip")]);
    assert!(matches!(judge(&mut db, 95, first_seal.clone()), Ok(Evidence::Validated { .. })));
    assert!(matches!(judge(&mut db, 96, second_seal), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    apply(&mut db, 97, vec![indexed(0, "keep")]);
    assert!(matches!(judge(&mut db, 98, first_seal), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn answer_guards_require_a_signed_membership_dependency() {
    use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};

    let mut query = Query { shape: Shape::Count, ..text() };
    assert!(RecordedAnswer::can_record(&query));
    query.predicate.places.clear();
    query.predicate.families.insert(b"one".to_vec());
    query.predicate.filter = Some(Filter::PlaceSet {
        membership: IndexedMembership {
            registry: MembershipRegistry {
                table: table(), index: "membership".into(), place: b"registry".to_vec(),
                valid: None, member_column: "member".into(),
            },
            selector: MembershipSelector::Group(Vec::new()),
        },
        residual: None,
    });
    let Mutation::Define(def) = definition() else { unreachable!() };
    let answer = read::TypedAnswer {
        def: def.into(), visibility_column: None, uncovered_fields: BTreeSet::new(), answer: Answer::Count(0), section_footprint: None, series_digest: None, row_erasure: None, count_contributors: None, row_system_from: None,
    };
    let db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    let cut = db.cut();
    let erased = BTreeSet::new();
    let source = source::MemorySections::new(&db, cut, &scope, &db.state, &db.state.carries, &erased);
    let mut budget = source::Budget::new(usize::MAX);
    assert!(complete(RecordedAnswer::record(&source, &mut budget, &BTreeMap::new(), cut, 0, &scope, &query, &answer))
        .unwrap().is_none());
}

#[test]
fn a_refused_second_recipe_leaves_no_unissued_first_handle() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let count = Query { shape: Shape::Count, ..text() };
    let mut oversized = count.clone();
    oversized.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq,
        value: Value::Utf8("x".repeat(AnswerRecipeToken::MAX_BYTES)),
    });
    let refusal = complete(db.read(&[count, oversized], None, &ScopeFilter::Unrestricted, 1 << 26, Timestamp(2), None))
        .err().unwrap();
    assert_eq!(refusal.reason.kind, AnswerReadToken::invalid().kind);
    assert!(db.answers.lock().unwrap().is_empty());
}

#[test]
fn journaled_observations_require_the_issuing_head_and_an_intact_record() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let mut recovered = db.fork_snapshot();
    let count = Query { shape: Shape::Count, ..text() };
    let (page, batch) = complete(db.stage_journal_read(
        &[count], None, &ScopeFilter::Unrestricted, 1 << 26, ReadOptions::default(), Timestamp(2), None,
    )).unwrap();
    assert!(db.answers.lock().unwrap().is_empty());
    let record = batch.unwrap();
    let mut torn = record.clone();
    torn[0] ^= 1;
    assert!(recovered.restore_journal_answers(&torn).is_err());
    assert!(recovered.answers.lock().unwrap().is_empty());
    recovered.restore_journal_answers(&record).unwrap();
    let guard = page.recorded_answers.into_iter().next().flatten().unwrap();
    let sealed = TokenSealer::new(recovered.id).open::<AnswerReadToken>(0, &recovered.key, GuardToken::open(&guard.sealed).unwrap()).unwrap();
    assert!(recovered.answers.lock().unwrap().contains_key(&AnswerHandle::from_bytes(&sealed).unwrap()));
    apply(&mut recovered, 2, vec![put(1, "one", b"unit/one")]);
    assert!(recovered.restore_journal_answers(&record).is_err());
}

#[test]
fn exhausted_pages_share_repeated_observations_and_preserve_both_tokens() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "one", b"unit/one"), put(2, "two", b"unit/two")]);
    let page = |after, witness| {
        let query = Query { shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after, include_system_from: false }, ..text() };
        complete(db.read_with_options(
            &[query], None, &ScopeFilter::Unrestricted, 1 << 20,
            ReadOptions { witness, ..Default::default() }, Timestamp(2), None,
        )).unwrap()
    };
    let first = page(None, AnswerWitness::Recorded);
    let Answer::Rows { resume: Some(next), .. } = &first.result.answers[0].answer else { panic!("first page") };
    let initial = db.answers.lock().unwrap().clone();
    assert_eq!(initial.len(), 1);
    for _ in 0..3 {
        let last = page(Some(next.clone()), AnswerWitness::Inline);
        assert!(matches!(&last.result.answers[0].answer, Answer::Rows { resume: None, .. }));
        assert!(last.recorded_answers.is_empty());
        assert!(Arc::ptr_eq(&initial.0, &db.answers.lock().unwrap().0));
    }
    let last = page(Some(next.clone()), AnswerWitness::Recorded);
    let both = db.answers.lock().unwrap().clone();
    assert_eq!(both.len(), 2);
    let (handle, held) = initial.first_key_value().unwrap();
    assert!(Arc::ptr_eq(held, &both[handle]));
    assert_eq!(page(Some(next.clone()), AnswerWitness::Recorded).recorded_answers, last.recorded_answers);
    assert!(Arc::ptr_eq(&both.0, &db.answers.lock().unwrap().0));
    let restored = MemoryDatabase::from_snapshot_bytes(db.key, &db.export_snapshot_bytes().unwrap()).unwrap();
    for read in [&first, &last] {
        let observation = read.recorded_answers[0].as_ref().unwrap();
        for source in [&db, &restored] {
            source.open_recorded_answer(&observation.sealed, &observation.recipe, &BTreeSet::new()).unwrap();
        }
    }
}

#[test]
fn omitting_recorded_answers_skips_custody_and_preserves_rows_and_witnesses() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"fixture/primary")]);
    let queries = [Query { shape: Shape::Count, ..text() }, text()];
    let scope = ScopeFilter::Unrestricted;
    let omitted = complete(db.read_with_options(
        &queries, None, &scope, 1 << 20, ReadOptions { witness: AnswerWitness::Inline, ..Default::default() }, Timestamp(3), None,
    )).unwrap();
    assert!(omitted.recorded_answers.is_empty() && omitted.fuse_records.is_empty());
    assert!(db.answers.lock().unwrap().is_empty());
    let recorded = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(3), None)).unwrap();
    assert!(recorded.recorded_answers[0].is_some());
    assert!(!db.answers.lock().unwrap().is_empty());
    assert_eq!(omitted.cut, recorded.cut);
    assert_eq!(omitted.result.answers, recorded.result.answers);
    assert_eq!(omitted.witnesses, recorded.witnesses);
}

#[test]
fn an_unwitnessed_read_answers_every_kind_without_a_witness() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "hash".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    def.indexes.push(IndexDef { name: "by_hash".into(), kind: IndexKind::Ordered { columns: vec!["hash".into()] } });
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table, mut row } = put(1, "fox", b"fixture/primary") else { unreachable!() };
    row.columns.insert("hash".into(), Term::Value(Value::Binary(vec![250])));
    apply(&mut db, 2, vec![Mutation::Put { table, row }]);
    let read = |query: &Query, witness| complete(db.read_with_options(
        std::slice::from_ref(query), None, &ScopeFilter::Unrestricted, 1 << 20,
        ReadOptions { witness, ..Default::default() }, Timestamp(3), None,
    )).unwrap();
    for query in [
        text(),
        Query { shape: Shape::Count, ..text() },
        Query { shape: Shape::CompleteCount, ..text() },
        Query { shape: Shape::PrimaryRows {
            project: Projection::All, limit: 1, after: None, include_system_from: false,
        }, ..text() },
        Query { shape: Shape::EmptyRange { index: "by_hash".into(), after: Version(1), lower: vec![100], upper: vec![200] }, ..text() },
    ] {
        let bare = read(&query, AnswerWitness::Unasked);
        assert_eq!(bare.result.answers, read(&query, AnswerWitness::Inline).result.answers);
        assert_eq!(bare.witnesses, vec![None]);
        assert!(bare.recorded_answers.is_empty() && bare.fuse_records.is_empty());
    }
    assert!(db.answers.lock().unwrap().is_empty());
}

#[test]
fn held_count_redemption_binds_scope_recipe_and_only_committed_occurrences() {
    use rtdb_typed::count_contributors::Request;
    use rtdb_typed::query::Staged;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(def) = definition() else { unreachable!() };
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut db, 2, vec![put(1, "release", b"unit/subject"), put(2, "replaced", b"superseded"), census_put(b"other", 3, b"unit/secret")]);
    let staged = Staged::new(vec![Row {
        id: vec![2], place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: None,
        units: BTreeSet::from([b"unit/draft".to_vec()]),
        columns: BTreeMap::from([("body".into(), Value::Utf8("staged release".into()))]),
    }], Vec::new()).unwrap();
    let mut query = Query { shape: Shape::Count, staged, ..text() };
    query.predicate.places.insert(b"other".to_vec());
    let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([b"one".to_vec()]), write: BTreeSet::new() });
    let at = db.cut().basis.position();
    let read = |db: &MemoryDatabase, query, cut, scope: &ScopeFilter| {
        complete(db.read(&[query], Some(cut), scope, 1 << 20, Timestamp(4), None))
    };
    let observed = read(&db, query.clone(), at, &scope).unwrap();
    assert_eq!(observed.result.answers[0].answer, Answer::Count(2));
    assert!(observed.result.answers[0].count_contributors.is_none());
    let held = observed.recorded_answers.into_iter().next().flatten().unwrap();
    query.shape = Shape::CountContributors(Request {
        handle: held.sealed, answer_recipe: held.recipe, columns: BTreeSet::from(["body".into()]), after: None,
    });
    for (batch, cut) in [(vec![query.clone()], None), (vec![query.clone(), text()], Some(at))] {
        let Err(refusal) = complete(db.read(&batch, cut, &scope, 1 << 20, Timestamp(4), None)) else { panic!() };
        assert_eq!(refusal.reason, AnswerReadToken::invalid());
    }
    let page = read(&db, query.clone(), at, &scope).unwrap().result.answers.remove(0).count_contributors.unwrap();
    assert_eq!(page.next, None);
    let [retained, staged] = page.contributors.as_slice() else { panic!("two contributors") };
    assert_eq!(retained.label.as_deref(), Some(b"one".as_slice()));
    assert_eq!(retained.units, BTreeSet::from([b"unit/subject".to_vec()]));
    assert_eq!(retained.columns["body"], Value::Utf8("release".into()));
    assert_eq!(retained.occurrence.as_ref().unwrap().position, at);
    assert_eq!(staged.units, BTreeSet::from([b"unit/draft".to_vec()]));
    assert!(staged.occurrence.is_none());
    assert!(read(&db, query.clone(), at, &ScopeFilter::Unrestricted).is_err());
    assert!(read(&db, query.clone(), at - 1, &scope).is_err());
    let mut tampered = query.clone();
    let Shape::CountContributors(request) = &mut tampered.shape else { unreachable!() };
    *request.answer_recipe.last_mut().unwrap() ^= 1;
    assert!(read(&db, tampered, at, &scope).is_err());

    let erase = |unit: &[u8]| Mutation::Erase(EraseUnits {
        units: [unit.to_vec()].into(), permit: [1; 32], hold: None,
        requested_at: None,
    });
    apply(&mut db, 3, vec![erase(b"unit/secret")]);
    assert!(read(&db, query.clone(), at, &scope).is_ok());
    apply(&mut db, 4, vec![erase(b"unit/subject")]);
    assert!(read(&db, query.clone(), at, &scope).is_err());
    db.reclaim(db.cut().basis.version()).unwrap();
    assert!(read(&db, query, at, &scope).is_err());
}

#[test]
fn complete_count_combines_section_fragments_and_witnesses_the_last_contributor() {
    use rtdb_typed::count_contributors::{PAGE_OCCURRENCES, Position};
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_ordinal_body".into(),
        kind: IndexKind::Ordered { columns: vec!["ordinal".into(), "body".into()] },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let indexed = |number: usize, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(1, "selected", unit) else { unreachable!() };
        row.id = u32::try_from(number).unwrap().to_be_bytes().to_vec();
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64(number as i64)));
        Mutation::Put { table, row }
    };
    let limit = read::SECTION_PAGE_WORK;
    for (batch, start) in (0..=limit).step_by(64).enumerate() {
        apply(&mut db, u8::try_from(batch + 2).unwrap(), (start..(start + 64).min(limit + 1))
            .map(|number| indexed(number, b"unit/unit")).collect());
    }
    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("selected".into()),
    });
    let scope = ScopeFilter::Unrestricted;
    let read = |db: &MemoryDatabase, query| complete(db.read(&[query], None, &scope, 1 << 26, Timestamp(90), None)).unwrap();
    let redeem = |mut query: Query, held: &AnswerObservation, after: Option<Position>| {
        query.shape = Shape::CountContributors(rtdb_typed::count_contributors::Request {
            handle: held.sealed.clone(), answer_recipe: held.recipe.clone(), columns: BTreeSet::from(["body".into()]), after,
        });
        complete(db.read(&[query], Some(db.cut().basis.position()), &scope, 1 << 26, Timestamp(90), None))
            .map(|mut read| read.result.answers.remove(0).count_contributors.unwrap())
    };
    let project = |query: Query, held: &AnswerObservation, after| redeem(query, held, after).unwrap();
    let drain = |query: Query, held: &AnswerObservation| {
        let mut drained = Vec::new();
        let mut after = None;
        loop {
            let page = project(query.clone(), held, after);
            assert!(!page.contributors.is_empty() && page.contributors.len() <= PAGE_OCCURRENCES);
            drained.extend(page.contributors);
            let Some(next) = page.next else { return drained };
            assert_eq!(next.delivered, drained.len() as u64);
            after = Some(next);
        }
    };
    let ids = |range: std::ops::Range<usize>| range.map(|number| (number as u32).to_be_bytes().to_vec()).collect::<Vec<_>>();
    let fragment = read(&db, query.clone());
    let Answer::SectionAggregate { fragment: AggregateFragment::Count(count), resume: Some(resume) } = &fragment.result.answers[0].answer
        else { panic!("expected a Count fragment") };
    assert_eq!(*count, limit as u64);
    let held = fragment.recorded_answers[0].as_ref().unwrap();
    let first = project(query.clone(), held, None);
    assert_eq!(first.contributors.len(), PAGE_OCCURRENCES);
    let resumed = first.next.clone().unwrap();
    let boundary = first.contributors.last().unwrap();
    assert_eq!(resumed, Position {
        key: rtdb_value::place::row_key(&boundary.place, &boundary.id), valid_from: boundary.valid.from, delivered: PAGE_OCCURRENCES as u64,
    });
    let whole = drain(query.clone(), held);
    assert_eq!(whole.iter().map(|contributor| contributor.id.clone()).collect::<Vec<_>>(), ids(0..limit));
    assert_eq!(whole[..PAGE_OCCURRENCES], first.contributors[..]);
    // A cursor must name a delivered contributor short of the count.
    for delivered in [0, limit as u64] {
        assert!(redeem(query.clone(), held, Some(Position { delivered, ..resumed.clone() })).is_err());
    }
    // A cursor that skips contributors cannot complete the held count.
    let skipped = Position { delivered: 1, ..resumed.clone() };
    let mut after = Some(skipped);
    let refused = loop {
        match redeem(query.clone(), held, after) {
            Ok(page) => after = Some(page.next.expect("a page short of the count names its successor")),
            Err(refusal) => break refusal,
        }
    };
    assert_eq!(refused.reason, AnswerReadToken::invalid());

    let continuation = Query { section_after: Some(resume.clone()), ..query.clone() };
    let final_fragment = read(&db, continuation.clone());
    let last = project(continuation, final_fragment.recorded_answers[0].as_ref().unwrap(), None);
    assert_eq!(last.contributors.len(), 1);
    assert_eq!(last.contributors[0].id, (limit as u32).to_be_bytes());
    assert_eq!(last.next, None);
    query.shape = Shape::CompleteCount;
    let merged = read(&db, query.clone());
    assert_eq!(merged.result.answers[0].answer, Answer::Count(limit as u64 + 1));
    let merged_held = merged.recorded_answers[0].as_ref().unwrap();
    let across = project(query.clone(), merged_held, Some(resumed));
    assert_eq!(across.contributors[0].id, (PAGE_OCCURRENCES as u32).to_be_bytes());
    let merged_whole = drain(query, merged_held);
    assert_eq!(merged_whole[..limit], whole[..]);
    assert_eq!(merged_whole[limit], last.contributors[0]);
    let registration = db.register_positioned_witness(merged.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    apply(&mut db, 91, vec![indexed(limit, b"replacement")]);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(91)).unwrap(), Some(db.cut().basis.version()));
}

#[test]
fn complete_groups_redeem_a_value_witness_beyond_the_inline_cap() {
    use rtdb_typed::query::Measure;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let indexed = |number: usize, subject: &[u8], place: &[u8]| {
        let Mutation::Put { table, mut row } = put(1, "selected", subject) else { unreachable!() };
        row.id = u32::try_from(number).unwrap().to_be_bytes().to_vec();
        row.place = place.to_vec();
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64(number as i64)));
        Mutation::Put { table, row }
    };
    let limit = read::SECTION_PAGE_WORK;
    for (batch, start) in (0..=limit).step_by(64).enumerate() {
        let rows = (start..(start + 64).min(limit + 1)).map(|number| indexed(number, b"unit/unit", b"one"));
        apply(&mut db, u8::try_from(batch + 2).unwrap(), rows.collect());
    }
    let query = Query { shape: Shape::CompleteGroups { group_by: vec!["ordinal".into()], measures: vec![Measure::Count] }, ..text() };
    let scope = ScopeFilter::Unrestricted;
    let read = complete(db.read(&[query], None, &scope, 1 << 26, Timestamp(90), None)).unwrap();
    let Answer::Groups(groups) = &read.result.answers[0].answer else { panic!("expected complete groups") };
    assert_eq!(groups.len(), limit + 1);
    assert_eq!(groups.last().unwrap().key, [Value::Int64(limit as i64)]);
    assert!(read.witnesses[0].is_none());
    let held = read.recorded_answers[0].as_ref().unwrap();
    assert!(db.register_held_witness(&held.sealed, None, &scope, true).is_err());
    let registration = db.register_held_witness(&held.sealed, Some(&held.recipe), &scope, true).unwrap();
    assert!(registration.0.evidence.footprint().summary_section().is_some());
    apply(&mut db, 91, vec![indexed(limit, b"unit/unit", b"outside")]);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(91)).unwrap(), None);
    apply(&mut db, 92, vec![indexed(limit, b"replacement", b"one")]);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(92)).unwrap(), Some(db.cut().basis.version()));
    drop(registration);
    let mut damaged = held.recipe.clone();
    damaged.pop();
    assert!(db.register_held_witness(&held.sealed, Some(&damaged), &scope, true).is_err());
    let reopened = db.register_held_witness(&held.sealed, Some(&held.recipe), &scope, true).unwrap();
    let first_change = db.cut().basis.version();
    apply(&mut db, 93, vec![indexed(limit, b"unit/unit", b"one")]);
    assert_eq!(db.witness_changes(&reopened, &scope, Timestamp(93)).unwrap(), Some(first_change));
}

#[test]
fn aggregate_answer_guards_replay_signed_prefix_pages_and_their_continuations() {
    use rtdb_typed::query::{Measure, MeasureFragment};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let id = |number: usize| (number as u32).to_be_bytes().to_vec();
    let indexed = |number: usize, body| {
        let Mutation::Put { table, mut row } = put(1, body, b"unit/subject") else { unreachable!() };
        row.id = id(number);
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64(number as i64)));
        Mutation::Put { table, row }
    };
    let stop = read::SECTION_PAGE_WORK;
    for (batch, start) in (0..stop + 2).step_by(64).enumerate() {
        let rows = (start..(start + 64).min(stop + 2)).map(|n| indexed(n, "original")).collect();
        apply(&mut db, u8::try_from(batch + 2).unwrap(), rows);
    }
    let at = db.cut().basis.position();
    let mut query = Query {
        shape: Shape::Aggregate { group_by: vec!["ordinal".into()], measures: vec![Measure::Sum("ordinal".into())] },
        ..text()
    };
    let at_cut = |query| complete(db.read(&[query], Some(at), &ScopeFilter::Unrestricted, 1 << 26, Timestamp(90), None)).unwrap();
    let first = at_cut(query.clone());
    let Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), resume: Some(resume) } = &first.result.answers[0].answer
        else { panic!("expected a partial aggregate page"); };
    assert_eq!(groups.len(), stop);
    query.section_after = Some(resume.clone());
    let continued = at_cut(query);
    let Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), resume: None } = &continued.result.answers[0].answer
        else { panic!("expected the final aggregate fragment"); };
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].measures, [MeasureFragment::IntegerSum(stop as i128)]);
    let first = first.recorded_answers.into_iter().next().flatten().unwrap();
    let continued = continued.recorded_answers.into_iter().next().flatten().unwrap();
    let judge = |db: &mut MemoryDatabase, time, observed: &AnswerObservation| {
        db.submit(&Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![observed.clone().guard()], ops: Vec::new(), alternative: None, within: None,
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 91, vec![indexed(1, "replacement"), indexed(stop + 1, "replacement")]);
    assert!(matches!(judge(&mut db, 92, &first), Ok(Evidence::Validated { .. })));
    assert!(matches!(judge(&mut db, 93, &continued), Ok(Evidence::Validated { .. })));
    let Mutation::Put { table, mut row } = indexed(stop + 1, "replacement") else { unreachable!() };
    row.columns.insert("ordinal".into(), Term::Value(Value::Int64((stop + 2) as i64)));
    apply(&mut db, 94, vec![Mutation::Put { table, row }]);
    assert!(matches!(judge(&mut db, 95, &continued), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    assert!(matches!(judge(&mut db, 96, &first), Ok(Evidence::Validated { .. })));
}

#[test]
fn an_aggregate_page_depends_on_the_entry_it_leaves_behind_a_bound() {
    use rtdb_typed::{filter::{Column, Compare, Filter}, query::Measure};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "ordinal".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "by_ordinal".into(), kind: IndexKind::Ordered { columns: vec!["ordinal".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let place = |number: usize| (number as u32).to_be_bytes().to_vec();
    let indexed = |number: usize, ordinal: i64| {
        let Mutation::Put { table, mut row } = put(1, "row", b"unit/subject") else { unreachable!() };
        (row.id, row.place) = (place(number), place(number));
        row.columns.insert("ordinal".into(), Term::Value(Value::Int64(ordinal)));
        Mutation::Put { table, row }
    };
    // Each place holds one row above the bound, so the page leaves the last place only.
    let stop = read::SECTION_PAGE_WORK;
    for (batch, start) in (0..=stop).step_by(64).enumerate() {
        let rows = (start..(start + 64).min(stop + 1)).map(|number| indexed(number, 9)).collect();
        apply(&mut db, u8::try_from(batch + 2).unwrap(), rows);
    }
    let query = Query {
        predicate: Predicate {
            places: (0..=stop).map(place).collect(),
            filter: Some(Filter::Compare { column: Column::Field("ordinal".into()), op: Compare::Ge, value: Value::Int64(5) }),
            ..text().predicate
        },
        shape: Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count] },
        ..text()
    };
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 26, Timestamp(90), None)).unwrap();
    assert!(matches!(&read.result.answers[0].answer, Answer::SectionAggregate { resume: Some(_), .. }));
    let first = read.recorded_answers.into_iter().next().flatten().unwrap();
    // The row falls below the bound, and nothing is left behind the page.
    apply(&mut db, 91, vec![indexed(stop, 1)]);
    let judged = db.submit(&Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(92),
        guards: vec![first.guard()], ops: Vec::new(), alternative: None, within: None,
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(92));
    assert!(matches!(judged, Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn an_off_page_document_displaces_the_shared_fusion_winner() {
    use rtdb_typed::{model::F64, query::{FuseComponent, FuseRank}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox oak oak oak", b"unit/one"), put(2, "fox", b"unit/two")]);
    let mut query = text();
    let component = FuseComponent {
        project: Projection::All, predicate: query.predicate.clone(),
        rank: FuseRank::Text { index: "body".into(), query: "fox".into() },
        weight: F64(1.0), staged: Default::default(),
    };
    query.shape = Shape::Fuse { components: vec![component.clone(), component], limit: 1, after: None };
    let winner = |db: &MemoryDatabase| {
        let read = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted,
            1 << 20, db.cut().system_time, None)).unwrap();
        let Answer::Fused { page, .. } = &read.result.answers[0].answer else { unreachable!() };
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].0.ranks, [Some(1), Some(1)]);
        (page.rows[0].0.row.0.id.clone(), read.recorded_answers[0].clone().unwrap())
    };
    let (first, held) = winner(&db);
    assert_eq!(first, vec![2]);
    apply(&mut db, 3, vec![put(1, "fox", b"unit/one")]);
    assert_eq!(winner(&db).0, vec![1]);
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(4),
        guards: vec![held.guard()], ops: Vec::new(), alternative: None, within: None,
    };
    assert!(matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(4)),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn an_excluded_document_moves_a_ranked_guard_without_entering_the_page() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    let mut query = text();
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Id, op: Compare::Eq, value: Value::Id(vec![1]),
    });
    let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None,
        &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
    let before = read(&db);
    let held = before.recorded_answers[0].clone().unwrap();
    apply(&mut db, 3, vec![put(2, "owl", b"unit/two")]);
    let after = read(&db);
    let (Answer::Ranked(left), Answer::Ranked(right)) =
        (&before.result.answers[0].answer, &after.result.answers[0].answer) else { unreachable!() };
    assert_eq!(left.rows[0].0, right.rows[0].0);
    assert_ne!(left.rows[0].1, right.rows[0].1);
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(4),
        guards: vec![held.guard()], ops: Vec::new(), alternative: None, within: None,
    };
    assert!(matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(4)),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn a_staged_corpus_input_outside_the_result_filter_still_carries_custody() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/target")]);
    let mut query = text();
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Id, op: Compare::Eq, value: Value::Id(vec![1]),
    });
    query.staged = rtdb_typed::query::Staged::new(vec![Row {
        id: vec![2], place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: None,
        units: BTreeSet::from([b"unit/draft".to_vec()]),
        columns: BTreeMap::from([("body".into(), Value::Utf8("fox fox".into()))]),
    }], Vec::new()).unwrap();
    let page = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
    let held = page.recorded_answers[0].as_ref().unwrap();
    let closed = BTreeSet::from([rtdb_value::key_id::KeyId::of(b"unit/draft")]);
    assert!(db.open_recorded_answer(&held.sealed, &held.recipe, &closed).is_err());
}

#[test]
fn answer_guard_replays_the_staged_overlay_and_its_expiry() {
    use rtdb_typed::query::Staged;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![put(1, "base", b"unit/base"), put(2, "hidden", b"unit/base")]);
    let staged = Staged::new(vec![Row {
        id: vec![1], place: b"one".to_vec(), units: BTreeSet::from([b"unit/draft".to_vec()]),
        valid: ValidTime::ALWAYS, expires: Some(6),
        columns: BTreeMap::from([("body".into(), Value::Utf8("draft".into()))]),
    }], vec![(b"one".to_vec(), vec![2])]).unwrap();
    let query = [Query {
        shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 20, after: None },
        staged,
        ..text()
    }];
    let read = |db: &MemoryDatabase, time| complete(db.read(&query, None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(time), None)).unwrap();
    let initial = read(&db, 2);
    let Answer::Rows { rows, resume: None } = &initial.result.answers[0].answer else { panic!("a complete row page"); };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.columns["body"], Value::Utf8("draft".into()));
    let sealed = initial.recorded_answers.into_iter().next().flatten().unwrap();
    let check = |db: &mut MemoryDatabase, time, sealed: AnswerObservation| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 3, vec![put(1, "replacement", b"unit/base"), put(2, "still hidden", b"unit/base")]);
    assert!(matches!(check(&mut db, 4, sealed), Ok(Evidence::Validated { .. })));
    let sealed = read(&db, 4).recorded_answers.into_iter().next().flatten().unwrap();
    assert!(matches!(check(&mut db, 6, sealed), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn reservation_waits_are_fifo_and_lapse_without_applying() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(reservation::Limits {
        outstanding: std::num::NonZeroU32::new(2).unwrap(), attempt_lease_micros: std::num::NonZeroU64::new(10).unwrap(),
    });
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "initial", b"unit/subject")]);
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let predicate = text().predicate;
    let visibility = DecisionScope::unrestricted();
    let writer = [4; 32];
    let conflict = |db: &mut MemoryDatabase, time: u8| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id, retry_key: perpetual_key(time), guards: vec![Guard::Absent { predicate: predicate.clone() }],
            ops: Vec::new(), alternative: None, within: None,
        };
        let SubmitOrder::Conflict { previous, .. } = db.submit_ordered(
            &request, writer, &visibility, Timestamp(i64::from(time)), &reservation::Order::default(),
        ) else { panic!("expected a caller guard conflict"); };
        previous
    };
    let previous = conflict(&mut db, 3);
    let first = db.reserve_after_conflict(previous, Timestamp(3), Timestamp(9)).unwrap();
    assert_eq!((first.lapse, first.count, first.lease_micros), (Timestamp(9), 1, 6));
    let previous = conflict(&mut db, 4);
    let second = db.reserve_after_conflict(previous, Timestamp(4), Timestamp(20)).unwrap();
    assert_eq!((second.lapse, second.lease_micros), (Timestamp(14), 10));
    let write = |key| Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(key), guards: Vec::new(),
        ops: vec![put(1, "changed", b"unit/subject")], alternative: None, within: None,
    };
    let early_yield = reservation::Order { attempt: Some(&second.ticket) };
    let later_yield = reservation::Order { attempt: Some(&first.ticket) };
    let neither = reservation::Order::default();
    let predecessor = db.cut();
    let stale = rtdb_value::epochs::EpochExpectation::new(Some(0), None, vec![]).unwrap();
    assert!(matches!(db.submit_ordered_with_epochs(
        &write(7), writer, &visibility, Timestamp(5), &later_yield, None, None, Some(&stale),
    ), Err(rtdb_value::epochs::EpochRefusal::Mismatch(_))));
    assert_eq!(db.cut(), predecessor);
    assert_eq!(db.retry_route(writer, &write(7).retry_key, None), RetryRoute::Fresh);
    assert!(matches!(db.submit_ordered(&write(5), writer, &visibility, Timestamp(5), &early_yield),
        SubmitOrder::Deferred { until: Timestamp(9) }));
    assert_eq!(db.cut(), predecessor);
    assert!(matches!(db.submit_ordered(&write(6), writer, &visibility, Timestamp(6), &neither),
        SubmitOrder::Deferred { until: Timestamp(9) }));
    assert_eq!(db.reservations.live().count(), 2);
    let mut disjoint = write(12);
    let [Mutation::Put { row, .. }] = disjoint.ops.as_mut_slice() else { unreachable!() };
    row.place = b"two".to_vec();
    assert!(matches!(db.submit_ordered(&disjoint, writer, &visibility, Timestamp(6), &neither), SubmitOrder::Settled(_)));
    assert!(matches!(db.submit_ordered(&write(7), writer, &visibility, Timestamp(7), &later_yield), SubmitOrder::Settled(_)));
    assert_eq!(db.reservations.live().map(|(&sequence, _)| sequence).collect::<Vec<_>>(), [second.ticket.sequence()]);
    let SubmitOrder::Settled(original) = db.submit_ordered(&write(5), writer, &visibility, Timestamp(8), &early_yield)
    else { panic!("the deferred submission settles after the earlier turn finishes"); };
    assert_eq!(db.reservations.live().count(), 0);
    let previous = conflict(&mut db, 9);
    let failed = db.reserve_after_conflict(previous, Timestamp(9), Timestamp(12)).unwrap();
    let guarded = Submit { guards: vec![Guard::Absent { predicate: predicate.clone() }], ..write(13) };
    let order = reservation::Order { attempt: Some(&failed.ticket) };
    assert!(matches!(db.submit_ordered(&guarded, writer, &visibility, Timestamp(9), &order), SubmitOrder::Conflict { .. }));
    assert!(db.reservations.get(failed.ticket.sequence()).is_none());
    let previous = conflict(&mut db, 9);
    let lapsed = db.reserve_after_conflict(previous, Timestamp(9), Timestamp(11)).unwrap();
    let live = reservation::Order { attempt: Some(&lapsed.ticket) };
    let stale = rtdb_value::epochs::EpochExpectation::new(Some(99), None, Vec::new()).unwrap();
    let changed = Submit { ops: vec![put(1, "other", b"unit/subject")], ..write(5) };
    assert!(matches!(db.submit_ordered_with_epochs(&write(5), writer, &visibility, Timestamp(10), &live, None, None, Some(&stale)),
        Ok(SubmitOrder::Settled(replayed)) if replayed == original));
    assert!(matches!(db.submit_ordered(&changed, writer, &visibility, Timestamp(10), &live),
        SubmitOrder::Refused(Refusal::KeyConflict)));
    assert!(matches!(db.submit_ordered_with_epochs(&write(10), writer, &visibility, Timestamp(10), &live, None, None, Some(&stale)),
        Err(rtdb_value::epochs::EpochRefusal::Mismatch(_))));
    assert!(db.reservations.get(lapsed.ticket.sequence()).is_some());
    assert!(matches!(db.submit(&write(11), writer, &visibility, Timestamp(10)),
        Err(Refusal::ReservationDeferred { until: Timestamp(11) })));
    let predecessor = db.cut();
    let order = reservation::Order { attempt: Some(&lapsed.ticket) };
    assert!(matches!(db.submit_ordered(&write(10), writer, &visibility, Timestamp(11), &order),
        SubmitOrder::ReservationRefused(reservation::Refusal::Expired)));
    assert_eq!(db.cut(), predecessor);
    let Ok(SubmitOrder::Settled(replay)) = db.submit_ordered_with_epochs(
        &write(5), writer, &visibility, Timestamp(15), &early_yield, None, None, Some(&stale),
    )
    else { panic!("the settled submission replays after its turn lapses"); };
    assert_eq!(replay, original);
    let different_stamp = cover(1);
    assert!(matches!(db.submit_ordered_with_erasure(&write(5), writer, &visibility, Timestamp(15), &early_yield, Some(different_stamp), None),
        SubmitOrder::Refused(Refusal::KeyConflict)));
    let changed = Submit { ops: vec![put(1, "different request", b"unit/subject")], ..write(5) };
    assert!(matches!(db.submit_ordered(&changed, writer, &visibility, Timestamp(15), &early_yield),
        SubmitOrder::Refused(Refusal::KeyConflict)));
    let bounded = Submit {
        retry_key: rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(16), [7; 16]).unwrap(),
        ..write(13)
    };
    assert_eq!(db.retry_route(writer, &bounded.retry_key, Some(Timestamp(16))), RetryRoute::Expired);
    db.witness_time(Timestamp(16));
    assert!(matches!(db.submit_ordered(&bounded, writer, &visibility, Timestamp(17), &order),
        SubmitOrder::Refused(Refusal::KeyExpired)));
    assert_eq!(db.cut(), predecessor);
}

#[test]
fn a_reservation_uses_the_signed_group_of_the_conflicting_answer() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(reservation::Limits {
        outstanding: std::num::NonZeroU32::new(1).unwrap(), attempt_lease_micros: std::num::NonZeroU64::new(10).unwrap(),
    });
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![put(1, "kept", b"unit/subject")]);
    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("kept".into()),
    });
    let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
    assert_eq!(read.result.answers[0].answer, Answer::Count(1));
    let sealed = read.recorded_answers.into_iter().next().flatten().unwrap();
    apply(&mut db, 3, vec![put(2, "kept", b"unit/subject")]);
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(4), guards: vec![sealed.guard()], ops: Vec::new(), alternative: None, within: None,
    };
    let visibility = DecisionScope::unrestricted();
    let SubmitOrder::Conflict { previous, .. } = db.submit_ordered(
        &request, [4; 32], &visibility, Timestamp(4), &reservation::Order::default(),
    ) else { panic!("expected an answer conflict"); };
    db.reserve_after_conflict(previous, Timestamp(4), Timestamp(9)).unwrap();
    let order = reservation::Order { attempt: None };
    let write = |id, body| Submit {
        fence_lineage: None, blinding: None,
        database_id, retry_key: perpetual_key(id), guards: Vec::new(), ops: vec![put(id, body, b"unit/subject")],
        alternative: None, within: None,
    };
    assert!(matches!(db.submit_ordered(&write(5, "other"), [6; 32], &visibility, Timestamp(5), &order), SubmitOrder::Settled(_)));
    assert!(matches!(db.submit_ordered(&write(6, "kept"), [6; 32], &visibility, Timestamp(6), &order),
        SubmitOrder::Deferred { until: Timestamp(9) }));
}

#[test]
fn a_retract_preserves_both_outer_slices_and_earlier_system_cuts() {
    use rtdb_typed::submit::Instant;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = (true).into();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table: written, mut row } = put(1, "fox", b"unit/subject") else { unreachable!() };
    row.valid_from = Some(Instant::At(1));
    row.valid_to = Some(Instant::At(15));
    apply(&mut db, 2, vec![Mutation::Put { table: written, row }]);
    let before = db.cut().basis.position();
    let result = apply(&mut db, 3, vec![Mutation::Retract {
        table: table(), place: b"one".to_vec(), id: vec![1],
        from: Some(Instant::CommitTime { plus_micros: 2 }), to: Some(Instant::At(10)), units: Default::default(),
    }]);
    assert!(matches!(result, Evidence::Applied { .. }));
    let valid = |cut, at| {
        let mut query = text();
        query.predicate.valid = ValidSelect::At(at);
        query.shape = Shape::Rows { project: Projection::All, order: Vec::new(), limit: 20, after: None };
        let read = complete(db.read(&[query], cut, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
        let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
        rows.len()
    };
    assert_eq!((valid(None, 4), valid(None, 5), valid(None, 9), valid(None, 10)), (1, 0, 0, 1));
    assert_eq!(valid(Some(before), 5), 1);
}

#[test]
fn a_closed_interval_retraction_returns_neither_its_slice_nor_a_later_change_s_address() {
    use rtdb_typed::submit::Instant;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = (true).into();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table: written, mut row } = put(1, "fox", b"unit/keep") else { unreachable!() };
    row.valid_from = Some(Instant::At(1));
    row.valid_to = Some(Instant::At(20));
    apply(&mut db, 2, vec![Mutation::Put { table: written, row }]);
    let retract = |from, to, units| Mutation::Retract {
        table: table(), place: b"one".to_vec(), id: vec![1], from: Some(Instant::At(from)), to: Some(Instant::At(to)), units,
    };
    apply(&mut db, 3, vec![retract(8, 12, [b"unit/first".to_vec(), b"unit/second".to_vec()].into())]);
    let rows = |db: &MemoryDatabase, at| {
        let mut query = text();
        query.predicate.valid = ValidSelect::At(at);
        query.shape = Shape::Rows { project: Projection::All, order: Vec::new(), limit: 20, after: None };
        let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
        let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
        rows.len()
    };
    let slices = |db: &MemoryDatabase| [5, 8, 11, 12].map(|at| rows(db, at));
    assert_eq!(slices(&db), [1, 0, 0, 1]);
    let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [9; 32], hold: None, requested_at: None });
    let markers = |db: &MemoryDatabase, after| {
        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
        let Changes::Page { groups, .. } = db.changes(
            ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted,
        ).unwrap() else { panic!("a change page") };
        groups.iter().flat_map(|group| group.events.iter().map(|event| (group.at.0, event.change.action.clone()))).collect::<Vec<_>>()
    };
    apply(&mut db, 4, vec![erase(b"unit/first")]);
    assert_eq!(slices(&db), [1, 0, 0, 1]);
    let events = markers(&db, 2);
    let [(3, ChangeAction::Erased), (3, ChangeAction::Put(early)), (3, ChangeAction::Put(late)),
        (4, ChangeAction::Erased), (4, ChangeAction::Put(left)), (4, ChangeAction::Put(right))] = events.as_slice()
        else { panic!("the masked removal and the marker, each with both slices the row still holds: {events:?}") };
    let slices_held = [ValidTime { from: 1, to: Some(8) }, ValidTime { from: 12, to: Some(20) }];
    assert_eq!([early.valid, late.valid], slices_held, "a follower that stops before the marker holds both");
    assert_eq!([left.valid, right.valid], slices_held);
    apply(&mut db, 5, vec![erase(b"unit/second")]);
    assert_eq!(markers(&db, 4), [], "a masked delete is found by no later closure");

    apply(&mut db, 6, vec![retract(8, 16, BTreeSet::new())]);
    assert_eq!(slices(&db), [1, 0, 0, 0]);
    let [(6, ChangeAction::Delete)] = markers(&db, 5).as_slice() else { panic!("the later retraction names its row") };
}

#[test]
fn answer_guard_compares_complete_groups_with_or_without_a_section() {
    use rtdb_typed::query::Measure;
    for indexed in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        if indexed {
            def.indexes[0].kind = IndexKind::Ordered { columns: vec!["body".into()] };
        } else {
            def.indexes.clear();
        }
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![put(1, "original", b"unit/subject")]);
        let query = Query {
            shape: Shape::Aggregate { group_by: vec!["body".into()], measures: vec![Measure::Count] },
            ..text()
        };
        let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
        let sealed = read.recorded_answers.into_iter().next().flatten().unwrap();
        let check = |db: &mut MemoryDatabase, time| {
            let request = Submit {
                fence_lineage: None, blinding: None,
                database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
                guards: vec![sealed.clone().guard()], ops: Vec::new(), alternative: None, within: None,
            };
            db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
        };
        apply(&mut db, 3, vec![put(1, "original", b"replacement")]);
        assert!(matches!(check(&mut db, 4), Ok(Evidence::Validated { .. })));
        apply(&mut db, 5, vec![put(1, "changed", b"replacement")]);
        assert!(matches!(check(&mut db, 6), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    }
}

#[test]
fn a_wakeup_fires_and_completes_after_its_source_closes_and_its_payload_erases() {
    use rtdb_typed::wakeup::{self, WakeupAddress};
    use rtdb_history::row_deadline::RowRange;

    for fire_before_erase in [false, true] {
        let table = TableName::new("app", "wakeups").unwrap();
        let address = WakeupAddress::new(table.clone(), b"custody".to_vec(), uuid::Uuid::from_u128(42)).unwrap();
        let unit = b"unit/source".to_vec();
        let mut family = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut family, 1, vec![definition(), Mutation::Define(wakeup::definition(table.clone()))]);
        let birth = family.cut().basis.position();
        let mut source = family.fork([2; 16], birth, [8; 32], ForkShare::Branch(None)).unwrap();
        let mut custody = family.fork([3; 16], birth, [7; 32], ForkShare::Branch(None)).unwrap();
        apply(&mut source, 2, vec![put(1, "source", &unit)]);
        let enrollment = address.enrollment(b"private work".to_vec(), [unit.clone()].into(), 5).unwrap();
        let mut ops = enrollment.rows.into_iter().map(|row| Mutation::Put { table: table.clone(), row: PutRow {
            bound_debits: Default::default(),
            id: row.id, place: row.place, units: row.units, valid_from: None, valid_to: None, expires: None,
            columns: row.columns.into_iter().map(|(name, value)| (name, Term::Value(value))).collect(),
        } }).collect::<Vec<_>>();
        ops.push(Mutation::RowDeadline(enrollment.deadline));
        let request = Submit { fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(custody.id)).bytes(), retry_key: perpetual_key(3),
            guards: vec![enrollment.guard], alternative: None, within: None, ops };
        let visibility = DecisionScope::unrestricted();
        let Evidence::Applied { row_deadlines, .. } = custody.submit(&request, [4; 32], &visibility, Timestamp(3)).unwrap()
            else { panic!("expected an applied enrollment"); };
        let event_id = row_deadlines[0].armed.unwrap().event_id;
        let enrolled = custody.cut().basis.position();
        let query = address.query();
        let read = |db: &MemoryDatabase, at| complete(db.read(std::slice::from_ref(&query), at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(8), None)).unwrap();
        let before = read(&custody, Some(enrolled));
        let Answer::Rows { rows, .. } = &before.result.answers[0].answer else { panic!("expected wakeup rows"); };
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().any(|(row, _)| row.columns.get(wakeup::PAYLOAD) == Some(&Value::Binary(b"private work".to_vec()))));

        source.seal().unwrap();
        let table_ref = table.table_ref();
        let range = || RowRange { table: Some(&table_ref), start: b"", end: None };
        if fire_before_erase {
            custody.fire_due_deadlines(Timestamp(5)).unwrap();
            assert_eq!(custody.fired_deadlines(range(), None, 1).unwrap()[0].slot.armed.event_id, event_id);
        }
        let Evidence::Applied { erasures, .. } = apply(&mut family, if fire_before_erase { 6 } else { 4 }, vec![
            Mutation::Erase(EraseUnits { units: [unit].into(), permit: [1; 32], hold: None, requested_at: None }),
        ]) else { panic!("expected an applied family erase"); };
        assert_eq!(erasures.len(), 1);
        let after = read(&custody, Some(enrolled));
        let Answer::Rows { rows, .. } = &after.result.answers[0].answer else { panic!("expected the surviving wake"); };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.id, address.row_ids()[0]);

        custody.fire_due_deadlines(Timestamp(7)).unwrap();
        let pending = custody.fired_deadlines(range(), None, 1).unwrap();
        assert_eq!(pending[0].slot.armed.event_id, event_id);
        assert_eq!(WakeupAddress::from_deadline(table.clone(), &pending[0].row.row_key, &pending[0].role), Some(address.clone()));
        let mut finish = Submit { retry_key: perpetual_key(8), guards: vec![address.completion_guard(&rows[0].0, enrolled).unwrap()],
            ops: address.row_ids().into_iter().map(|id| Mutation::Delete { table: table.clone(), place: address.place().to_vec(), id, units: Default::default() }).collect(), ..request };
        let Evidence::Applied { cancelled, .. } = custody.submit(&finish, [4; 32], &visibility, Timestamp(8)).unwrap()
            else { panic!("expected an applied completion"); };
        assert_eq!(cancelled[0].armed.event_id, event_id);
        assert!(custody.fired_deadlines(range(), None, 0).unwrap().is_empty());
        finish.retry_key = perpetual_key(9);
        assert!(matches!(custody.submit(&finish, [4; 32], &visibility, Timestamp(9)), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    }
}

#[test]
fn memory_fired_deadlines_keep_their_id_until_acknowledged_and_rekey_on_restore() {
    use bytes::Bytes;
    use rtdb_history::row_deadline::{Edit, RowRange, restored_deadline_event_id};
    use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let table = table().table_ref();
    let edit = |id, edit| Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress {
            key: Key { table: table.clone(), bytes: Bytes::from(rtdb_value::place::row_key(b"one", &[id])) },
            role: "expire".into(),
        },
        edit,
    });
    let Evidence::Applied { row_deadlines, .. } = apply(&mut db, 2, vec![
        put(2, "fox", b"unit/two"), edit(2, Edit::Set { at_micros: 4 }),
        put(1, "fox", b"unit/one"), edit(1, Edit::Set { at_micros: 4 }),
    ]) else { panic!("armed") };
    let event = row_deadlines[1].armed.unwrap().event_id;
    let birth = db.cut();
    let rows = RowRange { table: Some(&table), start: &[], end: None };
    db.fire_due_deadlines(Timestamp(3)).unwrap();
    assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());

    let mut replay = db.fork_snapshot();
    let clock = db.journal_clock(Timestamp(4)).unwrap().unwrap();
    replay.install_clock(&clock).unwrap();
    let firing = replay.journal_firing().unwrap().unwrap();
    assert!(db.install_firing(&firing).is_err(), "different witnessed lower bound");
    assert!(replay.install_firing(&firing[1..]).is_err());
    replay.install_firing(&firing).unwrap();
    assert!(replay.install_firing(&firing).is_err(), "mismatched slot predecessor");
    db.fire_due_deadlines(Timestamp(4)).unwrap();
    assert_eq!(replay.export_full_snapshot_bytes().unwrap(), db.export_full_snapshot_bytes().unwrap());
    db.fire_due_deadlines(Timestamp(5)).unwrap();
    // Firing updates the existing cut without a publication to refresh the family.
    db.erasures.lock().unwrap().hold_versions(DatabaseId(db.id), &db.state, &[b"unit/one".to_vec()].into()).unwrap();
    let first = &db.fired_deadlines(rows, None, 1).unwrap()[0];
    assert_eq!(first.row.row_key, rtdb_value::place::row_key(b"one", &[1]));
    assert_eq!(first.slot.armed.event_id, event);
    assert_eq!(first.slot.fired_at_micros, 4);
    let after = first.key();
    let second = db.fired_deadlines(rows, Some(&after), 1).unwrap();
    assert_eq!(second[0].row.row_key, rtdb_value::place::row_key(b"one", &[2]));
    assert_eq!(db.cut(), birth);

    apply(&mut db, 5, vec![edit(1, Edit::Cancel { event_id: event })]);
    assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), second);
    let marker = db.restore(birth.basis.position(), Timestamp(6)).unwrap();
    assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
    db.fire_due_deadlines(Timestamp(7)).unwrap();
    let rekeyed = db.fired_deadlines(rows, None, 0).unwrap();
    assert_eq!(rekeyed.len(), 2);
    let replacement = restored_deadline_event_id(event, marker.basis.position(), birth.basis.position());
    assert_ne!(replacement, event);
    assert_eq!(rekeyed[0].slot.armed.event_id, replacement);
    assert_eq!(rekeyed[0].slot.fired_at_micros, 7);

    let stale_ack = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(8),
        guards: Vec::new(), alternative: None, within: None,
        ops: vec![edit(1, Edit::Cancel { event_id: event })],
    };
    assert_eq!(db.submit(&stale_ack, [4; 32], &DecisionScope::unrestricted(), Timestamp(8)),
        Err(Refusal::RowDeadline { mutation: 0 }));
    assert_eq!(db.cut(), marker);
    assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), rekeyed);
}

#[test]
fn a_continuing_fork_owns_the_deadlines_live_at_the_cut_and_a_branch_owns_none() {
    use bytes::Bytes;
    use rtdb_history::row_deadline::{Edit, RowRange};
    use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let table_ref = table().table_ref();
    let key = |id| rtdb_value::place::row_key(b"one", &[id]);
    let edit = |id, edit| Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress { key: Key { table: table_ref.clone(), bytes: Bytes::from(key(id)) }, role: "due".into() },
        edit,
    });
    let [armed, fired, handled, cancelled, removed] = [1, 2, 3, 4, 5];
    let Evidence::Applied { row_deadlines, .. } = apply(&mut db, 2, [armed, fired, handled, cancelled, removed].into_iter().flat_map(|id| {
        let at_micros = if id == armed { 50 } else { 4 };
        [put(id, "fox", b"unit/one"), edit(id, Edit::Set { at_micros })]
    }).collect()) else { panic!("armed") };
    let events = row_deadlines.iter().map(|change| change.armed.unwrap().event_id).collect::<Vec<_>>();
    apply(&mut db, 3, vec![
        edit(cancelled, Edit::Cancel { event_id: events[3] }),
        Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![removed], units: Default::default() },
    ]);
    db.fire_due_deadlines(Timestamp(5)).unwrap();
    apply(&mut db, 6, vec![edit(handled, Edit::Cancel { event_id: events[2] })]);
    let cut = db.cut().basis.position();

    let rows = RowRange { table: Some(&table_ref), start: &[], end: None };
    let due = |db: &MemoryDatabase| db.fired_deadlines(rows, None, 0).unwrap().into_iter()
        .map(|fired| (fired.row.row_key, fired.slot.armed.event_id)).collect::<Vec<_>>();
    assert_eq!(due(&db), [(key(fired), events[1])]);

    let mut child = db.fork([2; 16], cut, [8; 32], ForkShare::Continue).unwrap();
    assert!(due(&child).is_empty());
    child.fire_due_deadlines(Timestamp(7)).unwrap();
    let first = due(&child);
    assert_eq!(first.iter().map(|(row, _)| row.clone()).collect::<Vec<_>>(), [key(fired)]);
    assert!(!events.contains(&first[0].1), "the child fires under an event of its own");
    child.fire_due_deadlines(Timestamp(60)).unwrap();
    assert_eq!(due(&child).into_iter().map(|(row, _)| row).collect::<BTreeSet<_>>(), BTreeSet::from([key(armed), key(fired)]));

    let mut branch = db.fork([3; 16], cut, [7; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut branch, 61, vec![put(6, "own", b"unit/one"), edit(6, Edit::Set { at_micros: 62 })]);
    let written = branch.cut().basis.position();
    branch.restore(written, Timestamp(63)).unwrap();
    branch.fire_due_deadlines(Timestamp(64)).unwrap();
    assert_eq!(due(&branch).into_iter().map(|(row, _)| row).collect::<Vec<_>>(), [key(6)], "no restore of a branch brings back a deadline of its parent");
}

#[test]
fn embedded_deadline_preview_clears_the_old_lifetime_before_arming_the_recreated_row() {
    use bytes::Bytes;
    use rtdb_history::row_deadline::{Edit, RowRange};
    use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let table_ref = table().table_ref();
    let address = RowDeadlineAddress {
        key: Key { table: table_ref.clone(), bytes: Bytes::from(rtdb_value::place::row_key(b"one", &[1])) },
        role: "due".into(),
    };
    let edit = |edit| Mutation::RowDeadline(RowDeadlineEdit { address: address.clone(), edit });
    let Evidence::Applied { row_deadlines, .. } = apply(&mut db, 2, vec![
        put(1, "old", b"unit/old"), edit(Edit::Set { at_micros: 10 }),
    ]) else { panic!("the original row was armed") };
    let old = row_deadlines[0].armed.unwrap();

    let Evidence::Applied { row_deadlines, cancelled, .. } = apply(&mut db, 3, vec![
        Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() },
        edit(Edit::SetAtCommit { plus_micros: 20 }),
        put(1, "new", b"unit/new"),
    ]) else { panic!("the recreated row was armed") };
    let successor = row_deadlines[0].armed.unwrap();
    assert_eq!(cancelled.len(), 1);
    assert_eq!(cancelled[0].armed, old);
    assert_eq!(successor.at_micros, db.cut().system_time.0 + 20);
    assert_ne!(successor.event_id, old.event_id);

    let rows = RowRange { table: Some(&table_ref), start: &[], end: None };
    db.fire_due_deadlines(Timestamp(old.at_micros)).unwrap();
    assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
    db.fire_due_deadlines(Timestamp(successor.at_micros)).unwrap();
    let fired = db.fired_deadlines(rows, None, 0).unwrap();
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].slot.armed, successor);
}

/// A row comes to show an erased version by the clock alone. A put over it then hides that version, and names the deadline that
/// had ended. The deadline that the same batch arms stands.
#[test]
fn a_put_over_a_slice_that_an_erase_took_ends_the_embedded_deadline() {
    use rtdb_history::row_deadline::{Edit, RowRange};
    use rtdb_typed::submit::{Instant, Key, RowDeadlineAddress, RowDeadlineEdit};

    for put_at in [15u8, 25] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.valid_mode = true.into();
        let within = |unit: &[u8], from, to| {
            let Mutation::Put { table, mut row } = put(1, "fox", unit) else { unreachable!() };
            row.valid_from = Some(Instant::At(from));
            row.valid_to = Some(Instant::At(to));
            Mutation::Put { table, row }
        };
        let table_ref = table().table_ref();
        let arm = |role: &str| Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: table_ref.clone(), bytes: rtdb_value::place::row_key(b"one", &[1]).into() }, role: role.into(),
            },
            edit: Edit::Set { at_micros: 60 },
        });
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        apply(&mut db, 2, vec![within(b"unit/kept", 0, 18), arm("old")]);
        apply(&mut db, 3, vec![within(b"unit/subject", 20, 50)]);
        apply(&mut db, 4, vec![erase_unit(b"unit/subject")]);
        let Evidence::Applied { cancelled, .. } = apply(&mut db, put_at, vec![within(b"unit/kept", 0, 90), arm("new")])
            else { panic!("the put applies") };
        let shown = put_at > 20;
        assert_eq!(cancelled.iter().map(|ended| ended.address.role.as_str()).collect::<Vec<_>>(), if shown { vec!["old"] } else { vec![] });
        db.fire_due_deadlines(Timestamp(70)).unwrap();
        let rows = RowRange { table: Some(&table_ref), start: &[], end: None };
        let fired: BTreeSet<_> = db.fired_deadlines(rows, None, 0).unwrap().into_iter().map(|fired| fired.role).collect();
        assert_eq!(fired, if shown { BTreeSet::from(["new".to_owned()]) } else { BTreeSet::from(["new".to_owned(), "old".to_owned()]) });
    }
}

#[test]
fn an_embedded_declared_wakeup_key_comes_from_the_ordered_enrollment() {
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::wakeup_lane::{AdmittedInterest, WakeupInterest, WakeupMutation}};
    use rtdb_value::error::IncorrectKind;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "east", b"fixture/u")]);
    let id = uuid::Uuid::from_u128(74);
    let interest = WakeupInterest::new_keyed(id, table(), None, KeySelector::DeclaredColumn("body".into()),
        LaneCount::ONE).unwrap();
    let admitted = AdmittedInterest::new([4; 32], interest, Version(1));
    let registry = WakeupRegistry::from_enrollments([admitted]).unwrap();
    Arc::make_mut(&mut db.state).wakeups = Arc::new(registry);

    apply(&mut db, 2, vec![put(1, "east", b"fixture/u")]);
    let before = db.cut();
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(3),
        guards: Vec::new(), alternative: None, within: None, ops: vec![put(1, "west", b"fixture/u")],
    };
    assert!(matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(3)),
        Err(Refusal::Wakeup(error)) if error.is(&Kind::Incorrect(IncorrectKind::KeyColumnChanged))));
    assert_eq!(db.cut(), before);

    apply(&mut db, 3, vec![Mutation::Wakeup(WakeupMutation::Withdraw { id, owed: rtdb_typed::submit::wakeup_lane::OwedWork::GiveUp })]);
    assert!(matches!(apply(&mut db, 4, vec![put(1, "west", b"fixture/u")]), Evidence::Applied { .. }));
}

#[test]
fn a_keyed_feed_ends_where_the_erase_of_its_row_is_told_under_another_value_of_the_column() {
    use rtdb_domain::cell::KeyHashRange;
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::wakeup_lane::{WakeupInterest, WakeupMutation}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let column = KeySelector::DeclaredColumn("body".into());
    let enrolled = WakeupInterest::new_keyed(uuid::Uuid::from_u128(74), table(), None, column.clone(), LaneCount::ONE).unwrap();
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![Mutation::Wakeup(WakeupMutation::Enroll(enrolled))]);
    apply(&mut db, 3, vec![put(1, "east", b"fixture/a")]);
    let coordinate = |db: &MemoryDatabase, at: u64| db.history[&at].feed[0].column_coordinates["body"];
    let east = coordinate(&db, 3);
    apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new() }]);
    assert!(matches!(apply(&mut db, 5, vec![put(1, "west", b"fixture/b")]), Evidence::Applied { .. }));
    let west = coordinate(&db, 5);
    assert_ne!(east, west);
    let read = |db: &MemoryDatabase, hash: u32, after| {
        let range = KeyHashRange::new(hash, u64::from(hash) + 1).unwrap();
        let keyed = KeyedSelection::new(table(), b"one".to_vec(), range, column.clone(), false).unwrap();
        let page = db.keyed_changes(ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), &keyed, &ScopeFilter::Unrestricted);
        match page.unwrap() {
            Changes::Page { .. } => None,
            Changes::Expired(ended) => Some(Version(ended.end.at())),
            Changes::Restored { .. } => panic!("no restore"),
        }
    };
    assert_eq!(read(&db, east, 3), None, "the delete names its row");
    apply(&mut db, 6, vec![erase_unit(b"fixture/a")]);
    assert_eq!(read(&db, east, 3), Some(Version(6)), "the reader holds the erased row, and its marker is in no range");
    assert_eq!(read(&db, east, 6), None, "the feed goes on from its floor");
    assert_eq!(read(&db, east, 4), Some(Version(6)), "the reader passed the delete, whose images are gone too");
    assert_eq!(read(&db, west, 3), Some(Version(6)), "no address says which range the erase is of");
}

/// Two values of the column `body` whose coordinates lie in the lower and in the upper half of the hash range.
fn split_bodies() -> [String; 2] {
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::wakeup_lane::{WakeupInterest, WakeupMutation}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let key = KeySelector::DeclaredColumn("body".into());
    let enrolled = WakeupInterest::new_keyed(uuid::Uuid::from_u128(74), table(), None, key, LaneCount::ONE).unwrap();
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![Mutation::Wakeup(WakeupMutation::Enroll(enrolled))]);
    let bodies: Vec<_> = (1..=64).map(|id| format!("body {id}")).collect();
    apply(&mut db, 3, (1..).zip(&bodies).map(|(id, body)| put(id, body, b"fixture/a")).collect());
    [false, true].map(|upper| db.history[&3].feed.iter().find_map(|event| {
        let ChangeAction::Put(row) = &event.change.action else { return None };
        let Some(Value::Utf8(body)) = row.columns.get("body") else { return None };
        ((event.column_coordinates["body"] >= 1 << 31) == upper).then(|| body.clone())
    }).expect("a body in each half"))
}

/// A wakeup over two lanes of the column `body` whose row had a value of the lower lane, was deleted and has one of the upper.
struct TwoValues { db: MemoryDatabase, wakeup: uuid::Uuid }

#[test]
fn keyed_enrollment_needs_more_than_a_continuation_birth() {
    use super::family::{Families, KeptCopy, transition::{SealError, TerminalRetention}};
    let db = TwoValues::new().db;
    let mut families = Families::default();
    families.register_root(&db, None).unwrap();
    let cut = db.family_cut();
    let child = families.fork(&db, cut.position,
        KeptCopy { id: [2; 16], token_key: [8; 32] }, ForkShare::Continue).unwrap();
    families.attach_fork(&child).unwrap();
    assert!(matches!(families.seal_successor(db.standalone_writer(), cut, child.standalone_writer(), TerminalRetention::NONE),
        Err(SealError::OutstandingWork)));
    assert!(!db.is_terminal());
}

impl TwoValues {
    fn new() -> Self {
        use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::wakeup_lane::{WakeupInterest, WakeupMutation}};

        let [lower, upper] = split_bodies();
        let wakeup = uuid::Uuid::from_u128(74);
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let key = KeySelector::DeclaredColumn("body".into());
        let enrolled = WakeupInterest::new_keyed(wakeup, table(), None, key, LaneCount::try_from(2).unwrap()).unwrap();
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![Mutation::Wakeup(WakeupMutation::Enroll(enrolled))]);
        apply(&mut db, 3, vec![put(1, &lower, b"fixture/a")]);
        apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new() }]);
        apply(&mut db, 5, vec![put(1, &upper, b"fixture/b")]);
        Self { db, wakeup }
    }

    /// The lanes with a pending wake, by the start of their range, and whether the page of each ends.
    fn woken(&mut self) -> Vec<(u32, bool)> {
        self.firings().into_iter().map(|(_, lane)| (lane.guard().start, self.ends(&lane))).collect()
    }

    fn firings(&mut self) -> Vec<(uuid::Uuid, Lane<ChangeCursor>)> {
        use rtdb_history::row_deadline::RowRange;
        use rtdb_typed::submit::wakeup_lane::WakeupFiring;

        self.db.fire_due_deadlines(self.db.cut().system_time).unwrap();
        let fired = self.db.fired_deadlines(RowRange { table: None, start: &[], end: None }, None, 8).unwrap();
        fired.into_iter().map(|fired| {
            let event = fired.slot.armed.event_id;
            let firing = WakeupFiring::new(fired.row.table, &fired.row.row_key, event).unwrap();
            (event, self.db.wakeup_lane_for_firing(&firing, [4; 32], &ScopeFilter::Unrestricted).unwrap().lane)
        }).collect()
    }

    fn ends(&self, lane: &Lane<ChangeCursor>) -> bool {
        let key = KeySelector::DeclaredColumn("body".into());
        let selection = KeyedSelection::new(table(), b"one".to_vec(), lane.range(), key, false).unwrap();
        match self.db.keyed_lane_changes(lane, None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap() {
            Changes::Page { .. } => false,
            Changes::Expired(_) => true,
            Changes::Restored { .. } => panic!("no restore"),
        }
    }

    /// Consumes the firing of the lane at `start` through the commit `through`, or gives its range up.
    fn advance(&mut self, start: u32, through: u64, gives_up: bool) {
        use rtdb_typed::{
            changes::{LossReason, LostHistory, WriterChangeCursor, lanes::LaneCommit},
            submit::wakeup_lane::{WakeupLaneMutation, WakeupMutation},
        };

        let (firing, lane) = self.firings().into_iter().find(|(_, lane)| lane.guard().start == start).expect("a pending wake");
        let through = Version(through);
        let commit = LaneCommit::Advance {
            lane: lane.guard(), firing, through: WriterChangeCursor::commit(through),
            lost: gives_up.then_some(LostHistory { through, reason: LossReason::BelowFloor }),
        };
        let time = u8::try_from(self.db.cut().system_time.0 + 1).unwrap();
        let edit = WakeupLaneMutation { wakeup: self.wakeup, place: b"one".to_vec(), commit };
        assert!(matches!(apply(&mut self.db, time, vec![Mutation::Wakeup(WakeupMutation::Lane(edit))]), Evidence::Applied { .. }));
    }

    fn erase(&mut self, unit: &[u8]) -> u64 { self.commit(erase_unit(unit)) }

    fn commit(&mut self, op: Mutation) -> u64 {
        let time = u8::try_from(self.db.cut().system_time.0 + 1).unwrap();
        assert!(matches!(apply(&mut self.db, time, vec![op]), Evidence::Applied { .. }));
        self.db.head
    }

    /// Both lanes without a wake, past every change.
    fn consumed() -> Self {
        let mut rows = Self::new();
        rows.advance(0, 5, false);
        rows.advance(UPPER, 5, false);
        assert!(rows.woken().is_empty());
        rows
    }

    /// Raises the floor to the head, past the frontier of both lanes.
    fn forget_history(&mut self) {
        let head = Version(self.db.head);
        assert_eq!(self.db.reclaim(head).unwrap().floor.basis.version(), head, "a lane without a wake holds nothing");
    }

    fn wake_lower(&mut self) -> u64 {
        let [lower, _] = split_bodies();
        self.commit(put(2, &lower, b"fixture/c"))
    }
}

/// The definition of the table with one more column, which leaves its rows, its generation and its label column.
fn widened_definition() -> Mutation {
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "note".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    Mutation::Define(def)
}

#[test]
fn a_quiet_lane_goes_on_past_the_floor_and_is_told_only_the_change_that_wakes_it() {
    let mut rows = TwoValues::consumed();
    rows.erase(b"fixture/nobody");
    rows.forget_history();
    let woke = rows.wake_lower();
    assert_eq!(rows.woken(), [(0, false)]);
    let lane = rows.firings().remove(0).1;
    assert_eq!(lane.retained_after(), ChangeCursor::Commit(Version(woke - 1)));
    assert_eq!(lane.guard().revised_at, Version(6), "no host edited the lane since it consumed its first wake");

    let mut reopened = TwoValues {
        db: MemoryDatabase::from_full_snapshot_bytes([9; 32], &rows.db.export_full_snapshot_bytes().unwrap()).unwrap(), wakeup: rows.wakeup,
    };
    for rows in [&mut rows, &mut reopened] {
        rows.advance(0, woke, false);
        assert!(rows.woken().is_empty());
        rows.forget_history();
    }
}

#[test]
fn a_quiet_lane_stops_at_a_definition_and_loses_nothing_that_is_retained() {
    let mut rows = TwoValues::consumed();
    rows.commit(widened_definition());
    let woke = rows.wake_lower();
    assert_eq!(rows.db.state.wakeup_history_after(), Some(Version(5)));
    assert_eq!(rows.woken(), [(0, false)]);
    rows.advance(0, woke, false);
    rows.forget_history();
}

/// The record of the consume of the lower lane, decided on `rows`.
fn decided_consume(rows: &mut TwoValues, through: u64, lost: Option<rtdb_typed::changes::LostHistory>) -> DecidedSubmit {
    use rtdb_typed::{changes::{WriterChangeCursor, lanes::LaneCommit}, submit::wakeup_lane::{WakeupLaneMutation, WakeupMutation}};

    let (firing, lane) = rows.firings().remove(0);
    let commit = LaneCommit::Advance { lane: lane.guard(), firing, through: WriterChangeCursor::commit(Version(through)), lost };
    let edit = WakeupLaneMutation { wakeup: rows.wakeup, place: b"one".to_vec(), commit };
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(rows.db.id)).bytes(), retry_key: perpetual_key(90),
        guards: Vec::new(), alternative: None, within: None, ops: vec![Mutation::Wakeup(WakeupMutation::Lane(edit))],
    };
    let time = Timestamp(rows.db.cut().system_time.0 + 1);
    let prepared = request.prepare_local(false, false).unwrap();
    rows.db.submit_ordered_recording(&prepared, [4; 32], &DecisionScope::unrestricted(), rows.db.submission_time(time, None),
        &reservation::Order { attempt: None }, None, None, None).expect("no epoch was asked for").1.expect("a recorded consume")
}

/// The deciding engine keeps its floor, and the installing one was opened from a snapshot, which raises it to the head.
#[test]
fn a_consume_installs_on_an_engine_with_a_higher_floor() {
    let mut live = TwoValues::consumed();
    live.commit(widened_definition());
    let db = MemoryDatabase::from_snapshot_bytes([9; 32], &live.db.export_snapshot_bytes().unwrap()).unwrap();
    let mut reopened = TwoValues { db, wakeup: live.wakeup };
    assert!(reopened.db.retention.floor > live.db.retention.floor);
    let woke = live.wake_lower();
    assert_eq!(reopened.wake_lower(), woke);

    let consumed = decided_consume(&mut live, woke, None);
    reopened.woken();
    reopened.db.install_decided(&consumed).unwrap();
    for rows in [&mut live, &mut reopened] { assert!(rows.woken().is_empty()); }
    assert!(live.db.state.wakeup_progress.iter().eq(reopened.db.state.wakeup_progress.iter()));
}

#[test]
fn a_named_loss_installs_on_an_engine_with_a_lower_floor() {
    use rtdb_typed::changes::{LossReason, LostHistory};

    let (mut live, mut behind) = (TwoValues::consumed(), TwoValues::consumed());
    for rows in [&mut live, &mut behind] { rows.commit(widened_definition()); }
    live.forget_history();
    let floor = live.db.retention.floor;
    for rows in [&mut live, &mut behind] {
        rows.erase(b"fixture/nobody");
        rows.wake_lower();
    }

    let gives_up = decided_consume(&mut live, floor, Some(LostHistory { through: Version(floor), reason: LossReason::BelowFloor }));
    behind.woken();
    behind.db.install_decided(&gives_up).unwrap();
    assert!(live.db.state.wakeup_progress.iter().eq(behind.db.state.wakeup_progress.iter()));
    assert_eq!(live.woken(), [(0, false)], "the change is still owed");
    assert_eq!(behind.woken(), [(0, false)]);
}

#[test]
fn a_quiet_lane_states_the_loss_where_nothing_shows_that_it_is_owed_nothing() {
    use rtdb_value::error::{Kind, NotFoundKind};

    let restored = |rows: &mut TwoValues| {
        let cap = rows.db.head;
        rows.erase(b"fixture/nobody");
        let time = Timestamp(rows.db.cut().system_time.0 + 1);
        rows.db.restore(cap, time).unwrap();
    };
    let defined = |rows: &mut TwoValues| { rows.commit(widened_definition()); };
    for hides in [&restored as &dyn Fn(&mut TwoValues), &defined] {
        let mut rows = TwoValues::consumed();
        hides(&mut rows);
        rows.forget_history();
        let woke = rows.wake_lower();
        assert_eq!(rows.woken(), [(0, true)]);

        let (firing, lane) = rows.firings().remove(0);
        let bytes = rows.db.export_full_snapshot_bytes().unwrap();
        MemoryDatabase::from_full_snapshot_bytes([9; 32], &bytes).expect("a lane below the floor opens again");
        let silent = rtdb_typed::changes::lanes::LaneCommit::Advance {
            lane: lane.guard(), firing, through: rtdb_typed::changes::WriterChangeCursor::commit(Version(woke)), lost: None,
        };
        let edit = rtdb_typed::submit::wakeup_lane::WakeupLaneMutation { wakeup: rows.wakeup, place: b"one".to_vec(), commit: silent };
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(rows.db.id)).bytes(), retry_key: perpetual_key(90),
            guards: Vec::new(), alternative: None, within: None,
            ops: vec![Mutation::Wakeup(rtdb_typed::submit::wakeup_lane::WakeupMutation::Lane(edit))],
        };
        let time = Timestamp(rows.db.cut().system_time.0 + 1);
        assert!(matches!(rows.db.submit(&request, [4; 32], &DecisionScope::unrestricted(), time), Err(Refusal::Wakeup(_))),
            "a loss is not passed in silence");
        // An unchanged head is never a request to reopen lane history.
        if rows.db.head == woke { rows.erase(b"fixture/nobody-else"); }
        let time = Timestamp(rows.db.cut().system_time.0 + 1);
        assert_eq!(rows.db.restore(woke, time).unwrap_err().kind, Kind::NotFound(NotFoundKind::CutRetired),
            "a restore opens no lane below the floor again");
        rows.advance(0, woke, true);
        assert!(rows.woken().is_empty());
        let head = rows.db.head;
        rows.erase(b"fixture/other");
        let time = Timestamp(rows.db.cut().system_time.0 + 1);
        rows.db.restore(head, time).expect("the lane has named its loss at this cut");
    }
}

#[test]
fn a_wake_of_an_older_layout_keeps_the_frontier_of_its_whole_place() {
    use rtdb_typed::changes::lanes::LaneCount;

    let mut rows = TwoValues::new();
    rows.advance(0, 5, false);
    let owed = rows.db.state.wakeup_history_after();
    let wakeup = rows.wakeup;
    commit_embedded_repartition(&mut rows.db, wakeup, Version(2), LaneCount::ONE);
    rows.wake_lower();
    assert_eq!(rows.db.state.wakeup_history_after(), owed);
}

const UPPER: u32 = 1 << 31;

#[test]
fn an_erase_of_a_row_that_had_two_key_values_wakes_each_lane_and_ends_its_page() {
    let mut consumed = TwoValues::consumed();
    consumed.erase(b"fixture/a");
    assert_eq!(consumed.woken(), [(0, true), (UPPER, true)]);

    let mut unconsumed = TwoValues::new();
    assert_eq!(unconsumed.woken(), [(0, false), (UPPER, false)]);
    unconsumed.erase(b"fixture/a");
    assert_eq!(unconsumed.woken(), [(0, true), (UPPER, true)]);
}

#[test]
fn an_erase_of_a_row_that_kept_its_key_value_wakes_its_lane_alone() {
    let mut rows = TwoValues::new();
    rows.advance(0, 5, false);
    rows.advance(UPPER, 5, false);
    rows.erase(b"fixture/b");
    assert_eq!(rows.woken(), [(UPPER, false)], "the erase takes the image of one value");
}

#[test]
fn a_lane_keeps_the_wake_of_an_erase_without_a_lane_until_its_frontier_passes_it() {
    let mut rows = TwoValues::new();
    let erased = rows.erase(b"fixture/a");
    rows.advance(0, 5, false);
    assert_eq!(rows.woken(), [(0, true), (UPPER, true)], "the lane consumed its changes, and the erase is still to be told");
    rows.advance(0, erased, false);
    assert_eq!(rows.woken(), [(UPPER, true)], "nothing is owed past the erase");
    rows.advance(UPPER, erased, true);
    assert!(rows.woken().is_empty(), "a range that is given up wakes nobody again");
}

#[test]
fn a_repartition_keeps_the_wake_of_an_erase_without_a_lane() {
    use rtdb_typed::changes::lanes::LaneCount;

    let mut rows = TwoValues::new();
    let erased = rows.erase(b"fixture/a");
    rows.advance(0, 5, false);
    rows.advance(UPPER, 5, false);
    let wakeup = rows.wakeup;
    let one = commit_embedded_repartition(&mut rows.db, wakeup, Version(2), LaneCount::ONE);
    assert_eq!(rows.woken(), [(0, true)]);
    rows.advance(0, erased, true);
    commit_embedded_repartition(&mut rows.db, wakeup, one, LaneCount::try_from(2).unwrap());
    assert!(rows.woken().is_empty());
}

#[test]
fn an_erase_that_a_fork_inherits_wakes_each_lane_of_a_row_that_had_two_key_values() {
    let mut parent = TwoValues::consumed();
    let db = parent.db.fork([2; 16], parent.db.head, [8; 32], ForkShare::Continue).unwrap();
    let mut child = TwoValues { db, wakeup: parent.wakeup };
    assert!(child.woken().is_empty());
    parent.erase(b"fixture/a");
    let observed = Timestamp(parent.db.cut().system_time.0 + 1);
    child.db.purge(observed).unwrap();
    assert_eq!(child.woken(), [(0, true), (UPPER, true)]);
}

#[test]
fn a_fork_tells_each_lane_that_owes_a_change_of_its_loss_and_a_new_layout_keeps_it() {
    use rtdb_typed::changes::lanes::LaneCount;

    let mut parent = TwoValues::new();
    parent.advance(0, 5, false);
    let birth = parent.db.head;
    let db = parent.db.fork([2; 16], birth, [8; 32], ForkShare::Continue).unwrap();
    let mut child = TwoValues { db, wakeup: parent.wakeup };
    assert_eq!(child.woken(), [(UPPER, true)], "the lower lane owes nothing");
    commit_embedded_repartition(&mut child.db, child.wakeup, Version(birth), LaneCount::try_from(4).unwrap());
    assert_eq!(child.woken(), [(UPPER, true), (UPPER + (1 << 30), true)]);
    child.advance(UPPER, birth, true);
    child.advance(UPPER + (1 << 30), birth, true);
    assert!(child.woken().is_empty());
}

#[test]
fn a_restore_below_an_erase_wakes_each_lane_that_consumed_the_row() {
    for erases in [false, true] {
        let mut rows = TwoValues::consumed();
        let consumed = rows.db.head;
        if erases { rows.erase(b"fixture/a"); } else { rows.wake_lower(); }
        let time = Timestamp(rows.db.cut().system_time.0 + 1);
        rows.db.restore(consumed, time).unwrap();
        let woken: Vec<_> = rows.firings().into_iter().map(|(_, lane)| (lane.guard().start, lane.retained_after().version())).collect();
        let expected = if erases { vec![(0, Version(5)), (UPPER, Version(5))] } else { Vec::new() };
        assert_eq!(woken, expected);
    }
}

#[test]
fn memory_wakeup_edits_share_the_decision_and_deadline_slots() {
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation};
    use rtdb_history::row_deadline::{WAKEUP_PURPOSE, RowRange};
    use rtdb_value::error::{ConflictKind, ForbiddenKind};
    use uuid::Uuid;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let id = Uuid::from_u128(73);
    let interest = WakeupInterest::new(id, table(), None, None).unwrap();
    let table = table().table_ref();
    let prefix = WakeupLaneAddress::prefix(id);
    let rows = RowRange { table: Some(&table), start: &prefix, end: None };
    let request = |retry, ops| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: perpetual_key(retry),
        guards: Vec::new(), alternative: None, within: None, ops,
    };
    let visibility = DecisionScope::unrestricted();
    let enroll = request(2, vec![
        put(1, "one", b"fixture/u"), put(2, "two", b"fixture/u"), Mutation::Wakeup(WakeupMutation::Enroll(interest)),
    ]);
    let restricted = db.submit(&enroll, [4; 32], &ScopeFilter::PublicOnly.for_decision(), Timestamp(2));
    assert!(matches!(restricted, Err(Refusal::Wakeup(error)) if error.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied))));
    let receipt = db.submit(&enroll, [4; 32], &visibility, Timestamp(2)).unwrap();
    assert!(matches!(&receipt, Evidence::Applied { .. }));
    assert_eq!(db.submit(&enroll, [4; 32], &visibility, Timestamp(2)).unwrap(), receipt);
    let first = db.cut().basis.version();
    db.fire_due_deadlines(Timestamp(2)).unwrap();
    let fired = db.fired_deadlines(rows, None, 0).unwrap();
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].role, WAKEUP_PURPOSE);
    let event = fired[0].slot.armed.event_id;

    let advance = |event, through| Mutation::Wakeup(WakeupMutation::Advance { interest: id, place: b"one".to_vec(), event, through, lost: None });
    let handler = request(3, vec![advance(event, first), put(3, "handler write", b"fixture/u")]);
    let foreign = db.submit(&handler, [5; 32], &visibility, Timestamp(3));
    assert!(matches!(foreign, Err(Refusal::Wakeup(error)) if error.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied))));
    assert!(matches!(db.submit(&handler, [4; 32], &visibility, Timestamp(3)).unwrap(), Evidence::Applied { .. }));
    assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
    db.fire_due_deadlines(Timestamp(3)).unwrap();
    let fired = db.fired_deadlines(rows, None, 0).unwrap();
    assert_eq!(fired.len(), 1);
    assert_ne!(fired[0].slot.armed.event_id, event);

    let before = db.cut();
    let stale = request(4, vec![advance(event, before.basis.version()), put(4, "unapplied", b"fixture/u")]);
    let refused = db.submit(&stale, [4; 32], &visibility, Timestamp(4));
    assert!(matches!(refused, Err(Refusal::Wakeup(error)) if error.is(&Kind::Conflict(ConflictKind::Conflict))));
    assert_eq!(db.cut(), before);
    assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), fired);

    let owed = request(40, vec![put(5, "unapplied", b"fixture/u"),
        Mutation::Wakeup(WakeupMutation::Withdraw { id, owed: rtdb_typed::submit::wakeup_lane::OwedWork::Refuse })]);
    let refused = db.submit(&owed, [4; 32], &visibility, Timestamp(5));
    assert!(matches!(refused, Err(Refusal::Wakeup(error)) if error.is(&Kind::Conflict(ConflictKind::Conflict))));
    assert_eq!((db.cut(), db.fired_deadlines(rows, None, 0).unwrap()), (before, fired.clone()));

    apply(&mut db, 5, vec![put(5, "withdrawal write", b"fixture/u"), Mutation::Wakeup(WakeupMutation::Withdraw { id, owed: rtdb_typed::submit::wakeup_lane::OwedWork::GiveUp })]);
    db.fire_due_deadlines(Timestamp(5)).unwrap();
    assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty());
    db.restore(before.basis.position(), Timestamp(6)).unwrap();
    assert_eq!(db.fired_deadlines(rows, None, 0).unwrap(), fired);
    let mut branch = db.fork([3; 16], db.cut().basis.position(), [7; 32], ForkShare::Branch(None)).unwrap();
    branch.fire_due_deadlines(Timestamp(6)).unwrap();
    assert!(branch.fired_deadlines(rows, None, 0).unwrap().is_empty(), "nothing consumes a branch's wake for the parent");
    let mut child = db.fork([2; 16], db.cut().basis.position(), [8; 32], ForkShare::Continue).unwrap();
    child.fire_due_deadlines(Timestamp(6)).unwrap();
    let inherited = child.fired_deadlines(rows, None, 0).unwrap();
    assert_eq!(inherited.len(), 1);
    assert_ne!(inherited[0].slot.armed.event_id, fired[0].slot.armed.event_id);
}

#[test]
fn memory_selective_fork_materializes_rows_and_sections_with_their_origins() {
    use rtdb_value::place::Selector;

    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    let mut control = MemoryDatabase::create([3; 16], [7; 32]);
    apply(&mut parent, 1, vec![definition()]);
    apply(&mut control, 1, vec![definition()]);
    apply(&mut parent, 2, vec![put(1, "fox", b"unit/one"), put(2, "fox fox fox", b"unit/two")]);
    apply(&mut control, 2, vec![put(1, "fox", b"unit/one")]);
    let cap = parent.cut().basis.position();
    apply(&mut parent, 3, vec![put(1, "later", b"unit/one")]);
    let filter = ForkScopeFilter::builder()
        .select_ids(table().table_ref(), Selector::Places([b"one".to_vec()].into()), vec![1], Some(vec![2])).unwrap()
        .build().unwrap();
    let child = parent.fork([2; 16], cap, [8; 32], ForkShare::Branch(Some(&filter))).unwrap();

    assert_eq!(hits(&child, None), hits(&control, None));
    let answer = complete(child.read(&[text()], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
    let Answer::Ranked(page) = &answer.result.answers[0].answer else { panic!("ranked page") };
    let ((row, origin), _) = &page.rows[0];
    assert_eq!(row.id, [1]);
    assert_eq!(origin, &AdapterOrigin::Committed { database: Some(parent.id), position: cap });

    let ctx = DecisionScope::unrestricted();
    let mut child = child;
    let mut predicate = text().predicate;
    predicate.filter = Some(rtdb_typed::filter::Filter::Compare {
        column: rtdb_typed::filter::Column::Id, op: rtdb_typed::filter::Compare::Eq, value: Value::Id(vec![2]),
    });
    let submit = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(child.id)).bytes(), retry_key: perpetual_key(4),
        guards: vec![Guard::Absent { predicate }],
        alternative: None, within: None, ops: vec![put(3, "new", b"unit/three")],
    };
    assert!(matches!(child.submit(&submit, [4; 32], &ctx, Timestamp(4)).unwrap(), Evidence::Applied { .. }));
}

#[test]
fn a_filtered_fork_takes_a_retained_count_only_with_its_whole_place() {
    use rtdb_history::fork_scope::ForkScopeFilterBuilder;
    use rtdb_value::place::Selector;

    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut parent, 1, vec![definition()]);
    let section = |table: rtdb_value::id::TableRef| SectionKey { table, generation: 1, identity: [7; 32] };
    let carries = Arc::make_mut(&mut Arc::make_mut(&mut parent.state).carries);
    carries.kept_counts.insert((section(table().table_ref()), b"one".to_vec(), Timestamp(1)), 2);
    carries.kept_counts.insert((section(table().table_ref()), b"two".to_vec(), Timestamp(1)), 3);
    let one = || Selector::Places([b"one".to_vec()].into());
    let fork = |carries: &CarryBook, filter: ForkScopeFilterBuilder| {
        let filter = filter.build().unwrap();
        let mut taken = carries.clone();
        taken.inherit(&filter).map(|()| taken.kept_counts.into_values().collect::<Vec<_>>())
    };
    assert_eq!(fork(&parent.state.carries, ForkScopeFilter::builder().select(table().table_ref(), one()).unwrap()).unwrap(), [2]);
    let split = fork(&parent.state.carries, ForkScopeFilter::builder().select_ids(table().table_ref(), one(), vec![1], Some(vec![2])).unwrap());
    assert_eq!(split.unwrap_err().code, rtdb_history::errors::FORK_RANGE);
}

#[test]
fn memory_expired_keys_are_bounded_retained_and_ended_by_the_shared_sweep() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let expiring = |id, expires| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/one") else { unreachable!() };
        row.expires = Some(rtdb_typed::submit::Instant::At(expires));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, (0..=SWEEP_PAGE_SIZE as u8).map(|id| expiring(id, 10)).collect());
    apply(&mut db, 3, vec![expiring(0, 20)]);
    let basis = db.cut().basis.position();

    assert!(db.expired_keys(basis, Timestamp(9), None).unwrap().is_empty());
    let first = db.expired_keys(basis, Timestamp(10), None).unwrap();
    assert_eq!(first.len(), SWEEP_PAGE_SIZE);
    let last = db.expired_keys(basis, Timestamp(10), first.last()).unwrap();
    assert_eq!(last.len(), 1);
    assert!(db.expired_keys(basis, Timestamp(10), last.last()).unwrap().is_empty());

    let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), perpetual_key(200), first.clone());
    db.submit(&sweep, rtdb_typed::submit::SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), Timestamp(10)).unwrap();
    let now = db.cut().basis.position();
    assert_eq!(db.expired_keys(now, Timestamp(10), None).unwrap(), last);
    assert_eq!(db.expired_keys(basis, Timestamp(10), None).unwrap(), first);
    assert_eq!(db.expired_keys(now, Timestamp(20), last.last()).unwrap()[0].expires, 20);
    assert_eq!(hits(&db, None).iter().map(|(id, _)| id[0]).collect::<Vec<_>>(), [0]);
}

#[test]
fn memory_replayed_applied_receipt_preserves_the_original_head_bytes() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(1),
        guards: Vec::new(), alternative: None, within: None, ops: vec![definition()],
    };
    let principal = [4; 32];
    let scope = DecisionScope::unrestricted();
    let original = db.submit(&request, principal, &scope, Timestamp(1)).unwrap();
    let Evidence::Applied { head, .. } = original else { panic!("applied evidence") };
    assert_eq!(head.cut.through, Version(1));
    assert_eq!(head.time, Some(Timestamp(1)));

    apply(&mut db, 2, vec![put(1, "newer", b"unit/one")]);
    let latest = db.cut();
    db.reclaim(Version(latest.basis.position())).unwrap();
    let slot = &db.receipts[&rtdb_typed::submit::receipt_key(&principal, &request.retry_key)];
    let MemoryReceipt::Comparable { recorded, fingerprint, .. } = slot else { panic!("live receipt") };
    let compare = |wanted| SubmitJudge::compare_receipt(
        Some(slot.read(&BTreeSet::new(), |_, _| false)), None, || Ok(wanted),
    );
    assert!(std::ptr::eq(compare(*fingerprint).unwrap().unwrap(), recorded));
    let mut different = *fingerprint;
    different[0] ^= 1;
    assert_eq!(compare(different), Err(Refusal::KeyConflict));
    let replayed = db.submit(&request, principal, &scope, Timestamp(3)).unwrap();
    assert_eq!(bincode::serialize(&replayed).unwrap(), bincode::serialize(&original).unwrap());
    assert_eq!(replayed.recorded(head), original.recorded(head));
    assert!(replayed.recorded(db.head_at(2, Some(Timestamp(2)))).is_none());
    assert!(replayed.recorded(db.head_at(1, Some(Timestamp(2)))).is_none());
    assert_eq!(db.cut(), latest);
}

#[test]
fn memory_changes_deliver_before_and_after_rows_in_commit_order() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let start = db.cut().basis.position();
    apply(&mut db, 2, vec![put(2, "other", b"unit/private"), put(1, "original", b"unit/private")]);
    apply(&mut db, 3, vec![put(1, "updated", b"unit/private")]);
    let before_delete = db.cut().basis.position();
    apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() }]);
    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let scope = ScopeFilter::Unrestricted;

    let query = Query {
        predicate: Predicate { table: table(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
        shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 10, after: None },
        staged: Default::default(), section_after: None,
    };
    let ids = |basis| {
        let read = complete(db.read(std::slice::from_ref(&query), basis, &scope, 1 << 20, Timestamp(4), None)).unwrap();
        let Answer::Rows { rows, resume: None } = &read.result.answers[0].answer else { panic!("a complete row page") };
        rows.iter().map(|(row, _)| row.id[0]).collect::<Vec<_>>()
    };
    assert_eq!(ids(Some(before_delete)), [1, 2]);
    assert_eq!(ids(None), [2]);

    let limits = ChangeLimits { groups: 2, ..ChangeLimits::default() };
    let Changes::Page { cursor, groups, .. } = db.changes(ChangeCursor::Commit(Version(start)), None, limits, &selection, &scope).unwrap()
        else { panic!("first change page") };
    assert_eq!(groups.iter().map(|group| group.at).collect::<Vec<_>>(), [Version(2), Version(3)]);
    assert_eq!(groups[0].events.iter().map(|event| event.change.id[0]).collect::<Vec<_>>(), [1, 2]);
    assert!(groups[0].events.iter().all(|event| event.change.before.is_empty()));
    let update = &groups[1].events[0].change;
    let ChangeAction::Put(after) = &update.action else { panic!("update after-image") };
    assert_eq!(update.before[0].columns["body"], Value::Utf8("original".into()));
    assert_eq!(after.columns["body"], Value::Utf8("updated".into()));
    assert!(update.before[0].units.is_empty() && after.units.is_empty());
    assert!(groups.iter().flat_map(|group| &group.events).all(|event| event.transition.is_none()));

    let Changes::Page { groups, .. } = db.changes(cursor, None, limits, &selection, &scope).unwrap()
        else { panic!("second change page") };
    let delete = &groups[0].events[0].change;
    assert_eq!(groups[0].at, Version(4));
    assert_eq!(delete.before, [after.clone()]);
    assert_eq!(delete.action, ChangeAction::Delete);
}

#[test]
fn change_image_limits_apply_after_matching_and_column_selection() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    for name in ["notes", "title"] {
        def.columns.push(ColumnDef { name: name.into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    }
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let write = |body: &str, width, title: Option<&str>| {
        let Mutation::Put { table, mut row } = put(1, body, b"unit/one") else { unreachable!() };
        row.units.clear();
        row.columns.insert("notes".into(), Term::Value(Value::Utf8("x".repeat(width))));
        if let Some(title) = title {
            row.columns.insert("title".into(), Term::Value(Value::Utf8(title.to_owned())));
        }
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![write("lamp", 1, None)]);
    apply(&mut db, 3, vec![write("lamp", 16384, None)]);
    apply(&mut db, 4, vec![write("lamp", 16384, Some("desk"))]);
    apply(&mut db, 5, vec![write("chair", 16384, Some("other"))]);
    let scope = ScopeFilter::Unrestricted;
    let mut selection = Selection {
        table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(),
        filter: Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("lamp".into()) }),
        projection: ChangeProjection::Columns(["title".into()].into()),
    };
    let start = ChangeCursor::Commit(Version(2));
    let limits = ChangeLimits { bytes: 1024, ..Default::default() };
    let Changes::Page { groups, through, cursor, range_completeness, .. } = db.changes(start, None, limits, &selection, &scope).unwrap()
        else { panic!("projected page") };
    assert_eq!(cursor, ChangeCursor::Commit(Version(5)));
    assert_eq!(groups.len(), 3);
    let unchanged = &groups[0].events[0].change;
    assert_eq!(unchanged.before[0].columns, BTreeMap::from([("title".into(), Value::Null)]));
    assert_eq!(unchanged.action, ChangeAction::Put(unchanged.before[0].clone()));
    let left = &groups[2].events[0].change;
    assert_eq!(left.action, ChangeAction::Delete);
    assert_eq!(left.before[0].columns, BTreeMap::from([("title".into(), Value::Utf8("desk".into()))]));
    assert!(left.before[0].units.is_empty());
    selection.projection = ChangeProjection::Full;
    let Changes::Page { groups: large, cursor: first, .. } = db.changes(start, None, limits, &selection, &scope).unwrap()
        else { panic!("indivisible full image") };
    assert_eq!(large.len(), 1);
    assert_eq!(first, ChangeCursor::Commit(Version(3)));
    let Changes::Page { groups: full, through: cut, cursor: end, range_completeness: marks } =
        db.changes(start, None, ChangeLimits::default(), &selection, &scope).unwrap() else { panic!("full page") };
    assert_eq!((cut, end, marks), (through, cursor, range_completeness));
    assert_eq!(full.len(), groups.len());
    for (full, narrow) in full.iter().zip(&groups) {
        assert_eq!(full.at, narrow.at);
        assert_eq!(full.events[0].receipt, narrow.events[0].receipt);
        let full = full.events[0].transition.unwrap();
        let narrow = narrow.events[0].transition.unwrap();
        assert_eq!((full.matched, narrow.matched), (1, 1));
        assert_ne!(full.binding, narrow.binding);
    }
    selection.projection = ChangeProjection::Columns(["absent".into()].into());
    assert!(db.changes(cursor, None, limits, &selection, &scope).is_err());
}

#[test]
fn a_masked_prior_cannot_prove_a_projected_insertion_even_after_purge() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "original", b"unit/erase")]);
    apply(&mut db, 3, vec![put(1, "replacement", b"unit/keep")]);
    let selection = Selection {
        table: table(), places: Default::default(), families: Default::default(), filter: None,
        projection: ChangeProjection::Columns(["body".into()].into()),
    };
    let read = |db: &MemoryDatabase| db.changes(ChangeCursor::Commit(Version(2)), Some(3),
        ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted);
    let Changes::Page { groups, .. } = read(&db).unwrap() else { panic!("projected update") };
    assert_eq!(groups[0].events[0].change.before.len(), 1);
    apply(&mut db, 4, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/erase".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    let missing = Kind::NotFound(rtdb_value::error::NotFoundKind::IncompleteHistory);
    assert!(read(&db).unwrap_err().is(&missing));
    db.purge(Timestamp(5)).unwrap();
    assert!(read(&db).unwrap_err().is(&missing));
    let full = Selection { projection: ChangeProjection::Full, ..selection };
    let Changes::Page { groups, .. } = db.changes(ChangeCursor::Commit(Version(2)), Some(3),
        ChangeLimits::default(), &full, &ScopeFilter::Unrestricted).unwrap() else { panic!() };
    assert!(groups[0].events[0].change.before.is_empty());
    assert!(groups[0].events[0].transition.is_none());
}

#[test]
fn a_removal_over_a_masked_and_a_readable_slice_names_its_row_to_the_reader_of_the_readable_one() {
    use rtdb_typed::submit::Instant;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.valid_mode = (true).into();
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    for (time, text, unit, from, to) in [(2, "masked", &b"unit/erase"[..], 1, 20), (3, "kept", &b"unit/keep"[..], 20, 40)] {
        let Mutation::Put { table: written, mut row } = put(1, text, unit) else { panic!("a put") };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        apply(&mut db, time, vec![Mutation::Put { table: written, row }]);
    }
    apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() }]);
    let scoped = |place: &[u8]| ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([place.to_vec()]), ..ScopeGrant::default() });
    let removal = |db: &MemoryDatabase, scope: &ScopeFilter| {
        let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
        let Changes::Page { groups, .. } = db.changes(
            ChangeCursor::Commit(Version(3)), Some(4), ChangeLimits::default(), &selection, scope,
        ).unwrap() else { panic!("a change page") };
        groups.iter().flat_map(|group| group.events.iter().map(|event| {
            let bodies = event.change.before.iter().map(|row| row.columns["body"].clone()).collect::<Vec<_>>();
            (event.change.action.clone(), event.change.id.clone(), bodies)
        })).collect::<Vec<_>>()
    };
    let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [9; 32], hold: None, requested_at: None });

    apply(&mut db, 5, vec![erase(b"unit/erase")]);
    for purged in [false, true] {
        if purged { db.purge(Timestamp(6)).unwrap(); }
        assert_eq!(removal(&db, &ScopeFilter::Unrestricted), [(ChangeAction::Erased, vec![1], vec![])]);
        assert_eq!(removal(&db, &scoped(b"one")), [(ChangeAction::Delete, vec![1], vec![Value::Utf8("kept".into())])]);
        assert!(removal(&db, &scoped(b"two")).is_empty());
    }
    apply(&mut db, 7, vec![erase(b"unit/keep")]);
    for purged in [false, true] {
        if purged { db.purge(Timestamp(8)).unwrap(); }
        assert_eq!(removal(&db, &ScopeFilter::Unrestricted), [(ChangeAction::Erased, vec![1], vec![])]);
        assert_eq!(removal(&db, &scoped(b"one")), [(ChangeAction::Delete, vec![1], vec![])]);
        assert!(removal(&db, &scoped(b"two")).is_empty());
    }
}

/// Every put says what it replaced, on an ordinary and on a keyed page. A reader of one label gets no such statement, so
/// that its silence does not tell of an erase.
#[test]
fn an_embedded_put_says_what_it_replaced() {
    use rtdb_domain::cell::KeyHashRange;
    use rtdb_typed::changes::Replaced;
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(def) = definition() else { panic!("a table definition") };
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/erase")]);
    apply(&mut db, 3, vec![put(1, "second", b"unit/keep")]);
    apply(&mut db, 4, vec![put(1, "third", b"unit/keep")]);
    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let keyed = KeyedSelection::row_id(table(), b"one".to_vec(), KeyHashRange::new(0, 1 << 32).unwrap(), false).unwrap();
    let start = ChangeCursor::Commit(Version(1));
    let puts = |page: Changes| {
        let Changes::Page { groups, .. } = page else { panic!("a change page") };
        groups.into_iter().flat_map(|group| group.events.into_iter().map(move |event| (group.at.0, event)))
            .filter(|(_, event)| matches!(event.change.action, ChangeAction::Put(_)))
            .map(|(at, event)| (at, event.change.before.len(), event.replaced)).collect::<Vec<_>>()
    };
    let told = |db: &MemoryDatabase, scope: &ScopeFilter| {
        let ordinary = puts(db.changes(start, None, ChangeLimits::default(), &selection, scope).unwrap());
        assert_eq!(puts(db.keyed_changes(start, None, ChangeLimits::default(), &keyed, scope).unwrap()), ordinary);
        ordinary
    };
    let all = ScopeFilter::Unrestricted;
    let one = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), ..ScopeGrant::default() });
    assert_eq!(told(&db, &all), [(2, 0, Replaced::Nothing), (3, 1, Replaced::Shown), (4, 1, Replaced::Shown)]);
    assert!(told(&db, &one).iter().all(|(.., replaced)| *replaced == Replaced::NotStated));

    apply(&mut db, 5, vec![Mutation::Erase(EraseUnits { units: [b"unit/erase".to_vec()].into(), permit: [9; 32], hold: None, requested_at: None })]);
    for purged in [false, true] {
        if purged { db.purge(Timestamp(6)).unwrap(); }
        assert_eq!(told(&db, &all), [(3, 0, Replaced::Masked), (4, 1, Replaced::Shown), (5, 0, Replaced::PutAgain)]);
        assert!(told(&db, &one).iter().all(|(.., replaced)| *replaced == Replaced::NotStated));
    }
    let reopened = MemoryDatabase::from_full_snapshot_bytes([9; 32], &db.export_full_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(told(&reopened, &all), told(&db, &all));
}

/// A follower that clears a row at its erase marker and applies the puts after it holds what a read at the same cut
/// returns, at the database that erased and at a fork that settles the inherited erase.
#[test]
fn an_embedded_erase_puts_every_surviving_slice_of_a_row_again() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.valid_mode = (true).into();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    for (time, text, unit, from, to) in [
        (2, "wide", &b"unit/keep"[..], 1, 20), (3, "erased", &b"unit/erase"[..], 5, 10), (4, "later", &b"unit/keep"[..], 30, 40),
    ] {
        let Mutation::Put { table: written, mut row } = put(1, text, unit) else { panic!("a put") };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        apply(&mut db, time, vec![Mutation::Put { table: written, row }]);
    }
    let mut fork = db.fork([2; 16], 4, [8; 32], ForkShare::Branch(None)).unwrap();
    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let check = |db: &MemoryDatabase, after: u64| {
        let Changes::Page { groups, .. } = db.changes(
            ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted,
        ).unwrap() else { panic!("a change page") };
        let mut followed: Vec<Row> = Vec::new();
        for event in groups.into_iter().flat_map(|group| group.events) {
            match event.change.action {
                ChangeAction::Erased => followed.clear(),
                ChangeAction::Put(row) => followed.push(row),
                other => panic!("an erase sends its marker and the surviving puts: {other:?}"),
            }
        }
        assert_eq!(followed.len(), 3);
        for at in [1, 4, 5, 9, 10, 19, 20, 30, 39, 40] {
            let mut query = text();
            query.predicate.valid = ValidSelect::At(at);
            query.shape = Shape::Rows { project: Projection::All, order: Vec::new(), limit: 20, after: None };
            let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
            let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
            let held = followed.iter().filter(|row| row.valid.contains(at)).count();
            assert_eq!(held, rows.len(), "the follower and the read disagree at {at}");
        }
    };
    apply(&mut db, 5, vec![Mutation::Erase(EraseUnits { units: [b"unit/erase".to_vec()].into(), permit: [9; 32], hold: None, requested_at: None })]);
    check(&db, 4);
    let birth = fork.cut().basis.position();
    fork.purge(Timestamp(6)).unwrap();
    check(&fork, birth);
}

#[test]
fn memory_delete_before_images_use_the_same_receipt_after_family_mask_and_purge() {
    use rtdb_typed::changes::lanes::Lane;
    use rtdb_value::{scope::ScopeGrant};
    use rtdb_domain::{cell::KeyHashRange};

    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(def) = definition() else { panic!("a table definition") };
    apply(&mut root, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() } }]);
    apply(&mut root, 2, vec![put(1, "older", b"unit/keep")]);
    apply(&mut root, 3, vec![put(1, "last", b"unit/erase")]);
    let mut db = root.fork([2; 16], 3, [8; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() }]);

    let coordinate = db.row_iids.row_coordinate(&table().table_ref(), &rtdb_value::place::row_key(b"one", &[1]));
    let range = KeyHashRange::new(coordinate, u64::from(coordinate) + 1).unwrap();
    let keyed = KeyedSelection::row_id(table(), b"one".to_vec(), range, false).unwrap();
    let start = ChangeCursor::Commit(Version(3));
    let lane = Lane::uniform(range, start, Version(3));
    let ordinary = Selection { table: table(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let scoped = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([b"one".to_vec()]), ..ScopeGrant::default() });
    let read = |db: &MemoryDatabase, scope: &ScopeFilter| {
        let limits = ChangeLimits::default();
        let through = Some(4);
        let plain = db.changes(start, through, limits, &ordinary, scope).unwrap();
        let point = db.keyed_changes(start, through, limits, &keyed, scope).unwrap();
        let lane = db.keyed_lane_changes(&lane, through, limits, &keyed, scope).unwrap();
        let groups = |page| match page {
            Changes::Page { cursor, groups, .. } => {
                assert_eq!(cursor, ChangeCursor::Commit(Version(4)));
                groups
            }
            Changes::Restored { .. } | Changes::Expired(_) => panic!("a retained feed page"),
        };
        let groups = [groups(plain), groups(point), groups(lane)];
        assert_eq!(groups[0], groups[1]);
        assert_eq!(groups[0], groups[2]);
        groups.into_iter().next().unwrap()
    };
    let ids = Selection { projection: rtdb_typed::interest::ChangeProjection::Ids, ..ordinary.clone() };
    let keys = |db: &MemoryDatabase| {
        let Changes::Page { groups, .. } = db.changes(start, Some(4), ChangeLimits::default(), &ids, &scoped).unwrap() else { panic!("a page of keys") };
        groups
    };
    let ordinary_removal = keys(&db);
    let visible = read(&db, &scoped);
    let [deleted] = visible[0].events.as_slice() else { panic!("the delete") };
    assert_eq!(deleted.change.action, ChangeAction::Delete);
    assert_eq!(deleted.change.before.len(), 1);
    assert_eq!(deleted.change.before[0].columns["body"], Value::Utf8("last".into()));
    assert!(deleted.change.before[0].units.is_empty());

    apply(&mut root, 5, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/erase".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    assert_eq!(keys(&db), ordinary_removal, "the event tells a restricted reader of no erase");
    let restricted = read(&db, &scoped);
    let [silent] = restricted[0].events.as_slice() else { panic!("the delete without its image") };
    assert_eq!((&silent.receipt, &silent.change.action), (&deleted.receipt, &ChangeAction::Delete));
    assert!(silent.change.before.is_empty());
    let masked = read(&db, &ScopeFilter::Unrestricted);
    let [erased] = masked[0].events.as_slice() else { panic!("the removal") };
    assert_eq!(erased.receipt, deleted.receipt);
    assert_eq!(erased.change.action, ChangeAction::Erased);
    assert_eq!((erased.change.place.as_slice(), erased.change.id.as_slice()), (&b"one"[..], &[1][..]));
    assert!(erased.change.before.is_empty());

    db.purge(Timestamp(6)).unwrap();
    assert_eq!(read(&db, &ScopeFilter::Unrestricted), masked);
    assert_eq!(read(&db, &scoped), restricted);
    assert_eq!(keys(&db), ordinary_removal);
    let storage = &db.state.tables[&table()];
    let history = &storage.rows[&rtdb_value::place::row_key(b"one", &[1])];
    assert!(matches!(history[1].operation, EventOperation::Erased));
    let mut prefix = history.clone();
    prefix.truncate(2);
    assert!(storage.feed_before(&prefix, ValidTime::ALWAYS, &BTreeSet::new()).1);
}

#[test]
fn embedded_fixed_fanout_checks_exact_firings_and_reopens_the_restored_generation() {
    use rtdb_history::row_deadline::{WAKEUP_PURPOSE, RowRange};
    use rtdb_typed::{
        changes::lanes::{LaneCommit, LaneCount, LaneGuard},
        submit::wakeup_lane::{WakeupFiring, WakeupInterest, WakeupLaneMutation, WakeupMutation},
    };
    use rtdb_value::error::{ConflictKind, ForbiddenKind, IncorrectKind, Kind};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let wakeup = uuid::Uuid::from_u128(74);
    let key = KeySelector::DeclaredColumn("body".into());
    let count = LaneCount::try_from(2).unwrap();
    let enrolled = WakeupInterest::new_keyed(wakeup, table(), None, key.clone(), count).unwrap();
    assert!(matches!(apply(&mut db, 2, vec![Mutation::Wakeup(WakeupMutation::Enroll(enrolled))]), Evidence::Applied { .. }));
    assert!(matches!(apply(&mut db, 3, vec![put(1, "same", b"fixture/a")]), Evidence::Applied { .. }));
    let scope = ScopeFilter::Unrestricted;
    let edit = |commit| Mutation::Wakeup(WakeupMutation::Lane(WakeupLaneMutation { wakeup, place: b"one".to_vec(), commit }));
    let dues = |db: &MemoryDatabase| db.fired_deadlines(RowRange { table: None, start: &[], end: None }, None, 2).unwrap();
    db.fire_due_deadlines(Timestamp(3)).unwrap();
    let fired = dues(&db);
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].role, WAKEUP_PURPOSE);
    let event = fired[0].slot.armed.event_id;
    let firing = WakeupFiring::new(fired[0].row.table.clone(), &fired[0].row.row_key, event).unwrap();
    let lookup = db.wakeup_lane_for_firing(&firing, [4; 32], &scope).unwrap();
    let guard = lookup.lane.guard();
    assert_eq!(guard.layout_generation, Version(2));
    assert_eq!(lookup.lane.range(), count.range(guard.start).unwrap());
    assert_eq!(db.wakeup_lane_for_firing(&firing, [5; 32], &scope).unwrap_err().kind,
        Kind::Forbidden(ForbiddenKind::PermissionDenied));
    let selection = KeyedSelection::new(table(), b"one".to_vec(), lookup.lane.range(), key, false).unwrap();
    let Changes::Page { groups, .. } = db.keyed_lane_changes(
        &lookup.lane, None, ChangeLimits::default(), &selection, &scope,
    ).unwrap() else { panic!("expected a lane page"); };
    let through = db.writer_change_cursor(groups[0].events[0].receipt.cursor()).unwrap();

    assert_eq!(db.embedded_cursor(through).unwrap(), groups[0].events[0].receipt.cursor());
    let mut altered = through.receipt().unwrap();
    altered[31] ^= 1;
    let wrong = rtdb_typed::changes::WriterChangeCursor::event(through.version(), altered);
    assert!(db.embedded_cursor(wrong).is_err());

    let before_firing = db.head;
    let empty_prefix = rtdb_typed::changes::WriterChangeCursor::commit(Version(2));
    assert!(ChangeCursor::Commit(Version(2)) > lookup.lane.retained_after());
    let empty = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(7),
        guards: Vec::new(), alternative: None, within: None,
        ops: vec![put(2, "unapplied", b"fixture/a"), edit(LaneCommit::CheckFiring { lane: guard, firing: event, through: empty_prefix })],
    };
    assert!(matches!(db.submit(&empty, [4; 32], &DecisionScope::unrestricted(), Timestamp(4)), Err(Refusal::Wakeup(_))));
    assert_eq!(db.head, before_firing);

    assert!(matches!(apply(&mut db, 4, vec![edit(LaneCommit::CheckFiring { lane: guard, firing: event, through })]), Evidence::Applied { .. }));
    assert_eq!(dues(&db)[0].slot.armed.event_id, event);
    assert_eq!(db.open_wakeup_lane([4; 32], wakeup, &selection, guard).unwrap(), lookup.lane);
    assert!(matches!(apply(&mut db, 5, vec![edit(LaneCommit::Advance { lane: guard, firing: event, through, lost: None })]), Evidence::Applied { .. }));
    assert_eq!(db.wakeup_lane_for_firing(&firing, [4; 32], &scope).unwrap_err().kind,
        Kind::Conflict(ConflictKind::ReactionFiringNotPending));
    assert!(dues(&db).is_empty());

    let child = db.fork([2; 16], 5, [8; 32], ForkShare::Continue).unwrap();
    let child_guard = LaneGuard { layout_generation: Version(5), revised_at: Version(5), ..guard };
    assert_eq!(child.open_wakeup_lane([4; 32], wakeup, &selection, child_guard).unwrap().retained_after(),
        ChangeCursor::Commit(Version(5)));
    assert!(dues(&child).is_empty());
    // At the cut below, the lane still waited. Its child cannot name what it owed, and says so.
    let mut child = db.fork([3; 16], 4, [8; 32], ForkShare::Continue).unwrap();
    child.fire_due_deadlines(Timestamp(5)).unwrap();
    let owed = dues(&child);
    assert_eq!(owed.len(), 1);
    assert_ne!(owed[0].slot.armed.event_id, event);
    let owed = WakeupFiring::new(owed[0].row.table.clone(), &owed[0].row.row_key, owed[0].slot.armed.event_id).unwrap();
    let inherited = child.wakeup_lane_for_firing(&owed, [4; 32], &scope).unwrap().lane;
    assert_eq!(inherited.guard(), LaneGuard { layout_generation: Version(4), revised_at: Version(4), ..guard });
    assert_eq!(inherited.retained_after(), lookup.lane.retained_after());
    assert!(matches!(child.keyed_lane_changes(&inherited, None, ChangeLimits::default(), &selection, &scope).unwrap(), Changes::Expired(_)));

    let restored = db.restore(4, Timestamp(6)).unwrap().basis.version();
    let reopened = LaneGuard { layout_generation: restored, revised_at: restored, ..guard };
    assert_eq!(db.open_wakeup_lane([4; 32], wakeup, &selection, reopened).unwrap().windows().collect::<Vec<_>>(),
        lookup.lane.windows().collect::<Vec<_>>());
    assert!(db.wakeup_lane_for_firing(&firing, [4; 32], &scope).is_err());
    let request = |op| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(6),
        guards: Vec::new(), alternative: None, within: None, ops: vec![op],
    };
    let stale = request(edit(LaneCommit::CheckFiring { lane: guard, firing: event, through }));
    let repartition = request(Mutation::Wakeup(WakeupMutation::Repartition {
        id: wakeup, expected_generation: restored, lane_count: count,
    }));
    assert!(matches!(db.submit(&stale, [4; 32], &DecisionScope::unrestricted(), Timestamp(7)),
        Err(Refusal::Wakeup(error)) if error.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale))));
    assert!(matches!(db.submit(&repartition, [4; 32], &DecisionScope::unrestricted(), Timestamp(7)),
        Err(Refusal::Wakeup(error)) if error.is(&Kind::Incorrect(IncorrectKind::Invalid))));
}

#[test]
fn embedded_fixed_fanout_converts_idle_armed_and_pending_wakes() {
    use rtdb_history::row_deadline::{WAKEUP_PURPOSE, RowRange};
    use rtdb_typed::{changes::lanes::{LaneCommit, LaneCount}, submit::wakeup_lane::{WakeupFiring, WakeupLaneMutation, WakeupMutation}};

    let wakeup = uuid::Uuid::from_u128(76);
    let count = LaneCount::try_from(2).unwrap();
    let rows = RowRange { table: None, start: &[], end: None };
    let scope = ScopeFilter::Unrestricted;
    for already_fired in [false, true] {
        let (mut db, address, left, right) = embedded_fanout_fixture(wakeup, LaneCount::ONE);
        let old = address.lane(Version(2), 0);
        let event = db.state.deadlines[old.row()].get(WAKEUP_PURPOSE).unwrap().schedule().event_id;
        if already_fired {
            db.fire_due_deadlines(Timestamp(2)).unwrap();
            assert_eq!(db.fired_deadlines(rows, None, 4).unwrap()[0].slot.armed.event_id, event);
        }
        let generation = commit_embedded_repartition(&mut db, wakeup, Version(2), count);
        db.fire_due_deadlines(Timestamp(3)).unwrap();
        assert_eq!(db.cut().basis.version(), generation);
        assert!(!db.state.deadlines.contains_key(old.row()));
        let fired = db.fired_deadlines(rows, None, 4).unwrap();
        assert_eq!(fired.len(), 2);

        for (fired, (id, time)) in fired.into_iter().zip([(left, 4), (right, 5)]) {
            let successor = fired.slot.armed.event_id;
            assert_ne!(successor, event);
            let firing = WakeupFiring::new(fired.row.table, &fired.row.row_key, successor).unwrap();
            let lane = db.wakeup_lane_for_firing(&firing, [4; 32], &scope).unwrap().lane;
            assert_eq!(lane.guard().layout_generation, generation);
            let selection = KeyedSelection::row_id(table(), b"one".to_vec(), lane.range(), false).unwrap();
            let Changes::Page { groups, .. } = db.keyed_lane_changes(&lane, None, ChangeLimits::default(), &selection, &scope)
                .unwrap() else { panic!("expected a lane page"); };
            let [group] = groups.as_slice() else { panic!("one pre-repartition commit"); };
            let [posting] = group.events.as_slice() else { panic!("one receipt per lane"); };
            assert_eq!(group.at, Version(2));
            assert_eq!(posting.change.id, [id]);
            let through = db.writer_change_cursor(posting.receipt.cursor()).unwrap();
            let advance = WakeupLaneMutation { wakeup, place: b"one".to_vec(),
                commit: LaneCommit::Advance { lane: lane.guard(), firing: successor, through, lost: None } };
            assert!(matches!(apply(&mut db, time, vec![Mutation::Wakeup(WakeupMutation::Lane(advance))]), Evidence::Applied { .. }));
        }
        db.fire_due_deadlines(Timestamp(6)).unwrap();
        assert!(db.fired_deadlines(rows, None, 4).unwrap().is_empty());
    }
}

#[test]
fn embedded_wakeup_debt_counts_only_the_exact_place_at_each_snapshot() {
    use rtdb_typed::{changes::lanes::LaneCount, submit::wakeup_lane::{WakeupDebt, WakeupDebtSelection}};
    use rtdb_value::error::{ForbiddenKind, Kind};

    let id = uuid::Uuid::from_u128(77);
    let (mut db, _, _, _) = embedded_fanout_fixture(id, LaneCount::try_from(2).unwrap());
    let selected = WakeupDebtSelection::new(table().table_ref(), b"one", id).unwrap();
    let neighbor = WakeupDebtSelection::new(table().table_ref(), b"one-more", id).unwrap();
    let scope = ScopeFilter::Unrestricted;
    assert_eq!(db.wakeup_debt(&neighbor, &scope).unwrap(), WakeupDebt::default());
    let armed = db.wakeup_debt(&selected, &scope).unwrap();
    assert_eq!((armed.armed(), armed.fired(), armed.earliest_armed_at_micros()), (2, 0, Some(0)));

    let cut = db.cut();
    db.fire_due_deadlines(Timestamp(3)).unwrap();
    assert_eq!(db.cut(), cut);
    let fired = db.wakeup_debt(&selected, &scope).unwrap();
    assert_eq!((fired.armed(), fired.fired(), fired.earliest_armed_at_micros()), (0, 2, None));
    let error = db.wakeup_debt(&selected, &ScopeFilter::PublicOnly).unwrap_err();
    assert_eq!(error.kind, Kind::Forbidden(ForbiddenKind::PermissionDenied));
}

#[test]
fn embedded_fixed_fanout_restore_reopens_only_checkpoint_layout_wakes() {
    use rtdb_history::row_deadline::{WAKEUP_PURPOSE, RowRange};
    use rtdb_typed::{changes::lanes::LaneCount, submit::wakeup_lane::{WakeupDebtSelection, WakeupFiring}};

    let wakeup = uuid::Uuid::from_u128(77);
    let two = LaneCount::try_from(2).unwrap();
    let (mut db, address, left, right) = embedded_fanout_fixture(wakeup, two);
    let obsolete = [address.lane(Version(2), 0), address.lane(Version(2), 1 << 31)];
    let event_at = |db: &MemoryDatabase, row: &RowAddress| db.state.deadlines[row].get(WAKEUP_PURPOSE).unwrap().schedule().event_id;
    let prior_events = obsolete.each_ref().map(|lane| event_at(&db, lane.row()));
    let generation = commit_embedded_repartition(&mut db, wakeup, Version(2), LaneCount::ONE);
    apply(&mut db, 4, vec![put(left, "checkpoint wake", b"fixture/a")]);
    let cap = db.cut().basis.position();
    let current = event_at(&db, address.lane(generation, 0).row());
    commit_embedded_repartition(&mut db, wakeup, generation, two);
    let marker = db.restore(cap, Timestamp(6)).unwrap().basis.version();
    let reopened = address.lane(marker, 0);

    let scope = ScopeFilter::Unrestricted;
    let place = WakeupDebtSelection::new(table().table_ref(), b"one", wakeup).unwrap();
    let debt = db.wakeup_debt(&place, &scope).unwrap();
    assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (3, 0, Some(0)));
    assert_eq!(db.state.deadlines.len(), 3);
    for (old, event) in obsolete.iter().zip(prior_events) {
        assert_eq!(event_at(&db, old.row()), event);
    }
    assert_eq!(event_at(&db, reopened.row()), current);
    assert!(!db.state.deadlines.contains_key(address.lane(marker, 1 << 31).row()));

    db.fire_due_deadlines(Timestamp(7)).unwrap();
    assert_eq!(db.state.deadlines.len(), 1);
    let fired = db.fired_deadlines(RowRange { table: None, start: &[], end: None }, None, 4).unwrap();
    let [fired] = fired.as_slice() else { panic!("one coalesced wake"); };
    assert_eq!(&fired.row, reopened.row());
    assert_eq!(fired.slot.armed.event_id, current);
    let debt = db.wakeup_debt(&place, &scope).unwrap();
    assert_eq!((debt.armed(), debt.fired(), debt.earliest_armed_at_micros()), (0, 1, None));
    let firing = WakeupFiring::new(fired.row.table.clone(), &fired.row.row_key, current).unwrap();
    let lane = db.wakeup_lane_for_firing(&firing, [4; 32], &scope).unwrap().lane;
    let selection = KeyedSelection::row_id(table(), b"one".to_vec(), lane.range(), false).unwrap();
    let Changes::Page { groups, .. } = db.keyed_lane_changes(&lane, Some(cap), ChangeLimits::default(), &selection, &scope)
        .unwrap() else { panic!("expected the surviving lane page"); };
    let mut ids = groups.into_iter().flat_map(|group| group.events.into_iter().map(move |event| (group.at, event.change.id[0])))
        .collect::<Vec<_>>();
    ids.sort_unstable();
    let mut expected = [(Version(2), left), (Version(2), right), (Version(4), left)];
    expected.sort_unstable();
    assert_eq!(ids, expected);
}

fn embedded_fanout_fixture(
    wakeup: uuid::Uuid, count: rtdb_typed::changes::lanes::LaneCount,
) -> (MemoryDatabase, rtdb_typed::submit::wakeup_lane::WakeupLaneAddress, u8, u8) {
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let table = table();
    let table_ref = table.table_ref();
    let hash = |id| db.row_iids.row_coordinate(&table_ref, &rtdb_value::place::row_key(b"one", &[id]));
    let left = (1..=255).find(|&id| hash(id) < 1 << 31).unwrap();
    let right = (1..=255).find(|&id| hash(id) >= 1 << 31).unwrap();
    let interest = WakeupInterest::new_keyed(wakeup, table, None, KeySelector::RowId, count).unwrap();
    assert!(matches!(apply(&mut db, 2, vec![Mutation::Wakeup(WakeupMutation::Enroll(interest)),
        put(left, "left", b"fixture/a"), put(right, "right", b"fixture/a")]), Evidence::Applied { .. }));
    (db, WakeupLaneAddress::new(table_ref, b"one", wakeup).unwrap(), left, right)
}

/// Repartitions without a retry key, so a test can do it any number of times.
fn commit_embedded_repartition(
    db: &mut MemoryDatabase, id: uuid::Uuid, expected_generation: Version, lane_count: rtdb_typed::changes::lanes::LaneCount,
) -> Version {
    use rtdb_typed::submit::wakeup_lane::WakeupMutation;

    let time = Timestamp(db.cut().system_time.0 + 1);
    let version = Version(db.next_cut(time).unwrap());
    let mut state = db.state.as_ref().clone();
    state.time = Some(time);
    let mut effects = Effects::default();
    let ops = [Mutation::Wakeup(WakeupMutation::Repartition { id, expected_generation, lane_count })];
    state.apply_wakeups(version, Some(([4; 32], &ops)), &[], db, &mut effects.feed, &BTreeSet::new(), Taken::Own(&[]), &ErasedAddresses::default(), &BTreeSet::new()).unwrap();
    db.publish(version.0, state, effects, &ancestry::Step::Control);
    version
}

#[test]
fn a_submit_moves_a_keyed_layout_beside_a_row_and_refuses_the_layout_before_it() {
    use rtdb_typed::{changes::lanes::LaneCount, submit::wakeup_lane::WakeupMutation};
    use rtdb_value::error::{ConflictKind, Kind};

    let wakeup = uuid::Uuid::from_u128(78);
    let (mut db, _, left, _) = embedded_fanout_fixture(wakeup, LaneCount::ONE);
    let two = LaneCount::try_from(2).unwrap();
    let repartition = Mutation::Wakeup(WakeupMutation::Repartition { id: wakeup, expected_generation: Version(2), lane_count: two });
    assert!(matches!(apply(&mut db, 3, vec![repartition.clone(), put(left, "moved", b"fixture/a")]), Evidence::Applied { .. }));
    let layout = db.lookup_wakeup_layout(wakeup, [4; 32], &ScopeFilter::Unrestricted).unwrap();
    assert_eq!((layout.layout.count, layout.layout.generation), (two, db.cut().basis.version()));
    let stale = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(4),
        guards: Vec::new(), alternative: None, within: None, ops: vec![repartition],
    };
    assert!(matches!(db.submit(&stale, [4; 32], &DecisionScope::unrestricted(), Timestamp(4)),
        Err(Refusal::Wakeup(error)) if error.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale))));
}

#[test]
fn keyed_layout_witness_requires_the_enroller_and_the_current_layout() {
    use rtdb_typed::{changes::lanes::LaneCount, submit::wakeup_lane::{WakeupInterest, WakeupMutation}};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let id = uuid::Uuid::from_u128(75);
    let enrollment = WakeupInterest::new_keyed(id, table(), None, KeySelector::RowId, LaneCount::ONE).unwrap();
    apply(&mut db, 2, vec![Mutation::Wakeup(WakeupMutation::Enroll(enrollment))]);
    let layout = db.lookup_wakeup_layout(id, [4; 32], &ScopeFilter::Unrestricted).unwrap();
    assert_eq!(layout.cut, db.cut());
    assert_eq!(layout.layout.count, LaneCount::ONE);
    assert!(db.lookup_wakeup_layout(id, [5; 32], &ScopeFilter::Unrestricted).is_err());
    assert!(db.lookup_wakeup_layout(id, [4; 32], &ScopeFilter::PublicOnly).is_err());

    let guarded = |retry| Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: perpetual_key(retry),
        guards: vec![Guard::Witnessed { sealed: layout.witness.clone() }], alternative: None, within: None,
        ops: vec![put(retry, "observed", b"fixture/a")],
    };
    let visibility = DecisionScope::unrestricted();
    assert!(matches!(db.submit(&guarded(3), [5; 32], &visibility, Timestamp(3)), Err(Refusal::InvalidReadWitness { guard: 0, answer_floor: None })));
    assert!(matches!(db.submit(&guarded(3), [4; 32], &visibility, Timestamp(3)), Ok(Evidence::Applied { .. })));
    apply(&mut db, 4, vec![Mutation::Wakeup(WakeupMutation::Withdraw { id, owed: rtdb_typed::submit::wakeup_lane::OwedWork::GiveUp })]);
    assert!(matches!(db.submit(&guarded(5), [4; 32], &visibility, Timestamp(5)), Err(Refusal::AssertFailed { guard: 0, .. })));
}

#[test]
fn a_keyed_wake_holds_reclaim_until_advance_or_withdrawal() {
    use rtdb_history::row_deadline::RowRange;
    use rtdb_typed::{
        changes::{WriterChangeCursor, lanes::{LaneCommit, LaneCount, LaneGuard}},
        submit::wakeup_lane::{WakeupInterest, WakeupLaneMutation, WakeupMutation},
    };
    use rtdb_value::{error::{Kind, NotFoundKind}, place::Selector};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let wakeup = uuid::Uuid::from_u128(75);
    let place = b"one".to_vec();
    let members = Some(Selector::Places(BTreeSet::from([place.clone()])));
    let enrollment = WakeupInterest::new_keyed(wakeup, table(), members, KeySelector::RowId, LaneCount::ONE).unwrap();
    apply(&mut db, 2, vec![
        put(1, "same", b"fixture/a"), Mutation::Wakeup(WakeupMutation::Enroll(enrollment)),
    ]);
    assert_eq!(db.reclaim(Version(2)).unwrap().floor.basis.version(), Version(1));

    db.fire_due_deadlines(Timestamp(2)).unwrap();
    let due = db.fired_deadlines(RowRange { table: None, start: &[], end: None }, None, 1).unwrap();
    let advance = LaneCommit::Advance {
        lane: LaneGuard { start: 0, layout_generation: Version(2), revised_at: Version(2) },
        firing: due[0].slot.armed.event_id,
        through: WriterChangeCursor::commit(Version(2)),
        lost: None,
    };
    assert!(matches!(apply(&mut db, 3, vec![Mutation::Wakeup(WakeupMutation::Lane(WakeupLaneMutation {
        wakeup, place, commit: advance,
    }))]), Evidence::Applied { .. }));
    assert_eq!(db.reclaim(Version(3)).unwrap().floor.basis.version(), Version(3), "a lane that is owed nothing holds nothing");
    assert_eq!(db.restore(2, Timestamp(4)).unwrap_err().kind, Kind::NotFound(NotFoundKind::CutRetired));
    assert_eq!(db.cut().basis.version(), Version(3));

    apply(&mut db, 4, vec![put(1, "again", b"fixture/a")]);
    assert_eq!(db.reclaim(Version(4)).unwrap().floor.basis.version(), Version(3));
    apply(&mut db, 5, vec![Mutation::Wakeup(WakeupMutation::Withdraw { id: wakeup, owed: rtdb_typed::submit::wakeup_lane::OwedWork::GiveUp })]);
    assert_eq!(db.reclaim(Version(5)).unwrap().floor.basis.version(), Version(5));
}

#[test]
fn embedded_keyed_postings_keep_declared_receipts_after_images_are_purged() {
    let db = MemoryDatabase::create([1; 16], [2; 32]);
    let mut history = KeyedHistory::default();
    let mut feed = [StoredChange {
        series_ordinal: 0,
        change: RowChange {
            table: table(), place: b"one".to_vec(), id: b"a".to_vec(), before: Vec::new(), action: ChangeAction::Erased,
        },
        removal: Default::default(),
        visibility: None,
        column_coordinates: BTreeMap::from([("tenant".into(), 5)]),
    }];
    let range = rtdb_domain::cell::KeyHashRange::new(5, 6).unwrap();
    let selection = KeyedSelection::new(table(), b"one".to_vec(), range, KeySelector::DeclaredColumn("tenant".into()), true).unwrap();
    let after = KeyedAfter::Page(ChangeCursor::Commit(Version(1)));
    history.record(2, &feed, &db.row_iids);
    feed[0].change.action = ChangeAction::ErasedAddress;
    assert_eq!(history.read(&selection, after, 3).collect::<Vec<_>>(), [(2, 1)]);
    history.forget(2, &feed, &db.row_iids);
    assert_eq!(history.read(&selection, after, 3).next(), None);
}

#[test]
fn keyed_changes_keep_original_receipts_and_page_only_matching_ids() {
    use rtdb_domain::cell::KeyHashRange;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "other", b"fixture/a"), put(2, "first", b"fixture/b")]);
    apply(&mut db, 3, vec![put(2, "second", b"fixture/b")]);
    let coordinate = |id| db.row_iids.row_coordinate(&table().table_ref(), &rtdb_value::place::row_key(b"one", &[id]));
    let matched = coordinate(2);
    assert_ne!(matched, coordinate(1));
    let range = KeyHashRange::new(matched, u64::from(matched) + 1).unwrap();
    let keyed = KeyedSelection::row_id(table(), b"one".to_vec(), range, false).unwrap();
    let scope = ScopeFilter::Unrestricted;
    let window = ChangeLimits { events: 1, ..ChangeLimits::default() };
    let Changes::Page { cursor, groups, range_completeness, .. } =
        db.keyed_changes(ChangeCursor::Commit(Version(1)), None, window, &keyed, &scope).unwrap()
    else { panic!("first matching page") };
    assert!(range_completeness.is_empty());
    assert_eq!(groups[0].events[0].change.id, [2]);
    assert_eq!(groups[0].events[0].receipt.ordinal.get(), 2);
    assert_eq!(cursor, ChangeCursor::Commit(Version(2)));

    db.reclaim(Version(2)).unwrap();
    let Changes::Page { cursor, groups, .. } = db.keyed_changes(cursor, None, window, &keyed, &scope).unwrap()
        else { panic!("resumed matching page") };
    assert_eq!(groups[0].events[0].change.id, [2]);
    assert_eq!(groups[0].events[0].receipt.commit.version(), Version(3));
    assert_eq!(cursor, ChangeCursor::Commit(Version(3)));
    db.restore(2, Timestamp(4)).unwrap();
    assert!(matches!(db.keyed_changes(cursor, None, window, &keyed, &scope).unwrap(),
        Changes::Restored { cap: Version(2), at: Version(4), .. }));
}

#[test]
fn keyed_lane_pages_preserve_unequal_frontiers_after_repartition() {
    use rtdb_typed::changes::lanes::{Lane, LaneCount, LaneProgress, Layout};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let hash = |id| db.row_iids.row_coordinate(&table().table_ref(), &rtdb_value::place::row_key(b"one", &[id]));
    let pivot = 1 << 31;
    let left_id = (1..=255).find(|&id| hash(id) < pivot).unwrap();
    let right_id = (1..=255).find(|&id| hash(id) >= pivot).unwrap();
    for (at, id) in [(2, left_id), (3, right_id), (4, left_id), (5, right_id), (6, left_id)] {
        apply(&mut db, at, vec![put(id, &format!("change {at}"), b"fixture/a")]);
    }
    let one = Layout { generation: Version(1), count: LaneCount::ONE };
    let two = Layout { generation: Version(8), count: LaneCount::try_from(2).unwrap() };
    let next = Layout { generation: Version(10), count: LaneCount::ONE };
    let read = |lane: &Lane<ChangeCursor>, through| {
        let selection = KeyedSelection::row_id(table(), b"one".to_vec(), lane.range(), false).unwrap();
        let Changes::Page { groups, cursor, .. } = db.keyed_lane_changes(
            lane, Some(through), ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted,
        ).unwrap() else { panic!("a retained lane page") };
        (groups.into_iter().flat_map(|group| group.events)
            .map(|event| (event.receipt.commit.version().0, event.change.id[0])).collect::<Vec<_>>(), cursor)
    };
    let progress = LaneProgress::new(ChangeCursor::Commit(Version(1)));
    let lane = progress.lane(one, 0).unwrap();
    let (mut delivered, cursor) = read(&lane, 2);
    let progress = progress.advance(one, &lane, cursor, Version(7)).unwrap();
    let lane = progress.lane(two, 0).unwrap();
    let (left, cursor) = read(&lane, 4);
    assert_eq!(left, [(4, left_id)]);
    delivered.extend(left);
    let progress = progress.advance(two, &lane, cursor, Version(9)).unwrap();
    let (remaining, _) = read(&progress.lane(next, 0).unwrap(), 6);
    assert_eq!(remaining, [(3, right_id), (5, right_id), (6, left_id)]);
    delivered.extend(remaining);
    delivered.sort_unstable();
    assert_eq!(delivered, [(2, left_id), (3, right_id), (4, left_id), (5, right_id), (6, left_id)]);
}

#[test]
fn only_complete_uncoalesced_groups_bind_the_selected_prior() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let write = |id, body| {
        let Mutation::Put { table, mut row } = put(id, body, b"unit/one") else { unreachable!() };
        row.units.clear();
        Mutation::Put { table, row }
    };
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![write(1, "chair")]);
    apply(&mut db, 3, vec![write(1, "lamp"), write(2, "lamp")]);
    let family = PlaceFamilyRows::new(table(), b"one".to_vec()).unwrap();
    let scope = ScopeFilter::Unrestricted;
    let start = ChangeCursor::Commit(Version(2));
    let whole = ChangeLimits::default();
    let filtered = Selection {
        filter: Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("lamp".into()) }),
        ..family.selection().clone()
    };
    let page = |selection: &Selection, cursor, limits| {
        let Changes::Page { groups, cursor, .. } = db.changes(cursor, None, limits, selection, &scope).unwrap() else { panic!() };
        (groups.into_iter().next().unwrap().events, cursor)
    };
    let (all, _) = page(family.selection(), start, whole);
    let (selected, _) = page(&filtered, start, whole);
    assert_eq!(all[0].transition.unwrap().matched, 1);
    assert_eq!(selected[0].transition.unwrap().matched, 0);
    assert_eq!(all[1].transition.unwrap().matched, 0);
    assert_ne!(all[1].transition, selected[1].transition);
    let (first, cursor) = page(&filtered, start, ChangeLimits { events: 1, ..whole });
    let (second, _) = page(&filtered, cursor, whole);
    assert!(first[0].transition.is_none() && second[0].transition.is_none());
    let Changes::Page { groups, .. } = db.latest_rows(start, None, whole, &family, &scope).unwrap() else { panic!() };
    assert!(groups[0].events.iter().all(|event| event.transition.is_none()));
}

#[test]
fn latest_family_rows_collapse_only_the_covered_cursor_interval() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "initial", b"fixture/a"), put(2, "independent", b"fixture/b")]);
    apply(&mut db, 3, vec![put(1, "replacement", b"fixture/a")]);
    apply(&mut db, 4, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() }]);
    let rows = PlaceFamilyRows::new(table(), b"one".to_vec()).unwrap();
    let scope = ScopeFilter::Unrestricted;
    let limits = ChangeLimits { groups: 2, ..Default::default() };
    let Changes::Page { cursor, groups, .. } = db.latest_rows(ChangeCursor::Commit(Version(1)), None, limits, &rows, &scope).unwrap()
        else { panic!("first page") };
    assert_eq!(cursor, ChangeCursor::Commit(Version(3)));
    assert_eq!(groups.iter().map(|group| group.at).collect::<Vec<_>>(), [Version(2), Version(3)]);
    assert_eq!(groups[0].events.len(), 1);
    assert_eq!(groups[0].events[0].change.id, [2]);
    assert_eq!(groups[1].events.len(), 1);
    let row = &groups[1].events[0].change;
    assert_eq!(row.id, [1]);
    assert!(row.before.is_empty());
    assert!(matches!(&row.action, ChangeAction::Put(row) if row.columns["body"] == Value::Utf8("replacement".into())));

    let Changes::Page { cursor, groups, .. } = db.latest_rows(cursor, None, limits, &rows, &scope).unwrap()
        else { panic!("resumed page") };
    assert_eq!(cursor, ChangeCursor::Commit(Version(4)));
    let [deleted] = groups[0].events.as_slice() else { panic!("one removal") };
    assert_eq!(deleted.change.action, ChangeAction::Delete);
    assert!(deleted.change.before.is_empty());
}

#[test]
fn archive_range_completeness_resumes_at_whole_commits_in_memory() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/unit"), put(2, "second", b"unit/unit")]);
    let selection = Selection { table: table(), places: [b"one".to_vec(), b"idle".to_vec()].into(),
        families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let scope = ScopeFilter::Unrestricted;
    let limits = ChangeLimits { events: 1, ..Default::default() };
    let read = |cursor| db.changes(cursor, None, limits, &selection, &scope).unwrap();
    let Changes::Page { cursor, range_completeness, .. } = read(ChangeCursor::Commit(Version(1)))
        else { panic!("expected a partial page") };
    assert!(cursor.ordinal().is_some());
    assert_eq!(range_completeness.len(), 2);
    assert!(range_completeness.iter().all(|range| range.complete_through == Version(1)));
    let Changes::Page { cursor, range_completeness, .. } = read(cursor) else { panic!("expected a complete page") };
    assert_eq!(cursor, ChangeCursor::Commit(Version(2)));
    assert_eq!(range_completeness.len(), 2);
    assert!(range_completeness.iter().all(|range| range.complete_through == Version(2)));
}

#[test]
fn memory_changes_resume_inside_a_commit_after_erasure() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let Evidence::Applied { head, .. } =
        apply(&mut db, 2, vec![put(1, "first", b"unit/erase"), put(2, "second", b"unit/keep"), put(3, "third", b"unit/keep")])
        else { panic!("applied submit") };
    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let scope = ScopeFilter::Unrestricted;
    let start = ChangeCursor::Commit(Version(1));
    let one = ChangeLimits { events: 1, ..ChangeLimits::default() };
    let Changes::Page { cursor, through, groups, .. } = db.changes(start, Some(2), one, &selection, &scope).unwrap()
        else { panic!("first event") };
    let first = &groups[0].events[0];
    assert_eq!(first.receipt.commit, through.basis);
    assert_eq!(first.receipt.commit.version(), head.cut.through);
    assert_eq!(cursor, first.receipt.cursor());
    assert_eq!(first.change.id, [1]);

    let bytes = change_bytes(&first.change) as u32;
    let limit = ChangeLimits { bytes, ..ChangeLimits::default() };
    let Changes::Page { cursor: byte_cursor, .. } = db.changes(start, Some(2), limit, &selection, &scope).unwrap()
        else { panic!("byte-bounded event") };
    assert_eq!(byte_cursor, cursor);
    let too_small = ChangeLimits { bytes: bytes - 1, ..ChangeLimits::default() };
    let Changes::Page { cursor: indivisible, groups: alone, .. } = db.changes(start, Some(2), too_small, &selection, &scope).unwrap()
        else { panic!("first delivery alone") };
    assert_eq!(indivisible, cursor);
    assert_eq!(alone, groups);

    apply(&mut db, 3, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/erase".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    let Changes::Page { groups, .. } = db.changes(start, Some(2), one, &selection, &scope).unwrap()
        else { panic!("redacted first event") };
    let redacted = &groups[0].events[0];
    assert_eq!(redacted.receipt, first.receipt);
    assert_eq!(redacted.change.action, ChangeAction::Erased);
    assert!(redacted.change.before.is_empty());

    let Changes::Page { groups, cursor: advanced, .. } = db.changes(cursor, Some(2), one, &selection, &scope).unwrap()
        else { panic!("second event") };
    assert_eq!(groups[0].events[0].change.id, [2]);
    assert_eq!(groups[0].events[0].receipt.ordinal.get(), 2);
    let Changes::Page { groups, cursor: end, .. } = db.changes(advanced, Some(2), one, &selection, &scope).unwrap()
        else { panic!("third event") };
    assert_eq!(groups[0].events[0].change.id, [3]);
    assert_eq!(end, ChangeCursor::Commit(Version(2)));
}

#[test]
fn a_positioned_held_witness_drains_embedded_rows_before_invalidation() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    apply(&mut db, 1, vec![definition()]);
    let mut query = Query { shape: Shape::Count, ..text() };
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("match".into()),
    });
    let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(1), None)).unwrap();
    let answer = read.recorded_answers[0].as_ref().unwrap();
    assert!(db.register_held_witness(&answer.sealed, Some(&answer.recipe), &ScopeFilter::PublicOnly, true)
        .err().unwrap().is(&AnswerReadToken::invalid().kind));

    apply(&mut db, 2, vec![put(1, "match", b"unit/one"), put(2, "excluded", b"unit/two"), put(3, "match", b"unit/three")]);
    let watch = db.register_held_witness(&answer.sealed, Some(&answer.recipe), &scope, true).unwrap();
    assert_eq!(db.witness_gap(&watch, Version(1), Version(2), &scope, Timestamp(2)).unwrap(),
        FeedSpan::Covered(Some(Version(2))));
    assert!(db.witness_gap(&watch, Version(0), Version(2), &scope, Timestamp(2)).is_err());
    assert!(db.witness_gap(&watch, Version(1), Version(2), &ScopeFilter::PublicOnly, Timestamp(2)).is_err());
    let one = ChangeLimits { events: 1, ..ChangeLimits::default() };
    let page = |cursor| db.positioned_witness_changes(&watch, cursor, one, &scope, Timestamp(2)).unwrap();
    let WitnessChanges::Page(Changes::Page { cursor, groups, .. }) = page(ChangeCursor::Commit(Version(1)))
        else { panic!("first selected event") };
    assert_eq!(groups[0].events[0].change.id, [1]);
    assert_eq!(cursor, groups[0].events[0].receipt.cursor());
    let WitnessChanges::Page(Changes::Page { cursor, groups, .. }) = page(cursor)
        else { panic!("remaining events at the invalidating commit") };
    assert_eq!(groups[0].events[0].change.id, [3]);
    assert_eq!(groups[0].events[0].receipt.ordinal.get(), 3);
    assert_eq!(cursor, ChangeCursor::Commit(Version(2)));
    assert!(matches!(page(cursor), WitnessChanges::Invalidated(Version(2))));

    // A row source and a positioned interest must finish the same commit
    // even when one native delivery exhausts a transport page.
    let notice = db.register_held_witness(&answer.sealed, Some(&answer.recipe), &scope, false).unwrap();
    let rows = || feeds::Source::Rows(Selection {
        table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(),
        filter: None, projection: ChangeProjection::Full,
    });
    let merged = |after, sources| db.merged_changes(feeds::Window {
        after: Version(after), through: Version(2), sources, limits: one, scope: &scope,
        now: Timestamp(2), holds_nothing: false, work: Default::default(),
    }, |source, _, event| Ok::<_, ()>(Some((event.receipt.ordinal.get(), source)))).unwrap();
    let FeedSpan::Covered(feeds::Delivery::Page(page)) = merged(1, vec![rows(), feeds::Source::Witness(&watch)])
        else { panic!("the positioned witness still owes rows") };
    assert_eq!(page.groups[0].events, [(1, 0), (1, 1), (2, 0), (3, 0), (3, 1)]);
    assert_eq!(page.through.basis.version(), Version(2));
    assert!(matches!(merged(2, vec![rows(), feeds::Source::Witness(&watch)]),
        FeedSpan::Covered(feeds::Delivery::Invalidated { source: 1, observed }) if observed.basis.version() == Version(2)));
    // Neither a witness without a row source nor a complete witness
    // depends on the caller inferring emptiness from the target.
    assert!(matches!(merged(1, vec![feeds::Source::Witness(&watch), rows(), feeds::Source::Witness(&notice)]),
        FeedSpan::Covered(feeds::Delivery::Invalidated { source: 2, .. })));
    assert!(matches!(merged(2, vec![feeds::Source::Witness(&watch), feeds::Source::Witness(&notice)]),
        FeedSpan::Covered(feeds::Delivery::Invalidated { source: 0, .. })));

    db.reclaim(Version(2)).unwrap();
    assert!(db.register_held_witness(&answer.sealed, Some(&answer.recipe), &scope, true)
        .err().unwrap().is(&AnswerReadToken::invalid().kind));
}

/// The end of a feed says from where it goes on, whatever ended it and wherever the cursor stands in its commit.
#[test]
fn an_embedded_feed_that_ends_names_a_commit_after_its_cursor_from_which_it_goes_on() {
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }]);
    let labelled = |id, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "fox", unit) else { panic!("a put") };
        row.columns.insert("label".into(), Term::Value(Value::Binary(b"one".to_vec())));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![labelled(1, b"unit/ada")]);
    apply(&mut db, 3, vec![labelled(2, b"unit/bob"), labelled(3, b"unit/bob")]);
    let selection = Selection { table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), filter: None,
        projection: rtdb_typed::interest::ChangeProjection::Full };
    let reader = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), ..Default::default() });
    let read = |db: &MemoryDatabase, cursor| db.changes(cursor, None, ChangeLimits::default(), &selection, &reader).unwrap();
    let inside = |at, ordinal| ChangeCursor::Event { version: Version(at), ordinal: NonZeroU64::new(ordinal).unwrap() };
    let ends = |db: &MemoryDatabase, cursor: ChangeCursor, head| {
        let Changes::Expired(ended) = read(db, cursor) else { panic!("the feed ends at {cursor:?}") };
        assert_eq!(ended.end, FeedEnd::Anew { at: head });
        let next = ChangeCursor::Commit(Version(head));
        assert!(next != cursor && next.covers(cursor));
        assert!(matches!(read(db, next), Changes::Page { .. }));
    };
    apply(&mut db, 4, vec![erase_unit(b"unit/ada")]);
    for cursor in [ChangeCursor::Commit(Version(2)), inside(2, 1), ChangeCursor::Commit(Version(3)), inside(3, 1)] {
        ends(&db, cursor, 4);
    }
    db.reclaim(Version(4)).unwrap();
    apply(&mut db, 5, vec![labelled(4, b"unit/cid")]);
    for cursor in [ChangeCursor::Commit(Version(0)), ChangeCursor::Commit(Version(3)), inside(3, 2)] {
        ends(&db, cursor, 5);
        let whole = db.changes(cursor, None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap();
        let Changes::Expired(ended) = whole else { panic!("the history before the floor is gone") };
        assert_eq!(ended.end, FeedEnd::Retired { floor: 4 });
    }
    assert!(db.changes(ChangeCursor::Commit(Version(6)), None, ChangeLimits::default(), &selection, &reader).is_err(),
        "a cursor past the head did not expire");
}

#[test]
fn unchanged_reclaim_returns_the_exact_floor_without_copying_retained_roots() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let birth = db.cut();
    apply(&mut db, 1, vec![definition(), put(1, "fox", b"unit/one")]);
    let pinned = db.cut();
    let request = FeedPinRequest {
        database: DatabaseId(db.id), client_id: 7, after: pinned.basis.version(), until: Timestamp(10), class: PinClass::Read,
    };
    db.pin_feed(request, b"reader", PinTerms::default(), Timestamp(2)).unwrap();
    apply(&mut db, 3, vec![put(2, "fox", b"unit/two")]);
    let head = db.cut();
    let count = Query { shape: Shape::Count, ..text() };
    let read = complete(db.read(&[count], Some(pinned.basis.position()), &ScopeFilter::Unrestricted, 1 << 20, head.system_time, None)).unwrap();
    assert_eq!(read.result.answers[0].answer, Answer::Count(1));
    let answers = db.answers.lock().unwrap().clone();
    assert!(!answers.is_empty());
    for (requested, expected) in [(Version(0), birth), (head.basis.version(), pinned)] {
        assert_eq!(db.reclaim(requested).unwrap().floor, expected);
        let globals = db.named_global_history.clone();
        let history = db.history.clone();
        for request in [requested, Version(0), requested] {
            assert_eq!(db.reclaim(request).unwrap().floor, expected);
            assert_eq!(db.cut(), head);
            assert!(Arc::ptr_eq(&globals.0, &db.named_global_history.0));
            assert!(Arc::ptr_eq(&answers.0, &db.answers.lock().unwrap().0));
            assert_eq!(history.len(), db.history.len());
            for (at, entry) in &history {
                assert!(Arc::ptr_eq(entry, &db.history[at]));
            }
        }
    }
}

#[test]
fn reclaim_prunes_only_answers_strictly_below_the_floor() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let queries = [Query { shape: Shape::Count, ..text() }, Query {
        shape: Shape::PrimaryRows { project: Projection::All, limit: 8, after: None, include_system_from: false }, ..text()
    }];
    let mut observations = Vec::new();
    for time in 2..=4 {
        apply(&mut db, time, vec![put(time, "fox", b"unit/one")]);
        let cut = db.cut();
        let read = complete(db.read(&queries, None, &ScopeFilter::Unrestricted, 1 << 20, cut.system_time, None)).unwrap();
        for record in read.recorded_answers {
            observations.push((cut.basis.position(), record.unwrap()));
        }
    }
    let before = db.answers.lock().unwrap().clone();
    assert_eq!(before.len(), 6);
    for floor in [3, 4] {
        db.reclaim(Version(floor)).unwrap();
        let expected = before.keys().filter(|handle| handle.position >= floor).copied().collect::<Vec<_>>();
        assert_eq!(db.answers.lock().unwrap().keys().copied().collect::<Vec<_>>(), expected);
        for (position, record) in &observations {
            let opened = db.open_recorded_answer(&record.sealed, &record.recipe, &BTreeSet::new());
            assert_eq!(opened.is_ok(), *position >= floor);
        }
    }
}

#[test]
fn memory_reclaim_stops_at_live_hold_until_release() {
    use rtdb_history::history_pin::FeedPinRequest;
    use rtdb_value::error::NotFoundKind;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first fox", b"unit/one")]);
    let held = db.cut();
    apply(&mut db, 3, vec![put(1, "second fox", b"unit/one")]);

    let hold = FeedPinRequest { database: DatabaseId(db.id), client_id: 7, after: Version(held.basis.position()), until: Timestamp(10), class: rtdb_history::history_pin::PinClass::Read };
    let recorded = db.pin_feed(hold, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(4)).unwrap();
    assert!(recorded.basis.position() > held.basis.position());
    assert_eq!(db.pin_feed(FeedPinRequest { until: Timestamp(15), ..hold }, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(5)).unwrap(), recorded);
    assert_eq!(db.pin_feed(hold, b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(6)).unwrap(), recorded);
    assert_eq!(db.cut().system_time, Timestamp(5));

    apply(&mut db, 20, vec![put(2, "third fox", b"unit/two")]);
    db.witness_time(Timestamp(14));
    assert_eq!(db.reclaim(Version(db.cut().basis.position())).unwrap().floor, held);
    assert_eq!(hits(&db, Some(held.basis.position())).len(), 1);
    db.release_feed_pin(7, b"another reader", Timestamp(21)).unwrap();
    assert_eq!(db.reclaim(Version(db.cut().basis.position())).unwrap().floor, held);

    db.release_feed_pin(7, b"reader", Timestamp(22)).unwrap();
    let latest = db.cut();
    assert_eq!(db.reclaim(Version(latest.basis.position())).unwrap().floor, latest);
    let retired = complete(db.read(&[text()], Some(held.basis.position()), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(22), None)).err().unwrap();
    assert_eq!(retired.reason.kind, Kind::NotFound(NotFoundKind::CutRetired));
}

#[test]
fn journaled_cursor_edits_and_collection_restore_the_register_without_a_new_grant() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"one"), put(2, "second", b"two")]);
    let mut replay = db.fork_snapshot();
    let first = ChangeCursor::Event { version: Version(2), ordinal: NonZeroU64::MIN };
    let before = db.register_basis().unwrap();
    let mut pin = db.enroll_cursor(first, 7, b"reader", Timestamp(3), None).unwrap();
    let grant = db.journal_register(before).unwrap().unwrap();
    replay.install_register(&grant).unwrap();
    assert_eq!(replay.export_full_snapshot_bytes().unwrap(), db.export_full_snapshot_bytes().unwrap());
    assert!(replay.install_register(&grant).is_err());

    let before = db.register_basis().unwrap();
    db.advance_cursor_pin(&mut pin, ChangeCursor::Commit(Version(2)), Timestamp(4)).unwrap();
    let ack = db.journal_register(before).unwrap().unwrap();
    assert_eq!(db.cut(), replay.cut(), "an acknowledgement inside a commit can take no position");
    replay.install_register(&ack).unwrap();
    assert!(replay.install_register(&ack).is_err());
    assert_eq!(replay.export_full_snapshot_bytes().unwrap(), db.export_full_snapshot_bytes().unwrap());
    assert!(replay.retention.tells_no_more(2, None));

    let target = db.cut().basis.version();
    let collection = db.journal_collection(target).unwrap();
    let raised = db.reclaim(target).unwrap();
    assert_eq!(raised.clamp.unwrap().at, 2);
    assert_eq!(replay.install_collection(&collection).unwrap(), raised);
    let mut checkpoint = MemoryDatabase::from_snapshot_bytes([9; 32], &replay.export_snapshot_bytes().unwrap()).unwrap();
    assert!(checkpoint.retention.tells_no_more(2, None));
    let before = db.register_basis().unwrap();
    db.release_cursor_pin(pin, Timestamp(5)).unwrap();
    let release = db.journal_register(before).unwrap().unwrap();
    checkpoint.install_register(&release).unwrap();
    assert_eq!(checkpoint.pin_register(&[]).occupancy.read, 0);
    assert_eq!(checkpoint.cut(), db.cut());
    assert!(checkpoint.install_collection(&collection).is_err());
}

#[test]
fn a_standalone_clock_decision_retires_bounded_receipts_and_lapsed_pins_without_moving_the_head() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let submit = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(50), [4; 24]).unwrap(),
        guards: Vec::new(), alternative: None, within: None, ops: vec![put(1, "once", b"unit/one")],
    };
    db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(2)).unwrap();
    db.enroll_cursor(ChangeCursor::Commit(Version(1)), 4, b"reader", Timestamp(3), None).unwrap();
    let mut replay = db.fork_snapshot();
    let through = Timestamp(i64::MAX);
    let clock = db.journal_clock(through).unwrap().unwrap();
    let cut = db.cut();
    db.witness_time(through);
    assert_eq!(db.reclaim_expired_receipts(), 1);
    replay.install_clock(&clock).unwrap();
    assert_eq!(replay.cut(), cut);
    assert_eq!(replay.pin_register(&[]).occupancy.read, 0);
    assert_eq!(replay.export_full_snapshot_bytes().unwrap(), db.export_full_snapshot_bytes().unwrap());
    assert!(replay.install_clock(&clock).is_err());
    assert!(replay.journal_clock(Timestamp(0)).unwrap().is_none());
}

#[test]
fn a_cursor_enrollment_is_charged_to_its_account_and_refused_by_its_quota_before_the_class() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/one")]);
    let after = ChangeCursor::Commit(Version(1));
    let census = rtdb_history::history_pin::PinAccount::of(b"census", 1);
    db.enroll_cursor(after, 1, b"reader", Timestamp(3), Some(census)).unwrap();
    let refused = db.enroll_cursor(after, 2, b"reader", Timestamp(4), Some(census))
        .err().expect("The second cursor exceeds the census quota");
    assert_eq!(rtdb_history::history_pin::refused_account(&refused), Some(census.id), "the account's quota refuses, naming the account");
    assert_eq!(rtdb_history::history_pin::refused_class(&refused), None, "the read class is not what refused");
    db.enroll_cursor(after, 3, b"reader", Timestamp(5), Some(rtdb_history::history_pin::PinAccount::of(b"query", 1))).unwrap();
}

#[test]
fn a_warned_cursor_reopens_in_its_full_share_and_fences_the_old_handle() {
    use rtdb_history::history_pin::{PinAccount, refused_account};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let after = ChangeCursor::Commit(Version(1));
    let account = PinAccount::of(b"cursor", 1);
    let old = db.enroll_cursor(after, 1, b"reader", Timestamp(2), Some(account)).unwrap();
    apply(&mut db, 3, vec![]);
    let before = db.cut();
    let replay = db.enroll_cursor(after, 1, b"reader", Timestamp(4), Some(account)).unwrap();
    assert_eq!(db.cut(), before);
    assert_eq!(replay.enrollment(), old.enrollment());
    assert_eq!(replay.warning_at(), old.warning_at());
    let warning = old.warning_at();
    db.witness_time(warning);
    db = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(db.cut(), before);
    assert_eq!(db.pin_register(&[]).occupancy.read, 1);
    let other = PinAccount::of(b"other", 1);
    assert!(db.enroll_cursor(after, 1, b"reader", warning, Some(other)).is_err());
    let new = db.enroll_cursor(after, 1, b"reader", warning, None).unwrap();
    assert!(new.warning_at() > warning);
    let later = Timestamp(warning.0 + 1);
    assert!(db.release_cursor_pin(old, later).is_err());
    let refused = db.enroll_cursor(after, 2, b"reader", later, Some(account)).err().expect("full account");
    assert_eq!(refused_account(&refused), Some(account.id));
    assert_eq!(db.pin_register(&[]).occupancy.read, 1);
    db.release_cursor_pin(new, later).unwrap();
    assert_eq!(db.pin_register(&[]).occupancy.read, 0);
}

#[test]
fn memory_cursor_pin_warns_while_retained_and_advances_only_on_acknowledgement() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/one"), put(2, "second", b"unit/two")]);
    let after = ChangeCursor::Commit(Version(1));
    let mut pin = db.enroll_cursor(after, 7, b"reader", Timestamp(3), None).unwrap();
    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let limits = ChangeLimits { events: 1, ..ChangeLimits::default() };
    let scope = ScopeFilter::Unrestricted;
    let read = |answer: Result<HeldFeed>| match answer.unwrap() {
        HeldFeed::Read(page) => page,
        ended => panic!("the pin holds the cursor: {ended:?}"),
    };
    let page = read(db.changes_held(&pin, after, Some(2), limits, &selection, &scope));
    assert_eq!(page.pin_lapsing, None);
    let Changes::Page { cursor, .. } = page.changes else { panic!("first event page") };
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), Version(1));

    db.advance_cursor_pin(&mut pin, cursor, Timestamp(4)).unwrap();
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), Version(2));
    assert!(db.advance_cursor_pin(&mut pin, after, Timestamp(5)).is_err());
    db.witness_time(pin.warning_at());
    let page = read(db.changes_held(&pin, cursor, Some(2), limits, &selection, &scope));
    let warning = page.pin_lapsing.expect("warning on the feed");
    assert_eq!(warning.cursor, cursor);
    assert!(warning.expires > pin.warning_at());
    let before = db.cut();
    db.advance_cursor_pin(&mut pin, ChangeCursor::Commit(Version(2)), Timestamp(4)).unwrap();
    assert_eq!(db.cut(), before);
    assert_eq!(db.pin_register(&[]).occupancy.read, 1);
    assert_eq!(db.changes_held(&pin, cursor, Some(2), limits, &selection, &scope).unwrap(), HeldFeed::Before { floor: Version(2) });
    assert_eq!(read(db.changes_held(&pin, ChangeCursor::Commit(Version(2)), Some(2), limits, &selection, &scope))
        .pin_lapsing.unwrap().expires, warning.expires);

    db.witness_time(warning.expires);
    let acknowledged = ChangeCursor::Commit(Version(2));
    assert_eq!(db.changes_held(&pin, acknowledged, None, limits, &selection, &scope).unwrap(), HeldFeed::Lapsed);
    let again = db.enroll_cursor(acknowledged, 7, b"reader", warning.expires, None).unwrap();
    assert_eq!(db.changes_held(&pin, acknowledged, None, limits, &selection, &scope).unwrap(), HeldFeed::Lapsed,
        "a later enrollment of the name is not the pin of this handle");
    read(db.changes_held(&again, acknowledged, None, limits, &selection, &scope));
    db.release_cursor_pin(again, Timestamp(warning.expires.0 + 1)).unwrap();
    let head = db.cut().basis.version();
    assert_eq!(db.reclaim(head).unwrap().floor.basis.version(), head);
    assert_eq!(db.changes_held(&pin, cursor, None, limits, &selection, &scope).unwrap(), HeldFeed::Before { floor: head });
}

#[test]
fn a_merged_lane_pin_covers_its_oldest_constituent_frontier() {
    use rtdb_typed::changes::lanes::{LaneCount, LaneProgress, Layout};
    use rtdb_domain::cell::{KeyHashRange, PLACE_CELLS};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"fixture/a")]);
    let initial = ChangeCursor::Commit(Version(1));
    let later = ChangeCursor::Commit(Version(2));
    let full = KeyHashRange::new(0, PLACE_CELLS).unwrap();
    let two = Layout { generation: Version(2), count: LaneCount::try_from(2).unwrap() };
    let joined = Layout { generation: Version(4), count: LaneCount::ONE };
    let progress = LaneProgress::new(initial);
    let progress = progress.advance(two, &progress.lane(two, 0).unwrap(), later, Version(3)).unwrap();
    let lane = progress.lane(joined, 0).unwrap();
    let selection = KeyedSelection::row_id(table(), b"one".to_vec(), full, false).unwrap();
    let pin = db.enroll_cursor(lane.retained_after(), 1, b"reader", Timestamp(3), None).unwrap();
    let ahead_pin = db.enroll_cursor(later, 2, b"reader", Timestamp(4), None).unwrap();
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), Version(1));
    let read = |db: &MemoryDatabase, pin| db.keyed_lane_changes_held(
        pin, &lane, Some(2), ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted,
    );
    assert!(matches!(read(&db, &pin).unwrap(), HeldFeed::Read(_)));
    assert_eq!(read(&db, &ahead_pin).unwrap(), HeldFeed::Before { floor: Version(2) });
    db.witness_time(pin.warning_at());
    let HeldFeed::Read(PinnedChanges { pin_lapsing: Some(warning), .. }) = read(&db, &pin).unwrap() else { panic!("a warned page") };
    assert_eq!(warning.cursor, initial);
    db.witness_time(warning.expires);
    assert_eq!(read(&db, &pin).unwrap(), HeldFeed::Lapsed);
}

#[test]
fn embedded_fork_and_restore_refuse_an_unregistered_cut() {
    use rtdb_value::error::BusyKind;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let head = db.cut();
    let missing = head.basis.position() + 1;
    let refused = db.fork([2; 16], missing, [8; 32], ForkShare::Branch(None));
    assert!(matches!(refused, Err(error) if error.is(&Kind::Busy(BusyKind::BasisAhead))));
    assert!(db.restore(missing, Timestamp(2)).unwrap_err().is(&Kind::Busy(BusyKind::BasisAhead)));
    assert_eq!(db.cut(), head);
}

#[test]
fn embedded_basis_fork_and_restore_agree_on_surviving_restore_endpoints() {
    use rtdb_value::error::ConflictKind;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let cap = db.cut().basis.version();
    apply(&mut db, 2, vec![put(1, "undone", b"unit/one")]);
    let undone = db.cut().basis.version();
    let marker = db.restore(cap.0, Timestamp(3)).unwrap();
    let open = |db: &MemoryDatabase, version| db.open_retained(BasisSelector::Exact(version))
        .map(|basis| (basis.cut(), basis.recorded_time()));

    assert_eq!(open(&db, cap).unwrap(), (Cut::new([1; 16], cap.0), Some(Timestamp(1))));
    assert_eq!(open(&db, marker.basis.version()).unwrap(), (marker.basis, Some(Timestamp(3))));
    assert_eq!(db.open_retained(BasisSelector::Head).unwrap().cut(), marker.basis);
    let kind = Kind::Conflict(ConflictKind::CutUndone);
    assert_eq!(open(&db, undone).unwrap_err().kind, kind);
    assert!(matches!(db.fork([2; 16], undone.0, [8; 32], ForkShare::Branch(None)), Err(error) if error.kind == kind));
    assert_eq!(db.restore(undone.0, Timestamp(4)).unwrap_err().kind, kind);
    assert_eq!(db.cut(), marker);
    let child = db.fork([2; 16], cap.0, [8; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(child.birth_position(), cap.0);
    assert_eq!(child.cut().basis.position(), marker.basis.position() + 1);
    assert_eq!(open(&child, undone).unwrap_err().kind, kind);
}

#[test]
fn an_embedded_read_reports_the_order_time_of_its_head_at_every_cut() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    assert_eq!(db.order_time(), None);
    apply(&mut db, 10, vec![definition()]);
    let kept = db.cut();
    apply(&mut db, 20, vec![put(1, "undone", b"unit/one")]);
    let times = |db: &MemoryDatabase, at| {
        let read = complete(db.read(&[], Some(at), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(5), None)).unwrap();
        (read.cut.system_time, read.order_time.map(|time| time.timestamp()))
    };

    assert_eq!(times(&db, kept.basis.position()), (Timestamp(10), Some(Timestamp(20))));
    db.restore(kept.basis.position(), Timestamp(21)).unwrap();
    assert_eq!(times(&db, kept.basis.position()), (Timestamp(10), Some(Timestamp(21))));
}

#[test]
fn memory_reclaim_honors_witnessed_expiry_and_linked_fork_birth() {
    use rtdb_history::history_pin::FeedPinRequest;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let after = db.cut();
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    let birth = db.cut();
    let child = db.fork([2; 16], birth.basis.position(), [8; 32], ForkShare::Branch(None)).unwrap();
    db.pin_feed(FeedPinRequest { database: DatabaseId(db.id), client_id: 7, after: Version(after.basis.position()), until: Timestamp(4), class: rtdb_history::history_pin::PinClass::Read },
        b"reader", rtdb_history::history_pin::PinTerms::default(), Timestamp(3)).unwrap();
    let head = db.cut();

    assert_eq!(db.reclaim(Version(head.basis.position())).unwrap().floor, after);
    db.witness_time(Timestamp(4));
    db.witness_time(Timestamp(3));
    assert_eq!(db.reclaim(Version(head.basis.position())).unwrap().floor, birth);
    drop(child);
    assert_eq!(db.reclaim(Version(head.basis.position())).unwrap().floor, head);
}

#[test]
fn memory_fork_can_erase_after_its_last_open_ancestor_ends() {
    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut root, 1, vec![definition()]);
    apply(&mut root, 2, vec![put(1, "fox", b"unit/subject")]);
    let at = root.cut().basis.position();
    let mut parent = root.fork([2; 16], at, [8; 32], ForkShare::Branch(None)).unwrap();
    let mut promoted = parent.fork([3; 16], at, [7; 32], ForkShare::Branch(None)).unwrap();
    let mut sibling = root.fork([4; 16], at, [6; 32], ForkShare::Branch(None)).unwrap();
    let mut descendant = promoted.fork([5; 16], at, [5; 32], ForkShare::Branch(None)).unwrap();
    parent.seal().unwrap();

    let erase = Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/subject".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    });
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(promoted.id)).bytes(), retry_key: perpetual_key(3),
        guards: Vec::new(), alternative: None, within: None, ops: vec![erase.clone()],
    };
    let visibility = DecisionScope::unrestricted();
    assert_eq!(promoted.submit(&request, [4; 32], &visibility, Timestamp(3)), Err(Refusal::InvalidMutation { mutation: 0 }));
    root.drop_database().unwrap();

    let Evidence::Applied { erasures, .. } = promoted.submit(&request, [4; 32], &visibility, Timestamp(3)).unwrap()
        else { panic!("promoted fork's erase applies") };
    assert!(hits(&promoted, Some(at)).is_empty());
    assert_eq!(hits(&parent, None).len(), 1);
    assert_eq!(hits(&sibling, None).len(), 1);
    assert!(hits(&descendant, None).is_empty());

    let Evidence::Applied { erasures: other, .. } = apply(&mut sibling, 4, vec![erase]) else { panic!("sibling's erase applies") };
    assert_eq!(erasures, other);
    let (issuer, below) = (DatabaseId(promoted.id), DatabaseId(descendant.id));
    assert_eq!(promoted.purged_members(&erasures[0]), [(issuer, Some(Timestamp(3))), (below, None)]);
    assert_eq!(sibling.purged_members(&other[0]), [(DatabaseId(sibling.id), Some(Timestamp(4)))]);
    descendant.purge(Timestamp(5)).unwrap();
    assert_eq!(promoted.purged_members(&erasures[0]), [(issuer, Some(Timestamp(3))), (below, Some(Timestamp(5)))]);
}

#[test]
fn memory_linked_purge_publishes_one_ordered_invalidation() {
    let scope = ScopeFilter::Unrestricted;
    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut root, 1, vec![definition()]);
    apply(&mut root, 2, vec![put(1, "fox", b"unit/subject")]);
    let mut fork = root.fork([2; 16], root.cut().basis.position(), [8; 32], ForkShare::Branch(None)).unwrap();
    let birth = fork.cut().basis.position();
    apply(&mut fork, 3, vec![put(2, "owl", b"unit/other")]);
    let read = complete(fork.read(&[text()], None, &scope, 1 << 20, Timestamp(3), None)).unwrap();
    let witness = fork.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();

    apply(&mut root, 4, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/subject".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    let before = fork.cut();
    assert_eq!(fork.witness_changes(&witness, &scope, Timestamp(4)).unwrap(), None);

    fork.purge(Timestamp(5)).unwrap();
    let boundary = fork.cut();
    assert_eq!(boundary.basis.position(), before.basis.position() + 1);
    assert_eq!(boundary.system_time, Timestamp(5));
    assert_eq!(fork.witness_changes(&witness, &scope, Timestamp(5)).unwrap(), Some(Version(boundary.basis.position())));

    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let Changes::Page { groups, through, .. } = fork.changes(ChangeCursor::Commit(Version(birth)), None, ChangeLimits::default(), &selection, &scope).unwrap()
        else { panic!("child change page") };
    assert_eq!(through, boundary);
    assert_eq!(groups.iter().map(|group| group.at.0).collect::<Vec<_>>(), [before.basis.position(), boundary.basis.position()]);
    assert!(matches!(groups[0].events[0].change.action, ChangeAction::Put(_)));
    assert_eq!(groups[1].events[0].change.id, [1]);
    assert_eq!(groups[1].events[0].change.action, ChangeAction::Erased);
    assert!(groups[1].events[0].change.before.is_empty());
    fork.purge(Timestamp(6)).unwrap();
    assert_eq!(fork.cut(), boundary);
}

#[test]
fn memory_purge_waits_for_each_fork_and_removes_retained_change_images() {
    use rtdb_typed::purge::ErasureState;

    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut root, 1, vec![definition()]);
    let start = root.cut().basis.position();
    apply(&mut root, 2, vec![put(1, "secret fox", b"unit/subject")]);
    let original = root.cut().basis.position();
    let mut fork = root.fork([2; 16], original, [8; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut root, 3, vec![put(1, "new fox", b"unit/other")]);
    let Evidence::Applied { erasures, .. } = apply(&mut root, 4, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/subject".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]) else { panic!("applied erase") };

    let id = &erasures[0];
    let erased_at = root.cut();
    assert!(hits(&root, Some(original)).is_empty());
    assert!(hits(&fork, Some(original)).is_empty());
    assert!(matches!(root.erase_status(id).unwrap(), ErasureState::Pending { family_masked: true, .. }));

    let selection = Selection { table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let Changes::Page { groups, .. } = root.changes(ChangeCursor::Commit(Version(start)), None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap()
        else { panic!("retained change page") };
    assert_eq!(groups.iter().map(|group| group.at).collect::<Vec<_>>(), [Version(2), Version(3), Version(4)]);
    assert!(groups.iter().flat_map(|group| &group.events).all(|event| event.change.before.is_empty()));
    assert!(matches!(groups[0].events[0].change.action, ChangeAction::Erased));
    assert!(matches!(groups[2].events[0].change.action, ChangeAction::Erased));

    fork.purge(Timestamp(3)).unwrap();
    assert!(matches!(root.erase_status(id).unwrap(), ErasureState::Pending { .. }));
    fork.purge(Timestamp(5)).unwrap();
    let ErasureState::Pending { erased, family_masked: true, .. } = root.erase_status(id).unwrap() else { panic!("the keys stay") };
    assert_eq!(erased, erased_at);
    assert_eq!(root.purged_members(id), [(DatabaseId(root.id), Some(Timestamp(4))), (DatabaseId(fork.id), Some(Timestamp(5)))]);
    assert!(fork.history.values().flat_map(|entry| entry.state.events()).all(|event| event.row().is_none()));
}

#[test]
fn an_erasure_asked_for_before_its_commit_is_due_from_then_and_one_asked_for_later_is_refused() {
    use rtdb_typed::purge::ErasureState;

    const MONTH: i64 = 30 * 24 * 60 * 60 * 1_000_000;
    let erase = |requested| Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/subject".to_vec()]), permit: [9; 32], hold: None, requested_at: Some(Timestamp(requested)),
    });
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let before = db.cut();
    let foreseen = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
        guards: Vec::new(), alternative: None, within: None, ops: vec![erase(3)],
    };
    assert_eq!(db.submit(&foreseen, [4; 32], &DecisionScope::unrestricted(), Timestamp(2)), Err(Refusal::InvalidMutation { mutation: 0 }));
    assert_eq!(db.cut(), before, "nothing is erased");

    // The earliest request of the batch counts, and a deadline that has passed is stated as it is.
    let asked = -MONTH - 5;
    let Evidence::Applied { erasures, .. } = apply(&mut db, 4, vec![erase(4), erase(asked)]) else { panic!("applied erase") };
    for id in &erasures {
        let ErasureState::Purged { erased, requested_at, observed, erase_by, .. } = db.erase_status(id).unwrap() else { panic!("purged") };
        assert_eq!((requested_at, erased.system_time, erase_by), (Some(Timestamp(asked)), Timestamp(4), Timestamp(-5)));
        assert!(observed > erase_by, "the receipt shows that the erase was late");
    }
}

#[test]
fn memory_erase_removes_ranked_hits_and_corpus_statistics_at_its_cut() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/kept"), put(2, "fox fox fox", b"unit/removed"), put(3, "owl", b"unit/kept")]);
    let before = hits(&db, None);
    let Evidence::Applied { erasures, .. } = apply(&mut db, 3, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/removed".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]) else { panic!("applied erase") };
    let rtdb_typed::purge::ErasureState::Pending { erased, .. } = db.erase_status(&erasures[0]).unwrap()
        else { panic!("the key of the row stays") };
    let at = erased.basis.position();
    let mut comparison = MemoryDatabase::create([2; 16], [9; 32]);
    apply(&mut comparison, 1, vec![definition()]);
    apply(&mut comparison, 2, vec![put(1, "fox", b"unit/kept"), put(3, "owl", b"unit/kept")]);
    assert_eq!(before.len(), 2);
    let after = hits(&db, Some(at));
    assert_eq!(after.iter().map(|(id, _)| id.as_slice()).collect::<Vec<_>>(), vec![&[1][..]]);
    assert_eq!(after, hits(&comparison, None));
    assert_ne!(before.iter().find(|(id, _)| id.as_slice() == [1]).unwrap().1, after[0].1);
}

#[test]
fn total_witness_rechecks_when_only_frame_time_changes() {
    use rtdb_index::total::TotalFrame;

    let scope = ScopeFilter::Unrestricted;
    for moving in [false, true] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = !moving;
        def.valid_mode = (moving).into();
        def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
            on_expire: Default::default(), bound: None,
        } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let Mutation::Put { table, mut row } = put(1, "fox", b"unit/subject") else { unreachable!() };
        if moving {
            row.valid_from = Some(rtdb_typed::submit::Instant::At(2));
            row.valid_to = Some(rtdb_typed::submit::Instant::At(8));
        } else {
            row.expires = Some(rtdb_typed::submit::Instant::At(10));
        }
        apply(&mut db, 2, vec![Mutation::Put { table, row }]);
        let cut = db.cut();

        let read = |now, valid| {
            let mut query = text();
            query.predicate.valid = valid;
            query.shape = Shape::Total { index: "total".into(), group: Vec::new(), frame: Some(TotalFrame {
                live_at: Timestamp(now), moving_valid_time: moving,
            }) };
            complete(db.read(&[query], Some(cut.basis.position()), &scope, 1 << 20, Timestamp(now), None)).unwrap()
        };
        let before = read(5, if moving { ValidSelect::At(3) } else { ValidSelect::All });
        assert_eq!(before.result.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
        let registration = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(9)).unwrap(), None);
        // An idle feed wakes at the first instant time alone can change the answer, with no commit.
        assert_eq!(db.witness_verdict(&registration, &scope, Timestamp(5)).unwrap(),
            WitnessVerdict::Stable { recheck_at: Some(Timestamp(10)) });
        assert_eq!(db.witness_verdict(&registration, &scope, Timestamp(9)).unwrap(),
            WitnessVerdict::Stable { recheck_at: Some(Timestamp(10)) });

        let after = read(10, if moving { ValidSelect::At(8) } else { ValidSelect::All });
        assert_eq!(after.result.answers[0].answer, Answer::Total { count: 0, sums: Vec::new() });
        assert_eq!(db.cut(), cut);
        assert_eq!(db.witness_changes(&registration, &scope, Timestamp(10)).unwrap(), Some(Version(cut.basis.position())));
        assert_eq!(db.witness_verdict(&registration, &scope, Timestamp(10)).unwrap(),
            WitnessVerdict::Invalidated(Version(cut.basis.position())));
    }
}

#[test]
fn a_moving_total_witness_and_answer_guard_net_handoffs() {
    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = (true).into();
    def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
        on_expire: Default::default(), bound: None,
    } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let slice = |id, from, to| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/subject") else { unreachable!() };
        row.valid_from = Some(rtdb_typed::submit::Instant::At(from));
        row.valid_to = Some(rtdb_typed::submit::Instant::At(to));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![slice(1, 2, 8), slice(2, 8, 12)]);
    let mut query = text();
    query.predicate.valid = ValidSelect::At(3);
    query.shape = Shape::Total { index: "total".into(), group: Vec::new(), frame: Some(TotalFrame {
        live_at: Timestamp(5), moving_valid_time: true,
    }) };
    let fixed = Query {
        shape: Shape::Total { index: "total".into(), group: Vec::new(), frame: Some(TotalFrame {
            live_at: Timestamp(5), moving_valid_time: false,
        }) },
        ..query.clone()
    };
    let before = complete(db.read(&[query, fixed], None, &scope, 1 << 20, Timestamp(5), None)).unwrap();
    assert_eq!(before.result.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
    assert_eq!(before.result.answers[1].answer, before.result.answers[0].answer);
    let registration = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    let check = |db: &mut MemoryDatabase, observation: usize, time: u8, key: u8| {
        let request = Submit { fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(key),
            guards: vec![before.recorded_answers[observation].as_ref().unwrap().clone().guard()],
            ops: Vec::new(), alternative: None, within: None };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(10)).unwrap(), Some(before.cut.basis.version()));
    assert!(matches!(check(&mut db, 0, 10, 10), Ok(Evidence::Validated { .. })));
    apply(&mut db, 14, vec![slice(3, 12, 16)]);
    assert!(db.witness_changes(&registration, &scope, Timestamp(14)).unwrap().is_some());
    let handoff = check(&mut db, 0, 15, 11);
    assert!(matches!(handoff, Ok(Evidence::Validated { .. })), "{handoff:?}");
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(18)).unwrap(), Some(db.cut().basis.version()));
    assert!(matches!(check(&mut db, 0, 18, 12), Err(Refusal::AssertFailed { guard: 0, .. })));
    assert!(matches!(check(&mut db, 1, 18, 13), Ok(Evidence::Validated { .. })));
}

#[test]
fn empty_registry_does_not_discharge_the_read_clock_or_hide_the_guard_ordinal() {
    use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut data) = definition() else { unreachable!() };
    data.valid_mode = true.into();
    let grants = TableName::new("app", "grants").unwrap();
    let catalog = TableDef {
        table: grants.clone(),
        columns: vec![
            ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_group".into(), kind: IndexKind::Ordered { columns: vec!["group".into(), "member".into()] } }],
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(catalog)]);
    let selected = Predicate {
        table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::Present(10),
        filter: Some(Filter::PlaceSet { membership: IndexedMembership {
            registry: MembershipRegistry {
                table: grants.clone(), index: "by_group".into(), place: b"grant-index".to_vec(),
                valid: None, member_column: "member".into(),
            },
            selector: MembershipSelector::Prefix(vec![Value::Utf8("cleared".into())]),
        }, residual: None }),
    };
    for (key, guard) in [
        (2, Guard::Absent { predicate: selected.clone() }),
        (3, Guard::Unchanged { predicate: selected.clone(), since: 1 }),
    ] {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(key),
            guards: vec![Guard::Absent { predicate: Predicate { valid: ValidSelect::Present(9), ..selected.clone() } }, guard],
            ops: Vec::new(), alternative: None, within: None,
        };
        assert!(matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(9)),
            Err(Refusal::AssertFailed { guard: 1, .. })));
    }
}

#[test]
fn one_indexed_place_set_reads_and_watches_more_than_sixty_four_members() {
    use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    let Mutation::Define(mut data) = definition() else { unreachable!() };
    data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
    let grants = TableName::new("app", "grants").unwrap();
    let catalog = TableDef {
        table: grants.clone(),
        columns: vec![
            ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_group".into(), kind: IndexKind::Ordered { columns: vec!["group".into(), "member".into()] } }],
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(catalog)]);
    let member = |number| format!("tenant\0{number:03}").into_bytes();
    let data_row = |number| {
        let Mutation::Put { table, mut row } = put(number, "fox", b"unit/public") else { unreachable!() };
        row.place = member(number);
        Mutation::Put { table, row }
    };
    let grant = |number, group: &str| Mutation::Put { table: grants.clone(), row: PutRow {
        bound_debits: Default::default(),
        id: format!("grant-{number}").into_bytes(), place: b"grant-index".to_vec(), units: BTreeSet::from([b"unit/grants".to_vec()]),
        expires: None, valid_from: None, valid_to: None,
        columns: BTreeMap::from([
            ("group".into(), Term::Value(Value::Utf8(group.into()))),
            ("member".into(), Term::Value(Value::Binary(member(number)))),
        ]),
    } };
    apply(&mut db, 2, (0..70).map(data_row).chain((0..69).map(|id| grant(id, "cleared"))).collect());
    let query = Query {
        predicate: Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::All,
            filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: grants.clone(), index: "by_group".into(), place: b"grant-index".to_vec(),
                    valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Prefix(vec![Value::Utf8("cleared".into())]),
            }, residual: None }),
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
    let initial = read(&db);
    assert_eq!(initial.result.answers[0].answer, Answer::Count(69));
    let sealed = initial.witnesses[0].as_ref().unwrap();
    let watch = db.register_witness(sealed, &scope).unwrap();
    let check_answer = |db: &mut MemoryDatabase, read: &MemoryRead, retry_key: u8, time: i64| {
        let submit = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(retry_key),
            guards: vec![read.recorded_answers[0].as_ref().unwrap().clone().guard()],
            alternative: None, within: None, ops: Vec::new(),
        };
        db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(time))
    };

    apply(&mut db, 3, vec![grant(69, "other"), data_row(70)]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(3)).unwrap(), None);
    assert!(matches!(check_answer(&mut db, &initial, 93, 4), Ok(Evidence::Validated { .. })));

    apply(&mut db, 4, vec![grant(69, "cleared")]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
    let current = read(&db);
    assert_eq!(current.result.answers[0].answer, Answer::Count(70));
    let current_watch = db.register_witness(current.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    let submit = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(5),
        guards: vec![Guard::Witnessed { sealed: sealed.clone() }], alternative: None, within: None, ops: Vec::new(),
    };
    assert!(matches!(db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(5)), Err(Refusal::AssertFailed { guard: 0, .. })));
    assert!(matches!(check_answer(&mut db, &initial, 95, 5), Err(Refusal::AssertFailed { guard: 0, .. })));

    apply(&mut db, 6, vec![grant(95, "cleared")]);
    assert_eq!(db.witness_changes(&current_watch, &scope, Timestamp(6)).unwrap(), Some(db.cut().basis.version()));
    assert_eq!(read(&db).result.answers[0].answer, Answer::Count(70));
    assert!(matches!(check_answer(&mut db, &current, 97, 7), Ok(Evidence::Validated { .. })));
}

#[test]
fn indexed_place_set_range_uses_one_retained_cut_and_fixed_valid_window() {
    use rtdb_typed::filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector};
    use rtdb_typed::submit::Instant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    let Mutation::Define(mut data) = definition() else { unreachable!() };
    data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
    let registry = TableName::new("app", "registry").unwrap();
    let definition = TableDef {
        table: registry.clone(),
        columns: vec![
            ColumnDef { name: "rank".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ColumnDef { name: "member".into(), ty: ColumnType::Id, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] } }],
        valid_mode: true.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(definition)]);
    let grant = |id: &[u8], rank, from, to| Mutation::Put { table: registry.clone(), row: PutRow {
        bound_debits: Default::default(),
        id: [b"grant-".as_slice(), id].concat(), place: b"registry".to_vec(), units: BTreeSet::from([b"authority".to_vec()]),
        valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(to)), expires: None,
        columns: BTreeMap::from([
            ("rank".into(), Term::Value(Value::Int64(rank))),
            ("member".into(), Term::Value(Value::Id(id.to_vec()))),
        ]),
    } };
    let member = |id: u8, place: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "note", b"unit/data") else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    };
    let a = b"tenant\0a";
    let b = b"tenant\0b";
    let c = b"tenant\0c";
    apply(&mut db, 2, vec![
        member(1, a), member(2, b), member(3, c),
        grant(a, 10, 0, 100), grant(b, 20, 0, 100), grant(c, 9, 0, 100),
    ]);
    let query = Query {
        predicate: Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::All,
            filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: registry.clone(), index: "by_rank".into(), place: b"registry".to_vec(),
                    valid: Some(ValidSelect::At(25)), member_column: "member".into(),
                },
                selector: MembershipSelector::Range { lower: Some(vec![Value::Int64(10)]), upper: Some(vec![Value::Int64(20)]) },
            }, residual: None }),
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let read = |db: &MemoryDatabase, at, query: &Query| complete(db.read(std::slice::from_ref(query), at, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
    let initial = read(&db, None, &query);
    assert_eq!(initial.result.answers[0].answer, Answer::Count(1));
    let seal = initial.witnesses[0].as_ref().unwrap();
    let watch = db.register_witness(seal, &scope).unwrap();
    apply(&mut db, 3, vec![grant(c, 11, 50, 80)]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(3)).unwrap(), None);
    apply(&mut db, 4, vec![grant(b, 19, 20, 30)]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
    assert_eq!(read(&db, None, &query).result.answers[0].answer, Answer::Count(2));
    assert_eq!(read(&db, Some(initial.cut.basis.position()), &query).result.answers[0].answer, Answer::Count(1));
    let check = |db: &mut MemoryDatabase, retry, guard| db.submit(&Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(retry), guards: vec![guard],
        alternative: None, within: None, ops: Vec::new(),
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(5));
    assert!(matches!(check(&mut db, 5, Guard::Witnessed { sealed: seal.clone() }), Err(Refusal::AssertFailed { guard: 0, .. })));
    let recorded = initial.recorded_answers[0].as_ref().unwrap().clone();
    assert!(matches!(check(&mut db, 6, recorded.guard()), Err(Refusal::AssertFailed { guard: 0, .. })));

    let mut prefix = query.clone();
    let Some(Filter::PlaceSet { membership, .. }) = &mut prefix.predicate.filter else { unreachable!() };
    membership.selector = MembershipSelector::Prefix(vec![Value::Int64(10)]);
    membership.registry.valid = None;
    assert_eq!(read(&db, None, &prefix).result.answers[0].answer, Answer::Count(1));
    let mut group = prefix;
    let Some(Filter::PlaceSet { membership, .. }) = &mut group.predicate.filter else { unreachable!() };
    membership.selector = MembershipSelector::Group(vec![Value::Int64(10), Value::Id(a.to_vec())]);
    assert_eq!(read(&db, None, &group).result.answers[0].answer, Answer::Count(1));
    for invalid_column in ["missing", "rank"] {
        let Some(Filter::PlaceSet { membership, .. }) = &mut group.predicate.filter else { unreachable!() };
        membership.registry.member_column = invalid_column.into();
        let refused = complete(db.read(&[group.clone()], None, &scope, 1 << 20, db.cut().system_time, None));
        assert_eq!(refused.err().unwrap().reason.code, rtdb_typed::errors::INVALID_PREDICATE);
    }
    let limit = read::SECTION_PAGE_WORK;
    for (batch, start) in (0..limit).step_by(64).enumerate() {
        let rows = (start..(start + 64).min(limit)).map(|n| {
            let Mutation::Put { table, mut row } = member(1, a) else { unreachable!() };
            row.id = format!("page-{n}").into_bytes();
            row.columns.insert("body".into(), Term::Value(Value::Utf8(format!("key-{n}"))));
            Mutation::Put { table, row }
        }).collect();
        apply(&mut db, u8::try_from(batch + 7).unwrap(), rows);
    }
    let grouped = Query {
        shape: Shape::Aggregate { group_by: vec!["body".into()], measures: vec![rtdb_typed::query::Measure::Count] },
        ..query
    };
    let page = complete(db.read(&[grouped], None, &scope, 1 << 26, Timestamp(90), None)).unwrap();
    assert!(matches!(page.result.answers[0].answer, Answer::SectionAggregate { resume: Some(_), .. }));
    let observed = page.recorded_answers[0].as_ref().unwrap();
    let judge = |db: &mut MemoryDatabase, time| db.submit(&Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![observed.clone().guard()], alternative: None, within: None, ops: Vec::new(),
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)));
    apply(&mut db, 91, vec![grant(b, 20, 20, 30)]);
    assert!(matches!(judge(&mut db, 92), Ok(Evidence::Validated { .. })));
    apply(&mut db, 93, vec![grant(a, 20, 20, 30)]);
    assert!(matches!(judge(&mut db, 94), Err(Refusal::AssertFailed { guard: 0, .. })));
}

#[test]
fn a_place_set_union_deduplicates_before_count_and_witnesses_each_selector() {
    use rtdb_typed::filter::{Filter, MembershipInterval, MembershipIntervalSet, MembershipRegistry, PlaceSetSelector, PlaceSetUnion};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    let Mutation::Define(mut data) = definition() else { unreachable!() };
    data.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } });
    let registry = TableName::new("app", "registry").unwrap();
    apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(TableDef {
        table: registry.clone(),
        columns: vec![
            ColumnDef { name: "rank".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ColumnDef { name: "member".into(), ty: ColumnType::Id, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "member".into()] } }],
        valid_mode: true.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    })]);
    let grant = |id, member: &[u8], rank, from| Mutation::Put { table: registry.clone(), row: PutRow {
        bound_debits: Default::default(),
        id: vec![id], place: b"registry".to_vec(), units: BTreeSet::from([b"authority".to_vec()]),
        valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(from + 10)), expires: None,
        columns: BTreeMap::from([
            ("rank".into(), Term::Value(Value::Int64(rank))),
            ("member".into(), Term::Value(Value::Id(member.to_vec()))),
        ]),
    } };
    let member = |id, place: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "note", b"unit/data") else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    };
    let a = b"team\0a";
    let b = b"other\0b";
    let c = b"other\0c";
    let exact = b"direct\0compound\0destination";
    apply(&mut db, 2, vec![
        member(1, a), member(2, b), member(3, c), member(4, exact),
        grant(1, a, 10, 20), grant(2, a, 15, 20), grant(3, b, 40, 20),
    ]);
    let interval = |family: &[u8], lower, upper| MembershipInterval {
        family: family.to_vec(),
        lower: Some(vec![Value::Int64(lower)]),
        upper: Some(vec![Value::Int64(upper)]),
    };
    let selector = PlaceSetSelector::IndexedIntervals {
        registry: MembershipRegistry {
            table: registry.clone(), index: "by_rank".into(), place: b"registry".to_vec(),
            valid: Some(ValidSelect::At(25)), member_column: "member".into(),
        },
        intervals: MembershipIntervalSet::new(vec![
            interval(b"team", 10, 12), interval(b"team", 15, 17), interval(b"other", 40, 45),
        ]).unwrap(),
    };
    let query = Query {
        predicate: Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::PlaceSetUnion {
                union: PlaceSetUnion::new([
                    selector,
                    PlaceSetSelector::ExactDestination(exact.to_vec()),
                    PlaceSetSelector::ExactDestination(a.to_vec()),
                    PlaceSetSelector::ExactDestination(exact.to_vec()),
                ]).unwrap(),
                residual: None,
            }),
        },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let unsigned = Query {
        shape: Shape::Rows { project: rtdb_typed::query::Projection::All, order: Vec::new(), limit: 10, after: None },
        ..query.clone()
    };
    let observed = complete(db.read(&[unsigned, query.clone()], None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
    let Answer::Rows { rows, .. } = &observed.result.answers[0].answer else { panic!("expected decoded rows"); };
    assert_eq!(rows.iter().map(|(row, _)| row.place.clone()).collect::<BTreeSet<_>>(),
        BTreeSet::from([a.to_vec(), b.to_vec(), exact.to_vec()]));
    let unsigned_seal = observed.witnesses[0].as_ref().unwrap();
    let unsigned_watch = db.register_witness(unsigned_seal, &scope).unwrap();
    assert_eq!(unsigned_watch.0.evidence.footprint().row_scope().unwrap().0.len(), 3);
    let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
    let initial = read(&db);
    assert_eq!(initial.result.answers[0].answer, Answer::Count(3));
    let seal = initial.witnesses[0].as_ref().unwrap();
    let watch = db.register_witness(seal, &scope).unwrap();
    let recorded = initial.recorded_answers[0].as_ref().unwrap();
    let held = db.register_held_witness(&recorded.sealed, None, &scope, true).unwrap();
    let inline = db.register_positioned_witness(unsigned_seal, &scope).unwrap();
    assert_eq!(held.0.rows(), inline.0.rows());
    assert_eq!(watch.0.evidence.footprint().memberships().count(), 3);
    let grants = &db.state.tables[&registry];
    let mut scans = 0;
    let mut replay = read::RegistryReplay::for_predicate(&query.predicate);
    let dependencies: Vec<_> = watch.0.evidence.footprint().memberships().collect();
    let mut union = BTreeSet::new();
    let rows = grants.rows.values().flat_map(|events| grants.visible(events, |_| false))
        .map(|(row, _)| row).collect::<predecessor::ReplayRows<'_>>();
    for dependency in dependencies.iter().chain(&dependencies) {
        let places = replay.take_members(&grants.def.def, grants.generation, dependency,
            rows.iter().inspect(|_| scans += 1), RowAccess::All, None).unwrap();
        union.extend(places);
    }
    assert_eq!(scans, 3);
    assert_eq!(union, BTreeSet::from([a.to_vec(), b.to_vec()]));
    let mut direct_union = BTreeSet::new();
    for &dependency in &dependencies {
        let mut single = read::RegistryReplay::for_ranges(std::iter::once(dependency));
        direct_union.extend(single.take_members(&grants.def.def, grants.generation, dependency,
            rows.iter(), RowAccess::All, None).unwrap());
    }
    assert_eq!(direct_union, union);
    let mut team: Vec<_> = dependencies.iter().copied().filter(|d| d.family == b"team").collect();
    team.sort_by(|x, y| x.range.0.cmp(&y.range.0));
    let mut both = (*team[0]).clone();
    both.range.1.clone_from(&team[1].range.1);
    let mut overlap = read::RegistryReplay::for_ranges([&both, team[1]].into_iter());
    assert_eq!(overlap.take_members(&grants.def.def, grants.generation, &both,
        rows.iter(), RowAccess::All, None).unwrap(), BTreeSet::from([a.to_vec()]));
    assert!(overlap.take_members(&grants.def.def, grants.generation, team[1],
        rows.iter(), RowAccess::All, None).unwrap().is_empty());
    let mut stale = (*dependencies[0]).clone();
    stale.section.generation += 1;
    assert!(replay.take_members(&grants.def.def, grants.generation, &stale,
        std::iter::empty(), RowAccess::All, None).is_err());
    assert!(watch.0.evidence.selection().places.contains(exact.as_slice()));
    let direct = || IndexedSelection::new(Selection {
        table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: query.predicate.filter.clone(), projection: rtdb_typed::interest::ChangeProjection::Ids,
    }).unwrap();
    let raw = complete(db.register_indexed_interest(direct(), ChangeCursor::Commit(Version(2)), &scope, 1 << 20, Timestamp(2), true)).unwrap();
    let rows = raw.0.rows().unwrap();
    assert_eq!(rows.places, BTreeSet::from([a.to_vec(), b.to_vec(), exact.to_vec()]));
    assert!(rows.projection == rtdb_typed::interest::ChangeProjection::Ids);
    let predicate_guard = |db: &mut MemoryDatabase, time: u8, guard: Guard| db.submit(&Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: vec![guard], alternative: None, within: None, ops: Vec::new(),
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)));
    let unchanged = Guard::Unchanged { predicate: query.predicate.clone(), since: 2 };
    let absent = Guard::Absent { predicate: query.predicate.clone() };
    assert!(matches!(predicate_guard(&mut db, 20, absent), Err(Refusal::AssertFailed { guard: 0, .. })));

    apply(&mut db, 3, vec![grant(4, c, 39, 20), grant(5, c, 42, 0)]);
    assert!(matches!(predicate_guard(&mut db, 21, unchanged.clone()), Ok(Evidence::Validated { .. })));
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(3)).unwrap(), None);
    assert_eq!(db.witness_changes(&unsigned_watch, &scope, Timestamp(3)).unwrap(), None);
    assert_eq!(read(&db).result.answers[0].answer, Answer::Count(3));
    apply(&mut db, 4, vec![grant(6, c, 42, 20)]);
    assert!(matches!(predicate_guard(&mut db, 22, unchanged), Err(Refusal::AssertFailed { guard: 0, .. })));
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
    assert_eq!(db.witness_changes(&unsigned_watch, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
    for interest in [&held, &inline, &raw] {
        let start = ChangeCursor::Commit(Version(3));
        let WitnessChanges::Page(Changes::Page { cursor, groups, .. }) = db.positioned_witness_changes(
            interest, start, ChangeLimits::default(), &scope, Timestamp(4),
        ).unwrap() else { panic!("registry-only changes drain without data rows") };
        assert!(groups.is_empty());
        assert_eq!(cursor, ChangeCursor::Commit(Version(4)));
        assert!(matches!(db.positioned_witness_changes(interest, cursor, ChangeLimits::default(), &scope, Timestamp(4)).unwrap(),
            WitnessChanges::Invalidated(Version(4))));
    }
    assert_eq!(read(&db).result.answers[0].answer, Answer::Count(4));
    for (retry, guard) in [
        (5, Guard::Witnessed { sealed: seal.clone() }),
        (6, recorded.clone().guard()),
        (7, Guard::Witnessed { sealed: unsigned_seal.clone() }),
    ] {
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        assert!(matches!(db.submit(&Submit {
            fence_lineage: None, blinding: None,
            database_id, retry_key: perpetual_key(retry), guards: vec![guard], alternative: None, within: None, ops: Vec::new(),
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(5)), Err(Refusal::AssertFailed { guard: 0, .. })));
    }
    let before = read(&db);
    let count = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    let raw = complete(db.register_indexed_interest(direct(), ChangeCursor::Commit(Version(4)), &scope, 1 << 20, Timestamp(4), true)).unwrap();
    apply(&mut db, 8, vec![Mutation::Delete { table: table(), place: a.to_vec(), id: vec![1], units: Default::default() }, member(8, exact)]);
    let after = read(&db);
    assert_eq!(before.result.answers[0].answer, Answer::Count(4));
    assert_eq!(after.result.answers[0].answer, Answer::Count(4));
    assert_eq!(db.witness_changes(&count, &scope, Timestamp(8)).unwrap(), Some(db.cut().basis.version()));
    assert_eq!(db.witness_changes(&raw, &scope, Timestamp(8)).unwrap(), None);
    let WitnessChanges::Page(Changes::Page { groups, .. }) = db.positioned_witness_changes(
        &raw, ChangeCursor::Commit(Version(4)), ChangeLimits::default(), &scope, Timestamp(8),
    ).unwrap() else { panic!("expected row changes") };
    assert!(groups.iter().flat_map(|group| &group.events).any(|event| matches!(&event.change.action, ChangeAction::Touched)));

    let mut families = family::Families::default();
    families.register_root(&db, None).unwrap();
    let cut = db.family_cut();
    let child = families.fork(&db, cut.position, family::KeptCopy { id: [2; 16], token_key: [8; 32] }, ForkShare::Continue).unwrap();
    families.attach_fork(&child).unwrap();
    let hold = family::transition::TerminalRetention::new(Timestamp(8), std::time::Duration::from_micros(3), 3).unwrap();
    families.seal_successor(db.standalone_writer(), cut, child.standalone_writer(), hold).unwrap();
    assert!(db.witness_changes(&raw, &scope, Timestamp(10)).is_err());
    let selection = direct();
    let sealed = |after, digest| complete(db.sealed_indexed_changes(
        after, None, ChangeLimits::default(), (7, &selection), &scope, 1 << 20, digest, Timestamp(10),
    ));
    let IndexedSealedChanges::RegistryChanged { prefix, registry_frontier, registry_pin } = sealed(2, None).unwrap()
        else { panic!("the first admitted registry change ends the sealed window") };
    let Changes::Page { through, groups, .. } = prefix else { unreachable!() };
    assert!(groups.is_empty());
    assert_eq!(registry_frontier.cut, through);
    assert_eq!(through.basis.version(), Version(3));
    assert_eq!(registry_pin.cut.basis.version(), Version(4));
    assert_ne!(registry_frontier.digest, registry_pin.digest);
    assert!(sealed(4, Some(registry_frontier.digest)).unwrap_err().is(&Kind::Incorrect(IncorrectKind::InvalidReadWitness)));
    let IndexedSealedChanges::Page { changes: Changes::Page { through, groups, .. }, registry_frontier } =
        sealed(4, Some(registry_pin.digest)).unwrap() else { panic!("the replacement window opens at the registry pin") };
    assert_eq!(through, db.cut());
    assert_eq!(registry_frontier.cut, through);
    assert_eq!(groups.len(), 1);
    // Crossing the hold latches expiry even after a clock rollback.
    for now in [Timestamp(11), Timestamp(10)] {
        assert!(complete(db.sealed_indexed_changes(
            2, None, ChangeLimits::default(), (7, &selection), &scope, 1 << 20, None, now,
        )).is_err());
    }
}

#[test]
fn answer_guard_total_uses_current_membership_for_payload_free_carries() {
    use rtdb_typed::{filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector}, model::OnExpire};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut data) = definition() else { unreachable!() };
    data.expires = true;
    data.indexes.push(IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
    } });
    let grants = TableName::new("app", "grants").unwrap();
    apply(&mut db, 1, vec![Mutation::Define(data), Mutation::Define(TableDef {
        table: grants.clone(),
        columns: vec![
            ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_group".into(), kind: IndexKind::Ordered { columns: vec!["group".into(), "member".into()] } }],
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
        rewind_exempt: false,
    })]);
    let grant = |place: &[u8], group: &str| Mutation::Put { table: grants.clone(), row: PutRow {
        bound_debits: Default::default(),
        id: [b"grant-".as_slice(), place].concat(), place: b"grant-index".to_vec(), units: BTreeSet::from([b"unit/grants".to_vec()]),
        expires: None, valid_from: None, valid_to: None,
        columns: BTreeMap::from([
            ("group".into(), Term::Value(Value::Utf8(group.into()))),
            ("member".into(), Term::Value(Value::Binary(place.to_vec()))),
        ]),
    } };
    let member = b"tenant\0one";
    let empty = b"tenant\0empty";
    let Mutation::Put { table: event_table, mut row } = put(1, "event", b"unit/subject") else { unreachable!() };
    row.place = member.to_vec();
    row.expires = Some(rtdb_typed::submit::Instant::At(3));
    apply(&mut db, 2, vec![Mutation::Put { table: event_table, row }, grant(member, "cleared")]);
    let basis = db.cut().basis.position();
    let entries = db.expired_keys(basis, Timestamp(3), None).unwrap();
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let sweep = Submit::sweep(database_id, perpetual_key(200), entries);
    let visibility = DecisionScope::unrestricted();
    db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(3)).unwrap();

    let query = Query {
        predicate: Predicate {
            table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"tenant".to_vec()]), valid: ValidSelect::All,
            filter: Some(Filter::PlaceSet { membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: grants.clone(), index: "by_group".into(), place: b"grant-index".to_vec(),
                    valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Prefix(vec![Value::Utf8("cleared".into())]),
            }, residual: None }),
        },
        shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None },
        staged: Default::default(), section_after: None,
    };
    let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted,
        1 << 20, db.cut().system_time, None)).unwrap();
    let initial = read(&db);
    assert_eq!(initial.result.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
    let sealed = initial.recorded_answers.into_iter().next().flatten().unwrap();
    let check = |db: &mut MemoryDatabase, time: u8| {
        let request = Submit { fence_lineage: None, blinding: None, database_id, retry_key: perpetual_key(time), guards: vec![sealed.clone().guard()],
            ops: Vec::new(), alternative: None, within: None };
        db.submit(&request, [4; 32], &visibility, Timestamp(i64::from(time)))
    };

    apply(&mut db, 4, vec![grant(empty, "cleared")]);
    assert!(matches!(check(&mut db, 5), Ok(Evidence::Validated { .. })));
    apply(&mut db, 6, vec![grant(member, "other")]);
    assert_eq!(read(&db).result.answers[0].answer, Answer::Total { count: 0, sums: Vec::new() });
    assert!(matches!(check(&mut db, 7), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
}

#[test]
fn complete_summaries_keep_quiet_until_values_or_contributors_change() {
    use rtdb_typed::query::Measure;

    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    def.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into(), "n".into()] } });
    def.indexes.push(IndexDef { name: "total".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: vec!["n".into()], keeps_erased: false, overflow: Default::default(),
        on_expire: Default::default(), bound: None,
    } });
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let put_n = |id, n, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "fox", unit) else { unreachable!() };
        row.columns.insert("n".into(), Term::Value(Value::Int64(n)));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![put_n(1, 1, b"unit/one"), put_n(2, 5, b"unit/one"), put_n(3, 10, b"unit/one")]);
    let queries = [
        Shape::Count,
        Shape::Total { index: "total".into(), group: Vec::new(), frame: None },
        Shape::Aggregate { group_by: vec!["body".into()], measures: vec![Measure::Min("n".into())] },
    ].map(|shape| Query { shape, ..text() });
    let read = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let [count, total, groups] = read.witnesses.as_slice() else { panic!("three witnesses") };
    let register = |db: &MemoryDatabase, sealed: &Option<Vec<u8>>| db.register_witness(sealed.as_ref().unwrap(), &scope).unwrap();
    let [count, total, groups] = [count, total, groups].map(|sealed| register(&db, sealed));
    let held = read.recorded_answers[1].as_ref().unwrap();
    let held_total = db.register_held_witness(&held.sealed, Some(&held.recipe), &scope, true).unwrap();
    let registrations = [count, total, groups, held_total];

    let Mutation::Put { table, mut row } = put_n(4, 8, b"unit/one") else { unreachable!() };
    row.place = b"outside".to_vec();
    apply(&mut db, 3, vec![Mutation::Put { table, row }]);
    for held in &registrations {
        assert_eq!(db.witness_changes(held, &scope, Timestamp(3)).unwrap(), None);
    }
    apply(&mut db, 4, vec![put_n(2, 5, b"new unit")]);
    for held in &registrations {
        assert_eq!(db.witness_changes(held, &scope, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
    }
    let reread = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(4), None)).unwrap();
    for (number, (before, after)) in read.result.answers.iter().zip(&reread.result.answers).enumerate() {
        assert_eq!(before.answer, after.answer);
        let digest = |answer: &read::TypedAnswer| {
            let footprint = answer.read_footprint().unwrap();
            footprint.count_contributor_digest.or(footprint.aggregate_contributor_digest).unwrap()
        };
        assert_ne!(digest(before), digest(after));
        assert!(reread.witnesses[number].is_some());
    }
    let total = register(&db, &reread.witnesses[1]);
    let groups = register(&db, &reread.witnesses[2]);
    apply(&mut db, 5, vec![put_n(1, 2, b"unit/one")]);
    let changed = Some(db.cut().basis.version());
    assert_eq!(db.witness_changes(&total, &scope, Timestamp(5)).unwrap(), changed);
    assert_eq!(db.witness_changes(&groups, &scope, Timestamp(5)).unwrap(), changed);
}

#[test]
fn empty_hash_range_witness_remembers_transient_rows_and_guards_the_next_commit() {
    use rtdb_typed::submit::Guard;

    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "hash".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    def.indexes.push(IndexDef { name: "by_hash".into(), kind: IndexKind::Ordered { columns: vec!["hash".into()] } });
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let row = |id, hash| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/range") else { unreachable!() };
        row.columns.insert("hash".into(), Term::Value(Value::Binary(vec![hash])));
        Mutation::Put { table, row }
    };
    let initial = db.cut().basis.version();
    apply(&mut db, 2, vec![row(1, 200)]);
    let query = |after| Query { shape: Shape::EmptyRange { index: "by_hash".into(), after, lower: vec![100], upper: vec![200] }, ..text() };
    let read = |db: &MemoryDatabase, after| complete(db.read(&[query(after)], None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
    let empty = read(&db, initial);
    assert_eq!(empty.result.answers[0].answer, Answer::EmptyRange { first_occupied: None });
    let sealed = empty.witnesses[0].clone().unwrap();
    let watch = db.register_witness(&sealed, &scope).unwrap();
    let guard = |db: &mut MemoryDatabase, time| {
        let submit = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![Guard::Witnessed { sealed: sealed.clone() }], alternative: None, within: None, ops: Vec::new(),
        };
        db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    assert!(matches!(guard(&mut db, 3), Ok(Evidence::Validated { .. })));
    apply(&mut db, 4, vec![row(2, 100)]);
    let occupied = db.cut().basis.version();
    apply(&mut db, 5, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![2], units: Default::default() }]);
    let history = read(&db, initial);
    assert_eq!(history.result.answers[0].answer, Answer::EmptyRange { first_occupied: Some(occupied) });
    assert!(history.witnesses[0].is_none());
    assert!(read(&db, occupied).witnesses[0].is_some());
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(5)).unwrap(), Some(occupied));
    assert!(matches!(guard(&mut db, 6), Err(Refusal::AssertFailed { guard: 0, .. })));
}

#[test]
fn live_min_wakes_for_ties_but_skips_larger_values_and_their_expiry() {
    use rtdb_typed::filter::{Column, Compare, Filter};
    use rtdb_typed::submit::Instant;

    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    def.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into(), "n".into()] } });
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let row = |id, body, n, expires: Option<i64>| {
        let unit: &[u8] = match id { 1 => b"unit/minimum", 2 => b"unit/upper", _ => b"unit/other" };
        let Mutation::Put { table, mut row } = put(id, body, unit) else { unreachable!() };
        row.columns.insert("n".into(), Term::Value(n));
        row.expires = expires.map(Instant::At);
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![
        row(1, "fox", Value::Int64(4), None), row(2, "fox", Value::Int64(7), Some(5)),
        row(3, "fox", Value::Null, None), row(4, "badger", Value::Int64(1), None),
    ]);
    let mut query = text();
    query.predicate.filter = Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("fox".into()) });
    query.shape = Shape::LiveMin { index: "ordered".into(), column: "n".into() };
    let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let Answer::Groups(groups) = &read.result.answers[0].answer else { panic!("expected a minimum") };
    assert_eq!(groups[0].measures, [Value::Int64(4)]);
    let inline = db.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    let observation = read.recorded_answers[0].as_ref().unwrap();
    let open = |db: &MemoryDatabase| db.register_held_witness(&observation.sealed, Some(&observation.recipe), &scope, false);
    let held = open(&db).unwrap();
    apply(&mut db, 6, vec![row(5, "fox", Value::Int64(8), None), row(6, "badger", Value::Int64(0), None)]);
    for interest in [&inline, &held] {
        assert_eq!(db.witness_changes(interest, &scope, Timestamp(6)).unwrap(), None);
    }
    apply(&mut db, 7, vec![row(7, "fox", Value::Int64(4), None)]);
    for interest in [&inline, &held] {
        assert_eq!(db.witness_changes(interest, &scope, Timestamp(7)).unwrap(), Some(db.cut().basis.version()));
    }
    let erase = |unit: &[u8]| Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [9; 32], hold: None, requested_at: None });
    apply(&mut db, 8, vec![erase(b"unit/upper")]);
    assert!(open(&db).is_ok());
    apply(&mut db, 9, vec![erase(b"unit/minimum")]);
    assert!(open(&db).is_err());
}

#[test]
fn a_group_witness_folds_all_expirations_and_same_time_writes_before_waking() {
    use rtdb_typed::query::Measure;
    use rtdb_typed::submit::Instant;

    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    def.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into(), "n".into()] } });
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let expiring = |id, n, expires| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/one") else { unreachable!() };
        row.columns.insert("n".into(), Term::Value(Value::Int64(n)));
        row.expires = Some(Instant::At(expires));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![expiring(1, 1, 8), expiring(2, 1, 8), expiring(3, 5, 20), expiring(4, 2, 5)]);
    let query = Query { shape: Shape::Aggregate {
        group_by: vec!["body".into()], measures: vec![Measure::Min("n".into())],
    }, ..text() };
    let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let watch = db.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(4)).unwrap(), None);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(5)).unwrap(), Some(db.cut().basis.version()));

    let before_handoff = complete(db.read(&[Query { shape: Shape::Aggregate {
        group_by: vec!["body".into()], measures: vec![Measure::Min("n".into())],
    }, ..text() }], None, &scope, 1 << 20, Timestamp(7), None)).unwrap();
    let watch = db.register_witness(before_handoff.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    apply(&mut db, 8, vec![expiring(5, 1, 12)]);
    assert!(db.witness_changes(&watch, &scope, Timestamp(8)).unwrap().is_some());
}

#[test]
fn answer_guard_compares_a_total_after_replacements_and_elapsed_expiry() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "total".into(), kind: IndexKind::Total {
        group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased: false,
        overflow: Default::default(), on_expire: Default::default(), bound: None,
    } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let event = |id, amount, expires| {
        let Mutation::Put { table, mut row } = put(id, "group", b"unit/subject") else { unreachable!() };
        row.expires = Some(rtdb_typed::submit::Instant::At(expires));
        row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![event(1, 2, 8), event(2, 3, 10)]);
    let query = Query { shape: Shape::Total {
        index: "total".into(), group: vec![Value::Utf8("group".into())], frame: None,
    }, ..text() };
    let scope = ScopeFilter::Unrestricted;
    let observe = |db: &MemoryDatabase| {
        let answer = complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, db.cut().system_time, None)).unwrap();
        assert_eq!(answer.result.answers[0].answer, Answer::Total { count: 2, sums: vec![5] });
        answer.recorded_answers.into_iter().next().flatten().unwrap()
    };
    let sealed = observe(&db);
    let check = |db: &mut MemoryDatabase, time: u8, sealed: AnswerObservation| {
        let submit = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time), ops: Vec::new(),
            guards: vec![sealed.guard()], alternative: None, within: None,
        };
        db.submit(&submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    apply(&mut db, 3, vec![event(1, 4, 8), event(2, 1, 10)]);
    assert!(matches!(check(&mut db, 4, sealed), Ok(Evidence::Validated { .. })));
    let sealed = observe(&db);
    assert!(matches!(check(&mut db, 8, sealed), Err(Refusal::AssertFailed { guard: 0, .. })));
}

#[test]
fn a_folding_total_is_constant_through_expiry_sweep_and_retry() {
    use rtdb_typed::model::OnExpire;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: true, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
    } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table, mut row } = put(1, "event", b"unit/subject") else { unreachable!() };
    row.expires = Some(rtdb_typed::submit::Instant::At(10));
    let Mutation::Put { row: mut sibling, .. } = put(2, "another event", b"unit/subject") else { unreachable!() };
    sibling.expires = row.expires;
    apply(&mut db, 2, vec![Mutation::Put { table: table.clone(), row }, Mutation::Put { table, row: sibling }]);
    let basis = db.cut().basis.position();
    let total = |db: &MemoryDatabase, position, now| {
        let query = Query {
            shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: Some(TotalFrame {
                live_at: Timestamp(now), moving_valid_time: false,
            }) },
            ..text()
        };
        let read = complete(db.read(&[query], position, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(now), None)).unwrap();
        read.result.answers.into_iter().next().unwrap().answer
    };
    let expected = Answer::Total { count: 2, sums: Vec::new() };
    assert_eq!(total(&db, Some(basis), 9), expected);
    assert_eq!(total(&db, Some(basis), 10), expected);
    let query = Query { shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None }, ..text() };
    let scope = ScopeFilter::Unrestricted;
    let read = complete(db.read(&[query], Some(basis), &scope, 1 << 20, Timestamp(9), None)).unwrap();
    let witness = db.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    let sealed = read.recorded_answers[0].as_ref().unwrap().clone();
    assert_eq!(db.witness_changes(&witness, &scope, Timestamp(10)).unwrap(), None);
    let entries = db.expired_keys(basis, Timestamp(10), None).unwrap();
    let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), perpetual_key(200), entries);
    let visibility = DecisionScope::unrestricted();
    db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(10)).unwrap();
    assert_eq!(db.witness_changes(&witness, &scope, Timestamp(10)).unwrap(), None);
    assert_eq!(total(&db, None, 10), expected);
    db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(11)).unwrap();
    assert_eq!(db.witness_changes(&witness, &scope, Timestamp(11)).unwrap(), None);
    assert_eq!(total(&db, None, 11), expected);
    assert_eq!(total(&db, Some(basis), 9), expected);
    let submit = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(43), ops: Vec::new(),
        guards: vec![sealed.guard()], alternative: None, within: None,
    };
    assert!(matches!(db.submit(&submit, [4; 32], &visibility, Timestamp(11)), Ok(Evidence::Validated { .. })));
    let rows = Query { shape: Shape::Count, ..text() };
    let read = complete(db.read(&[rows], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(11), None)).unwrap();
    assert_eq!(read.result.answers[0].answer, Answer::Count(0));
    let Mutation::Put { table, mut row } = put(3, "new event", b"unit/subject") else { unreachable!() };
    row.expires = Some(rtdb_typed::submit::Instant::At(20));
    apply(&mut db, 12, vec![Mutation::Put { table, row }]);
    assert_eq!(db.witness_changes(&witness, &scope, Timestamp(12)).unwrap(), Some(db.cut().basis.version()));
}

#[test]
fn a_folding_total_reads_and_replays_alike_for_a_reader_of_labels() {
    use rtdb_typed::{model::{OnExpire, PLACE}, submit::Instant};
    use rtdb_value::scope::ScopeGrant;

    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"one".to_vec()].into(), ..Default::default() });
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: true, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
    } }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: PLACE.into() } }]);
    let event = |id, place: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "event", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        row.expires = Some(Instant::At(7));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![event(1, b"one"), event(2, b"one"), event(3, b"two")]);
    let mut query = Query { shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None }, ..text() };
    query.predicate.places.insert(b"two".to_vec());
    let read = |db: &MemoryDatabase, now, count| {
        let read = complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, Timestamp(now), None)).unwrap();
        assert_eq!(read.result.answers[0].answer, Answer::Total { count, sums: vec![] }, "at {now}");
        read.recorded_answers.into_iter().next().flatten().unwrap()
    };
    let check = |db: &mut MemoryDatabase, time: u8, sealed: AnswerObservation| db.submit(&Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time), ops: Vec::new(),
        guards: vec![sealed.guard()], alternative: None, within: None,
    }, [4; 32], &scope.clone().for_decision(), Timestamp(i64::from(time)));
    let sealed = read(&db, 2, 2);
    apply(&mut db, 3, vec![event(4, b"two")]);
    assert!(matches!(check(&mut db, 4, sealed.clone()), Ok(Evidence::Validated { .. })));
    apply(&mut db, 5, vec![event(5, b"one")]);
    assert!(matches!(check(&mut db, 6, sealed), Err(Refusal::AssertFailed { guard: 0, .. })));
    let sealed = read(&db, 8, 3);
    assert!(matches!(check(&mut db, 9, sealed), Ok(Evidence::Validated { .. })));
}

#[test]
fn a_hidden_row_in_a_new_place_of_a_family_does_not_wake_its_reader() {
    use rtdb_typed::model::PLACE;
    use rtdb_value::scope::ScopeGrant;

    let scope = ScopeFilter::scoped(ScopeGrant { read: [b"team\0a".to_vec(), b"team\0c".to_vec()].into(), ..Default::default() });
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None,
    } }];
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: PLACE.into() } }]);
    let event = |id, place: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, "event", b"unit/subject") else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![event(1, b"team\0a"), event(2, b"team\0b")]);
    let mut query = Query { shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None }, ..text() };
    query.predicate.places.clear();
    query.predicate.families.insert(b"team".to_vec());
    let read = complete(db.read(&[query], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    assert_eq!(read.result.answers[0].answer, Answer::Total { count: 1, sums: vec![] });
    let watch = db.register_witness(read.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    for (time, id, place) in [(3, 3, b"team\0b"), (4, 4, b"team\0d")] {
        apply(&mut db, time, vec![event(id, place)]);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(i64::from(time))).unwrap(), None, "a hidden row at {place:?}");
    }
    apply(&mut db, 5, vec![event(5, b"team\0c")]);
    assert_eq!(db.witness_changes(&watch, &scope, Timestamp(5)).unwrap(), Some(db.cut().basis.version()));
}

#[test]
fn a_new_place_ends_an_answer_over_every_place() {
    for first in [None, Some(b"one".as_slice())] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let event = |id, place: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, "event", b"unit/subject") else { unreachable!() };
            row.place = place.to_vec();
            Mutation::Put { table, row }
        };
        if let Some(place) = first { apply(&mut db, 2, vec![event(1, place)]); }
        let mut query = Query { shape: Shape::Total { index: "events".into(), group: Vec::new(), frame: None }, ..text() };
        query.predicate.places.clear();
        let read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(2), None)).unwrap();
        assert_eq!(read.result.answers[0].answer, Answer::Total { count: u64::from(first.is_some()), sums: vec![] });
        let sealed = read.witnesses[0].clone().unwrap();
        let watch = db.register_witness(&sealed, &ScopeFilter::Unrestricted).unwrap();
        assert!(matches!(census_guard(&mut db, 3, sealed.clone()), Ok(Evidence::Validated { .. })));
        apply(&mut db, 4, vec![event(2, b"two")]);
        assert_eq!(db.witness_changes(&watch, &ScopeFilter::Unrestricted, Timestamp(4)).unwrap(), Some(db.cut().basis.version()));
        assert!(matches!(census_guard(&mut db, 5, sealed), Err(Refusal::AssertFailed { guard: 0, .. })));
    }
}

#[test]
fn each_page_operator_reaches_a_row_at_a_place_that_no_request_names() {
    use rtdb_typed::read::operator_cases;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let def = operator_cases::definition(table());
    apply(&mut db, 1, vec![Mutation::Define(def.clone())]);
    let row = |id: u8, place: &[u8], expires| {
        let Mutation::Put { table, mut row } = put(id, "fox", operator_cases::UNIT) else { unreachable!() };
        row.place = place.to_vec();
        row.expires = Some(Instant::At(expires));
        for column in ["n", "unindexed"] { row.columns.insert(column.into(), Term::Value(Value::Int64(i64::from(id)))); }
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![row(1, b"one", 900)]);
    // The later place holds the row that expires first.
    apply(&mut db, 3, vec![row(2, b"two", 800)]);
    let answer = |query: &Query| {
        let read = complete(db.read(std::slice::from_ref(query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(4), None)).unwrap();
        // The footprint of a ranked page names the places in another way, so only its rows are compared.
        match &read.result.answers[0].answer {
            Answer::Ranked(page) => format!("{:?}", page.rows),
            answer => format!("{answer:?}"),
        }
    };
    for case in operator_cases::cases(&def) {
        assert_eq!(case.selected, Some(case.operator), "{:?}", case.query.shape);
        let every = answer(&case.query);
        if case.query.is_describe() { continue; }
        let at = |places: &[&[u8]]| {
            let mut query = case.query.clone();
            query.predicate.places = places.iter().map(|place| place.to_vec()).collect();
            answer(&query)
        };
        assert_eq!(every, at(&[b"one", b"two"]), "{}", case.operator);
        assert_ne!(every, at(&[b"one"]), "{}", case.operator);
    }
}

#[test]
fn inherited_grouped_carries_use_the_ancestor_clock_and_survive_purge() {
    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = [
        ("live", true, rtdb_typed::model::OnExpire::Drop),
        ("expiry", false, rtdb_typed::model::OnExpire::Fold),
        ("both", true, rtdb_typed::model::OnExpire::Fold),
    ].into_iter().map(|(name, keeps_erased, on_expire)| IndexDef { name: name.into(), kind: IndexKind::Total {
        group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased, on_expire, overflow: Default::default(), bound: None,
    } }).collect();
    apply(&mut root, 1, vec![Mutation::DefineWithCoverage {
        def, visibility: None, uncovered_fields: ["body".into(), "amount".into()].into(),
    }]);
    let mut member = root.fork([2; 16], root.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let row = |id, group, amount, deadline, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, group, unit) else { unreachable!() };
        row.expires = Some(Instant::At(deadline));
        row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
        Mutation::Put { table, row }
    };
    apply(&mut member, 2, vec![row(1, "x", -7, 5, b"unit/unit"), row(2, "x", 20, 9, b"unit/unit")]);
    let older = member.head;
    apply(&mut member, 6, vec![row(2, "x", 11, 9, b"unit/unit")]);
    apply(&mut member, 10, vec![row(3, "x", 100, 50, b"unit/unit"), row(4, "other", 30, 50, b"unit/open")]);
    let captured = member.head;
    apply(&mut root, 8, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/unit".to_vec()].into(), permit: [8; 32], hold: None,
        requested_at: None,
    })]);

    let queries = ["live", "expiry", "both"].map(|index| Query {
        shape: Shape::Total { index: index.into(), group: vec![Value::Utf8("x".into())], frame: None },
        ..text()
    });
    let totals = |db: &MemoryDatabase, at| complete(db.read(&queries, at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None))
        .unwrap().result.answers.into_iter().map(|answer| answer.answer).collect::<Vec<_>>();
    let expected = [
        Answer::Total { count: 1, sums: vec![11] },
        Answer::Total { count: 1, sums: vec![-7] },
        Answer::Total { count: 2, sums: vec![4] },
    ];
    let zero = vec![Answer::Total { count: 0, sums: vec![0] }; 3];
    assert_eq!(totals(&member, None), expected);
    assert_eq!(totals(&member, Some(older)), zero);
    let scope = ScopeFilter::Unrestricted;
    let read = complete(member.read(&queries, None, &scope, 1 << 20, Timestamp(10), None)).unwrap();
    let guard = read.recorded_answers.into_iter().last().flatten().unwrap().guard();
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(member.id)).bytes(), retry_key: perpetual_key(12),
        guards: vec![guard], ops: Vec::new(), alternative: None, within: None,
    };
    assert!(matches!(member.submit(&request, [4; 32], &scope.for_decision(), Timestamp(12)), Ok(Evidence::Validated { .. })));
    let early_fork = member.fork([3; 16], older, [7; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(totals(&early_fork, None), zero);

    member.purge(Timestamp(14)).unwrap();
    assert_eq!(totals(&member, None), expected);
    assert_eq!(totals(&member, Some(captured)), expected);
    assert!(member.state.events().filter(|event| event.row().is_some()).all(|event| !event.erased(&[KeyId::of(b"unit/unit")].into())));
    let descendant = member.fork([4; 16], member.head, [6; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(totals(&descendant, None), expected);
    member.purge(Timestamp(15)).unwrap();
    assert_eq!(totals(&member, None), expected);
    member.restore(captured, Timestamp(16)).unwrap();
    assert_eq!(totals(&member, None), expected);
}

#[test]
fn an_inherited_mask_does_not_repeat_a_group_already_transferred_by_a_sweep() {
    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: vec!["body".into()], sums: vec![], keeps_erased: false, on_expire: rtdb_typed::model::OnExpire::Fold,
        overflow: Default::default(), bound: None,
    } }];
    apply(&mut root, 1, vec![Mutation::DefineWithCoverage { def, visibility: None, uncovered_fields: ["body".into()].into() }]);
    let mut member = root.fork([2; 16], root.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let Mutation::Put { table, mut row } = put(1, "x", b"unit/subject") else { unreachable!() };
    row.expires = Some(Instant::At(6));
    apply(&mut member, 2, vec![Mutation::Put { table, row }]);
    let basis = member.head;
    let expired = member.expired_keys(basis, Timestamp(12), None).unwrap();
    let sweep = Submit::sweep(LogId::of(DatabaseId(member.id)).bytes(), perpetual_key(200), expired);
    member.submit(&sweep, SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), Timestamp(12)).unwrap();
    apply(&mut root, 8, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [8; 32], hold: None,
        requested_at: None,
    })]);
    let query = Query {
        shape: Shape::Total { index: "events".into(), group: vec![Value::Utf8("x".into())], frame: None },
        ..text()
    };
    let total = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(13), None))
        .unwrap().result.answers.into_iter().next().unwrap().answer;
    let expected = Answer::Total { count: 1, sums: vec![] };
    assert_eq!(total(&member), expected);
    member.purge(Timestamp(13)).unwrap();
    assert_eq!(total(&member), expected);
}

#[test]
fn grouped_live_erase_keeps_the_uncovered_group_and_sum_once() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "kept".into(), kind: IndexKind::Total {
        group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased: true,
        overflow: Default::default(), on_expire: Default::default(), bound: None,
    } }];
    apply(&mut db, 1, vec![Mutation::DefineWithCoverage {
        def, visibility: None, uncovered_fields: ["body".into(), "amount".into()].into(),
    }]);
    let row = |id, group, amount, unit: &[u8]| {
        let Mutation::Put { table, mut row } = put(id, group, unit) else { unreachable!() };
        row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![row(1, "a", -10, b"unit/secret"), row(2, "b", 50, b"unit/other")]);
    apply(&mut db, 3, vec![row(1, "a", -3, b"unit/secret")]);
    let erase = Mutation::Erase(EraseUnits { units: [b"unit/secret".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None });
    assert!(matches!(apply(&mut db, 4, vec![erase.clone()]), Evidence::Applied { .. }));
    apply(&mut db, 5, vec![erase]);
    let queries = ["a", "b"].map(|group| Query {
        shape: Shape::Total { index: "kept".into(), group: vec![Value::Utf8(group.into())], frame: None },
        ..text()
    });
    let read = complete(db.read(&queries, None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(5), None)).unwrap();
    assert_eq!(read.result.answers[0].answer, Answer::Total { count: 1, sums: vec![-3] });
    assert_eq!(read.result.answers[1].answer, Answer::Total { count: 1, sums: vec![50] });
    assert!(!db.state.events().any(|event| event.erased(&[KeyId::of(b"unit/secret")].into())));
}

#[test]
fn grouped_expiry_uses_birth_coverage_and_keeps_each_group_through_sweep() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: vec!["body".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(),
        on_expire: rtdb_typed::model::OnExpire::Fold, bound: None,
    } }];
    let submit = |db: &mut MemoryDatabase, time: u8, ops| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let declaration = |fields: &[&str]| Mutation::DefineWithCoverage {
        def: def.clone(), visibility: None, uncovered_fields: fields.iter().map(|name| (*name).to_owned()).collect(),
    };
    assert_eq!(submit(&mut db, 1, vec![declaration(&["body"])]), Err(Refusal::ErasedAggregateField));
    assert!(matches!(submit(&mut db, 2, vec![declaration(&["body", "amount"])]), Ok(Evidence::Applied { .. })));
    assert!(matches!(submit(&mut db, 3, vec![declaration(&["body"])]), Err(Refusal::IncompatibleDefinition { .. })));
    let row = |id, group, amount| {
        let Mutation::Put { table, mut row } = put(id, group, b"unit/subject") else { unreachable!() };
        row.expires = Some(Instant::At(10));
        row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
        Mutation::Put { table, row }
    };
    apply(&mut db, 4, vec![row(1, "one", 21), row(2, "one", -3), row(3, "two", 7)]);
    let scope = ScopeFilter::Unrestricted;
    let queries = ["one", "two"].map(|group| Query {
        shape: Shape::Total { index: "events".into(), group: vec![Value::Utf8(group.into())], frame: None },
        ..text()
    });
    let expected = [Answer::Total { count: 2, sums: vec![18] }, Answer::Total { count: 1, sums: vec![7] }];
    let basis = db.cut().basis.position();
    let read = |db: &MemoryDatabase, at| complete(db.read(&queries, at, &scope, 1 << 20, Timestamp(10), None)).unwrap();
    let before = read(&db, Some(basis));
    let witness = db.register_witness(before.witnesses[0].as_ref().unwrap(), &scope).unwrap();
    let guard = before.recorded_answers.into_iter().next().unwrap().unwrap().guard();
    assert_eq!(before.result.answers.into_iter().map(|answer| answer.answer).collect::<Vec<_>>(), expected);
    let expired = db.expired_keys(basis, Timestamp(10), None).unwrap();
    assert_eq!(expired.len(), 3);
    let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), perpetual_key(200), expired);
    let visibility = DecisionScope::unrestricted();
    db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(10)).unwrap();
    db.submit(&sweep, SWEEP_PRINCIPAL, &visibility, Timestamp(11)).unwrap();
    for at in [Some(basis), None] {
        assert_eq!(read(&db, at).result.answers.into_iter().map(|answer| answer.answer).collect::<Vec<_>>(), expected);
    }
    assert_eq!(db.witness_changes(&witness, &scope, Timestamp(11)).unwrap(), None);
    let check = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(12),
        guards: vec![guard], ops: Vec::new(), alternative: None, within: None,
    };
    assert!(matches!(db.submit(&check, [4; 32], &visibility, Timestamp(12)), Ok(Evidence::Validated { .. })));
}

#[test]
fn a_sealed_witness_survives_elapsed_time_until_its_cut_is_retired() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    let read = complete(db.read(&[text()], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let sealed = read.witnesses[0].as_ref().unwrap();
    let later = Timestamp(60 * 60 * 1_000_000);

    db.witness_time(later);
    let held = db.register_witness(sealed, &scope).unwrap();
    assert_eq!(db.witness_changes(&held, &scope, later).unwrap(), None);

    apply(&mut db, 3, vec![put(2, "owl", b"unit/two")]);
    db.reclaim(db.cut().basis.version()).unwrap();
    assert_eq!(db.register_witness(sealed, &scope).err().unwrap().kind, DerivedReadToken::invalid().kind);
    assert_eq!(db.witness_changes(&held, &scope, later).unwrap_err().kind, DerivedReadToken::invalid().kind);
}

#[test]
fn a_sealed_text_interest_ignores_score_drift_and_invalidates_on_a_new_hit() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let scope = ScopeFilter::Unrestricted;
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, std::iter::once(put(1, "fox", b"unit/one"))
        .chain((2..=101).map(|id| put(id, "owl", b"unit/one"))).collect());
    let read = complete(db.read(&[text()], None, &scope, 1 << 20, Timestamp(2), None)).unwrap();
    let sealed = read.witnesses[0].as_ref().unwrap();
    let registration = db.register_witness(sealed, &scope).unwrap();
    let before = hits(&db, None);

    apply(&mut db, 3, vec![put(102, "owl", b"unit/one")]);
    let after = hits(&db, None);
    assert_eq!(before[0].0, after[0].0);
    assert_ne!(before[0].1, after[0].1);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(3)).unwrap(), None);

    apply(&mut db, 4, vec![put(103, "fox", b"unit/one")]);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(4)).unwrap(), Some(Version(db.cut().basis.position())));
}

/// The row expires at 50 and no sweep removes it. Every reader from 50 on gets another answer.
#[test]
fn a_witness_ends_when_a_row_of_its_answer_expires_without_a_sweep() {
    use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};

    let scope = ScopeFilter::Unrestricted;
    let body = Column::Field("body".into());
    let shapes = [
        Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Field("n".into()), descending: false }],
            limit: 3, after: None,
        },
        Shape::Count,
        Shape::LiveMin { index: "ordered".into(), column: "n".into() },
    ];
    for shape in shapes {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.expires = true;
        def.columns.push(ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        def.indexes.push(IndexDef { name: "ordered".into(), kind: IndexKind::Ordered { columns: vec!["body".into(), "n".into()] } });
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let row = |id, body, n, expires: Option<i64>| {
            let Mutation::Put { table, mut row } = put(id, body, b"unit/one") else { unreachable!() };
            row.columns.insert("n".into(), Term::Value(Value::Int64(n)));
            row.expires = expires.map(Instant::At);
            Mutation::Put { table, row }
        };
        apply(&mut db, 10, vec![row(1, "fox", 4, Some(50)), row(2, "fox", 7, None), row(3, "owl", 1, Some(20))]);
        let mut query = Query { shape, ..text() };
        query.predicate.filter = Some(Filter::Compare { column: body.clone(), op: Compare::Eq, value: Value::Utf8("fox".into()) });
        let read = complete(db.read(std::slice::from_ref(&query), None, &scope, 1 << 20, Timestamp(10), None)).unwrap();
        let sealed = read.witnesses[0].clone().unwrap();
        let watch = db.register_witness(&sealed, &scope).unwrap();
        let guarded = |db: &mut MemoryDatabase, time: u8| db.submit(&Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time), ops: Vec::new(),
            guards: vec![Guard::Witnessed { sealed: sealed.clone() }], alternative: None, within: None,
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)));

        assert_eq!(db.witness_verdict(&watch, &scope, Timestamp(49)).unwrap(),
            WitnessVerdict::Stable { recheck_at: Some(Timestamp(50)) }, "{:?}", query.shape);
        assert!(matches!(guarded(&mut db, 49), Ok(Evidence::Validated { .. })), "{:?}", query.shape);
        assert_eq!(db.witness_changes(&watch, &scope, Timestamp(50)).unwrap(), Some(Version(db.head)), "{:?}", query.shape);
        assert!(matches!(guarded(&mut db, 50), Err(Refusal::AssertFailed { guard: 0, .. })), "{:?}", query.shape);
    }
}

/// Document 2 is no hit. It is put again with the same text and an expiry, which changes no statistic. Its expiry does.
#[test]
fn a_text_guard_sees_the_expiry_of_a_document_put_again_since_the_read() {
    let scope = ScopeFilter::Unrestricted;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 10, vec![put(1, "fox", b"unit/one"), put(2, "owl wren", b"unit/one")]);
    let read = complete(db.read(&[text()], None, &scope, 1 << 20, Timestamp(10), None)).unwrap();
    let before = hits(&db, None);
    let Mutation::Put { table: name, mut row } = put(2, "owl wren", b"unit/one") else { unreachable!() };
    row.expires = Some(Instant::At(50));
    apply(&mut db, 40, vec![Mutation::Put { table: name, row }]);

    let guards = [
        Guard::Witnessed { sealed: read.witnesses[0].clone().unwrap() },
        read.recorded_answers[0].clone().unwrap().guard(),
    ];
    for (key, guard) in guards.into_iter().enumerate() {
        let mut guarded = |time: i64, key: usize| db.submit(&Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(100 + key as u8), ops: Vec::new(),
            guards: vec![guard.clone()], alternative: None, within: None,
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(time));
        assert!(matches!(guarded(45, 2 * key), Ok(Evidence::Validated { .. })), "{key}");
        assert!(matches!(guarded(60, 2 * key + 1), Err(Refusal::AssertFailed { guard: 0, .. })), "{key}");
    }
    let mut live = text();
    live.predicate = live.predicate.and(rtdb_typed::filter::Filter::live_at(60));
    let later = complete(db.read(&[live], None, &scope, 1 << 20, Timestamp(60), None)).unwrap();
    let Answer::Ranked(page) = &later.result.answers[0].answer else { panic!("ranked page") };
    let after: Vec<_> = page.rows.iter().map(|((row, _), score)| (row.id.clone(), *score)).collect();
    assert_ne!(after, before, "the answer of a reader who does not count the expired document");
}

/// Document 2 expires at 10 and no sweep has removed it. A reader at 10 gets the scores of a database that never held it,
/// and its later withdrawal does not recall that answer.
#[test]
fn a_text_score_counts_no_document_expired_at_the_readers_instant() {
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    let scope = ScopeFilter::Unrestricted;
    let mut query = text();
    query.predicate = query.predicate.and(rtdb_typed::filter::Filter::live_at(10));
    let read = |db: &MemoryDatabase, query: &Query| {
        let read = complete(db.read(std::slice::from_ref(query), None, &scope, 1 << 20, Timestamp(10), None)).unwrap();
        let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("ranked page") };
        let hits: Vec<_> = page.rows.iter().map(|((row, _), score)| (row.id.clone(), *score)).collect();
        (hits, read.witnesses[0].clone().unwrap())
    };
    let mut without = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut without, 1, vec![Mutation::Define(def.clone())]);
    apply(&mut without, 2, vec![put(1, "fox", b"unit/one"), put(3, "owl wren", b"unit/one")]);

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table: name, mut row } = put(2, "fox fox owl", b"unit/one") else { unreachable!() };
    row.expires = Some(Instant::At(10));
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one"), put(3, "owl wren", b"unit/one"), Mutation::Put { table: name, row }]);

    let (hits, witness) = read(&db, &query);
    assert_eq!(hits, read(&without, &query).0);
    assert_ne!(read(&db, &text()).0.iter().find(|(id, _)| *id == [1]), hits.first(), "the cut itself still counts it");

    let registration = db.register_witness(&witness, &scope).unwrap();
    apply(&mut db, 12, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![2], units: Default::default() }]);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(12)).unwrap(), None);
    apply(&mut db, 13, vec![put(4, "fox", b"unit/one")]);
    assert_eq!(db.witness_changes(&registration, &scope, Timestamp(13)).unwrap(), Some(Version(db.cut().basis.position())));
}

/// The nearest row expires at 10 and no sweep has removed it. The row filter runs before the top-k window, so a reader at
/// 10 gets the nearest live rows, in full pages.
#[test]
fn an_expired_row_takes_no_place_in_an_exact_nearest_page() {
    use rtdb_typed::{filter::Filter, model::F32, query::Nearness};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_vector".into(),
        kind: IndexKind::Vector { column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let vector = |id, x, y, end: Option<i64>| {
        let Mutation::Put { table, mut row } = put(id, "point", b"unit/one") else { unreachable!() };
        row.columns.insert("vector".into(), Term::Value(Value::Vector(vec![F32(x), F32(y)])));
        row.expires = end.map(Instant::At);
        Mutation::Put { table, row }
    };
    apply(&mut db, 2, vec![vector(1, 1.0, 0.0, Some(10)), vector(2, 1.0, 1.0, None), vector(3, 0.0, 1.0, None)]);
    let mut query = Query {
        shape: Shape::Vector {
            index: "by_vector".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
            project: Projection::All, limit: 2, after: None, within: None,
        },
        ..text()
    };
    let read = |query: &Query| {
        let read = complete(db.read(std::slice::from_ref(query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(10), None)).unwrap();
        let Answer::Nearest { page, served } = &read.result.answers[0].answer else { panic!("nearest page") };
        (page.rows.iter().map(|((row, _), _)| row.id.clone()).collect::<Vec<_>>(), served.examined)
    };
    assert_eq!(read(&query), (vec![vec![1], vec![2]], 3));
    query.predicate = query.predicate.and(Filter::live_at(10));
    assert_eq!(read(&query), (vec![vec![2], vec![3]], 2));
}

#[test]
fn expiry_is_metadata_at_the_selected_cut_until_swept() {
    use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = true;
    def.indexes.clear();
    let mut query = Query {
        shape: Shape::Rows { project: Projection::Expiry, order: vec![], limit: 1, after: None }, ..text()
    };
    query.predicate.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![1]) });
    query.check(&def).unwrap();
    let mut malformed = query.clone();
    malformed.predicate.filter = Some(Filter::IsNull(Column::Field("body".into())));
    assert!(malformed.check(&def).is_err());
    let mut malformed = query.clone();
    malformed.staged = rtdb_typed::query::Staged::new(vec![], vec![(b"one".to_vec(), vec![1])]).unwrap();
    assert!(malformed.check(&def).is_err());
    let mut malformed = query.clone();
    if let Shape::Rows { order, .. } = &mut malformed.shape {
        order.push(OrderKey { column: Column::Field("body".into()), descending: false });
    }
    assert!(malformed.check(&def).is_err());

    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let Mutation::Put { table, mut row } = put(1, "private", b"unit/subject") else { unreachable!() };
    row.expires = Some(Instant::At(10));
    apply(&mut db, 2, vec![Mutation::Put { table, row }]);
    let before = db.cut().basis.position();
    apply(&mut db, 10, vec![put(2, "clock", b"unit/another")]);
    let basis = db.cut().basis.position();
    let rows = |db: &MemoryDatabase, at, projection| {
        let mut page = query.clone();
        if let Shape::Rows { project, .. } = &mut page.shape { *project = projection; }
        let mut read = complete(db.read(&[page], Some(at), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(12), None)).unwrap();
        let Answer::Rows { rows, resume: None } = read.result.answers.remove(0).answer else { panic!("one point") };
        rows
    };
    assert_eq!(rows(&db, before, Projection::All).len(), 1);
    assert!(rows(&db, basis, Projection::All).is_empty());
    assert!(rows(&db, basis, Projection::Columns(Default::default())).is_empty());
    let metadata = rows(&db, basis, Projection::Expiry);
    assert_eq!(metadata.len(), 1);
    assert!(metadata[0].0.columns.is_empty());
    assert_eq!(metadata[0].0.expires, Some(10));
    let entries = db.expired_keys(basis, Timestamp(10), None).unwrap();
    let sweep = Submit::sweep(LogId::of(DatabaseId(db.id)).bytes(), perpetual_key(200), entries);
    db.submit(&sweep, SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), Timestamp(11)).unwrap();
    assert!(rows(&db, db.cut().basis.position(), Projection::Expiry).is_empty());
    assert_eq!(rows(&db, basis, Projection::Expiry), metadata);
}

#[test]
fn retained_snapshots_share_untouched_rows_across_sequential_commits_and_erasure() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let def = TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef {
            name: "by_body".into(),
            kind: IndexKind::Ordered { columns: vec!["body".into()] },
        }],
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    let submit = |db: &mut MemoryDatabase, seq: u64, ops: Vec<Mutation>| {
        let mut retry_key = [0u8; 16];
        retry_key[..8].copy_from_slice(&seq.to_be_bytes());
        retry_key[15] = 1;
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(retry_key).unwrap(),
            guards: Vec::new(),
            alternative: None,
            within: None,
            ops,
        };
        assert!(matches!(
            db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(seq as i64)),
            Ok(Evidence::Applied { .. }),
        ));
    };
    let put_row = |place: &[u8], id: u32, body: &str, unit: &[u8]| Mutation::Put {
        table: table(),
        row: PutRow {
            bound_debits: Default::default(),
            id: id.to_be_bytes().to_vec(),
            place: place.to_vec(),
            units: BTreeSet::from([unit.to_vec()]),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(body.into())))]),
        },
    };

    let mut seq = 1u64;
    submit(&mut db, seq, vec![Mutation::Define(def)]);
    const SEED_ROWS: u32 = 10_000;
    const CHUNK: u32 = 500;
    for start in (0..SEED_ROWS).step_by(CHUNK as usize) {
        seq += 1;
        let ops = (start..(start + CHUNK).min(SEED_ROWS)).map(|id| {
            let place = if id % 2 == 0 { b"tenant\0a".as_slice() } else { b"tenant\0b".as_slice() };
            let unit = if id == 42 { b"unit/target42".as_slice() } else { b"unit/shared00".as_slice() };
            put_row(place, id, &format!("seed-{id:05}"), unit)
        }).collect();
        submit(&mut db, seq, ops);
    }
    let seeded_cut = db.cut().basis.position();

    const SINGLE_COMMITS: u32 = 200;
    for step in 0..SINGLE_COMMITS {
        seq += 1;
        let id = SEED_ROWS + step;
        let op = if step == 100 {
            put_row(b"tenant\0a", 10, "updated-00010", b"unit/shared00")
        } else {
            put_row(b"tenant\0a", id, &format!("late-{step:03}"), b"unit/shared00")
        };
        submit(&mut db, seq, vec![op]);
    }
    let after_writes_cut = db.cut().basis.position();

    let seeded_state = &db.history[&seeded_cut].state;
    let head_state = &db.history[&after_writes_cut].state;
    let seeded_table = &seeded_state.tables[&table()];
    let head_table = &head_state.tables[&table()];

    let untouched_key = rtdb_value::place::row_key(b"tenant\0a", &0u32.to_be_bytes());
    let modified_key = rtdb_value::place::row_key(b"tenant\0a", &10u32.to_be_bytes());
    assert!(seeded_table.rows[&untouched_key].ptr_eq(&head_table.rows[&untouched_key]));
    assert!(!seeded_table.rows[&modified_key].ptr_eq(&head_table.rows[&modified_key]));
    assert!(std::ptr::eq(&seeded_table.rows[&modified_key][0], &head_table.rows[&modified_key][0]));
    assert!(Arc::ptr_eq(
        &seeded_state.tables[&retention_hold_definition().table],
        &head_state.tables[&retention_hold_definition().table],
    ));
    let expected_places = [b"tenant\0a".as_slice(), b"tenant\0b".as_slice()];
    for retained in [seeded_table, head_table] {
        assert!(retained.places().eq(expected_places));
        for place in expected_places {
            assert_eq!(retained.place_directory[&rtdb_typed::seek::places_key(place)].as_slice(), place);
        }
    }

    let read_body = |db: &MemoryDatabase, at: u64, place: &[u8], id: u32| -> Option<String> {
        let query = Query {
            predicate: Predicate {
                table: table(),
                places: [place.to_vec()].into(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Id,
                    op: Compare::Eq,
                    value: Value::Id(id.to_be_bytes().to_vec()),
                }),
            },
            shape: Shape::Rows { project: Projection::All, order: vec![], limit: 1, after: None },
            section_after: None,
            staged: Default::default(),
        };
        let mut read = complete(db.read(
            &[query], Some(at), &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None,
        )).unwrap();
        let Answer::Rows { mut rows, .. } = read.result.answers.remove(0).answer else { panic!("expected rows") };
        rows.pop().and_then(|(row, _)| match row.columns.get("body") {
            Some(Value::Utf8(body)) => Some(body.clone()),
            _ => None,
        })
    };

    assert_eq!(read_body(&db, seeded_cut, b"tenant\0a", 10).as_deref(), Some("seed-00010"));
    assert_eq!(read_body(&db, after_writes_cut, b"tenant\0a", 10).as_deref(), Some("updated-00010"));
    assert_eq!(read_body(&db, seeded_cut, b"tenant\0a", SEED_ROWS), None);
    assert_eq!(read_body(&db, after_writes_cut, b"tenant\0a", SEED_ROWS).as_deref(), Some("late-000"));
    assert_eq!(read_body(&db, after_writes_cut, b"tenant\0a", 42).as_deref(), Some("seed-00042"));

    seq += 1;
    submit(&mut db, seq, vec![erase_unit(b"unit/target42")]);
    let after_erase_cut = db.cut().basis.position();

    assert_eq!(read_body(&db, seeded_cut, b"tenant\0a", 42), None);
    assert_eq!(read_body(&db, after_erase_cut, b"tenant\0a", 42), None);
    assert_eq!(read_body(&db, after_erase_cut, b"tenant\0a", 0).as_deref(), Some("seed-00000"));
    assert!(
        db.history[&seeded_cut].state.tables[&table()].rows[&untouched_key]
            .ptr_eq(&db.history[&after_erase_cut].state.tables[&table()].rows[&untouched_key])
    );
}

mod structural_epochs {
    use super::*;
    use rtdb_value::{
        domain::{DomainBucket, DomainDecl, DomainName, PartitionValue},
        epochs::{DomainAdvance, DomainExpectation, EpochChange, EpochExpectation, EpochRefusal, ObservedEpochs, StructuralMask},
    };

    #[test]
    fn purge_excludes_remote_unaffected_and_previously_masked_events() {
        let event = Event {
            version: VersionId { iid: [1; 16], system_from: 2, version: 3, ordinal: 0 },
            at: 3, owner: [4; 16], valid: ValidTime::ALWAYS,
            operation: EventOperation::Delete(BTreeSet::from([b"old".to_vec(), b"new".to_vec()])),
        };
        let empty = BTreeSet::new();
        let touched = BTreeSet::from([KeyId::of(b"new")]);
        let closed = BTreeSet::from([KeyId::of(b"old")]);
        assert!(!event.excluded_from_purge(event.owner, &touched, &empty));
        assert!(event.excluded_from_purge([5; 16], &touched, &empty));
        assert!(event.excluded_from_purge(event.owner, &empty, &empty));
        assert!(event.excluded_from_purge(event.owner, &touched, &closed));
    }

    fn domain(name: &str, partition: Option<&[&str]>) -> DomainDecl {
        DomainDecl {
            name: DomainName::new(name).unwrap(),
            partition: partition.map(|columns| columns.iter().map(|column| (*column).to_owned()).collect()),
        }
    }

    fn define(name: &str, domain: Option<DomainDecl>) -> Mutation {
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.table = TableName::new("app", name).unwrap();
        def.indexes.clear();
        def.domain = domain;
        Mutation::Define(def)
    }

    fn put_in(name: &str, id: u8, text: &str) -> Mutation {
        let Mutation::Put { row, .. } = put(id, text, b"fixture/unit") else { unreachable!() };
        Mutation::Put { table: TableName::new("app", name).unwrap(), row }
    }

    fn expect(domains: &[(&str, Option<DomainBucket>, Option<u64>)]) -> EpochExpectation {
        EpochExpectation::new(None, None, domains.iter().map(|&(name, bucket, epoch)| DomainExpectation {
            domain: DomainName::new(name).unwrap(), bucket, epoch,
        }).collect()).unwrap()
    }

    fn observe(db: &MemoryDatabase, version: Option<u64>, domains: &[(&str, Option<DomainBucket>)]) -> ObservedEpochs {
        let domains: Vec<_> = domains.iter().map(|&(name, bucket)| (name, bucket, None)).collect();
        db.check_structural_epochs(version.map(Version), &expect(&domains)).unwrap()
    }

    fn submit_expecting(
        db: &mut MemoryDatabase, retry: u8, time: u8, ops: Vec<Mutation>, epochs: &EpochExpectation,
    ) -> Result<SubmitOrder, EpochRefusal> {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(retry),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit_ordered_with_epochs(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)),
            &reservation::Order::default(), None, None, Some(epochs))
    }

    #[test]
    fn writes_advance_the_domain_their_table_declares_and_never_one_its_name_suggests() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("rules", Some(domain("control", None))), define("control", None)]);
        let before = observe(&db, None, &[("control", None)]);
        assert_eq!((before.catalog, before.domains.clone()), (1, vec![Some(1)]));

        apply(&mut db, 2, vec![put_in("control", 1, "undeclared")]);
        assert_eq!(observe(&db, None, &[("control", None)]), before, "an undeclared table advances nothing, whatever its name");

        apply(&mut db, 3, vec![put_in("rules", 1, "a"), put_in("rules", 2, "b")]);
        assert_eq!(observe(&db, None, &[("control", None)]).domains, vec![Some(2)], "a commit advances each epoch once");
        assert_eq!(observe(&db, Some(2), &[("control", None)]), before, "a retained cut answers its own epochs");
    }

    #[test]
    fn a_whole_domain_remembers_absence_aba_and_identical_writes() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("grants", Some(domain("grants", None)))]);
        let absent = expect(&[("grants", None, Some(1))]);
        apply(&mut db, 2, vec![put_in("grants", 1, "alice")]);
        apply(&mut db, 3, vec![put_in("grants", 1, "alice")]);
        apply(&mut db, 4, vec![put_in("grants", 1, "bob")]);
        apply(&mut db, 5, vec![put_in("grants", 1, "alice")]);
        apply(&mut db, 6, vec![Mutation::Delete {
            table: TableName::new("app", "grants").unwrap(), place: b"one".to_vec(),
            id: vec![1], units: BTreeSet::from([b"fixture/unit".to_vec()]),
        }]);
        for version in 1..=6 {
            assert_eq!(observe(&db, Some(version), &[("grants", None)]).domains, vec![Some(version)]);
        }
        assert!(matches!(db.check_structural_epochs(None, &absent), Err(EpochRefusal::Mismatch(_))));
    }

    #[test]
    fn a_partitioned_domain_advances_the_row_and_the_value_a_put_writes() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("grants", Some(domain("grants", Some(&["body"]))))]);
        let holder = |name: &str| DomainBucket::of_partition("body", PartitionValue::Utf8(name)).unwrap();
        let row = DomainBucket::of_row(&rtdb_value::place::row_key(b"one", &[1]));
        let alice = holder("alice");
        let bystander = (0..64).filter_map(DomainBucket::new).find(|bucket| *bucket != alice && *bucket != row).unwrap();

        apply(&mut db, 2, vec![put_in("grants", 1, "alice")]);
        let watched = [("grants", Some(alice)), ("grants", Some(row)), ("grants", Some(bystander))];
        assert_eq!(observe(&db, None, &watched).domains, vec![Some(2), Some(2), Some(1)],
            "a reader that found no grant of alice's depends on the value's bucket");
        let stale = expect(&[("grants", Some(alice), Some(1))]);
        assert!(matches!(submit_expecting(&mut db, 3, 3, vec![put_in("grants", 2, "bob")], &stale),
            Err(EpochRefusal::Mismatch(_))));
        assert_eq!(db.cut().basis.position(), 2);
        let isolated = expect(&[("grants", Some(bystander), Some(1))]);
        assert!(matches!(submit_expecting(&mut db, 3, 3, vec![put_in("grants", 2, "bob")], &isolated),
            Ok(SubmitOrder::Settled(Evidence::Applied { .. }))));
    }

    #[test]
    fn a_put_that_shows_at_no_time_advances_its_keys_bucket_alone() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("grants", Some(domain("grants", Some(&["body"]))))]);
        let mask = |expires| {
            let row = Row {
                id: vec![1], place: b"one".to_vec(), units: BTreeSet::new(), valid: ValidTime { from: 10, to: None }, expires,
                columns: BTreeMap::from([("body".into(), Value::Utf8("alice".into()))]),
            };
            db.state.structural_change(&[Write::Put { table: TableName::new("app", "grants").unwrap(), row }], false).unwrap()
        };
        let (key, value) = (
            DomainAdvance::bucket(DomainBucket::of_row(&rtdb_value::place::row_key(b"one", &[1]))),
            DomainAdvance::bucket(DomainBucket::of_partition("body", PartitionValue::Utf8("alice")).unwrap()),
        );
        let of = |advances: &[DomainAdvance]| {
            let mut mask = StructuralMask::default();
            for advance in advances { mask.add(&DomainName::new("grants").unwrap(), *advance); }
            mask
        };
        assert_eq!(mask(Some(11)), of(&[key, value]));
        assert_eq!(mask(Some(10)), of(&[key]), "the persisted fold stores a deletion of the key and no image");
    }

    #[test]
    fn a_stale_expectation_applies_nothing_and_an_applied_submit_replays_past_it() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("rules", Some(domain("control", None))), define("notes", None)]);
        let current = expect(&[("control", None, Some(1))]);

        let applied = submit_expecting(&mut db, 20, 2, vec![put_in("notes", 1, "first")], &current).unwrap();
        let SubmitOrder::Settled(applied @ Evidence::Applied { .. }) = applied else { panic!("a met expectation decides") };
        apply(&mut db, 3, vec![put_in("rules", 1, "moved")]);

        let Err(EpochRefusal::Mismatch(mismatch)) = submit_expecting(&mut db, 21, 4, vec![put_in("notes", 2, "late")], &current)
            else { panic!("a moved domain refuses a fresh decision") };
        assert_eq!(mismatch.changed, EpochChange { domains: vec![0], ..EpochChange::default() });
        assert_eq!(db.cut().basis.position(), 3, "a refused expectation takes no position");

        let replayed = submit_expecting(&mut db, 20, 4, vec![put_in("notes", 1, "first")], &current).unwrap();
        assert!(matches!(replayed, SubmitOrder::Settled(evidence) if evidence == applied), "the receipt answers before the epochs");
        let undeclared = expect(&[("program", None, Some(0))]);
        assert!(matches!(submit_expecting(&mut db, 20, 4, vec![put_in("notes", 1, "first")], &undeclared), Ok(SubmitOrder::Settled(_))));
        assert!(matches!(submit_expecting(&mut db, 21, 4, vec![put_in("notes", 2, "late")], &undeclared), Err(EpochRefusal::Refused(_))),
            "a checked domain no table declares has no default");

        let replanned = submit_expecting(&mut db, 21, 4, vec![put_in("notes", 2, "late")], &expect(&[("control", None, Some(2))])).unwrap();
        assert!(matches!(replanned, SubmitOrder::Settled(Evidence::Applied { .. })), "the refusal recorded no receipt");
    }

    /// Epochs tell what was recorded, and a row that expires records nothing until its sweep. The guard sees it end.
    #[test]
    fn an_expired_row_refuses_the_guard_and_leaves_an_epoch_expectation_met() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut watched) = define("watched", Some(domain("watched", None))) else { unreachable!() };
        watched.expires = true;
        let Mutation::Put { table, mut row } = put_in("watched", 1, "soon") else { unreachable!() };
        row.expires = Some(Instant::At(50));
        apply(&mut db, 1, vec![Mutation::Define(watched), define("notes", None), Mutation::Put { table: table.clone(), row }]);
        let since = db.cut().basis.position();
        let observed = observe(&db, None, &[("watched", None)]);
        let expected = EpochExpectation::new(Some(observed.catalog), Some(observed.erasure.unwrap()), vec![DomainExpectation {
            domain: DomainName::new("watched").unwrap(), bucket: None, epoch: Some(observed.domains[0].unwrap()),
        }]).unwrap();

        let guarded = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
            guards: vec![Guard::Unchanged { since, predicate: Predicate {
                table, places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
            } }],
            alternative: None, within: None, ops: vec![put_in("notes", 1, "guarded")],
        };
        let refused = db.submit(&guarded, [4; 32], &DecisionScope::unrestricted(), Timestamp(100));
        assert!(matches!(refused, Err(Refusal::AssertFailed { guard: 0, .. })), "the row of the basis ended: {refused:?}");
        let applied = submit_expecting(&mut db, 3, 100, vec![put_in("notes", 1, "expecting")], &expected).unwrap();
        assert!(matches!(applied, SubmitOrder::Settled(Evidence::Applied { .. })), "no record changed the domain");
    }

    #[test]
    fn a_closed_family_cannot_supply_a_fresh_mismatch() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("notes", None)]);
        db.seal().unwrap();
        let stale = EpochExpectation::new(Some(0), None, vec![]).unwrap();
        assert!(matches!(submit_expecting(&mut db, 2, 2, vec![put_in("notes", 1, "late")], &stale),
            Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable))));
    }

    #[test]
    fn a_restore_and_a_fork_reuse_no_epoch_the_database_published() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("rules", Some(domain("control", None)))]);
        apply(&mut db, 2, vec![put_in("rules", 1, "a")]);
        apply(&mut db, 3, vec![put_in("rules", 1, "b")]);
        let child = db.fork([2; 16], 1, [8; 32], ForkShare::Branch(None)).unwrap();
        assert_eq!(observe(&child, None, &[("control", None)]).domains, vec![Some(4)], "above the parent's head, not its birth cut");
        assert_eq!(observe(&child, None, &[("control", None)]).erasure, None, "an ancestor's erase masks it without a commit");
        let erasure = EpochExpectation::new(None, Some(1), Vec::new()).unwrap();
        assert!(matches!(child.check_structural_epochs(None, &erasure), Err(EpochRefusal::Refused(_))));

        db.restore(1, Timestamp(4)).unwrap();
        assert_eq!(observe(&db, None, &[("control", None)]).domains, vec![Some(4)]);
        assert!(matches!(db.check_structural_epochs(None, &expect(&[("control", None, Some(1))])), Err(EpochRefusal::Mismatch(_))),
            "the epoch in force at the restored cut does not return with its rows");
    }

    #[test]
    fn erases_and_the_tables_that_gate_them_advance_the_intrinsic_epoch() {
        use rtdb_typed::erase::binding;

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("notes", None), put_in("notes", 1, "covered")]);
        assert_eq!(db.structural_epochs().erasure, 0);
        apply(&mut db, 2, vec![erase_unit(b"fixture/unit")]);
        assert_eq!(db.structural_epochs().erasure, 1);
        let held = db.state.structural_change(&[Write::Delete {
            table: binding::table(), key: rtdb_value::place::row_key(b"one", &[1]), valid: rtdb_typed::submit::DeleteValidTime::All,
            units: BTreeSet::new(),
        }], false).unwrap();
        assert_eq!(held, rtdb_value::epochs::StructuralMask::ERASURE_ONLY);
    }

    #[test]
    fn a_member_that_resolves_a_familys_erase_advances_the_domains_of_the_rows_it_wrote() {
        let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut parent, 1, vec![define("mine", Some(domain("mine", None))), define("theirs", Some(domain("theirs", None)))]);
        apply(&mut parent, 2, vec![put_in("theirs", 1, "inherited")]);
        let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
        apply(&mut child, 3, vec![put_in("mine", 1, "own")]);
        let before = observe(&child, None, &[("mine", None), ("theirs", None)]).domains;

        apply(&mut parent, 4, vec![erase_unit(b"fixture/unit")]);
        child.purge(Timestamp(5)).unwrap();

        let after = observe(&child, None, &[("mine", None), ("theirs", None)]).domains;
        assert_eq!(after[0], before[0].map(|epoch| epoch + 1), "its own row ends at a cut of its own");
        assert_eq!(after[1], before[1], "the ancestor's row is masked by the ancestor's erase");
    }

    #[test]
    fn put_bound_live_unit_binding_creation_does_not_advance_erasure_epoch() {
        use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};

        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        db.witness_time(Timestamp(0));
        let governed = |def| Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "_place".into() } };
        apply(&mut db, 1, vec![
            define("notes", Some(domain("notes", None))),
            governed(binding::definition()),
            governed(binding::attachment_definition()),
        ]);
        assert_eq!(db.structural_epochs().erasure, 0);
        let notes_before = observe(&db, None, &[("notes", None)]).domains[0];

        let place = b"tenant:1".to_vec();
        let subject = [7; 32];
        let unit = BoundUnit::new_dated(db.binding_cell(&place, &subject), 0, [1; 10]).unwrap();
        let Mutation::Put { mut row, .. } = put_in("notes", 1, "bound") else { unreachable!() };
        row.units.clear();
        apply(&mut db, 2, vec![Mutation::PutBound {
            table: TableName::new("app", "notes").unwrap(),
            row,
            bindings: vec![BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(unit) }],
        }]);
        assert_eq!(db.structural_epochs().erasure, 0,
            "creating a live sys.unit_bindings row via PutBound must not advance erasure");
        assert_eq!(observe(&db, None, &[("notes", None)]).domains[0], notes_before.map(|epoch| epoch + 1));

        // Retention holds, non-live binding writes, and actual erasures still advance erasure immediately.
        let mask_for = |writes: Vec<Write>| db.state.structural_change(&writes, false).unwrap();

        let binding_ref = BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(unit) };
        let live_row = binding_ref.live_row(unit, 2);
        assert!(mask_for(vec![Write::Put { table: binding::table(), row: live_row.clone() }]).is_empty());

        let mut bad_row = live_row.clone();
        bad_row.columns.remove(binding::UNIT);
        assert_eq!(mask_for(vec![Write::Put { table: binding::table(), row: bad_row }]),
            rtdb_value::epochs::StructuralMask::ERASURE_ONLY);

        let attach_ref = BindingRef {
            intent: BindingIntent::Attach { unit, descendant: DatabaseId([2; 16]) },
            ..binding_ref
        };
        assert!(mask_for(vec![Write::Put {
            table: binding::attachment_table(),
            row: attach_ref.attachment_row(DatabaseId([2; 16]), 2),
        }]).is_empty());

        assert_eq!(mask_for(vec![Write::Put {
            table: rtdb_typed::model::retention_hold_definition().table,
            row: live_row,
        }]), rtdb_value::epochs::StructuralMask::ERASURE_ONLY);

        assert_eq!(mask_for(vec![Write::Delete {
            table: binding::table(),
            key: rtdb_value::place::row_key(&place, &subject),
            valid: rtdb_typed::submit::DeleteValidTime::All,
            units: BTreeSet::new(),
        }]), rtdb_value::epochs::StructuralMask::ERASURE_ONLY);

        apply(&mut db, 3, vec![erase_unit(&unit.bytes())]);
        assert_eq!(db.structural_epochs().erasure, 1, "actual erasure must advance erasure epoch");
    }

    #[test]
    fn a_domain_keeps_one_shape_and_a_database_bounds_its_domains() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![define("rules", Some(domain("control", None)))]);
        let refused = |db: &mut MemoryDatabase, ops: Vec<Mutation>| db.submit(&Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
            guards: Vec::new(), alternative: None, within: None, ops,
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(2));
        let table = |name: &str| TableName::new("app", name).unwrap();
        assert_eq!(refused(&mut db, vec![define("limits", Some(domain("control", Some(&[]))))]),
            Err(Refusal::IncompatibleDefinition { mutation: 0, table: table("limits") }));
        let over = (0..64).map(|index| define(&format!("t{index}"), Some(domain(&format!("d{index}"), None)))).collect();
        assert_eq!(refused(&mut db, over), Err(Refusal::IncompatibleDefinition { mutation: 63, table: table("t63") }));
        assert_eq!(db.cut().basis.position(), 1);
    }

    #[test]
    fn a_table_of_series_declares_no_domain() {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let samples = |domain| {
            let Mutation::Define(mut def) = define("samples", domain) else { unreachable!() };
            def.valid_mode = rtdb_typed::model::ValidMode::Instant;
            def.columns = ["value", "label"].map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
            }).into();
            Mutation::Define(def)
        };
        let refused = db.submit(&Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(1),
            guards: Vec::new(), alternative: None, within: None, ops: vec![samples(Some(domain("samples", None)))],
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(1));
        assert_eq!(refused, Err(Refusal::InvalidMutation { mutation: 0 }));
        assert!(matches!(apply(&mut db, 2, vec![samples(None)]), Evidence::Applied { .. }));
    }
}

/// N-T, C08-1 (lane 08, unrun): a retry whose receipt an in-place restore undid answers exactly as a redacted receipt does,
/// `RetryUnverifiable` at its recorded position, and so does one an erase redacted before the restore undid it: one answer
/// whichever came first, the answer the durable host gives from its lineage (`find_receipt_at`). Negative control: a
/// receipt at or below the cap survives the restore and replays its recorded outcome.
#[test]
fn an_undone_receipt_answers_as_a_redacted_one() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let cap = db.cut().basis.version();
    apply(&mut db, 2, vec![put(1, "undone", b"unit/one")]);
    let undone = db.cut().basis.version();
    apply(&mut db, 3, vec![put(2, "erased", b"unit/two")]);
    let erased = db.cut().basis.version();
    apply(&mut db, 4, vec![erase_unit(b"unit/two")]);
    db.restore(cap.0, Timestamp(5)).unwrap();
    let retry = |db: &mut MemoryDatabase, key: u8, ops: Vec<Mutation>, time: i64| db.submit(&Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(key),
        guards: Vec::new(), alternative: None, within: None, ops,
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(time));
    let unverifiable = |result: Result<Evidence, Refusal>| match result {
        Err(refusal) => match refusal.site_and_cause().1 {
            Refusal::RetryUnverifiable { position } => Some(*position),
            _ => None,
        },
        Ok(_) => None,
    };
    assert_eq!(unverifiable(retry(&mut db, 2, vec![put(1, "undone", b"unit/one")], 6)), Some(undone), "undone, never fresh");
    assert_eq!(unverifiable(retry(&mut db, 3, vec![put(2, "erased", b"unit/two")], 7)), Some(erased), "erased then undone");
    assert!(retry(&mut db, 1, vec![definition()], 8).is_ok(), "a receipt at the cap replays");
}

/// C09-1, C09-2 (lane 09, unrun): a receipt over a bounded total folds rows it cannot list, so an erase of another row it
/// counted redacts it, and every other such receipt with it. The key stays occupied. Negative controls: without the bound
/// the same history replays, so does a bounded write decided after the erase, and an erase that reached only another table
/// leaves the bounded table's receipts whole.
#[test]
fn an_erase_redacts_every_earlier_receipt_over_a_bounded_total_of_its_table() {
    use rtdb_typed::{model::TotalBound, submit::{BoundDebit, BoundDebits, BoundDisposition, BoundGroup}};

    for (bounded, reached) in [(true, true), (false, true), (true, false)] {
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        let mut other = def.clone();
        other.table = TableName::new("app", "elsewhere").unwrap();
        if bounded {
            def.indexes.push(IndexDef { name: "seats".into(), kind: IndexKind::Total {
                group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
                bound: Some(TotalBound::new(String::new(), 9, Vec::new())),
            } });
        }
        let Mutation::Put { row, .. } = put(1, "gone", b"unit/one") else { unreachable!() };
        let elsewhere = Mutation::Put { table: other.table.clone(), row };
        let seat = |id, text: &str, unit: &[u8]| {
            let Mutation::Put { table, mut row } = put(id, text, unit) else { unreachable!() };
            if bounded {
                row.bound_debits = BoundDebits::new(vec![BoundDebit {
                    group: BoundGroup { table: table.clone(), index: "seats".into(), scope: Vec::new() },
                    disposition: BoundDisposition::Refuse,
                }]).unwrap();
            }
            Mutation::Put { table, row }
        };
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![Mutation::Define(def), Mutation::Define(other)]);
        apply(&mut db, 2, vec![if reached { seat(1, "gone", b"unit/one") } else { elsewhere }]);
        apply(&mut db, 3, vec![seat(2, "kept", b"unit/two")]);
        let third = db.cut().basis.version();
        apply(&mut db, 4, vec![seat(3, "kept", b"unit/three")]);
        let fourth = db.cut().basis.version();
        apply(&mut db, 5, vec![erase_unit(b"unit/one")]);
        apply(&mut db, 6, vec![seat(4, "later", b"unit/four")]);
        let head = db.cut().basis.version();
        let mut retry = |key: u8, ops: Vec<Mutation>| match db.submit(&Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(key),
            guards: Vec::new(), alternative: None, within: None, ops,
        }, [4; 32], &DecisionScope::unrestricted(), Timestamp(7)) {
            Ok(_) => None,
            Err(refusal) => match refusal.site_and_cause().1 {
                Refusal::RetryUnverifiable { position } => Some(*position),
                refusal => panic!("unexpected refusal {refusal:?}"),
            },
        };
        let redacted = bounded && reached;
        assert_eq!(retry(3, vec![seat(2, "kept", b"unit/two")]), redacted.then_some(third));
        assert_eq!(retry(4, vec![seat(3, "kept", b"unit/three")]), redacted.then_some(fourth));
        assert_eq!(retry(5, vec![erase_unit(b"unit/one")]), None, "the erase's own acknowledgement replays");
        assert_eq!(retry(6, vec![seat(4, "later", b"unit/four")]), None, "a receipt decided over masked rows stays");
        assert_eq!(db.cut().basis.version(), head, "no retry executes");
    }
}

/// C09-1, C09-5 (lane 09, unrun): a kept receipt holds plain digests of its request beside its retry key, so a request that
/// names anything beside its erase, an arm, a guard's comparand or a deleted row, is withheld from its first retry, which
/// learns the position alone and runs nothing. Negative control: a request of one erase by unit replays its first answer,
/// and another request under its key conflicts.
#[test]
fn an_erase_withholds_an_answer_that_tells_of_the_rows_it_erased() {
    use rtdb_typed::submit::{Alternative, AssertionGroup, Condition};

    #[derive(Clone, Copy, PartialEq)]
    enum Beside { Nothing, ErasingArm, WritingArm, Guard, Delete }

    for beside in [Beside::Nothing, Beside::ErasingArm, Beside::WritingArm, Beside::Guard, Beside::Delete] {
        let withheld = beside != Beside::Nothing;
        let conditional = matches!(beside, Beside::ErasingArm | Beside::WritingArm);
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "gone", b"unit/one")]);
        let delete = Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new() };
        let absent = Guard::Absent { predicate: filtered_at(b"one", "gone") };
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(3),
            guards: if beside == Beside::Guard { vec![Guard::Absent { predicate: filtered_at(b"one", "other") }] } else { Vec::new() },
            within: None,
            ops: match beside {
                Beside::WritingArm => vec![put(2, "other", b"unit/two")],
                Beside::Delete => vec![delete, erase_unit(b"unit/one")],
                Beside::Nothing | Beside::ErasingArm | Beside::Guard => vec![erase_unit(b"unit/one")],
            },
            alternative: conditional.then(|| Alternative {
                condition: Condition::Guards(AssertionGroup::new(vec![absent]).unwrap()), on_false: vec![erase_unit(b"unit/one")],
            }),
        };
        let mut submit = |time: i64| db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(time));
        let Evidence::Applied { head, branch, .. } = submit(3).unwrap() else { panic!("expected an applied erase") };
        assert_eq!(branch, if conditional { Branch::Alternative } else { Branch::Primary }, "the first answer is whole");
        match submit(4) {
            Ok(Evidence::Applied { head: replayed, .. }) => assert!(!withheld && replayed == head),
            Err(refusal) => assert!(withheld && matches!(refusal.site_and_cause().1,
                Refusal::RetryUnverifiable { position } if *position == head.cut.through)),
            other => panic!("unexpected retry answer {other:?}"),
        }
        assert_eq!(matches!(db.receipts[&rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(3))], MemoryReceipt::Redacted { .. }), withheld,
            "a withheld receipt keeps no digest beside its key");
        let another = Submit { ops: vec![erase_unit(b"unit/two")], guards: Vec::new(), alternative: None, ..request.clone() };
        let refusal = db.submit(&another, [4; 32], &DecisionScope::unrestricted(), Timestamp(5)).unwrap_err();
        assert_eq!(matches!(refusal.site_and_cause().1, Refusal::KeyConflict), !withheld, "{refusal:?}");
    }
}

#[test]
fn state_definitions_stay_shared_across_data_commits_and_update_on_ddl() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let governed = TableName::new("app", "governed").unwrap();
    apply(&mut db, 1, vec![
        definition(),
        Mutation::DefineGoverned {
            def: TableDef {
                table: governed.clone(),
                columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
                indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
            },
            visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() },
        },
    ]);
    let defined_cut = db.cut().basis.position();
    let defs_at_define = Arc::clone(&db.state.definitions);
    assert_eq!(defs_at_define.len(), db.state.tables.len());
    for (name, stored) in &db.state.tables {
        assert_eq!(defs_at_define.get(name), Some(&stored.def));
    }

    apply(&mut db, 2, vec![put(1, "alpha", b"unit/one")]);
    assert!(Arc::ptr_eq(&db.state.definitions, &defs_at_define));
    apply(&mut db, 3, vec![put(2, "beta", b"unit/two")]);
    assert!(Arc::ptr_eq(&db.state.definitions, &defs_at_define));
    apply(&mut db, 4, vec![Mutation::Delete {
        table: table(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new(),
    }]);
    assert!(Arc::ptr_eq(&db.state.definitions, &defs_at_define));

    let Mutation::Define(mut evolved) = definition() else { unreachable!() };
    evolved.columns.push(ColumnDef { name: "extra".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    apply(&mut db, 5, vec![Mutation::Define(evolved)]);
    assert!(!Arc::ptr_eq(&db.state.definitions, &defs_at_define));
    assert!(Arc::ptr_eq(&db.retained(defined_cut).unwrap().definitions, &defs_at_define));
    assert_eq!(db.state.definitions.get(&table()), Some(&db.state.tables[&table()].def));
    assert!(db.state.definitions[&table()].def.columns.iter().any(|column| column.name == "extra"));

    apply(&mut db, 6, vec![Mutation::DropTable { table: governed.clone(), permit: [1; 32] }]);
    assert!(!db.state.definitions.contains_key(&governed));
    assert_eq!(db.state.definitions.len(), db.state.tables.len());

    db.restore(defined_cut, Timestamp(7)).unwrap();
    assert!(Arc::ptr_eq(&db.state.definitions, &defs_at_define));
    assert!(db.state.definitions.contains_key(&governed));
}

#[test]
fn read_guards_match_across_unchanged_modified_erased_and_expiring_tables() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let other = TableName::new("app", "other").unwrap();
    let timed = TableName::new("app", "timed").unwrap();
    let other_def = TableDef {
        table: other.clone(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    };
    let timed_def = TableDef {
        table: timed.clone(),
        columns: vec![ColumnDef { name: "tag".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: Vec::new(), valid_mode: false.into(), expires: true, place_by: None, domain: None, rewind_exempt: false,
    };
    apply(&mut db, 1, vec![definition(), Mutation::Define(other_def), Mutation::Define(timed_def)]);
    apply(&mut db, 2, vec![
        put(1, "alpha", b"unit/alpha"),
        Mutation::Put { table: timed.clone(), row: PutRow {
            bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(), units: BTreeSet::new(),
            valid_from: None, valid_to: None, expires: Some(Instant::At(50)),
            columns: BTreeMap::from([("tag".into(), Term::Value(Value::Utf8("soon".into())))]),
        } },
        Mutation::Put { table: timed.clone(), row: PutRow {
            bound_debits: Default::default(), id: vec![2], place: b"one".to_vec(), units: BTreeSet::new(),
            valid_from: None, valid_to: None, expires: Some(Instant::At(200)),
            columns: BTreeMap::from([("tag".into(), Term::Value(Value::Utf8("later".into())))]),
        } },
    ]);
    let since = db.cut().basis.position();

    let mut seq = 10u64;
    let mut submit_guarded = |db: &mut MemoryDatabase, time: i64, guards: Vec<Guard>, ops: Vec<Mutation>| {
        seq += 1;
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(seq.to_be_bytes().repeat(2)).unwrap(),
            guards, alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(time))
    };

    let put_other = |id: u8| Mutation::Put { table: other.clone(), row: PutRow {
        bound_debits: Default::default(), id: vec![id], place: b"other".to_vec(), units: BTreeSet::new(),
        valid_from: None, valid_to: None, expires: None,
        columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8("noise".into())))]),
    } };
    let watch_notes = Predicate {
        table: table(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(),
        valid: ValidSelect::All, filter: None,
    };
    let watch_timed = Predicate {
        table: timed.clone(), places: BTreeSet::from([b"one".to_vec()]), families: BTreeSet::new(),
        valid: ValidSelect::All, filter: None,
    };
    let watch_later = Predicate {
        filter: Some(Filter::Compare { column: Column::Field("tag".into()), op: Compare::Eq, value: Value::Utf8("later".into()) }),
        ..watch_timed.clone()
    };

    // Unrelated writes leave watched tables untouched (Arc::ptr_eq fast path) and guards succeed, including duplicates.
    submit_guarded(&mut db, 10, Vec::new(), vec![put_other(1)]).unwrap();
    let watched_retry_key = {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: perpetual_key(77),
            guards: vec![
                Guard::Unchanged { predicate: watch_notes.clone(), since },
                Guard::Unchanged { predicate: watch_notes.clone(), since },
                Guard::Unchanged { predicate: watch_timed.clone(), since },
            ],
            alternative: None, within: None, ops: vec![put_other(2)],
        };
        assert!(matches!(db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(20)), Ok(Evidence::Applied { .. })));
        (request, db.cut().basis.version())
    };

    // Non-conflicting write to another place in the watched table keeps the place-scoped guard satisfied.
    submit_guarded(&mut db, 25, Vec::new(), vec![Mutation::Put { table: table(), row: PutRow {
        bound_debits: Default::default(), id: vec![9], place: b"two".to_vec(), units: BTreeSet::from([b"unit/two".to_vec()]),
        valid_from: None, valid_to: None, expires: None,
        columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8("other-place".into())))]),
    } }]).unwrap();
    assert!(matches!(
        submit_guarded(&mut db, 30, vec![Guard::Unchanged { predicate: watch_notes.clone(), since }], vec![put_other(3)]),
        Ok(Evidence::Applied { .. })
    ));

    // Expiry crossing since -> now fails the matching guard while a guard filtered to the still-live row succeeds.
    assert!(matches!(
        submit_guarded(&mut db, 40, vec![Guard::Unchanged { predicate: watch_timed.clone(), since }], vec![put_other(4)]),
        Ok(Evidence::Applied { .. })
    ));
    assert!(matches!(
        submit_guarded(&mut db, 50, vec![Guard::Unchanged { predicate: watch_timed.clone(), since }], vec![put_other(5)]),
        Err(Refusal::AssertFailed { guard: 0, .. })
    ));
    assert!(matches!(
        submit_guarded(&mut db, 51, vec![Guard::Unchanged { predicate: watch_later.clone(), since }], vec![put_other(6)]),
        Ok(Evidence::Applied { .. })
    ));
    assert!(matches!(
        submit_guarded(&mut db, 200, vec![Guard::Unchanged { predicate: watch_later.clone(), since }], vec![put_other(7)]),
        Err(Refusal::AssertFailed { guard: 0, .. })
    ));

    // Fork before erasing so we test both local erase and inherited erase settled via child.purge().
    let mut child = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let child_since = child.cut().basis.position();

    // Erasing the watched row's unit conflicts with the Unchanged guard AND redacts the earlier guarded receipt.
    submit_guarded(&mut db, 210, Vec::new(), vec![erase_unit(b"unit/alpha")]).unwrap();
    assert!(matches!(
        submit_guarded(&mut db, 211, vec![Guard::Unchanged { predicate: watch_notes.clone(), since }], vec![put_other(8)]),
        Err(Refusal::AssertFailed { guard: 0, .. })
    ));
    let retry_after_erase = db.submit(&watched_retry_key.0, [4; 32], &DecisionScope::unrestricted(), Timestamp(212));
    assert_eq!(retry_after_erase, Err(Refusal::RetryUnverifiable { position: watched_retry_key.1 }));

    child.purge(Timestamp(215)).unwrap();
    let settled = child.cut().basis.version();
    let child_guard_req = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(child.id)).bytes(),
        retry_key: perpetual_key(99),
        guards: vec![Guard::Unchanged { predicate: watch_notes.clone(), since: child_since }],
        alternative: None, within: None, ops: vec![put_other(9)],
    };
    assert_eq!(
        child.submit(&child_guard_req, [4; 32], &DecisionScope::unrestricted(), Timestamp(220)),
        Err(Refusal::BasisRetired { guard: 0, floor: settled })
    );

    // Conflicting write to the watched place fails Unchanged.
    let since_after_erase = db.cut().basis.position();
    submit_guarded(&mut db, 230, Vec::new(), vec![put(2, "conflict", b"unit/beta")]).unwrap();
    assert!(matches!(
        submit_guarded(&mut db, 231, vec![Guard::Unchanged { predicate: watch_notes, since: since_after_erase }], vec![put_other(10)]),
        Err(Refusal::AssertFailed { guard: 0, .. })
    ));
}

#[test]
fn primary_rows_resolves_over_1500_sequential_overwrites_within_window_allowance() {
    use rtdb_typed::filter::{Column, Compare, Filter, OrderKey};

    let frontiers = TableName::new("sys", "version_frontiers").unwrap();
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let submit_step = |db: &mut MemoryDatabase, step: u64, ops: Vec<Mutation>| {
        let mut payload = [0u8; 16];
        payload[0] = 1;
        payload[8..].copy_from_slice(&step.to_be_bytes());
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(payload).unwrap(),
            guards: Vec::new(),
            alternative: None,
            within: None,
            ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(step as i64)).unwrap()
    };

    submit_step(&mut db, 1, vec![Mutation::Define(TableDef {
        table: frontiers.clone(),
        columns: vec![ColumnDef { name: "seq".into(), ty: ColumnType::Int64, nullable: false, backfill: None }],
        indexes: Vec::new(),
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    })]);

    for seq in 1..=1_500u64 {
        submit_step(&mut db, seq + 1, vec![Mutation::Put {
            table: frontiers.clone(),
            row: PutRow {
                bound_debits: Default::default(),
                id: b"frontier".to_vec(),
                place: b"sys".to_vec(),
                units: BTreeSet::new(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::from([("seq".into(), Term::Value(Value::Int64(seq as i64)))]),
            },
        }]);
    }

    let point_predicate = Predicate {
        table: frontiers.clone(),
        places: BTreeSet::from([b"sys".to_vec()]),
        families: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: Some(Filter::Compare {
            column: Column::Id,
            op: Compare::Eq,
            value: Value::Id(b"frontier".to_vec()),
        }),
    };
    let range_predicate = Predicate {
        filter: None,
        ..point_predicate.clone()
    };

    let queries = vec![
        Query {
            predicate: point_predicate.clone(),
            staged: Default::default(),
            shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false },
            section_after: None,
        },
        Query {
            predicate: range_predicate,
            staged: Default::default(),
            shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false },
            section_after: None,
        },
        Query {
            predicate: point_predicate,
            staged: Default::default(),
            shape: Shape::Rows {
                project: Projection::All,
                order: vec![OrderKey { column: Column::Id, descending: false }],
                limit: 1,
                after: None,
            },
            section_after: None,
        },
    ];

    let read = complete(db.read(
        &queries,
        None,
        &ScopeFilter::Unrestricted,
        1 << 20,
        Timestamp(2_000),
        None,
    )).unwrap();
    for entry in &read.result.answers {
        let Answer::Rows { rows, resume } = &entry.answer else { panic!("expected rows answer") };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.id, b"frontier");
        assert_eq!(rows[0].0.columns.get("seq"), Some(&Value::Int64(1_500)));
        assert!(resume.is_none());
    }
}

/// A long append-style timeline: 10,000 hourly intervals of one row. A write at the present, a read at the present, a read
/// at an old hour and an overlap probe all succeed and examine a handful of versions (the window's closure); only a
/// whole-history read, which returns every slice, refuses its row window.
#[test]
fn a_long_hourly_timeline_is_read_and_written_by_valid_time() {
    const HOUR: i64 = 3_600_000_000;
    const HOURS: i64 = 10_000;
    let timeline = TableName::new("app", "prices").unwrap();
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let submit_step = |db: &mut MemoryDatabase, step: u64, ops: Vec<Mutation>| {
        let mut payload = [0u8; 16];
        payload[0] = 1;
        payload[8..].copy_from_slice(&step.to_be_bytes());
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(payload).unwrap(),
            guards: Vec::new(),
            alternative: None,
            within: None,
            ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(step as i64)).unwrap()
    };
    submit_step(&mut db, 1, vec![Mutation::Define(TableDef {
        table: timeline.clone(),
        columns: vec![ColumnDef { name: "price".into(), ty: ColumnType::Int64, nullable: false, backfill: None }],
        indexes: Vec::new(),
        valid_mode: true.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    })]);
    let hourly = |hour: i64| Mutation::Put {
        table: timeline.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: b"k".to_vec(),
            place: b"p".to_vec(),
            units: BTreeSet::new(),
            valid_from: Some(Instant::At(hour * HOUR)),
            valid_to: Some(Instant::At((hour + 1) * HOUR)),
            expires: None,
            columns: BTreeMap::from([("price".into(), Term::Value(Value::Int64(hour)))]),
        },
    };
    let mut step = 2u64;
    for hours in (0..HOURS).collect::<Vec<_>>().chunks(250) {
        submit_step(&mut db, step, hours.iter().map(|&hour| hourly(hour)).collect());
        step += 1;
    }
    // The write at the present.
    submit_step(&mut db, step, vec![hourly(HOURS)]);

    let read = |db: &MemoryDatabase, valid: ValidSelect| complete(db.read(
        &[Query {
            predicate: Predicate {
                table: timeline.clone(),
                places: BTreeSet::from([b"p".to_vec()]),
                families: BTreeSet::new(),
                valid,
                filter: None,
            },
            staged: Default::default(),
            shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false },
            section_after: None,
        }],
        None,
        &ScopeFilter::Unrestricted,
        1 << 20,
        Timestamp(1_000_000),
        None,
    ));
    let price = |db: &MemoryDatabase, valid: ValidSelect| {
        let read = read(db, valid).expect("a read by valid time is served");
        let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("expected rows answer") };
        rows.iter().map(|(row, _)| (row.valid.from / HOUR, row.columns.get("price").cloned())).collect::<Vec<_>>()
    };
    assert_eq!(price(&db, ValidSelect::At(HOURS * HOUR + 7)), vec![(HOURS, Some(Value::Int64(HOURS)))]);
    assert_eq!(price(&db, ValidSelect::At(12 * HOUR + 7)), vec![(12, Some(Value::Int64(12)))]);
    assert_eq!(price(&db, ValidSelect::Overlaps(ValidTime { from: 500 * HOUR + 1, to: Some(500 * HOUR + 2) })),
        vec![(500, Some(Value::Int64(500)))]);

    // Each read examines a handful of versions however long the history.
    let table = &db.state.tables[&timeline];
    let events = table.rows.values().next().expect("the row's history");
    assert_eq!(events.len() as i64, HOURS + 1);
    for valid in [ValidSelect::At(HOURS * HOUR + 7), ValidSelect::At(12 * HOUR + 7),
        ValidSelect::Overlaps(ValidTime { from: 500 * HOUR + 1, to: Some(500 * HOUR + 2) })]
    {
        assert!(table.window_versions(events, valid).len() <= 3, "{valid:?} examines a handful of versions");
    }

    let whole = read(&db, ValidSelect::All).err().expect("a whole-history read of the row exceeds one row window");
    assert_eq!(whole.reason.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
}

#[test]
fn primary_rows_still_refuses_unbounded_valid_time_slices_and_resolves_after_settling_overwrite() {
    let timeline = TableName::new("app", "timeline").unwrap();
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let submit_step = |db: &mut MemoryDatabase, step: u64, ops: Vec<Mutation>| {
        let mut payload = [0u8; 16];
        payload[0] = 1;
        payload[8..].copy_from_slice(&step.to_be_bytes());
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(payload).unwrap(),
            guards: Vec::new(),
            alternative: None,
            within: None,
            ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(step as i64)).unwrap()
    };

    submit_step(&mut db, 1, vec![Mutation::Define(TableDef {
        table: timeline.clone(),
        columns: vec![ColumnDef { name: "seq".into(), ty: ColumnType::Int64, nullable: false, backfill: None }],
        indexes: Vec::new(),
        valid_mode: true.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    })]);

    let mut step = 2u64;
    let slice_put = |i: u64| {
        let from = (i * 10) as i64;
        Mutation::Put {
            table: timeline.clone(),
            row: PutRow {
                bound_debits: Default::default(),
                id: b"k".to_vec(),
                place: b"p".to_vec(),
                units: BTreeSet::new(),
                valid_from: Some(Instant::At(from)),
                valid_to: Some(Instant::At(from + 5)),
                expires: None,
                columns: BTreeMap::from([("seq".into(), Term::Value(Value::Int64(i as i64)))]),
            },
        }
    };
    for chunk in (0..513u64).collect::<Vec<_>>().chunks(128) {
        submit_step(&mut db, step, chunk.iter().copied().map(&slice_put).collect());
        step += 1;
    }

    let query = Query {
        predicate: Predicate {
            table: timeline.clone(),
            places: BTreeSet::from([b"p".to_vec()]),
            families: BTreeSet::new(),
            valid: ValidSelect::All,
            filter: None,
        },
        staged: Default::default(),
        shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false },
        section_after: None,
    };

    // 513 temporal edits cost 513 * 2 - 1 == 1025 == limit(1) + 1024 and still fit the window.
    assert!(complete(db.read(
        &[query.clone()],
        None,
        &ScopeFilter::Unrestricted,
        1 << 20,
        Timestamp(50_000),
        None,
    )).is_ok());

    // The 514th unsettled temporal slice costs 1027 > 1025 and must refuse with ROW_PAGE_UNBOUNDED.
    submit_step(&mut db, step, vec![slice_put(513)]);
    let refused = complete(db.read(
        &[query.clone()],
        None,
        &ScopeFilter::Unrestricted,
        1 << 20,
        Timestamp(50_000),
        None,
    )).err().expect("514 unsettled valid-time slices must refuse");
    assert_eq!(refused.reason.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);

    submit_step(&mut db, 2_000, vec![Mutation::Put {
        table: timeline.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: b"k".to_vec(),
            place: b"p".to_vec(),
            units: BTreeSet::new(),
            valid_from: Some(Instant::At(i64::MIN)),
            valid_to: None,
            expires: None,
            columns: BTreeMap::from([("seq".into(), Term::Value(Value::Int64(9_000)))]),
        },
    }]);
    submit_step(&mut db, 2_001, vec![Mutation::Put {
        table: timeline,
        row: PutRow {
            bound_debits: Default::default(),
            id: b"k".to_vec(),
            place: b"p".to_vec(),
            units: BTreeSet::new(),
            valid_from: Some(Instant::At(100)),
            valid_to: Some(Instant::At(200)),
            expires: None,
            columns: BTreeMap::from([("seq".into(), Term::Value(Value::Int64(9_001)))]),
        },
    }]);

    let all_slices = Query {
        shape: Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false },
        ..query
    };
    let read = complete(db.read(
        &[all_slices],
        None,
        &ScopeFilter::Unrestricted,
        1 << 20,
        Timestamp(50_000),
        None,
    )).unwrap();
    let Answer::Rows { rows, resume } = &read.result.answers[0].answer else { panic!("expected rows answer") };
    assert!(resume.is_none());
    let summary: Vec<_> = rows.iter().map(|(row, _)| {
        (row.valid.from, row.valid.to, row.columns.get("seq").cloned())
    }).collect();
    assert_eq!(summary, vec![
        (i64::MIN, Some(100), Some(Value::Int64(9_000))),
        (100, Some(200), Some(Value::Int64(9_001))),
        (200, None, Some(Value::Int64(9_000))),
    ]);
}

mod costed_join_plan_stats {
    use super::*;
    use rtdb_typed::{
        algebra::{ScopeAdmission, ValidTime as AlgebraValidTime},
        planning::{
            IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget,
            PhysicalStrategy, RejectedCandidate, RejectionReason, SelectionBasis,
        },
        query::equijoin::Mode,
    };

    fn define_join_table(name: &str, valid_time: bool) -> TableDef {
        TableDef {
            table: TableName::new("app", name).unwrap(),
            columns: vec![
                ColumnDef { name: "k".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "k2".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
            ],
            indexes: vec![IndexDef {
                name: "by_k".into(),
                kind: IndexKind::Ordered { columns: vec!["k".into()] },
            }],
            valid_mode: valid_time.into(),
            expires: false,
            place_by: None,
            domain: None,
            rewind_exempt: false,
        }
    }

    fn put_join_row(table: &str, id: u32, k: i64, k2: Option<i64>, unit: Option<&[u8]>) -> Mutation {
        let mut columns = BTreeMap::from([("k".into(), Term::Value(Value::Int64(k)))]);
        if let Some(k2) = k2 {
            columns.insert("k2".into(), Term::Value(Value::Int64(k2)));
        }
        Mutation::Put {
            table: TableName::new("app", table).unwrap(),
            row: PutRow {
                bound_debits: Default::default(),
                id: id.to_be_bytes().to_vec(),
                place: b"p".to_vec(),
                units: unit.map_or_else(BTreeSet::new, |u| BTreeSet::from([u.to_vec()])),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns,
            },
        }
    }

    fn two_step_request(left_col_0: &str, right_0: &str, left_col_1: &str, right_1: &str) -> JoinOrderPlanRequest {
        let step = |base_col: &str, right_table: &str| JoinOrderStepSpec {
            parents: vec![0],
            must_precede_by: Vec::new(),
            commutes: true,
            mode: Mode::Inner,
            unique: false,
            right_admission: ScopeAdmission::PUBLIC,
            right_valid_time: AlgebraValidTime::Atemporal,
            staged: false,
            base_key_column: Some(base_col.into()),
            target: JoinOrderTarget::Table {
                table: TableName::new("app", right_table).unwrap(),
                index: "by_k".into(),
                key_columns: vec!["k".into()],
                index_shape: IndexShape::OrderedFullKey,
                filter_column: None,
                has_residual_filter: false,
            },
        };
        JoinOrderPlanRequest {
            base_table: Some(TableName::new("app", "orders").unwrap()),
            base_admission: ScopeAdmission::PUBLIC,
            base_valid_time: AlgebraValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![step(left_col_0, right_0), step(left_col_1, right_1)],
        }
    }

    #[test]
    fn flipped_distributions_and_historical_cut_choose_cut_consistent_join_orders() {
        let mut db = MemoryDatabase::create([11; 16], [12; 32]);
        apply(&mut db, 1, vec![
            Mutation::Define(define_join_table("orders", false)),
            Mutation::Define(define_join_table("wide_then_small", false)),
            Mutation::Define(define_join_table("small_then_wide", false)),
        ]);

        // Seed 100 orders with distinct keys k = 0..100 and k2 = 0..100.
        let mut seed_ops = Vec::new();
        for i in 0..100u32 {
            seed_ops.push(put_join_row("orders", i, i64::from(i), Some(i64::from(i)), None));
        }
        // Cut 2: wide_then_small has 400 rows across 100 keys (4x widening),
        // small_then_wide has 5 rows across 5 keys (0.05x selective).
        for i in 0..400u32 {
            seed_ops.push(put_join_row("wide_then_small", i, i64::from(i % 100), None, None));
        }
        for i in 0..5u32 {
            seed_ops.push(put_join_row("small_then_wide", i, i64::from(i), None, None));
        }
        apply(&mut db, 2, seed_ops);
        let cut_before_flip = db.cut().basis.position();

        let request = two_step_request("k", "wide_then_small", "k2", "small_then_wide");
        let plan_before = db.plan_join_order(None, &request, &ScopeFilter::PublicOnly).unwrap().choice;
        assert_eq!(plan_before.plan, vec![1, 0]);
        assert_eq!(plan_before.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(plan_before.receipt.basis, SelectionBasis::CostEstimated);

        // Cut 3: flip distributions via deletes & inserts so wide_then_small becomes selective (5 rows)
        // and small_then_wide becomes widening (400 rows).
        let mut flip_ops = Vec::new();
        for i in 5..400u32 {
            flip_ops.push(Mutation::Delete {
                table: TableName::new("app", "wide_then_small").unwrap(),
                place: b"p".to_vec(),
                id: i.to_be_bytes().to_vec(),
                units: BTreeSet::new(),
            });
        }
        for i in 5..400u32 {
            flip_ops.push(put_join_row("small_then_wide", i, i64::from(i % 100), None, None));
        }
        apply(&mut db, 3, flip_ops);

        let plan_head = db.plan_join_order(None, &request, &ScopeFilter::PublicOnly).unwrap().choice;
        assert_eq!(plan_head.plan, vec![0, 1]);
        assert_eq!(plan_head.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // Historical read at `cut_before_flip` MUST still observe the old snapshot statistics (`[1, 0]`).
        let plan_historical = db.plan_join_order(Some(cut_before_flip), &request, &ScopeFilter::PublicOnly).unwrap().choice;
        assert_eq!(plan_historical.plan, vec![1, 0]);
        assert_eq!(plan_historical.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        use crate::memory::family::{Families, KeptCopy, transition::TerminalRetention};
        let mut families = Families::default();
        families.register_root(&db, None).unwrap();
        let closing = db.family_cut();
        let child = families.fork(&db, closing.position, KeptCopy { id: [13; 16], token_key: [14; 32] }, ForkShare::Continue).unwrap();
        families.attach_fork(&child).unwrap();
        families.seal_successor(db.standalone_writer(), closing, child.standalone_writer(), TerminalRetention::NONE).unwrap();
        assert!(db.plan_join_order(Some(cut_before_flip), &request, &ScopeFilter::PublicOnly).is_err());
    }

    #[test]
    fn heavy_hitter_skew_erase_and_governed_or_temporal_tables_behave_soundly() {
        let mut db = MemoryDatabase::create([21; 16], [22; 32]);
        apply(&mut db, 1, vec![
            Mutation::Define(define_join_table("orders", false)),
            Mutation::Define(define_join_table("skewed", false)),
            Mutation::Define(define_join_table("uniform", false)),
            Mutation::DefineGoverned {
                def: define_join_table("secret", false),
                visibility: ScopeTagColumn { column: "_place".into() },
            },
            Mutation::Define(define_join_table("temporal", true)),
        ]);

        // Both `skewed` and `uniform` have 200 rows and 20 distinct keys;
        // `skewed` puts 181 rows on key 0 while `uniform` puts 10 rows per key.
        let mut ops = Vec::new();
        for i in 0..20u32 {
            ops.push(put_join_row("orders", i, i64::from(i), Some(i64::from(i)), None));
        }
        for i in 0..200u32 {
            let skew_k = if i < 181 { 0 } else { i64::from(i - 180) };
            ops.push(put_join_row("skewed", i, skew_k, None, Some(b"unit/skew")));
            ops.push(put_join_row("uniform", i, i64::from(i % 20), None, None));
        }
        apply(&mut db, 2, ops);

        let skew_req = two_step_request("k", "skewed", "k2", "uniform");
        let skew_plan = db.plan_join_order(None, &skew_req, &ScopeFilter::PublicOnly).unwrap().choice;
        assert_eq!(skew_plan.plan, vec![1, 0], "heavy-hitter skewed table must be ordered after uniform partner");
        assert_eq!(skew_plan.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // Governed table always withholds stats even if request claims public clear and Unrestricted scope.
        let governed_req = two_step_request("k", "secret", "k2", "uniform");
        let governed_plan = db.plan_join_order(None, &governed_req, &ScopeFilter::Unrestricted).unwrap().choice;
        assert_eq!(governed_plan.plan, vec![0, 1]);
        assert_eq!(governed_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            governed_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::DisallowedByScope,
            )]
        );

        // Valid-time table withholds table-wide counts even if request claims Atemporal.
        let temporal_req = two_step_request("k", "temporal", "k2", "uniform");
        let temporal_plan = db.plan_join_order(None, &temporal_req, &ScopeFilter::PublicOnly).unwrap().choice;
        assert_eq!(temporal_plan.plan, vec![0, 1]);
        assert_eq!(temporal_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            temporal_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::ValidTimeIncompatible,
            )]
        );

        // Erasing a unit in `skewed` drops sketches and triggers `StatisticsStale`.
        let before_mask = db.cut().basis.position();
        let erase = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: perpetual_key(3), guards: Vec::new(), alternative: None, within: None,
            ops: vec![erase_unit(b"unit/skew")],
        };
        assert!(matches!(db.submit_ordered_with_erasure(
            &erase, [4; 32], &DecisionScope::unrestricted(), Timestamp(3),
            &reservation::Order { attempt: None }, Some(90), None,
        ), SubmitOrder::Settled(Evidence::Applied { .. })));
        // Even a historical plan sees today's mask. The temporal fallback
        // still has exactly the same order and diagnostic receipt.
        let masked = db.plan_join_order(Some(before_mask), &temporal_req, &ScopeFilter::PublicOnly).unwrap();
        assert_eq!(masked.choice, temporal_plan);
        assert_eq!(masked.custody_edep, Some(90));
        let erased_plan = db.plan_join_order(None, &skew_req, &ScopeFilter::PublicOnly).unwrap().choice;
        assert_eq!(erased_plan.plan, vec![0, 1]);
        assert_eq!(erased_plan.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert_eq!(
            erased_plan.receipt.rejected,
            vec![RejectedCandidate::new(
                PhysicalStrategy::JoinOrderCosted,
                RejectionReason::StatisticsStale,
            )]
        );
    }
}

/// A guard of a read at the reader's present is judged at its commit's own instant (Lean
/// `RTDB.Transaction.GuardAnswers.an_absent_guard_finds_none`). The read at 5 finds nothing. A version stored before the hold that starts at 7
/// changes the answer by a commit at 9, so both guards refuse it; one that starts at 12, after the commit, leaves the
/// answer unchanged, so neither refuses it (`openGuardRefusesFuture`, now a passing case). A version written after the
/// hold and removed again refuses `unchanged`, never `absent` (`transientRow`). A commit ordered before the read's
/// present refuses both.
#[test]
fn a_present_guard_is_judged_at_the_commits_instant() {
    let visibility = DecisionScope::unrestricted();
    let slice = |id, from: i64, to: Option<i64>| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/subject") else { unreachable!() };
        row.valid_from = Some(rtdb_typed::submit::Instant::At(from));
        row.valid_to = to.map(rtdb_typed::submit::Instant::At);
        Mutation::Put { table, row }
    };
    let present = Predicate {
        table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::Present(5),
        filter: None,
    };
    let fresh = |stored: Vec<Mutation>| {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.valid_mode = (true).into();
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        if !stored.is_empty() { apply(&mut db, 2, stored); }
        let since = db.cut().basis.position();
        (db, since)
    };
    let judged = |db: &mut MemoryDatabase, guard: Guard| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(9),
            guards: vec![guard], ops: vec![put(9, "decided", b"unit/decided")], alternative: None, within: None,
        };
        matches!(db.submit(&request, [4; 32], &visibility, Timestamp(9)), Ok(Evidence::Applied { .. }))
    };
    for (start, stands) in [(7, false), (9, false), (10, true), (12, true)] {
        for absent in [true, false] {
            let (mut db, since) = fresh(vec![slice(1, start, None)]);
            let guard = if absent { Guard::Absent { predicate: present.clone() } }
                else { Guard::Unchanged { predicate: present.clone(), since } };
            assert_eq!(judged(&mut db, guard), stands, "a version from {start}, absent {absent}");
        }
    }
    for absent in [true, false] {
        let (mut db, since) = fresh(Vec::new());
        apply(&mut db, 6, vec![slice(1, 6, None)]);
        apply(&mut db, 7, vec![Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() }]);
        let guard = if absent { Guard::Absent { predicate: present.clone() } }
            else { Guard::Unchanged { predicate: present.clone(), since } };
        assert_eq!(judged(&mut db, guard), absent, "a transient version, absent {absent}");
    }
    for absent in [true, false] {
        let (mut db, since) = fresh(Vec::new());
        let later = Predicate { valid: ValidSelect::Present(12), ..present.clone() };
        let guard = if absent { Guard::Absent { predicate: later } } else { Guard::Unchanged { predicate: later, since } };
        assert!(!judged(&mut db, guard), "a commit before the read's present cannot be judged, absent {absent}");
    }
}

#[test]
fn embedded_pins_settle_from_their_submissions_answer_and_a_definite_refusal_fences_the_key() {
    use rtdb_history::history_pin::{PinAccount, PinAccountAsked, refused_account, FeedPinRequest, PinClass, PinSettling, PinTerms, SettlesOn, feed_pin_name, settling_key};
    use rtdb_typed::submit::{Alternative, AssertionGroup, Condition};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let after = db.cut().basis.version();
    let account = PinAccount::of(b"approvals", 1);
    let charged = |db: &MemoryDatabase| db.pin_register(&[PinAccountAsked {
        holder: b"approvals".to_vec(), account,
    }]).accounts[0].live;
    let armed = |time: u8| PinTerms { settling: Some(PinSettling {
        request: settling_key(rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(time)).as_bytes()), on: SettlesOn::Refusal,
        fence: Timestamp(50),
    }), account: Some(account) };
    let id = db.id;
    let hold = |client_id| FeedPinRequest { database: DatabaseId(id), client_id, after, until: Timestamp(100), class: PinClass::Durable };
    db.pin_feed(hold(1), b"holder", armed(2), Timestamp(2)).unwrap();
    db.pin_feed(hold(2), b"holder", PinTerms { account: None, ..armed(3) }, Timestamp(3)).unwrap();

    let unbounded = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
        guards: Vec::new(), alternative: None, within: None, ops: vec![put(1, "ada", b"unit/ada")],
    };
    let bounded = Submit { within: Some(rtdb_typed::submit::HistoryWindow::Before(Timestamp(50))), ..unbounded.clone() };
    assert!(db.within_arm_fence(&[4; 32], &perpetual_key(2), Some(Timestamp(50))));
    assert!(!db.within_arm_fence(&[4; 32], &perpetual_key(2), None), "an armed key is ordered only within its arm's fence");
    db.submit(&bounded, [4; 32], &DecisionScope::unrestricted(), Timestamp(4)).unwrap();
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 1)).is_some_and(|pin| pin.settling.is_none()),
        "the application records its placement");

    let mut release = armed(4);
    release.settling.as_mut().unwrap().on = SettlesOn::Commit;
    assert!(db.pin_feed(hold(9), b"holder", release, Timestamp(5)).is_err());
    db.pin_feed(hold(1), b"holder", release, Timestamp(6)).unwrap();
    let mut competing = release;
    competing.settling.as_mut().unwrap().fence = Timestamp(49);
    assert!(db.pin_feed(hold(1), b"holder", competing, Timestamp(7)).is_err());
    competing.settling.as_mut().unwrap().request = settling_key(b"other");
    assert!(db.pin_feed(hold(1), b"holder", competing, Timestamp(8)).is_err());
    db.pin_feed(hold(1), b"holder", release, Timestamp(9)).unwrap();
    db.pin_feed(hold(3), b"holder", armed(4), Timestamp(10)).unwrap();
    let absent = Guard::Absent { predicate: Predicate {
        table: table(), places: [b"one".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
    } };
    let conditional = Submit {
        retry_key: perpetual_key(4), ops: vec![put(2, "primary", b"unit/primary")],
        alternative: Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![absent]).unwrap()),
            on_false: vec![put(3, "fallback", b"unit/fallback")],
        }),
        ..bounded
    };
    assert!(matches!(db.submit(&conditional, [4; 32], &DecisionScope::unrestricted(), Timestamp(11)),
        Ok(Evidence::Applied { branch: Branch::Alternative, .. })));
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 1)).is_some_and(|pin| pin.settling.is_none()),
        "the fallback keeps the predecessor");
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 3)).is_none(), "the fallback frees the primary placement");

    assert_eq!(charged(&db), 1);
    assert!(matches!(db.submit(&conditional, [4; 32], &DecisionScope::unrestricted(), Timestamp(12)),
        Ok(Evidence::Applied { branch: Branch::Alternative, .. })));
    let ordinary = PinTerms { account: Some(account), settling: None };
    assert_eq!(refused_account(&db.pin_feed(hold(8), b"holder", ordinary, Timestamp(13)).unwrap_err()), Some(account.id));

    db.refuse_pin_request(&[4; 32], &perpetual_key(3));
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 2)).is_none(), "a definite refusal frees its placement");
    let retry = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(3),
        guards: Vec::new(), alternative: None, within: None, ops: vec![put(2, "bob", b"unit/bob")],
    };
    assert_eq!(db.submit(&retry, [4; 32], &DecisionScope::unrestricted(), Timestamp(14)), Err(Refusal::KeyConflict),
        "no later attempt under the fenced key applies");
    db.witness_time(Timestamp(50));
    assert!(db.pin_feed(hold(1), b"holder", armed(2), Timestamp(51)).is_err(),
        "a no-op placement retry must still respect its original fence");
    assert!(db.live_feed_pin(b"holder", 1).is_some_and(|pin| pin.settling.is_none()));

    let mut next = armed(5);
    next.settling.as_mut().unwrap().fence = Timestamp(80);
    let mut prior = next;
    prior.settling.as_mut().unwrap().on = SettlesOn::Commit;
    db.pin_feed(hold(1), b"holder", prior, Timestamp(51)).unwrap();
    db.pin_feed(hold(5), b"holder", next, Timestamp(52)).unwrap();
    let primary = Submit {
        retry_key: perpetual_key(5), within: Some(rtdb_typed::submit::HistoryWindow::Before(Timestamp(80))),
        ops: vec![put(5, "new", b"unit/new")], ..unbounded
    };
    for time in [53, 54] {
        assert!(matches!(db.submit(&primary, [4; 32], &DecisionScope::unrestricted(), Timestamp(time)),
            Ok(Evidence::Applied { branch: Branch::Primary, .. })));
        assert!(db.live_feed_pin(b"holder", 1).is_none());
        assert!(db.live_feed_pin(b"holder", 5).is_some_and(|pin| pin.settling.is_none()));
        assert_eq!(charged(&db), 1);
    }
    assert!(db.pin_feed(hold(1), b"holder", prior, Timestamp(55)).is_err());
    assert_eq!(refused_account(&db.pin_feed(hold(8), b"holder", ordinary, Timestamp(55)).unwrap_err()), Some(account.id));
}

#[test]
fn an_embedded_pin_whose_submission_never_answers_settles_at_its_fence_not_its_expiry() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinSettling, PinTerms, SettlesOn, feed_pin_name, settling_key};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let after = db.cut().basis.version();
    let armed = |time: u8, fence| PinTerms { settling: Some(PinSettling {
        request: settling_key(rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(time)).as_bytes()), on: SettlesOn::Refusal,
        fence: Timestamp(fence),
    }), account: None };
    let id = db.id;
    let hold = |client_id| FeedPinRequest { database: DatabaseId(id), client_id, after, until: Timestamp(100), class: PinClass::Durable };
    db.pin_feed(hold(1), b"holder", armed(2, 40), Timestamp(2)).unwrap();
    db.pin_feed(hold(2), b"holder", armed(3, 60), Timestamp(3)).unwrap();
    db.pin_feed(hold(4), b"holder", armed(2, 70), Timestamp(4)).unwrap();
    db.pin_feed(hold(5), b"holder", armed(3, 35), Timestamp(5)).unwrap();
    db.release_feed_pin(5, b"holder", Timestamp(6)).unwrap();
    assert!(db.within_arm_fence(&[4; 32], &perpetual_key(3), Some(Timestamp(60))));

    db.witness_time(Timestamp(39));
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 1)).is_some_and(|pin| pin.settling.is_some()), "it waits below its fence");
    db.witness_time(Timestamp(40));
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 1)).is_none(),
        "the unanswered submission is refused at its fence: its placement is freed, not left to expire at 100");
    assert!(db.live_feed_pin(b"holder", 4).is_none());
    assert!(db.pin_request_refused(&[4; 32], &perpetual_key(2)), "and its key is fenced, so no late attempt records the freed pin");
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 2)).is_some_and(|pin| pin.settling.is_some()),
        "another submission waits for its own fence");
    assert!(db.pin_feed(hold(3), b"holder", armed(4, 40), Timestamp(41)).is_err(), "an arming on a passed fence is refused");
}

#[test]
fn an_embedded_pin_released_before_acquire_stays_closed_and_refuses_late_acquire() {
    use rtdb_history::history_pin::{
        FeedPinRequest, PIN_EXPIRY, PinClass, PinOccupancy, PinSettling, PinTerms, SettlesOn, earliest_until, feed_pin_name, settling_key,
    };

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let after = db.cut().basis.version();
    let id = db.id;
    let hold = |client_id| FeedPinRequest {
        database: DatabaseId(id), client_id, after, until: Timestamp(100), class: PinClass::Durable,
    };
    let name = feed_pin_name(b"holder", 1);

    // Out-of-order `[close, acquire]`: releasing before acquire tombstones the token so the delayed acquire fails and is not held.
    db.release_feed_pin(1, b"holder", Timestamp(2)).unwrap();
    assert!(db.retention.is_closed(&name));
    let late = db.pin_feed(hold(1), b"holder", PinTerms::default(), Timestamp(3)).unwrap_err();
    assert_eq!(late.code.name, rtdb_value::error::PIN_CONFLICT);
    assert!(db.retention.live_pin(&name).is_none(), "a closed token must never be held by a late acquire");
    assert_eq!(db.pin_register(&[]).occupancy, PinOccupancy::default());

    // A second delayed acquire before expiry is also refused and not held.
    db.witness_time(Timestamp(50));
    let repeated = db.pin_feed(hold(1), b"holder", PinTerms::default(), Timestamp(51)).unwrap_err();
    assert_eq!(repeated.code.name, rtdb_value::error::PIN_CONFLICT);
    assert!(db.retention.live_pin(&name).is_none());

    // Witnessed expiry compacts the closed tombstone, and the same expired acquire is still refused (`PIN_EXPIRY`).
    db.witness_time(Timestamp(100));
    assert!(!db.retention.is_closed(&name));
    let expired = db.pin_feed(hold(1), b"holder", PinTerms::default(), Timestamp(101)).unwrap_err();
    assert_eq!(expired.code, PIN_EXPIRY);
    assert_eq!(earliest_until(&expired), Some(Timestamp(101)));
    assert!(db.retention.live_pin(&name).is_none());

    // A late placement armed on a request whose refusal fence is already active is also refused and not held.
    let armed = PinTerms {
        settling: Some(PinSettling {
            request: settling_key(rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(9)).as_bytes()),
            on: SettlesOn::Refusal,
            fence: Timestamp(200),
        }),
        account: None,
    };
    let placed = FeedPinRequest { until: Timestamp(300), ..hold(2) };
    db.pin_feed(placed, b"holder", armed, Timestamp(102)).unwrap();
    db.refuse_pin_request(&[4; 32], &perpetual_key(9));
    assert!(db.pin_request_refused(&[4; 32], &perpetual_key(9)));
    let late_sibling = db.pin_feed(FeedPinRequest { until: Timestamp(400), ..hold(3) }, b"holder", armed, Timestamp(103)).unwrap_err();
    assert_eq!(late_sibling.code.name, rtdb_value::error::PIN_CONFLICT);
    assert!(db.retention.live_pin(&feed_pin_name(b"holder", 3)).is_none());
    db.witness_time(Timestamp(399));
    assert!(db.pin_request_refused(&[4; 32], &perpetual_key(9)));
    db.witness_time(Timestamp(400));
    assert!(!db.retention.has_settlements(), "the expired fence no longer occupies the register");
}

#[test]
fn mixed_series_refusal_leaves_the_previous_memory_cut_intact() {
    use rtdb_typed::instant::{Edit, Op, Sample};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let name = TableName::new("app", "samples").unwrap();
    let def = Mutation::Define(TableDef {
        table: name.clone(), valid_mode: rtdb_typed::model::ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(), indexes: vec![], place_by: None, domain: None, rewind_exempt: false,
    });
    let sample = |byte, accepted_micros| Mutation::InstantSeries(Edit {
        table: name.clone(), place: vec![1], series_id: vec![2], label: vec![1], key_payload: vec![],
        op: Op::Put(Sample {
            at_micros: 4, accepted_micros, expires_after_micros: Some(10), expires_micros: None,
            value: vec![byte], label: vec![1], units: [b"unit/series".to_vec()].into(),
        }),
    });
    assert!(matches!(apply(&mut db, 1, vec![definition(), def]), Evidence::Applied { .. }));
    assert!(matches!(apply(&mut db, 2, vec![put(1, "kept", b"unit/subject"), sample(3, None), sample(4, None)]),
        Evidence::Applied { .. }));
    let key = (name.clone(), vec![1], vec![2]);
    let (version, row) = &db.state.instant_series[&key][&4];
    assert_eq!(*version, db.cut().basis.version());
    assert_eq!(row.value, [4]);
    assert_eq!(row.expires_micros, Some(db.cut().system_time.0 + 10));
    let before = Arc::clone(&db.state);
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(3),
        guards: Vec::new(), alternative: None, within: None,
        ops: vec![sample(5, None), put(2, "never", b"unit/subject"), sample(6, Some(77))],
    };
    let result = db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(3));
    let cause = match result {
        Err(cause) | Ok(Evidence::Refused(cause)) => cause,
        _ => panic!("a caller cannot stamp a sample"),
    };
    assert!(matches!(cause.site_and_cause().1, Refusal::InvalidMutation { mutation: 2 }));
    assert_eq!(db.state.instant_series, before.instant_series);
    assert_eq!(db.state.tables[&table()].rows.len(), before.tables[&table()].rows.len());
}

#[test]
fn series_empty_and_partial_answer_guards_cover_transient_phantoms_and_the_next_page() {
    series_answer_guards(false);
    series_answer_guards(true);
}

fn series_answer_guards(every_place: bool) {
    use rtdb_typed::instant::{Edit, Op, Sample};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.indexes.clear();
    def.columns = ["value", "label"].map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).into();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let edit = |op| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: vec![7], key_payload: vec![7], label: b"one".to_vec(), op,
    });
    let put = |at| edit(Op::Put(Sample {
        at_micros: at, value: vec![1], label: b"one".to_vec(), units: Default::default(),
        expires_micros: None, accepted_micros: None, expires_after_micros: None,
    }));
    let mut query = text();
    query.shape = Shape::InstantSeries { reduction: None, direction: rtdb_typed::query::SeriesDirection::Ascending, ids: Default::default(), prefix: Some(vec![7]), limit: 1, after: None };
    query.predicate.valid = ValidSelect::Present(1);
    if every_place {
        query.predicate.places.clear();
    }
    let read = |db: &MemoryDatabase| complete(db.read(std::slice::from_ref(&query), None,
        &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
    let check = |db: &mut MemoryDatabase, time, held: AnswerObservation| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![held.guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let empty = read(&db);
    assert!(matches!(&empty.result.answers[0].answer, Answer::Rows { rows, resume: None } if rows.is_empty()));
    let empty = empty.recorded_answers[0].clone().unwrap();
    apply(&mut db, 2, vec![put(0)]);
    apply(&mut db, 3, vec![edit(Op::Point(0))]);
    assert!(matches!(check(&mut db, 4, empty), Err(Refusal::AssertFailed { guard: 0, .. })));
    apply(&mut db, 5, vec![put(0), put(20)]);
    let page = read(&db);
    assert!(matches!(&page.result.answers[0].answer, Answer::Rows { rows, resume: Some(_) }
        if rows[0].0.valid.from == 0 && !rows[0].0.columns.contains_key("accepted_micros")));
    let held = page.recorded_answers[0].clone().unwrap();
    apply(&mut db, 6, vec![put(21), edit(Op::Span { from: 1, to: Some(20) })]);
    assert!(matches!(check(&mut db, 7, held.clone()), Ok(Evidence::Validated { .. })));
    let before = db.cut().basis.version();
    apply(&mut db, 8, vec![edit(Op::Span { from: 15, to: Some(21) })]);
    assert!(matches!(check(&mut db, 9, held), Err(Refusal::AssertFailed { guard: 0, .. })));
    let selection = Selection { table: table(), places: query.predicate.places.clone(), families: Default::default(),
        filter: None, projection: ChangeProjection::Full };
    let Changes::Page { groups, .. } = db.changes(ChangeCursor::Commit(before), None,
        ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap() else { panic!() };
    assert!(matches!(&groups[0].events[0].change.action,
        ChangeAction::InstantSeries(Edit { op: Op::Span { from: 15, to: Some(21) }, .. })));

    let held = read(&db).recorded_answers[0].clone().unwrap();
    apply(&mut db, 10, vec![put(1)]);
    let inserted = db.cut().basis.position();
    apply(&mut db, 11, vec![put(22)]);
    assert!(matches!(check(&mut db, 12, held),
        Err(Refusal::AssertFailed { guard: 0, competitor: Some(at) }) if at == inserted));

    for (time, valid) in [(13, ValidSelect::All), (15, ValidSelect::Overlaps(ValidTime { from: 0, to: Some(23) }))] {
        query.predicate.valid = valid;
        let page = complete(db.read(std::slice::from_ref(&query), None,
            &ScopeFilter::Unrestricted, 1 << 20, db.cut().system_time, None)).unwrap();
        let held = page.recorded_answers[0].clone().unwrap();
        apply(&mut db, time, vec![put(22)]);
        let replaced = db.cut().basis.position();
        assert!(matches!(check(&mut db, time + 1, held),
            Err(Refusal::AssertFailed { guard: 0, competitor: Some(at) }) if at == replaced));
    }
}

/// Sample 1 expires at 5 and no commit follows. An answer recorded at the cut conflicts at every later attempt, while one
/// recorded for a reader at 6 commits, and conflicts once sample 2 expires at 9.
#[test]
fn a_series_answer_for_a_later_instant_commits_on_a_quiet_database() {
    use rtdb_typed::{filter::Filter, instant::{Edit, Op, Sample}};

    let mut db = series_database(true);
    let sample = |at, end| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: vec![7], key_payload: vec![7], label: vec![1],
        op: Op::Put(Sample {
            at_micros: at, value: vec![1], label: vec![1], units: Default::default(),
            accepted_micros: None, expires_micros: Some(end), expires_after_micros: None,
        }),
    });
    apply(&mut db, 2, vec![sample(1, 5), sample(2, 9)]);
    let mut query = text();
    query.shape = Shape::InstantSeries { reduction: None, direction: rtdb_typed::query::SeriesDirection::Ascending, ids: Default::default(), prefix: Some(vec![7]), limit: 10, after: None };
    let read = |db: &MemoryDatabase, query: &Query| {
        let read = complete(db.read(std::slice::from_ref(query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(6), None)).unwrap();
        let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("series rows") };
        (rows.iter().map(|(row, _)| row.valid.from).collect::<Vec<_>>(), read.recorded_answers[0].clone().unwrap())
    };
    let check = |db: &mut MemoryDatabase, time, held: &AnswerObservation| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![held.clone().guard()], ops: Vec::new(), alternative: None, within: None,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let (rows, at_cut) = read(&db, &query);
    assert_eq!(rows, [1, 2]);
    for time in [6, 7] {
        assert!(matches!(check(&mut db, time, &at_cut), Err(Refusal::AssertFailed { guard: 0, .. })));
    }
    query.predicate = query.predicate.and(Filter::live_at(6));
    let (rows, held) = read(&db, &query);
    assert_eq!(rows, [2]);
    assert!(matches!(check(&mut db, 8, &held), Ok(Evidence::Validated { .. })));
    assert!(matches!(check(&mut db, 9, &held), Err(Refusal::AssertFailed { guard: 0, .. })));
}

fn series_hold_database() -> MemoryDatabase { series_database(false) }

fn series_database(expires: bool) -> MemoryDatabase {
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.expires = expires;
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.indexes.clear();
    def.columns = ["value", "label"].map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).into();
    apply(&mut parent, 1, vec![Mutation::Define(def)]);
    parent
}

#[test]
fn series_hold_distinguishes_retained_edits_and_fork_writers_but_counts_inherited_starts_once() {
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_typed::submit::{HeldUnit, Hold, HoldAt};

    let mut parent = series_hold_database();
    let edit = |op| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: vec![7], key_payload: vec![7], label: vec![1], op,
    });
    let put = |at| edit(Op::Put(Sample {
        at_micros: at, value: vec![1], label: vec![1], units: [b"unit/subject".to_vec()].into(),
        accepted_micros: None, expires_micros: None, expires_after_micros: None,
    }));
    apply(&mut parent, 2, vec![put(1), put(1), put(2), put(3), edit(Op::Point(3))]);
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut parent, 3, vec![put(1)]);
    apply(&mut child, 3, vec![put(1)]);
    let cap = parent.head;
    apply(&mut parent, 4, vec![put(4)]);
    parent.restore(cap, Timestamp(5)).unwrap();
    apply(&mut parent, 6, vec![Mutation::Erase(EraseUnits {
        units: [b"unit/subject".to_vec()].into(), permit: [1; 32],
        hold: Some(Hold { id: b"legal".to_vec(), at: HoldAt::Source, on: [(b"unit/subject".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() }),
        requested_at: None,
    })]);
    // Four originals, one per writer and one undone but still retained.
    assert_eq!(held_count(&parent), Answer::Count(7));
    child.purge(Timestamp(7)).unwrap();
    for db in [&parent, &child] {
        assert!(db.history.values().all(|entry| entry.feed.iter().all(|event| !matches!(
            &event.change.action, ChangeAction::InstantSeries(Edit { op: Op::Put(_), .. })
        ))));
    }
}

#[test]
fn a_series_edit_wakes_the_wakeup_on_its_table_and_no_keyed_wakeup_follows_one() {
    use rtdb_history::row_deadline::RowRange;
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, instant::{Edit, Op}};
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation};
    use uuid::Uuid;

    let mut db = series_hold_database();
    let id = Uuid::from_u128(73);
    let enroll = |interest| Mutation::Wakeup(WakeupMutation::Enroll(interest));
    for key in [KeySelector::RowId, KeySelector::DeclaredColumn("value".into())] {
        let keyed = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(2),
            guards: Vec::new(), alternative: None, within: None,
            ops: vec![enroll(WakeupInterest::new_keyed(id, table(), None, key, LaneCount::ONE).unwrap())],
        };
        let refused = db.submit(&keyed, [4; 32], &DecisionScope::unrestricted(), Timestamp(2));
        assert!(matches!(&refused, Err(Refusal::Wakeup(_)) | Ok(Evidence::Refused(Refusal::Wakeup(_)))), "{refused:?}");
    }

    let place = rtdb_value::place::Selector::Places([b"one".to_vec()].into());
    apply(&mut db, 3, vec![enroll(WakeupInterest::new(id, table(), Some(place), None).unwrap())]);
    let edit = |place: &[u8]| Mutation::InstantSeries(Edit {
        table: table(), place: place.to_vec(), series_id: b"s".to_vec(), label: place.to_vec(), key_payload: vec![], op: Op::Point(4),
    });
    let source = table().table_ref();
    let prefix = WakeupLaneAddress::prefix(id);
    let rows = RowRange { table: Some(&source), start: &prefix, end: None };
    apply(&mut db, 4, vec![edit(b"two")]);
    db.fire_due_deadlines(Timestamp(4)).unwrap();
    assert!(db.fired_deadlines(rows, None, 0).unwrap().is_empty(), "another place wakes nothing");
    apply(&mut db, 5, vec![edit(b"one")]);
    db.fire_due_deadlines(Timestamp(5)).unwrap();
    assert_eq!(db.fired_deadlines(rows, None, 0).unwrap().len(), 1);
}

#[test]
fn an_erase_of_a_sample_wakes_the_wakeups_of_its_place() {
    use rtdb_history::row_deadline::RowRange;
    use rtdb_domain::cell::KeyHashRange;
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation};
    use uuid::Uuid;

    let mut db = series_hold_database();
    let sample = |place: &[u8], unit: &[u8]| Mutation::InstantSeries(Edit {
        table: table(), place: place.to_vec(), series_id: b"s".to_vec(), key_payload: vec![], label: place.to_vec(),
        op: Op::Put(Sample {
            at_micros: 1, value: vec![1], label: place.to_vec(), units: [unit.to_vec()].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    });
    apply(&mut db, 2, vec![sample(b"one", b"unit/one"), sample(b"two", b"unit/two")]);
    // The erase names no series, so it reaches both halves of the key range.
    let ids = [73, 74].map(Uuid::from_u128);
    let place = || Some(rtdb_value::place::Selector::Places([b"one".to_vec()].into()));
    let halves = [KeyHashRange::new(0, 1 << 31), KeyHashRange::new(1 << 31, 1 << 32)];
    apply(&mut db, 3, ids.into_iter().zip(halves).map(|(id, half)| {
        assert!(half.is_some());
        Mutation::Wakeup(WakeupMutation::Enroll(WakeupInterest::new(id, table(), place(), half).unwrap()))
    }).collect());
    let source = table().table_ref();
    let fired = |db: &mut MemoryDatabase, at: i64| {
        db.fire_due_deadlines(Timestamp(at)).unwrap();
        ids.map(|id| {
            let prefix = WakeupLaneAddress::prefix(id);
            db.fired_deadlines(RowRange { table: Some(&source), start: &prefix, end: None }, None, 0).unwrap().len()
        })
    };
    apply(&mut db, 4, vec![erase_unit(b"unit/two")]);
    assert_eq!(fired(&mut db, 4)[0], 0, "another place lost a sample");
    apply(&mut db, 5, vec![erase_unit(b"unit/one")]);
    let [first, all] = fired(&mut db, 5);
    assert_eq!((first, all), (2, 1), "each wakeup of the place is woken");
}

#[test]
fn a_restore_below_an_erase_wakes_the_wakeup_of_a_place_that_lost_a_sample() {
    use rtdb_history::row_deadline::RowRange;
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation};

    let id = uuid::Uuid::from_u128(73);
    let mut db = series_hold_database();
    let sample = |series: &[u8], unit: &[u8]| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: series.to_vec(), key_payload: vec![], label: b"one".to_vec(),
        op: Op::Put(Sample {
            at_micros: 1, value: vec![1], label: b"one".to_vec(), units: [unit.to_vec()].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    });
    apply(&mut db, 2, vec![sample(b"s", b"unit/one"), sample(b"t", b"unit/two")]);
    apply(&mut db, 3, vec![Mutation::Wakeup(WakeupMutation::Enroll(WakeupInterest::new(id, table(), None, None).unwrap()))]);
    let kept = db.head;
    apply(&mut db, 4, vec![erase_unit(b"unit/one")]);
    db.restore(kept, Timestamp(5)).unwrap();
    db.fire_due_deadlines(Timestamp(5)).unwrap();
    let (source, prefix) = (table().table_ref(), WakeupLaneAddress::prefix(id));
    let fired = db.fired_deadlines(RowRange { table: Some(&source), start: &prefix, end: None }, None, 0).unwrap();
    let places: Vec<_> = fired.iter().map(|fired| WakeupLaneAddress::parts(&fired.row.row_key).unwrap().0).collect();
    assert_eq!(places, [b"".as_slice(), b"one"], "the enrollment is told as well, since no state says which places lost a series");
}

/// The place has no series left, so nothing names it. The loss is told to the enrollment and settled once, by exactly what a
/// second restore made of it.
#[test]
fn a_restore_below_an_erase_tells_the_enrollment_of_a_place_that_lost_every_sample() {
    use rtdb_history::row_deadline::{FiredRow, RowRange};
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_typed::{changes::{LossReason, LostHistory}, submit::wakeup_lane::{EnrollmentFiring, WakeupLaneAddress, WakeupInterest, WakeupMutation}};

    let id = uuid::Uuid::from_u128(73);
    let mut db = series_hold_database();
    apply(&mut db, 2, vec![Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: b"s".to_vec(), key_payload: vec![], label: b"one".to_vec(),
        op: Op::Put(Sample {
            at_micros: 1, value: vec![1], label: b"one".to_vec(), units: [b"unit/one".to_vec()].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    })]);
    apply(&mut db, 3, vec![Mutation::Wakeup(WakeupMutation::Enroll(WakeupInterest::new(id, table(), None, None).unwrap()))]);
    let kept = db.head;
    apply(&mut db, 4, vec![erase_unit(b"unit/one")]);
    let source = table().table_ref();
    let fired = |db: &MemoryDatabase| -> Vec<FiredRow> {
        db.fired_deadlines(RowRange { table: Some(&source), start: &WakeupLaneAddress::prefix(id), end: None }, None, 0).unwrap()
    };
    let submit = |db: &mut MemoryDatabase, time: u8, event, through| {
        let lost = Some(LostHistory { through, reason: LossReason::Erased });
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None,
            ops: vec![Mutation::Wakeup(WakeupMutation::Advance { interest: id, place: Vec::new(), event, through, lost })],
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };

    db.restore(kept, Timestamp(5)).unwrap();
    let owed = Version(db.cut().basis.position());
    db.fire_due_deadlines(Timestamp(5)).unwrap();
    let wakes = fired(&db);
    assert_eq!(wakes.len(), 1, "one wake for the enrollment, whatever it lost");
    assert!(WakeupLaneAddress::is_of_enrollment(&wakes[0].row.row_key));
    let event = wakes[0].slot.armed.event_id;
    let firing = EnrollmentFiring::new(source.clone(), id, event).unwrap();
    let loss = |db: &MemoryDatabase| db.enrollment_loss(&firing, [4; 32], &ScopeFilter::Unrestricted);
    assert_eq!(loss(&db).unwrap(), owed);
    assert!(db.cut().basis.position() > owed.0, "firing moved the head beyond the loss");
    assert!(db.enrollment_loss(&firing, [5; 32], &ScopeFilter::Unrestricted).is_err());
    assert!(db.enrollment_loss(&firing, [4; 32], &ScopeFilter::PublicOnly).is_err());
    let wrong = EnrollmentFiring::new(rtdb_value::id::TableRef::new("app", "other"), id, event).unwrap();
    assert!(db.enrollment_loss(&wrong, [4; 32], &ScopeFilter::Unrestricted).is_err());
    assert!(!matches!(submit(&mut db, 6, event, Version(owed.0 - 1)), Ok(Evidence::Applied { .. })), "another version settles nothing");
    assert_eq!(fired(&db).len(), 1);
    assert!(matches!(submit(&mut db, 7, event, owed), Ok(Evidence::Applied { .. })));
    assert!(fired(&db).is_empty());
    assert!(loss(&db).is_err(), "consumed event");
}

#[test]
fn an_erase_of_the_parent_wakes_the_wakeups_of_its_fork_for_a_row_and_for_a_sample() {
    use rtdb_history::row_deadline::RowRange;
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation};
    use uuid::Uuid;

    let ids = [(73, b"one".to_vec()), (74, b"two".to_vec())].map(|(id, place)| (Uuid::from_u128(id), place));
    let enroll = || ids.iter().map(|(id, place)| {
        let place = rtdb_value::place::Selector::Places([place.clone()].into());
        Mutation::Wakeup(WakeupMutation::Enroll(WakeupInterest::new(*id, table(), Some(place), None).unwrap()))
    }).collect::<Vec<_>>();
    let mut rows = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut rows, 1, vec![definition()]);
    apply(&mut rows, 2, vec![put(1, "copied", b"unit/one"), census_put(b"two", 2, b"unit/two")]);
    let mut series = series_hold_database();
    let sample = |place: &[u8], unit: &[u8]| Mutation::InstantSeries(Edit {
        table: table(), place: place.to_vec(), series_id: b"s".to_vec(), key_payload: vec![], label: place.to_vec(),
        op: Op::Put(Sample {
            at_micros: 1, value: vec![1], label: place.to_vec(), units: [unit.to_vec()].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    });
    apply(&mut series, 2, vec![sample(b"one", b"unit/one"), sample(b"two", b"unit/two")]);
    for mut parent in [rows, series] {
        let cap = parent.cut().basis.position();
        let mut child = parent.fork([2; 16], cap, [8; 32], ForkShare::Branch(None)).unwrap();
        apply(&mut child, 3, enroll());
        apply(&mut parent, 4, vec![erase_unit(b"unit/one")]);
        child.purge(Timestamp(5)).unwrap();
        child.fire_due_deadlines(Timestamp(5)).unwrap();
        let source = table().table_ref();
        let fired = ids.each_ref().map(|(id, _)| {
            let prefix = WakeupLaneAddress::prefix(*id);
            child.fired_deadlines(RowRange { table: Some(&source), start: &prefix, end: None }, None, 0).unwrap().len()
        });
        assert!(fired[0] > 0, "the erase took a version of this place");
        assert_eq!(fired[1], 0, "the erase took nothing of this place");
    }
}

#[test]
fn series_purge_scrubs_retained_cuts_and_a_child_born_before_closure() {
    use rtdb_typed::instant::{Edit, Op, Sample};
    let mut parent = series_hold_database();
    let key = (table(), b"one".to_vec(), vec![7]);
    let sample = |at, unit: &[u8]| Mutation::InstantSeries(Edit {
        table: table(), place: key.1.clone(), series_id: key.2.clone(), key_payload: key.2.clone(), label: key.1.clone(),
        op: Op::Put(Sample {
            at_micros: at, value: vec![at as u8], label: key.1.clone(), units: [unit.to_vec()].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    });
    apply(&mut parent, 2, vec![sample(1, b"unit/kept"), sample(2, b"unit/closed")]);
    let cap = parent.cut().basis.position();
    let mut child = parent.fork([2; 16], cap, [8; 32], ForkShare::Branch(None)).unwrap();
    assert_eq!(child.state.instant_series[&key].len(), 2);
    apply(&mut parent, 3, vec![erase_unit(b"unit/closed")]);
    child.purge(Timestamp(4)).unwrap();
    // No event tells of the erased sample, so the feed of a reader who may hold it ends, also over a restore.
    let follow = |db: &MemoryDatabase, after: u64, place: &[u8], scope: &ScopeFilter| {
        let selection = Selection { table: table(), places: [place.to_vec()].into(), families: Default::default(), filter: None,
            projection: ChangeProjection::Full };
        db.changes(ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), &selection, scope)
    };
    for database in [&parent, &child] {
        let Changes::Expired(ended) = follow(database, cap, b"one", &ScopeFilter::Unrestricted).unwrap() else { panic!("the reader may hold the sample") };
        assert_eq!(ended.end, FeedEnd::Cut { head: database.head });
        assert!(ended.end.at() > cap);
        // The mark names no place, so the feed of another place of the table ends as well.
        assert!(matches!(follow(database, cap, b"two", &ScopeFilter::Unrestricted).unwrap(), Changes::Expired(_)));
        assert!(matches!(follow(database, database.head, b"one", &ScopeFilter::Unrestricted).unwrap(), Changes::Page { .. }));
    }
    let reopened = MemoryDatabase::from_snapshot_bytes([9; 32], &parent.fork_snapshot().export_snapshot_bytes().unwrap()).unwrap();
    assert!(matches!(follow(&reopened, cap, b"one", &ScopeFilter::Unrestricted).unwrap(), Changes::Expired(_)));
    parent.restore(cap, Timestamp(5)).unwrap();
    assert!(matches!(follow(&parent, cap, b"one", &ScopeFilter::Unrestricted).unwrap(), Changes::Expired(_)));
    assert!(matches!(follow(&parent, cap, b"two", &ScopeFilter::Unrestricted).unwrap(), Changes::Expired(_)));
    for database in [&parent, &child] {
        assert_eq!(database.state.instant_series[&key].keys().copied().collect::<Vec<_>>(), [1]);
        assert!(database.history.values().all(|entry| entry.state.instant_series.values()
            .all(|rows| rows.values().all(|(_, row)| !row.units.contains(b"unit/closed".as_slice())))));
    }
}

/// An edit over an erased sample is told without its series. A removal keeps its own while the history holds what it removed.
#[test]
fn a_series_feed_names_no_series_of_an_erased_sample() {
    use rtdb_typed::instant::{Edit, Op, Sample};

    let mut parent = series_hold_database();
    let defined = parent.head;
    let edit = |series: u8, op| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: vec![series], key_payload: vec![series], label: vec![1], op,
    });
    // The place is asked for by name, so an edit that lost its place is still told to its reader.
    let put = |series, unit: &[u8]| edit(series, Op::Put(Sample {
        at_micros: 10, value: vec![1], label: vec![1], units: [unit.to_vec()].into(),
        accepted_micros: None, expires_micros: None, expires_after_micros: None,
    }));
    apply(&mut parent, 2, vec![put(7, b"unit/first"), put(6, b"unit/first")]);
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let born = ChangeCursor::Commit(Version(child.head));
    for database in [&mut parent, &mut child] {
        apply(database, 3, vec![put(7, b"unit/gone"), put(8, b"unit/gone"), edit(6, Op::Point(10)), edit(9, Op::Point(10)),
            put(5, b"unit/gone"), edit(5, Op::Point(10))]);
    }
    let written = parent.head;
    assert_eq!(child.head, written);
    let vacant = |series| (series, false);
    let page = |db: &MemoryDatabase, cursor| {
        let selection = Selection { table: table(), places: [b"one".to_vec()].into(), families: Default::default(), filter: None,
            projection: ChangeProjection::Full };
        let Changes::Page { groups, .. } = db.changes(cursor, Some(written), ChangeLimits::default(), &selection,
            &ScopeFilter::Unrestricted).unwrap() else { panic!("the page ends before the erase") };
        groups.into_iter().flat_map(|group| group.events).collect::<Vec<_>>()
    };
    let told = |db: &MemoryDatabase, cursor| {
        let (mut named, mut erased) = (BTreeSet::new(), 0);
        for change in page(db, cursor).iter().map(|event| &event.change) {
            match &change.action {
                ChangeAction::InstantSeries(edit) => { named.insert((edit.series_id[0], matches!(edit.op, Op::Put(_)))); }
                ChangeAction::ErasedAddress => {
                    assert!(change.place.is_empty() && change.id.is_empty());
                    erased += 1;
                }
                other => panic!("{other:?}"),
            }
        }
        (named, erased)
    };
    let start = ChangeCursor::Commit(Version(defined));
    assert_eq!(told(&parent, start), ([(5, true), (6, true), (7, true), (8, true), vacant(5), vacant(6), vacant(9)].into(), 0));

    let receipts = |db: &MemoryDatabase, cursor| page(db, cursor).iter().map(|event| event.receipt).collect::<Vec<_>>();
    let before = receipts(&parent, start);
    let inside = before[3].cursor();
    apply(&mut parent, 4, vec![erase_unit(b"unit/gone")]);
    assert_eq!(receipts(&parent, start), before, "an erase moves no event");
    assert_eq!(receipts(&parent, inside), before[4..], "a cursor inside the commit goes on over the erase");
    // The table lost a sample since, so the vacant removal is told as the erased put is.
    assert_eq!(told(&parent, start), ([(6, true), (7, true), vacant(6)].into(), 5));
    // The fork hides the samples before it rewrites its history. Until then only the vacant series is named besides.
    assert_eq!(told(&child, born), ([vacant(6), vacant(9)].into(), 4));
    let before = receipts(&child, born);
    child.purge(Timestamp(5)).unwrap();
    assert_eq!(told(&child, born), ([vacant(6)].into(), 5));
    assert_eq!(receipts(&child, born), before);

    apply(&mut parent, 6, vec![erase_unit(b"unit/first")]);
    assert_eq!(told(&parent, start), (BTreeSet::new(), 8));
}

/// A reader who held nothing at its opening lists every kept version of a sample past an erase of another one.
#[test]
fn a_series_feed_opened_empty_passes_the_erases_before_its_opening() {
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_value::scope::{ScopeGrant, ScopeTagColumn};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.indexes.clear();
    def.columns = ["value", "label"].map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).into();
    apply(&mut db, 1, vec![Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "label".into() } }]);
    let defined = db.head;
    let put = |series: u8, value: u8, units: &[&[u8]]| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: vec![series], key_payload: vec![series], label: vec![1],
        op: Op::Put(Sample {
            at_micros: 10, value: vec![value], label: vec![1], units: units.iter().map(|unit| unit.to_vec()).collect(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    });
    apply(&mut db, 2, vec![put(7, 1, &[b"unit/held"])]);
    let cap = db.head;
    apply(&mut db, 3, vec![put(7, 2, &[])]);
    apply(&mut db, 4, vec![put(8, 3, &[b"unit/gone"])]);
    let before_erase = db.head;
    apply(&mut db, 5, vec![erase_unit(b"unit/gone")]);
    let opened = db.head;
    let selection = Selection { table: table(), places: [b"one".to_vec()].into(), families: Default::default(), filter: None,
        projection: ChangeProjection::Full };
    let page = |db: &MemoryDatabase, opened: Option<u64>, after: u64, scope: &ScopeFilter| {
        let cursor = ChangeCursor::Commit(Version(after));
        match opened {
            Some(opened) => db.changes_holding_nothing(Version(opened), cursor, None, ChangeLimits::default(), &selection, scope),
            None => db.changes(cursor, None, ChangeLimits::default(), &selection, scope),
        }.unwrap()
    };
    let every = ScopeFilter::Unrestricted;
    let Changes::Expired(ended) = page(&db, None, defined, &every) else { panic!("a reader who may hold the erased sample reads again") };
    assert_eq!(ended.end, FeedEnd::Cut { head: opened }, "the history stands");
    assert!(matches!(page(&db, Some(before_erase), defined, &every), Changes::Expired(_)), "it was erased after the opening");
    let Changes::Page { groups, .. } = page(&db, Some(opened), defined, &every) else { panic!("the feed opened past the erase") };
    let told = groups.into_iter().flat_map(|group| group.events).map(|event| event.change).collect::<Vec<_>>();
    let samples = told.iter().filter_map(|change| match &change.action {
        ChangeAction::InstantSeries(Edit { series_id, op: Op::Put(sample), .. }) => Some((series_id[0], sample.value[0], sample.units.clone())),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(samples, [(7, 1, [b"unit/held".to_vec()].into()), (7, 2, BTreeSet::new())]);
    let [erased] = &told[2..] else { panic!("one edit of the erased sample: {told:?}") };
    assert!(matches!(erased.action, ChangeAction::ErasedAddress) && erased.place.is_empty() && erased.id.is_empty());
    // A reader of labels cannot be told of an edit without a name, and could keep the sample that such an edit replaced.
    let labels = ScopeFilter::scoped(ScopeGrant { read: [vec![1]].into(), ..Default::default() });
    let Changes::Expired(ended) = page(&db, Some(opened), defined, &labels) else { panic!("no event tells it of the edit") };
    assert_eq!((ended.end, ended.time), (FeedEnd::Anew { at: opened }, None));
    assert!(db.changes_holding_nothing(Version(db.head + 1), ChangeCursor::Commit(Version(defined)), None, ChangeLimits::default(),
        &selection, &every).is_err(), "no feed opened past the head");

    // The restore undoes the commit of the erase and not the erase.
    let mut restored = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
    restored.restore(cap, Timestamp(6)).unwrap();
    assert!(matches!(page(&restored, None, cap, &every), Changes::Expired(_)));
    assert!(matches!(page(&restored, Some(before_erase), cap, &every), Changes::Expired(_)));
    assert!(matches!(page(&restored, Some(opened), cap, &every), Changes::Restored { .. }));

    apply(&mut db, 6, vec![erase_unit(b"unit/held")]);
    let Changes::Expired(ended) = page(&db, Some(opened), defined, &every) else { panic!("an erase after the opening ends the feed") };
    assert_eq!(ended.end, FeedEnd::Cut { head: db.head }, "a further end lies above the first");
    assert!(matches!(page(&db, Some(db.head), defined, &every), Changes::Page { .. }), "a new feed opens past it");
}

#[test]
fn a_snapshot_after_an_erase_holds_no_key_of_the_erased_sample() {
    use rtdb_typed::instant::{Edit, Op, Sample};

    let mut db = series_hold_database();
    let id = |name: &str| format!("series-{name}").into_bytes();
    let edit = |name: &str, op| Mutation::InstantSeries(Edit {
        table: table(), place: format!("place-{name}").into_bytes(), series_id: id(name),
        key_payload: format!("payload-{name}").into_bytes(), label: format!("label-{name}").into_bytes(), op,
    });
    let put = |name: &str, unit: &[u8]| edit(name, Op::Put(Sample {
        at_micros: 10, value: vec![1], label: format!("label-{name}").into_bytes(), units: [unit.to_vec()].into(),
        accepted_micros: None, expires_micros: None, expires_after_micros: None,
    }));
    apply(&mut db, 2, vec![put("removed", b"unit/gone"), put("alone", b"unit/gone"), put("kept", b"unit/stays")]);
    apply(&mut db, 3, vec![edit("removed", Op::Span { from: 0, to: None }), edit("kept", Op::Point(10)), put("again", b"unit/stays")]);
    let removal = db.cut().basis.version();
    let order = |db: &MemoryDatabase, at: Version| db.history[&at.0].feed.iter().map(|event| event.change.id.clone()).collect::<Vec<_>>();
    assert_eq!(order(&db, removal), ["removed", "kept", "again"].map(id), "the edits keep the order of the submission");
    let cursor = ChangeCursor::Event { version: removal, ordinal: std::num::NonZeroU64::new(1).unwrap() };
    let receipt = db.writer_change_cursor(cursor).unwrap();
    let unread = db.fork_snapshot();
    let holds = |db: &MemoryDatabase, name: &str| [db.export_full_snapshot_bytes(), db.export_snapshot_bytes()].into_iter()
        .any(|bytes| { let bytes = bytes.unwrap(); ["series", "payload", "place", "label"].map(|part| format!("{part}-{name}")).iter()
            .any(|key| bytes.windows(key.len()).any(|window| window == key.as_bytes())) });
    assert!(["removed", "alone", "kept", "again"].iter().all(|name| holds(&db, name)));

    apply(&mut db, 4, vec![erase_unit(b"unit/gone")]);
    assert_eq!(["removed", "alone", "kept", "again"].map(|name| holds(&db, name)), [false, false, true, true]);
    assert_eq!(db.writer_change_cursor(cursor).unwrap(), receipt, "an erase keeps the receipt of the edit");
    let restored = MemoryDatabase::from_full_snapshot_bytes([9; 32], &db.export_full_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(order(&restored, removal), order(&db, removal));

    // The cut that shows what the oldest edit removed is gone before the erase.
    let mut reclaimed = unread;
    reclaimed.reclaim(removal).unwrap();
    assert!(holds(&reclaimed, "removed"));
    apply(&mut reclaimed, 4, vec![erase_unit(b"unit/gone")]);
    assert!(!holds(&reclaimed, "removed"));
}

#[test]
fn a_series_that_lost_its_last_sample_before_the_erase_leaves_no_address() {
    use rtdb_typed::instant::{Edit, Op, Sample};

    let key = || (table(), b"place-person".to_vec(), b"series-person".to_vec());
    let edit = |op| {
        let (table, place, series_id) = key();
        Mutation::InstantSeries(Edit { table, place, series_id, key_payload: vec![7], label: vec![1], op })
    };
    let put = |at_micros| edit(Op::Put(Sample {
        at_micros, value: vec![1], label: vec![1], units: [b"unit/gone".to_vec()].into(),
        accepted_micros: None, expires_micros: None, expires_after_micros: None,
    }));
    for last in [Op::Point(20), Op::Span { from: 0, to: None }] {
        let mut db = series_hold_database();
        apply(&mut db, 2, vec![put(10), put(20)]);
        apply(&mut db, 3, vec![edit(Op::Point(10))]);
        assert_eq!(db.state.instant_series[&key()].len(), 1);
        apply(&mut db, 4, vec![edit(last)]);
        assert!(!db.state.instant_series.contains_key(&key()));

        apply(&mut db, 5, vec![erase_unit(b"unit/gone")]);
        for bytes in [db.export_full_snapshot_bytes(), db.export_snapshot_bytes()] {
            let bytes = bytes.unwrap();
            for part in [b"place-person".as_slice(), b"series-person"] {
                assert!(!bytes.windows(part.len()).any(|window| window == part));
            }
        }
    }
}

/// The state of an earlier build, which kept the address of a series without samples.
#[test]
fn a_snapshot_with_an_empty_series_opens_without_its_address() {
    let mut db = series_hold_database();
    let key = (table(), b"place-person".to_vec(), b"series-person".to_vec());
    Arc::make_mut(&mut db.state).instant_series.insert(key, Arc::default());
    let head = db.head;
    Arc::make_mut(db.history.get_mut(&head).unwrap()).state = Arc::clone(&db.state);

    let names = |bytes: &[u8]| bytes.windows(13).any(|window| window == b"series-person");
    let (full, materialized) = (db.export_full_snapshot_bytes().unwrap(), db.export_snapshot_bytes().unwrap());
    assert!(names(&full) && names(&materialized));
    assert!(!names(&MemoryDatabase::from_full_snapshot_bytes([9; 32], &full).unwrap().export_full_snapshot_bytes().unwrap()));
    assert!(!names(&MemoryDatabase::from_snapshot_bytes([9; 32], &materialized).unwrap().export_snapshot_bytes().unwrap()));
}

#[test]
fn series_label_change_requires_a_removal_visible_to_the_old_subscriber() {
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_value::scope::ScopeGrant;

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.indexes.clear();
    def.columns = ["value", "label"].map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).into();
    let governed = |column: &str| Mutation::DefineGoverned {
        def: def.clone(), visibility: ScopeTagColumn { column: column.into() },
    };
    let edit = |label, op| Mutation::InstantSeries(Edit {
        table: table(), place: b"one".to_vec(), series_id: vec![7], key_payload: vec![7], label: vec![label], op,
    });
    let put = |label, at| edit(label, Op::Put(Sample {
        at_micros: at, value: vec![label], label: vec![label], units: Default::default(),
        expires_micros: None, accepted_micros: None, expires_after_micros: None,
    }));
    assert!(matches!(apply(&mut db, 1, vec![governed("label"), put(1, 2), put(2, 3)]), Evidence::Applied { .. }));
    let refuse = |db: &mut MemoryDatabase, time, ops| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: vec![], ops, alternative: None, within: None,
        };
        match db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time))) {
            Err(cause) | Ok(Evidence::Refused(cause)) => cause,
            _ => panic!("a scoped feed would miss the removal"),
        }
    };
    for (time, ops) in [
        (2, vec![put(2, 2)]),
        (3, vec![edit(2, Op::Span { from: 1, to: Some(3) })]),
        (4, vec![put(1, 5), edit(2, Op::Point(5))]),
    ] {
        assert!(matches!(refuse(&mut db, time, ops).site_and_cause().1, Refusal::ProtectedRowUnreadable));
    }
    assert!(matches!(refuse(&mut db, 5, vec![governed("_place")]).site_and_cause().1, Refusal::IncompatibleDefinition { .. }));

    let before = db.cut().basis.version();
    assert!(matches!(apply(&mut db, 6, vec![edit(1, Op::Span { from: 2, to: Some(3) }), put(2, 2)]), Evidence::Applied { .. }));
    let selection = Selection { table: table(), places: text().predicate.places, families: Default::default(),
        filter: None, projection: ChangeProjection::Full };
    for label in [1, 2] {
        let scope = ScopeFilter::scoped(ScopeGrant { read: [vec![label]].into(), ..Default::default() });
        let Changes::Page { groups, .. } = db.changes(ChangeCursor::Commit(before), None,
            ChangeLimits::default(), &selection, &scope).unwrap() else { panic!() };
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].events.len(), 1);
        let ChangeAction::InstantSeries(seen) = &groups[0].events[0].change.action else { panic!() };
        assert_eq!(seen.label, [label]);
        assert!(matches!((label, &seen.op), (1, Op::Span { from: 2, to: Some(3) }) | (2, Op::Put(Sample { at_micros: 2, .. }))));
    }
}

#[test]
fn a_spatial_timeline_crosses_the_posting_batch_and_reopens_at_a_new_cut() {
    use rtdb_typed::{model::F64, query::SpatialArea};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.valid_mode = true.into();
    def.columns.push(ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    def.indexes = vec![IndexDef {
        name: "by_point".into(),
        kind: IndexKind::Spatial { column: "point".into(), partition_fields: Vec::new() },
    }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    for n in 0..129u8 {
        let Mutation::Put { table, mut row } = put(1, "point", b"unit/subject") else { unreachable!() };
        let start = i64::from(n) * 3;
        row.valid_from = Some(Instant::At(start));
        row.valid_to = Some(Instant::At(start + 3));
        row.columns.insert("point".into(), Term::Value(Value::Point { lon: F64(0.0), lat: F64(0.0) }));
        apply(&mut db, n + 2, vec![Mutation::Put { table, row }]);
    }
    let before = db.cut().basis.position();
    apply(&mut db, 131, vec![Mutation::Retract {
        table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default(),
        from: Some(Instant::At(385)), to: Some(Instant::At(386)),
    }]);
    let after = db.cut().basis.position();
    for area in [
        SpatialArea::Within { west: F64(-1.0), south: F64(-1.0), east: F64(1.0), north: F64(1.0) },
        SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
    ] {
        let query = Query {
            shape: Shape::Spatial { index: "by_point".into(), area, project: Projection::All, limit: 150, after: None },
            ..text()
        };
        for cut in [after, before, after] {
            let read = complete(db.read(&[query.clone()], Some(cut), &ScopeFilter::Unrestricted, 1 << 24, Timestamp(131), None)).unwrap();
            let Answer::Ranked(page) = &read.result.answers[0].answer else { panic!("ranked page") };
            let mut expected = (0..128).map(|i| (3 * i, Some(3 * i + 3))).collect::<Vec<_>>();
            if cut == after { expected.extend([(384, Some(385)), (386, Some(387))]); }
            else { expected.push((384, Some(387))); }
            assert_eq!(page.rows.iter().map(|((row, _), _)| (row.valid.from, row.valid.to)).collect::<Vec<_>>(), expected);
            assert!(page.resume.is_none());

            let mut paged = query.clone();
            let Shape::Spatial { limit, .. } = &mut paged.shape else { unreachable!() };
            *limit = 129;
            let first = complete(db.read(&[paged.clone()], Some(cut), &ScopeFilter::Unrestricted, 1 << 24, Timestamp(131), None)).unwrap();
            let Answer::Ranked(first) = &first.result.answers[0].answer else { panic!("ranked page") };
            assert_eq!(first.rows.len(), 129);
            assert_eq!(first.resume.is_some(), cut == after);
            if let Some(cursor) = &first.resume {
                let Shape::Spatial { after, .. } = &mut paged.shape else { unreachable!() };
                *after = Some(cursor.clone());
                let next = complete(db.read(&[paged], Some(cut), &ScopeFilter::Unrestricted, 1 << 24, Timestamp(131), None)).unwrap();
                let Answer::Ranked(next) = &next.result.answers[0].answer else { panic!("ranked page") };
                assert_eq!(next.rows.len(), 1);
                assert_eq!(next.rows[0].0.0.valid.from, 386);
                assert!(next.resume.is_none());
            }
        }
    }
}

#[test]
fn registered_last_unit_follows_order_and_replays_both_branches() {
    use rtdb_typed::{procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected}, submit::{BoundedAdd, Branch}};

    for (first, second) in [(3_u8, 4_u8), (4, 3)] {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        let Mutation::Define(mut def) = definition() else { unreachable!() };
        def.columns = vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None }];
        def.indexes.clear();
        apply(&mut db, 1, vec![Mutation::Define(def)]);
        let cell = |delta| BoundedAdd {
            table: table(), place: b"one".to_vec(), id: vec![1], column: "n".into(),
            delta, min: 1, max: i64::MAX, overflow: rtdb_index::total::Overflow::Refuse, expires: None,
            units_on_create: BTreeSet::from([b"unit/counter".to_vec()]), bindings: Vec::new(), bound_debits: Default::default(),
        };
        apply(&mut db, 2, vec![Mutation::Add(cell(2))]);
        let mut registry = Registry::default();
        let limits = Limits { fuel: 4, memory_bytes: 4096, reads: 1, writes: 1 };
        let digest = registry.register(vec![cell(-1)], limits, None).unwrap();
        let epoch = db.procedure_epoch();
        let database_id = LogId::of(DatabaseId(db.id)).bytes();
        let execute = |db: &mut MemoryDatabase, tag: u8, amount: i64, time| db.exec_procedure(&registry, ExecProcedure {
            digest, canonical_args: amount.to_be_bytes(), database_id, retry_key: perpetual_key(tag), epoch, within: None,
        }, [tag; 32], &DecisionScope::unrestricted(), Timestamp(time));

        assert_eq!(execute(&mut db, first, 0, 3), Err(Rejected::InvalidArgs));
        let winner = execute(&mut db, first, 1, 4).unwrap().unwrap();
        assert!(matches!(&winner, Evidence::Applied { branch: Branch::Primary, condition_adds, .. }
            if condition_adds.len() == 1 && condition_adds[0].effective_delta == -1));
        let empty = execute(&mut db, second, 1, 5).unwrap().unwrap();
        assert!(matches!(&empty, Evidence::Applied { branch: Branch::Alternative, condition_adds, .. }
            if condition_adds.is_empty()));
        assert_eq!(execute(&mut db, first, 2, 6), Ok(Err(Refusal::KeyConflict)));
        assert_eq!(execute(&mut db, first, 1, 7), Ok(Ok(winner)));
        apply(&mut db, 8, vec![Mutation::Add(cell(1))]);
        assert_eq!(execute(&mut db, second, 1, 9), Ok(Ok(empty)));
        assert!(execute(&mut db, 10, 1, 10).unwrap().unwrap().applied_primary());
    }
}

#[test]
fn shard_procedure_hot_pair_refuses_atomically_and_replays() {
    use rtdb_typed::{procedure::{ExecProcedure, Limits, Registry, Refusal as Rejected}, submit::{BoundedAdd, Branch}};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns = vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None }];
    def.indexes.clear();
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let cell = |id, delta, max| BoundedAdd {
        table: table(), place: b"one".to_vec(), id: vec![id], column: "n".into(),
        delta, min: 0, max, overflow: rtdb_index::total::Overflow::Refuse, expires: None,
        units_on_create: BTreeSet::from([b"unit/counter".to_vec()]), bindings: Vec::new(), bound_debits: Default::default(),
    };
    apply(&mut db, 2, vec![Mutation::Add(cell(1, 201, 201))]);
    let mut registry = Registry::default();
    let limits = Limits { fuel: 7, memory_bytes: 4096, reads: 2, writes: 2 };
    let pair = vec![cell(1, -1, 201), cell(2, 1, 200)];
    for (budget, error) in [
        (Limits { fuel: 6, ..limits }, Rejected::Fuel),
        (Limits { reads: 1, ..limits }, Rejected::Reads),
        (Limits { writes: 1, ..limits }, Rejected::Writes),
        (Limits { memory_bytes: 1, ..limits }, Rejected::Memory),
    ] {
        assert_eq!(registry.register(pair.clone(), budget, None), Err(error));
    }
    let transfer = registry.register(pair, limits, None).unwrap();
    let drain = registry.register(vec![cell(1, -1, 201)], limits, None).unwrap();
    let double = registry.register(vec![cell(1, -2, 201)], limits, None).unwrap();
    let epoch = db.procedure_epoch();
    let database_id = LogId::of(DatabaseId(db.id)).bytes();
    let mut execute = |digest, tag: u8| db.exec_procedure(&registry, ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id, retry_key: perpetual_key(tag), epoch, within: None,
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(tag))).unwrap().unwrap();
    let first = execute(transfer, 3);
    assert_eq!(execute(transfer, 3), first);
    for tag in 4..=202 {
        assert!(matches!(execute(transfer, tag), Evidence::Applied { branch: Branch::Primary, .. }));
    }
    let denied = execute(transfer, 203);
    assert!(matches!(&denied, Evidence::Applied { branch: Branch::Alternative, condition_adds, .. } if condition_adds.is_empty()));
    assert!(matches!(execute(drain, 204), Evidence::Applied { branch: Branch::Primary, .. }));
    let empty = execute(drain, 205);
    assert!(matches!(&empty, Evidence::Applied { branch: Branch::Alternative, .. }));
    apply(&mut db, 206, vec![Mutation::Add(cell(1, 2, 201))]);
    let retry = |db: &mut MemoryDatabase, digest, epoch| db.exec_procedure(&registry, ExecProcedure {
        digest, canonical_args: 1_i64.to_be_bytes(), database_id, retry_key: perpetual_key(205), epoch, within: None,
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(207));
    let after_restock = db.cut();
    assert_eq!(db.exec_procedure(&Registry::default(), ExecProcedure {
        digest: drain, canonical_args: 1_i64.to_be_bytes(), database_id, retry_key: perpetual_key(205), epoch, within: None,
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(207)), Err(Rejected::UnknownProcedure));
    assert_eq!(retry(&mut db, drain, epoch.wrapping_add(1)), Err(Rejected::Epoch));
    assert_eq!(retry(&mut db, transfer, epoch), Ok(Err(Refusal::KeyConflict)));
    assert_eq!(retry(&mut db, drain, epoch), Ok(Ok(empty.clone())));
    assert_eq!(db.cut(), after_restock);
    let scoped = |db: &mut MemoryDatabase, digest, amount: i64, principal| db.exec_procedure(&registry, ExecProcedure {
        digest, canonical_args: amount.to_be_bytes(), database_id, retry_key: perpetual_key(205), epoch, within: None,
    }, principal, &DecisionScope::unrestricted(), Timestamp(208)).unwrap();
    let head = db.head;
    assert_eq!(scoped(&mut db, drain, 2, [4; 32]), Err(Refusal::KeyConflict));
    assert_eq!(db.head, head);
    let sold = scoped(&mut db, double, 1, [5; 32]).unwrap();
    assert!(matches!(&sold, Evidence::Applied { branch: Branch::Primary, .. }));
    let head = db.head;
    assert_eq!(scoped(&mut db, drain, 2, [5; 32]), Err(Refusal::KeyConflict));
    assert_eq!(scoped(&mut db, double, 1, [5; 32]), Ok(sold));
    assert_eq!(scoped(&mut db, drain, 1, [4; 32]), Ok(empty));
    assert_eq!(db.head, head);
}

#[test]
fn aligned_page_borrows_the_selected_answer() {
    use rtdb_value::aligned::{AlignedFrameBuilder, FrameError};

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "payload".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
    let binary = |id, unit: &[u8]| {
        let mut op = put(id, "fox", unit);
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.columns.insert("payload".into(), Term::Value(Value::Binary(vec![id, 0])));
        op
    };
    apply(&mut db, 1, vec![Mutation::Define(def), binary(2, b"unit/bbb"), binary(1, b"unit/aaa")]);
    let query = Query { shape: Shape::Rows { project: Projection::All, order: vec![], limit: 2, after: None }, ..text() };
    let mut builder = AlignedFrameBuilder::default();
    let before = complete(db.read(std::slice::from_ref(&query), None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(1), None)).unwrap();
    let terminal = before.aligned_page(0, "payload", &mut builder).unwrap();
    assert!(matches!(terminal.answer().answer, Answer::Rows { resume: None, .. }));
    assert!(!terminal.answer().row_erasure.as_ref().unwrap().erasure.intersects(|u| *u == KeyId::of(b"unit/lookahead"), |_, _| false));
    let bytes = terminal.frame().as_bytes().to_vec();
    apply(&mut db, 2, vec![binary(3, b"unit/lookahead")]);
    let mut read = complete(db.read(&[query.clone(), query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(3), None)).unwrap();
    {
        let page = read.aligned_page(1, "payload", &mut builder).unwrap();
        assert_eq!(page.frame().as_bytes(), bytes.as_slice());
        assert_eq!((page.query(), page.column()), (1, "payload"));
        assert!(std::ptr::eq(page.answer(), &read.result.answers[1]));
        let Answer::Rows { rows, resume: Some(_) } = &page.answer().answer else { panic!("expected successor") };
        let erasure = &page.answer().row_erasure.as_ref().unwrap().erasure;
        assert!(erasure.intersects(|u| *u == KeyId::of(b"unit/lookahead"), |_, _| false));
        assert!(erasure.intersects(|_| false, |t, v| *t == table().table_ref() && v.version == 2));
        assert_eq!(page.frame().len(), rows.len());
        for (view, (row, origin)) in page.frame().rows().zip(rows) {
            assert_eq!(view.key, row.id.as_slice());
            assert_eq!(view.label, row.place.as_slice());
            assert_eq!(Value::Binary(view.value.to_vec()), row.columns["payload"]);
            assert_eq!(*origin, AdapterOrigin::Committed { database: None, position: u64::from_le_bytes(*view.epoch) });
        }
        let delayed = page.frame().row(0).unwrap();
        let mut fork = db.fork([2; 16], db.head, [8; 32], ForkShare::Branch(None)).unwrap();
        apply(&mut fork, 3, vec![put(1, "fork replacement", b"unit/aaa")]);
        drop(fork);
        apply(&mut db, 3, vec![put(1, "replacement", b"unit/aaa")]);
        assert_eq!(delayed.value, &[1, 0]);
    }
    {
        let mut cancelled = pin!(async {
            let frame = read.aligned_page(0, "payload", &mut builder).unwrap().frame();
            std::future::pending::<()>().await;
            frame.len()
        });
        assert!(cancelled.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    }
    for value in [Value::Null, Value::Binary(Vec::new())] {
        let Answer::Rows { rows, .. } = &mut read.result.answers[0].answer else { unreachable!() };
        rows[1].0.columns.insert("payload".into(), value.clone());
        let projected = read.aligned_page(0, "payload", &mut builder);
        if value.is_null() {
            assert!(matches!(projected, Err(FrameError::Projection)));
        } else {
            assert_eq!(projected.unwrap().frame().row(1).unwrap().value, b"");
        }
    }
    for origin in [AdapterOrigin::Staged, AdapterOrigin::Committed { database: Some([2; 16]), position: 1 }] {
        let Answer::Rows { rows, .. } = &mut read.result.answers[0].answer else { unreachable!() };
        rows[1].1 = origin;
        assert!(matches!(read.aligned_page(0, "payload", &mut builder), Err(FrameError::Projection)));
    }
    let Answer::Rows { rows, .. } = &mut read.result.answers[0].answer else { unreachable!() };
    rows[1] = rows[0].clone();
    let repeated = read.aligned_page(0, "payload", &mut builder).unwrap().frame();
    assert_eq!(repeated.len(), 2);
    assert_eq!(repeated.row(0), repeated.row(1));
    let Answer::Rows { rows, .. } = &mut read.result.answers[0].answer else { unreachable!() };
    rows.clear();
    for column in ["body", "missing"] {
        assert!(matches!(read.aligned_page(0, column, &mut builder), Err(FrameError::Projection)));
    }
    assert!(read.aligned_page(0, "payload", &mut builder).unwrap().frame().is_empty());
    assert_eq!(read.aligned_page(1, "payload", &mut builder).unwrap().frame().len(), 2);
}

#[test]
fn hot_delta_history_matches_serial_balance_and_never_resurrects_a_row() {
    use rtdb_typed::filter::{Column, OrderKey};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.columns = vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: false, backfill: None }];
    def.indexes = vec![IndexDef { name: "by_n".into(), kind: IndexKind::Ordered { columns: vec!["n".into()] } }];
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    let seed = |n| {
        let mut op = put(1, "", b"unit/account");
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.columns = [("n".into(), Term::Value(Value::Int64(n)))].into();
        op
    };
    apply(&mut db, 2, vec![seed(48)]);
    let initial = db.head;
    let debit = |db: &mut MemoryDatabase, time: u8| db.submit(&Submit {
        database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        fence_lineage: None, blinding: None, alternative: None, within: None, guards: vec![],
        ops: vec![Mutation::Delta(rtdb_typed::submit::FieldDelta {
            table: table(), place: b"one".to_vec(), id: vec![1], column: "n".into(),
            delta: -1, min_bound: Some(0), max_bound: None,
        })],
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)));
    let mut cuts = vec![(initial, 48)];
    for i in 0..64 {
        let result = debit(&mut db, i + 3);
        if i < 48 {
            assert!(matches!(result, Ok(Evidence::Applied { .. })), "{result:?}");
            cuts.push((db.head, 47 - i64::from(i)));
        } else {
            assert_eq!(result, Err(Refusal::CounterBound { mutation: 0 }));
        }
    }
    assert!(matches!(unchanged_guard(&mut db, 67, &text().predicate, initial), Err(Refusal::AssertFailed { .. })));
    apply(&mut db, 68, vec![seed(9)]);
    let paid = debit(&mut db, 69).unwrap();
    cuts.push((db.head, 8));
    apply(&mut db, 70, vec![Mutation::Delete {
        table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default(),
    }]);
    let deleted = db.cut();
    assert_eq!(debit(&mut db, 69), Ok(paid));
    assert_eq!(debit(&mut db, 71), Err(Refusal::CounterBound { mutation: 0 }));
    assert_eq!(db.cut(), deleted);
    let order = vec![OrderKey { column: Column::Field("n".into()), descending: false }];
    let query = Query { shape: Shape::Rows { project: Projection::All, order, limit: 1, after: None }, ..text() };
    for (cut, balance) in cuts {
        let read = complete(db.read(std::slice::from_ref(&query), Some(cut), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(72), None)).unwrap();
        let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
        assert_eq!(rows[0].0.columns["n"], Value::Int64(balance));
    }
    apply(&mut db, 73, vec![seed(1)]);
    apply(&mut db, 74, vec![erase_unit(b"unit/account")]);
    assert_eq!(debit(&mut db, 75), Err(Refusal::CounterBound { mutation: 0 }));
}

#[test]
fn materialized_snapshot_freezes_indexes_epochs_and_retry_outcomes_across_erasure() {
    use rtdb_value::domain::{DomainDecl, DomainName};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut other) = definition() else { unreachable!() };
    other.table = TableName::new("app", "other").unwrap();
    other.domain = Some(DomainDecl { name: DomainName::new("inventory").unwrap(), partition: None });
    let Mutation::Put { row, .. } = put(7, "other", b"unit/other") else { unreachable!() };
    let other_name = other.table.clone();
    apply(&mut db, 1, vec![definition(), Mutation::Define(other), Mutation::Put { table: other_name.clone(), row }]);
    let original = apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    apply(&mut db, 3, vec![put(2, "fox secret", b"unit/two")]);
    let frozen = db.capture_snapshot();
    let before = hits(&db, None);
    let Evidence::Applied { erasures, .. } = apply(&mut db, 4, vec![erase_unit(b"unit/two")]) else { panic!("erase") };
    let old = MemoryDatabase::from_snapshot_bytes([9; 32], &frozen.clone().to_bytes().unwrap()).unwrap();
    assert_eq!(hits(&old, None), before);
    let bytes = db.export_snapshot_bytes().unwrap();
    assert!(!bytes.windows(10).any(|window| window == b"fox secret"));
    let mut restored = MemoryDatabase::from_snapshot_bytes([9; 32], &bytes).unwrap();
    assert_eq!(restored.cut(), db.cut());
    assert_eq!(restored.structural_epochs(), db.structural_epochs());
    use rtdb_typed::purge::ErasureState;
    assert!(matches!(db.erase_status(&erasures[0]).unwrap(), ErasureState::Pending { .. }));
    assert!(matches!(restored.erase_status(&erasures[0]).unwrap(), ErasureState::Purged { .. }), "the snapshot is reclaimed to its head");
    db.reclaim(db.cut().basis.version()).unwrap();
    assert_eq!(restored.erase_status(&erasures[0]).unwrap(), db.erase_status(&erasures[0]).unwrap());
    assert_eq!(hits(&restored, None), hits(&db, None));
    assert_eq!(hits(&restored, None).len(), 1);
    let key = rtdb_value::place::row_key(b"one", &[7]);
    assert_eq!(restored.state.tables[&other_name].rows.get(&key).unwrap().last().unwrap().row(),
        db.state.tables[&other_name].rows.get(&key).unwrap().last().unwrap().row());
    let scan = |db: &MemoryDatabase| {
        let query = Query { shape: Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false }, ..text() };
        let mut read = complete(db.read(&[query], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(20), None)).unwrap();
        let Answer::Rows { rows, .. } = read.result.answers.remove(0).answer else { panic!("primary scan") };
        rows
    };
    assert_eq!(scan(&restored), scan(&db));
    let retry = |db: &mut MemoryDatabase, tag, op| db.submit(&Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(tag),
        guards: Vec::new(), alternative: None, within: None, ops: vec![op],
    }, [4; 32], &DecisionScope::unrestricted(), Timestamp(5));
    assert_eq!(retry(&mut restored, 2, put(1, "fox", b"unit/one")), Ok(original));
    let refusal = retry(&mut restored, 3, put(2, "fox secret", b"unit/two")).unwrap_err();
    assert!(matches!(refusal.site_and_cause().1, Refusal::RetryUnverifiable { position: Version(3) }));
    assert_eq!(retry(&mut restored, 5, put(2, "again", b"unit/two")), retry(&mut db, 5, put(2, "again", b"unit/two")));
    assert_eq!(scan(&restored), scan(&db));
}

#[test]
fn materialized_snapshot_retains_the_pin_and_conflict_window_then_collects_it() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "fox", b"unit/one")]);
    db.pin_feed(FeedPinRequest {
        database: DatabaseId(db.id), client_id: 7, after: Version(2), until: Timestamp(100), class: PinClass::Read,
    }, b"reader", PinTerms::default(), Timestamp(3)).unwrap();
    apply(&mut db, 4, vec![put(1, "dog", b"unit/one")]);
    let mut restored = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(restored.retention.floor, 2);
    assert_eq!(restored.live_feed_pin(b"reader", 7), db.live_feed_pin(b"reader", 7));
    assert_eq!(hits(&restored, Some(2)), hits(&db, Some(2)));
    assert_eq!(hits(&restored, None), hits(&db, None));
    let predicate = filtered_at(b"one", "fox");
    let conflict = unchanged_guard(&mut db, 5, &predicate, 2);
    assert!(conflict.is_err());
    assert_eq!(unchanged_guard(&mut restored, 5, &predicate, 2), conflict);
    assert_eq!(apply(&mut restored, 6, vec![put(3, "fox", b"unit/new")]),
        apply(&mut db, 6, vec![put(3, "fox", b"unit/new")]));
    assert_eq!(hits(&restored, None), hits(&db, None));
    restored.release_feed_pin(7, b"reader", Timestamp(7)).unwrap();
    let collected = MemoryDatabase::from_snapshot_bytes([9; 32], &restored.export_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(collected.history.len(), 1);
    assert!(collected.retained(2).is_err());
}

#[test]
fn materialized_snapshot_size_excludes_superseded_rows_and_expired_receipts() {
    fn checkpoint(writes: i64) -> Vec<u8> {
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        apply(&mut db, 1, vec![definition()]);
        for i in 0..writes {
            let request = Submit {
                fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(),
                retry_key: rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(1000), i128::from(i + 1).to_be_bytes()).unwrap(),
                guards: Vec::new(), alternative: None, within: None,
                ops: vec![put((i % 10) as u8, "fox", b"unit/one")],
            };
            db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i + 2)).unwrap();
        }
        db.witness_time(Timestamp(1000));
        assert_eq!(db.reclaim_expired_receipts(), writes as usize);
        db.export_snapshot_bytes().unwrap()
    }
    let short = checkpoint(30);
    let long = checkpoint(500);
    assert!(long.len() <= short.len() + 256);
    let db = MemoryDatabase::from_snapshot_bytes([9; 32], &long).unwrap();
    assert_eq!(db.history.len(), 1);
    assert_eq!(db.state.tables[&table()].rows.len(), 10);
    assert_eq!(db.head, 501);
}

#[test]
fn materialized_snapshot_authenticates_the_complete_frame_before_decode() {
    let db = MemoryDatabase::create([1; 16], [9; 32]);
    let bytes = db.export_snapshot_bytes().unwrap();
    assert_eq!(MemoryDatabase::from_snapshot_bytes([9; 32], &bytes).unwrap().cut(), db.cut());
    assert!(!bytes.windows(32).any(|window| window == [9; 32]));
    assert!(MemoryDatabase::from_snapshot_bytes([8; 32], &bytes).is_err());
    for end in [0, 7, 10, bytes.len() / 2, bytes.len() - 1] {
        assert!(MemoryDatabase::from_snapshot_bytes([9; 32], &bytes[..end]).is_err());
    }
    for offset in [0, 8, bytes.len() / 2, bytes.len() - 1] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        assert!(MemoryDatabase::from_snapshot_bytes([9; 32], &damaged).is_err());
    }
    let child = db.fork([2; 16], 0, [8; 32], ForkShare::Branch(None)).unwrap();
    assert!(child.export_snapshot_bytes().is_err());
    assert!(db.export_snapshot_bytes().is_err());
}

#[test]
fn materialized_snapshot_preserves_restored_receipts_and_live_reservation_sequences() {
    let limits = reservation::Limits {
        outstanding: std::num::NonZeroU32::new(2).unwrap(), attempt_lease_micros: NonZeroU64::new(100).unwrap(),
    };
    let mut db = MemoryDatabase::create([1; 16], [9; 32]).with_reservation_limits(limits);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "undone", b"unit/one")]);
    db.restore(1, Timestamp(3)).unwrap();
    let footprint = vec![reservation::Footprint::Predicate(text().predicate)];
    assert!(db.reservations.restore(7, reservation::Reservation { principal: [3; 32], footprint: footprint.clone(), lapse: Timestamp(50) }));
    db.reservations.resume_above(9);
    let restored = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(restored.binding_cell(b"one", &[3; 32]), db.binding_cell(b"one", &[3; 32]));
    assert_eq!(restored.procedure_epoch(), db.procedure_epoch());
    assert_eq!(restored.reservation_limits, Some(limits));
    assert_eq!(restored.reservations.sequence(), 9);
    let turn = restored.reservations.get(7).unwrap();
    assert_eq!((turn.principal, turn.lapse), ([3; 32], Timestamp(50)));
    assert_eq!(reservation::Footprint::encode_all(&turn.footprint), reservation::Footprint::encode_all(&footprint));
    assert!(matches!(&restored.receipts[&rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(2))], MemoryReceipt::Redacted { position: Version(2) }));
    assert!(restored.state.tables[&table()].rows.is_empty());
}

#[test]
fn fork_snapshot_isolates_writes_erasures_unpinned_history_and_branches() {
    use rtdb_typed::changes::{ChangeCursor, ChangeLimits, Changes};
    use rtdb_typed::interest::{ChangeProjection, Selection};
    use rtdb_typed::submit::Instant;

    let ledger = TableName::new("app", "ledger").unwrap();
    let define_ledger = Mutation::Define(TableDef {
        table: ledger.clone(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }],
        valid_mode: true.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    });
    let put_ledger = |id: u8, text: &str, unit: &[u8], from: i64, to: Option<i64>| Mutation::Put {
        table: ledger.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: vec![id],
            place: b"one".to_vec(),
            units: BTreeSet::from([unit.to_vec()]),
            valid_from: Some(Instant::At(from)),
            valid_to: to.map(Instant::At),
            expires: None,
            columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(text.into())))]),
        },
    };
    let read_table = |db: &MemoryDatabase, tbl: &TableName, at: Option<u64>, valid: ValidSelect| -> Vec<Row> {
        let query = Query {
            predicate: Predicate {
                table: tbl.clone(),
                places: BTreeSet::from([b"one".to_vec()]),
                families: BTreeSet::new(),
                valid,
                filter: None,
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 100, after: None, include_system_from: false },
            staged: Default::default(),
            section_after: None,
        };
        let mut read = complete(db.read(&[query], at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(100), None)).unwrap();
        let Answer::Rows { rows, .. } = read.result.answers.remove(0).answer else { panic!("primary rows") };
        rows.into_iter().map(|(row, _)| row).collect()
    };

    let mut mem = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut mem, 1, vec![
        definition(),
        define_ledger.clone(),
        put(1, "fox alpha", b"unit/alpha"),
        put(2, "fox beta", b"unit/beta"),
        put(3, "fox gamma", b"unit/gamma"),
        put_ledger(10, "v1", b"unit/bitemp", 10, Some(50)),
    ]);
    apply(&mut mem, 2, vec![
        put(1, "fox alpha v2", b"unit/alpha"),
        put_ledger(10, "v2", b"unit/bitemp", 20, Some(40)),
        put_ledger(11, "keep", b"unit/keep01", 0, None),
    ]);
    apply(&mut mem, 3, vec![
        put(4, "fox delta", b"unit/delta"),
        put_ledger(10, "v3", b"unit/bitemp", 30, Some(60)),
        Mutation::SetGlobal { key: b"epoch_marker".to_vec(), value_digest: [42; 32] },
    ]);
    let pre_erase = apply(&mut mem, 4, vec![erase_unit(b"unit/delta")]);
    let Evidence::Applied { erasures: pre_erase_ids, .. } = pre_erase else { panic!("pre-fork erase") };

    // Populate held recorded answers before forking so answer holds are also exercised.
    let _recorded = complete(mem.read(&[text()], None, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(50), None)).unwrap();
    assert!(!mem.answers.lock().unwrap().is_empty());

    // Create a logical branch before forking snapshots.
    let pre_branch = mem.fork([2; 16], 3, [8; 32], ForkShare::Branch(None)).unwrap();

    // Capture full pre-fork ground truth across ALL unpinned cuts (1..=4).
    let expected_notes: Vec<_> = (1..=4).map(|cut| read_table(&mem, &table(), Some(cut), ValidSelect::All)).collect();
    let expected_hits: Vec<_> = (1..=4).map(|cut| hits(&mem, Some(cut))).collect();
    let expected_ledger_at_15: Vec<_> = (1..=4).map(|cut| read_table(&mem, &ledger, Some(cut), ValidSelect::At(15))).collect();
    let expected_ledger_at_25: Vec<_> = (1..=4).map(|cut| read_table(&mem, &ledger, Some(cut), ValidSelect::At(25))).collect();
    let expected_ledger_at_35: Vec<_> = (1..=4).map(|cut| read_table(&mem, &ledger, Some(cut), ValidSelect::At(35))).collect();
    let expected_branch_notes = read_table(&pre_branch, &table(), None, ValidSelect::All);

    let mut fork_a = mem.fork_snapshot();
    let mut fork_b = mem.fork_snapshot();
    let mut branch_snap = pre_branch.fork_snapshot();

    // Structural sharing & full preservation of unpinned history (floor stays 0).
    assert!(Arc::ptr_eq(&mem.state, &fork_a.state));
    assert!(Arc::ptr_eq(&mem.state, &fork_b.state));
    assert_eq!(fork_a.retention.floor, 0);
    assert_eq!(fork_b.retention.floor, 0);
    assert_eq!(fork_a.history.len(), mem.history.len());
    assert_eq!(fork_a.erase_status(&pre_erase_ids[0]).unwrap(), mem.erase_status(&pre_erase_ids[0]).unwrap());

    let mutate_fork = |fork: &mut MemoryDatabase| -> [u8; 16] {
        // 1. Overwrite rows and retract row 3.
        apply(fork, 5, vec![
            put(1, "wolf overwritten", b"unit/alpha"),
            put_ledger(11, "ledger mutated", b"unit/keep01", 0, None),
            Mutation::Delete {
                table: table(),
                place: b"one".to_vec(),
                id: vec![3],
                units: BTreeSet::from([b"unit/gamma".to_vec()]),
            },
        ]);
        // 2. Erase unit/beta and unit/bitemp.
        let Evidence::Applied { erasures, .. } = apply(fork, 6, vec![
            erase_unit(b"unit/beta"),
            erase_unit(b"unit/bitemp"),
        ]) else { panic!("fork erase") };
        // 3. Logical branch off the fork, write on branch, then drop branch and compact floor.
        let mut branch = fork.fork([3; 16], fork.cut().basis.position(), [7; 32], ForkShare::Branch(None)).unwrap();
        apply(&mut branch, 7, vec![put(9, "fox branch only", b"unit/branch")]);
        assert!(hits(&branch, None).iter().any(|(id, _)| id == &[9]));
        assert!(!hits(fork, None).iter().any(|(id, _)| id == &[9]));
        drop(branch);
        // 4. Advance retention floor / compact older history on this fork only.
        fork.reclaim(Version(3)).unwrap();
        assert_eq!(fork.retention.floor, 3);
        assert!(fork.retained(1).is_err());
        assert!(fork.retained(2).is_err());
        erasures[0]
    };

    let erase_a = mutate_fork(&mut fork_a);

    // Fork A observed all its mutations, erasures, and compaction.
    assert!(read_table(&fork_a, &table(), None, ValidSelect::All).iter().all(|r| r.id != [2] && r.id != [3]));
    assert!(read_table(&fork_a, &ledger, None, ValidSelect::All).iter().all(|r| r.id != [10]));
    assert!(read_table(&fork_a, &ledger, Some(3), ValidSelect::All).iter().all(|r| r.id != [10]));

    // Parent AND Fork B MUST STILL observe the EXACT pre-fork state across ALL unpinned cuts (1..=4),
    // including the rows and units erased on Fork A!
    for (idx, cut) in (1..=4).enumerate() {
        assert_eq!(read_table(&mem, &table(), Some(cut), ValidSelect::All), expected_notes[idx], "parent notes at cut {cut}");
        assert_eq!(read_table(&fork_b, &table(), Some(cut), ValidSelect::All), expected_notes[idx], "fork_b notes at cut {cut}");
        assert_eq!(hits(&mem, Some(cut)), expected_hits[idx], "parent hits at cut {cut}");
        assert_eq!(hits(&fork_b, Some(cut)), expected_hits[idx], "fork_b hits at cut {cut}");
        assert_eq!(read_table(&mem, &ledger, Some(cut), ValidSelect::At(15)), expected_ledger_at_15[idx]);
        assert_eq!(read_table(&fork_b, &ledger, Some(cut), ValidSelect::At(15)), expected_ledger_at_15[idx]);
        assert_eq!(read_table(&mem, &ledger, Some(cut), ValidSelect::At(25)), expected_ledger_at_25[idx]);
        assert_eq!(read_table(&fork_b, &ledger, Some(cut), ValidSelect::At(25)), expected_ledger_at_25[idx]);
        assert_eq!(read_table(&mem, &ledger, Some(cut), ValidSelect::At(35)), expected_ledger_at_35[idx]);
        assert_eq!(read_table(&fork_b, &ledger, Some(cut), ValidSelect::At(35)), expected_ledger_at_35[idx]);
    }
    assert_eq!(mem.retention.floor, 0);
    assert_eq!(fork_b.retention.floor, 0);

    // Erasing on parent AFTER forking masks parent and its live logical child,
    // but NEVER affects fork_b or branch_snap!
    apply(&mut mem, 8, vec![erase_unit(b"unit/gamma")]);
    assert!(read_table(&mem, &table(), None, ValidSelect::All).iter().all(|r| r.id != [3]));
    assert!(read_table(&pre_branch, &table(), None, ValidSelect::All).iter().all(|r| r.id != [3]));
    assert!(read_table(&fork_b, &table(), None, ValidSelect::All).iter().any(|r| r.id == [3]));
    assert_eq!(read_table(&branch_snap, &table(), None, ValidSelect::All), expected_branch_notes);

    // Detached snapshot of a logical branch can erase independently without affecting parent or live branch.
    apply(&mut branch_snap, 9, vec![erase_unit(b"unit/keep01")]);
    assert!(read_table(&branch_snap, &ledger, None, ValidSelect::All).iter().all(|r| r.id != [11]));
    assert!(read_table(&pre_branch, &ledger, None, ValidSelect::All).iter().any(|r| r.id == [11]));
    assert!(read_table(&mem, &ledger, None, ValidSelect::All).iter().any(|r| r.id == [11]));

    // Apply the exact same mutation/erasure/branch/reclaim sequence to fork_b:
    // fork_a and fork_b must produce bit-for-bit identical reads across current + historical cuts!
    let erase_b = mutate_fork(&mut fork_b);
    assert_eq!(erase_a, erase_b);
    assert_eq!(fork_a.cut(), fork_b.cut());
    assert_eq!(fork_a.structural_epochs(), fork_b.structural_epochs());
    assert_eq!(fork_a.retention.floor, fork_b.retention.floor);
    assert_eq!(fork_a.erase_status(&erase_a).unwrap(), fork_b.erase_status(&erase_b).unwrap());
    for cut in [Some(3), Some(4), Some(5), Some(6), None] {
        assert_eq!(read_table(&fork_a, &table(), cut, ValidSelect::All), read_table(&fork_b, &table(), cut, ValidSelect::All));
        assert_eq!(hits(&fork_a, cut), hits(&fork_b, cut));
        assert_eq!(read_table(&fork_a, &ledger, cut, ValidSelect::All), read_table(&fork_b, &ledger, cut, ValidSelect::All));
    }
    let selection = Selection {
        table: table(),
        places: BTreeSet::from([b"one".to_vec()]),
        families: BTreeSet::new(),
        filter: None,
        projection: ChangeProjection::Full,
    };
    let changes_a = fork_a.changes(ChangeCursor::Commit(Version(3)), None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap();
    let changes_b = fork_b.changes(ChangeCursor::Commit(Version(3)), None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap();
    let (Changes::Page { through: through_a, cursor: cursor_a, groups: groups_a, .. },
         Changes::Page { through: through_b, cursor: cursor_b, groups: groups_b, .. }) = (changes_a, changes_b) else {
        panic!("expected change pages");
    };
    assert_eq!(through_a, through_b);
    assert_eq!(cursor_a, cursor_b);
    assert_eq!(groups_a.len(), groups_b.len());
    for (ga, gb) in groups_a.iter().zip(groups_b.iter()) {
        assert_eq!(ga.at, gb.at);
        assert_eq!(ga.events.len(), gb.events.len());
        for (ea, eb) in ga.events.iter().zip(gb.events.iter()) {
            assert_eq!(ea.receipt, eb.receipt);
            assert_eq!(ea.change, eb.change);
        }
    }
}

#[test]
fn fork_snapshot_1000_forks_is_sub_millisecond_per_fork() {
    use std::time::{Duration, Instant as WallInstant};

    let items = TableName::new("app", "items").unwrap();
    let define_items = Mutation::Define(TableDef {
        table: items.clone(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }],
        valid_mode: true.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    });
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let submit_batch = |db: &mut MemoryDatabase, seq: u64, ops: Vec<Mutation>| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(u128::from(seq).to_be_bytes()).unwrap(),
            guards: Vec::new(),
            alternative: None,
            within: None,
            ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(seq as i64)).unwrap();
    };
    submit_batch(&mut db, 1, vec![definition(), define_items]);
    // Populate 320 rows across both tables (> POINTS_INDEX_THRESHOLD = 256) with multi-version unpinned history.
    for batch in 0..16u64 {
        let mut ops = Vec::with_capacity(40);
        for offset in 0..20u64 {
            let row_id = (batch * 20 + offset) as u32;
            let unit = format!("unit/{:04}", row_id % 32).into_bytes();
            ops.push(Mutation::Put {
                table: table(),
                row: PutRow {
                    bound_debits: Default::default(),
                    id: row_id.to_be_bytes().to_vec(),
                    place: b"one".to_vec(),
                    units: BTreeSet::from([unit.clone()]),
                    valid_from: None,
                    valid_to: None,
                    expires: None,
                    columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(format!("fox item {row_id}"))))]),
                },
            });
            ops.push(Mutation::Put {
                table: items.clone(),
                row: PutRow {
                    bound_debits: Default::default(),
                    id: row_id.to_be_bytes().to_vec(),
                    place: b"one".to_vec(),
                    units: BTreeSet::from([unit]),
                    valid_from: Some(rtdb_typed::submit::Instant::At((batch * 10) as i64)),
                    valid_to: None,
                    expires: None,
                    columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(format!("val-{row_id}"))))]),
                },
            });
        }
        submit_batch(&mut db, batch + 2, ops);
    }
    submit_batch(&mut db, 18, vec![erase_unit(b"unit/0000")]);
    assert_eq!(db.state.tables[&table()].rows.len(), 320);
    assert_eq!(db.history.len(), 19);

    // Warm up allocator/caches once.
    let _warm = db.fork_snapshot();

    const N: usize = 1_000;
    let mut samples: Vec<Duration> = Vec::with_capacity(N);
    let mut retained_forks: Vec<MemoryDatabase> = Vec::with_capacity(N);
    let total_start = WallInstant::now();
    for _ in 0..N {
        let start = WallInstant::now();
        let forked = db.fork_snapshot();
        samples.push(start.elapsed());
        retained_forks.push(forked);
    }
    let total = total_start.elapsed();
    samples.sort_unstable();
    let median_us = samples[N / 2].as_secs_f64() * 1e6;
    let mean_us = (total.as_secs_f64() * 1e6) / (N as f64);
    eprintln!(
        "fork_snapshot_1000_forks: n={N} mean={mean_us:.2} us/fork median={median_us:.2} us/fork total={:.2} ms",
        total.as_secs_f64() * 1e3
    );

    assert!(Arc::ptr_eq(&db.state, &retained_forks[0].state));
    assert!(Arc::ptr_eq(&db.history[&1], &retained_forks[N - 1].history[&1]));
    // Verify mutation/erasure on one fork leaves parent and sibling forks untouched.
    submit_batch(&mut retained_forks[0], 19, vec![erase_unit(b"unit/0001")]);
    assert_ne!(retained_forks[0].cut(), db.cut());
    assert_eq!(retained_forks[1].cut(), db.cut());
    assert!(mean_us < 500.0, "expected mean < 500 us/fork, got {mean_us:.2} us/fork");
}

#[test]
fn a_fingerprint_binds_every_part_the_key_the_cover_and_the_blinding() {
    use rtdb_typed::submit::{Alternative, AssertionGroup, Blinding, Condition, GlobalRef};

    let global = |name: &[u8]| Guard::Global { record: GlobalRef::Named(name.to_vec()), generation: Version(1) };
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: [1; 32], retry_key: perpetual_key(1), guards: vec![global(b"guard")], within: None,
        ops: vec![definition(), put(1, &"x".repeat(1200), b"unit/one")],
        alternative: Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![global(b"condition")]).unwrap()), on_false: vec![put(2, "y", b"unit/two")],
        }),
    };
    let edits: [fn(&mut Submit); 9] = [
        |_| {},
        |submit| submit.database_id = [2; 32],
        |submit| submit.retry_key = perpetual_key(2),
        |submit| submit.within = Some(rtdb_typed::submit::HistoryWindow::Before(Timestamp(9))),
        |submit| submit.guards.clear(),
        |submit| { submit.ops.pop(); },
        |submit| submit.alternative.as_mut().unwrap().on_false.clear(),
        |submit| submit.alternative = None,
        |submit| submit.blinding = Some(Blinding::new([0; 32])),
    ];
    let mut seen = BTreeSet::new();
    for edit in edits {
        let mut other = request.clone();
        edit(&mut other);
        for cover in [None, Some(0), Some(42)] {
            assert_eq!(fingerprint(&other, cover).unwrap(), fingerprint(&other.clone(), cover).unwrap());
            assert!(seen.insert(fingerprint(&other, cover).unwrap()), "each part and the cover move the fingerprint");
        }
    }
}

#[test]
fn event_list_single_and_multi_slot_fast_paths_match_full_iteration() {
    let make_event = |at: u64, valid: ValidTime| Event {
        version: VersionId { iid: [at as u8; 16], system_from: at as i64, version: at, ordinal: 0 },
        at,
        owner: [1; 16],
        valid,
        operation: EventOperation::Delete(BTreeSet::new()),
    };

    let mut list = EventList::default();
    assert_eq!(list.len(), 0);
    assert!(list.last().is_none());
    assert_eq!(list.iter().len(), 0);
    assert_eq!(visible_slices_of(&list).count(), 0);

    list.push(make_event(1, ValidTime { from: 10, to: Some(20) }));
    assert_eq!(list.len(), 1);
    assert_eq!(list.last().unwrap().at, 1);
    assert_eq!(list[0].at, 1);
    assert_eq!(list.iter().map(|e| e.at).collect::<Vec<_>>(), vec![1]);
    assert_eq!(list.iter().rev().map(|e| e.at).collect::<Vec<_>>(), vec![1]);
    assert_eq!(
        visible_slices_of(&list).map(|(v, e)| (v, e.at)).collect::<Vec<_>>(),
        visible_slices(list.iter().rev()).map(|(v, e)| (v, e.at)).collect::<Vec<_>>(),
    );
    assert_eq!(list.at(15).map(|e| e.at), Some(1));
    assert_eq!(list.at(25).map(|e| e.at), None);

    let single_snapshot = list.clone();
    list.push(make_event(2, ValidTime { from: 15, to: Some(30) }));
    assert_eq!(list.len(), 2);
    assert!(!single_snapshot.ptr_eq(&list));
    assert!(std::ptr::eq(&single_snapshot[0], &list[0]));
    assert_eq!(list.iter().map(|e| e.at).collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(list.iter().rev().map(|e| e.at).collect::<Vec<_>>(), vec![2, 1]);
    assert_eq!(
        visible_slices_of(&list).map(|(v, e)| (v, e.at)).collect::<Vec<_>>(),
        visible_slices(list.iter().rev()).map(|(v, e)| (v, e.at)).collect::<Vec<_>>(),
    );
    assert_eq!(list.at(12).map(|e| e.at), Some(1));
    assert_eq!(list.at(20).map(|e| e.at), Some(2));

    list.push(make_event(3, ValidTime::ALWAYS));
    assert_eq!(list.len(), 3);
    assert_eq!(
        visible_slices_of(&list).map(|(v, e)| (v, e.at)).collect::<Vec<_>>(),
        visible_slices(list.iter().rev()).map(|(v, e)| (v, e.at)).collect::<Vec<_>>(),
    );
    assert_eq!(list.at(12).map(|e| e.at), Some(3));
    assert_eq!(list.at(i64::MAX).map(|e| e.at), Some(3));
}

#[test]
fn full_snapshot_matches_fork_snapshot_across_unpinned_history_events_pins_and_commits() {
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms};
    use rtdb_typed::changes::{ChangeCursor, ChangeLimits, Changes};
    use rtdb_typed::interest::{ChangeProjection, Selection};
    use rtdb_typed::submit::{GlobalRef, Instant};
    use std::time::Duration;

    let ledger = TableName::new("app", "ledger").unwrap();
    let define_ledger = Mutation::Define(TableDef {
        table: ledger.clone(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "by_body".into(), kind: IndexKind::Ordered { columns: vec!["body".into()] } }],
        valid_mode: true.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    });
    let put_ledger = |id: u8, text: &str, unit: &[u8], from: i64, to: Option<i64>| Mutation::Put {
        table: ledger.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: vec![id],
            place: b"one".to_vec(),
            units: BTreeSet::from([unit.to_vec()]),
            valid_from: Some(Instant::At(from)),
            valid_to: to.map(Instant::At),
            expires: None,
            columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(text.into())))]),
        },
    };
    let read_table = |db: &MemoryDatabase, tbl: &TableName, at: Option<u64>, valid: ValidSelect| -> Vec<Row> {
        let query = Query {
            predicate: Predicate {
                table: tbl.clone(),
                places: BTreeSet::from([b"one".to_vec()]),
                families: BTreeSet::new(),
                valid,
                filter: None,
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 100, after: None, include_system_from: false },
            staged: Default::default(),
            section_after: None,
        };
        let mut read = complete(db.read(&[query], at, &ScopeFilter::Unrestricted, 1 << 20, Timestamp(100), None)).unwrap();
        let Answer::Rows { rows, .. } = read.result.answers.remove(0).answer else { panic!("primary rows") };
        rows.into_iter().map(|(row, _)| row).collect()
    };

    let limits = reservation::Limits {
        outstanding: std::num::NonZeroU32::new(4).unwrap(),
        attempt_lease_micros: NonZeroU64::new(500).unwrap(),
    };
    let mut db = MemoryDatabase::create([1; 16], [9; 32])
        .with_binding_proposal_window(Duration::from_secs(30), Duration::from_secs(5))
        .with_reservation_limits(limits);

    apply(&mut db, 1, vec![
        definition(),
        define_ledger.clone(),
        put(1, "fox v1", b"unit/alpha"),
        put(2, "fox beta", b"unit/beta"),
        put(3, "fox secret", b"unit/secret"),
        put_ledger(10, "slice-v1", b"unit/bitemp", 10, Some(50)),
    ]);
    // Overwrite row 1 and write three revisions of the same valid_from=20 slice on ledger row 10 so
    // raw EventLists strictly exceed materialized_events on both tables.
    apply(&mut db, 2, vec![
        put(1, "fox v2", b"unit/alpha"),
        put_ledger(10, "slice-v2-a", b"unit/bitemp", 20, Some(40)),
        Mutation::SetGlobal { key: b"cfg".to_vec(), value_digest: [11; 32] },
    ]);
    apply(&mut db, 3, vec![
        put(1, "fox v3", b"unit/alpha"),
        put_ledger(10, "slice-v2-b", b"unit/bitemp", 20, Some(40)),
        Mutation::Delete {
            table: table(),
            place: b"one".to_vec(),
            id: vec![2],
            units: BTreeSet::from([b"unit/beta".to_vec()]),
        },
    ]);
    apply(&mut db, 4, vec![
        put_ledger(10, "slice-v2-c", b"unit/bitemp", 20, Some(40)),
        Mutation::SetGlobal { key: b"cfg".to_vec(), value_digest: [22; 32] },
    ]);
    let Evidence::Applied { erasures, .. } = apply(&mut db, 5, vec![
        put_ledger(10, "slice-v3", b"unit/bitemp", 30, Some(60)),
        erase_unit(b"unit/secret"),
    ]) else {
        panic!("expected erase evidence");
    };
    // Pin at cut 4 while retention.floor remains 1 (after reclaiming cut 0 only): cuts 1..=3 are unpinned!
    db.reclaim(Version(1)).unwrap();
    assert_eq!(db.retention.floor, 1);
    db.pin_feed(
        FeedPinRequest {
            database: DatabaseId(db.id),
            client_id: 7,
            after: Version(4),
            until: Timestamp(1_000),
            class: PinClass::Read,
        },
        b"reader",
        PinTerms::default(),
        Timestamp(6),
    ).unwrap();
    db.release_feed_pin(99, b"reader", Timestamp(7)).unwrap();
    db.witness_time(Timestamp(7));
    let footprint = vec![reservation::Footprint::Predicate(text().predicate)];
    assert!(db.reservations.restore(3, reservation::Reservation {
        principal: [5; 32],
        footprint,
        lapse: Timestamp(500),
    }));
    db.reservations.resume_above(5);
    let _recorded = complete(db.read(&[text()], Some(2), &ScopeFilter::Unrestricted, 1 << 20, Timestamp(50), None)).unwrap();
    assert!(!db.answers.lock().unwrap().is_empty());

    // Contrast lossy materialized snapshot vs lossless full snapshot on the same standalone DB.
    let lossy = MemoryDatabase::from_snapshot_bytes([9; 32], &db.export_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(lossy.retention.floor, 4);
    assert!(lossy.retained(1).is_err());
    assert!(lossy.retained(3).is_err());
    let key1 = rtdb_value::place::row_key(b"one", &[1]);
    let key10 = rtdb_value::place::row_key(b"one", &[10]);
    assert_eq!(lossy.state.tables[&table()].rows.get(&key1).unwrap().len(), 2);
    assert_eq!(db.state.tables[&table()].rows.get(&key1).unwrap().len(), 3);
    assert_eq!(lossy.state.tables[&ledger].rows.get(&key10).unwrap().len(), 4);
    assert_eq!(db.state.tables[&ledger].rows.get(&key10).unwrap().len(), 5);

    // Also attach a forked logical branch to prove full snapshot works with linked family lineage just like fork_snapshot().
    let _logical_child = db.fork([2; 16], 4, [8; 32], ForkShare::Branch(None)).unwrap();

    let full_bytes = db.export_full_snapshot_bytes().unwrap();
    assert!(!full_bytes.windows(10).any(|w| w == b"fox secret"));
    let mut forked = db.fork_snapshot();
    let mut restored = MemoryDatabase::from_full_snapshot_bytes([9; 32], &full_bytes).unwrap();

    // Top-level metadata, retention, pins, reservations, erasures, and globals parity.
    assert_eq!(restored.cut(), forked.cut());
    assert_eq!(restored.birth, forked.birth);
    assert_eq!(restored.head, forked.head);
    assert_eq!(restored.retention.floor, 1);
    assert_eq!(restored.retention.floor, forked.retention.floor);
    assert_eq!(restored.history.len(), forked.history.len());
    assert_eq!(restored.structural_epochs(), forked.structural_epochs());
    assert_eq!(restored.procedure_epoch(), forked.procedure_epoch());
    assert_eq!(restored.binding_proposal_window, forked.binding_proposal_window);
    assert_eq!(restored.reservation_limits, forked.reservation_limits);
    assert_eq!(restored.reservations.sequence(), forked.reservations.sequence());
    assert_eq!(restored.live_feed_pin(b"reader", 7), forked.live_feed_pin(b"reader", 7));
    assert_eq!(restored.pin_register(&[]), forked.pin_register(&[]));
    assert_eq!(restored.erase_status(&erasures[0]).unwrap(), forked.erase_status(&erasures[0]).unwrap());
    assert_eq!(restored.binding_cell(b"one", &[3; 32]), forked.binding_cell(b"one", &[3; 32]));
    assert_eq!(restored.answers.lock().unwrap().len(), forked.answers.lock().unwrap().len());
    assert_eq!(
        restored.named_global_changes(&BTreeSet::from([b"cfg".to_vec()]), None, &ScopeFilter::Unrestricted).unwrap(),
        forked.named_global_changes(&BTreeSet::from([b"cfg".to_vec()]), None, &ScopeFilter::Unrestricted).unwrap(),
    );

    // Every retained cut (including unpinned cuts 1..=3) has bit-for-bit identical raw EventLists,
    // version_keys, sections, historical as_of reads, and global generations.
    for cut in restored.retention.floor..=restored.head {
        let r_entry = &restored.history[&cut];
        let f_entry = &forked.history[&cut];
        assert_eq!(r_entry.state.sections, f_entry.state.sections, "sections at cut {cut}");
        for tbl_name in [table(), ledger.clone()] {
            let r_tbl = &r_entry.state.tables[&tbl_name];
            let f_tbl = &f_entry.state.tables[&tbl_name];
            assert_eq!(r_tbl.version_keys, f_tbl.version_keys, "version_keys on {tbl_name:?} at cut {cut}");
            assert_eq!(r_tbl.rows.len(), f_tbl.rows.len(), "row count on {tbl_name:?} at cut {cut}");
            for (k, f_events) in &f_tbl.rows {
                let r_events = r_tbl.rows.get(k).unwrap();
                assert_eq!(r_events.purged, f_events.purged);
                assert_eq!(r_events.len(), f_events.len(), "raw EventList len on {tbl_name:?} at cut {cut}");
                for (re, fe) in r_events.iter().zip(f_events.iter()) {
                    assert_eq!((re.version, re.at, re.owner, re.valid), (fe.version, fe.at, fe.owner, fe.valid));
                    match (&re.operation, &fe.operation) {
                        (EventOperation::Put(rr), EventOperation::Put(fr)) => assert_eq!(rr, fr),
                        (EventOperation::Delete(ru), EventOperation::Delete(fu)) => assert_eq!(ru, fu),
                        (EventOperation::Erased, EventOperation::Erased) => {}
                        _ => panic!("mismatched event operation at cut {cut}"),
                    }
                }
            }
        }
        assert_eq!(read_table(&restored, &table(), Some(cut), ValidSelect::All), read_table(&forked, &table(), Some(cut), ValidSelect::All));
        assert_eq!(hits(&restored, Some(cut)), hits(&forked, Some(cut)));
        for valid in [ValidSelect::All, ValidSelect::At(15), ValidSelect::At(25), ValidSelect::At(35)] {
            assert_eq!(read_table(&restored, &ledger, Some(cut), valid), read_table(&forked, &ledger, Some(cut), valid));
        }
        let records = [GlobalRef::Named(b"cfg".to_vec()), GlobalRef::Definition(table())];
        assert_eq!(
            restored.global_generations_at(Cut::new(restored.id, cut), &records, &ScopeFilter::Unrestricted).unwrap(),
            forked.global_generations_at(Cut::new(forked.id, cut), &records, &ScopeFilter::Unrestricted).unwrap(),
        );
    }

    // Change feed from unpinned cut 1 matches fork_snapshot identically.
    let selection = Selection {
        table: table(),
        places: BTreeSet::from([b"one".to_vec()]),
        families: BTreeSet::new(),
        filter: None,
        projection: ChangeProjection::Full,
    };
    let read_changes = |target: &MemoryDatabase| {
        let Changes::Page { through, cursor, groups, .. } = target.changes(
            ChangeCursor::Commit(Version(1)), None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted,
        ).unwrap() else { panic!("expected page") };
        (through, cursor, groups)
    };
    let (rt, rc, rg) = read_changes(&restored);
    let (ft, fc, fg) = read_changes(&forked);
    assert_eq!((rt, rc), (ft, fc));
    assert_eq!(rg.len(), fg.len());
    for (a, b) in rg.iter().zip(fg.iter()) {
        assert_eq!(a.at, b.at);
        assert_eq!(a.events.len(), b.events.len());
        for (ea, eb) in a.events.iter().zip(b.events.iter()) {
            assert_eq!((&ea.receipt, &ea.change), (&eb.receipt, &eb.change));
        }
    }

    // Subsequent guard from unpinned cut, retry replay, schema evolution, new writes, and reclaim match identically.
    let pred = filtered_at(b"one", "fox v1");
    assert_eq!(unchanged_guard(&mut restored, 10, &pred, 1), unchanged_guard(&mut forked, 10, &pred, 1));
    let retry_submit = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(db.id)).bytes(),
        retry_key: perpetual_key(2),
        guards: Vec::new(),
        alternative: None,
        within: None,
        ops: vec![
            put(1, "fox v2", b"unit/alpha"),
            put_ledger(10, "slice-v2-a", b"unit/bitemp", 20, Some(40)),
            Mutation::SetGlobal { key: b"cfg".to_vec(), value_digest: [11; 32] },
        ],
    };
    assert_eq!(
        restored.submit(&retry_submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(11)),
        forked.submit(&retry_submit, [4; 32], &DecisionScope::unrestricted(), Timestamp(11)),
    );
    let Mutation::Define(mut evolved_def) = definition() else { unreachable!() };
    evolved_def.columns.push(ColumnDef {
        name: "extra".into(),
        ty: ColumnType::Utf8,
        nullable: true,
        backfill: Some(Value::Utf8("default".into())),
    });
    let next_ops = vec![Mutation::Define(evolved_def), put(1, "fox v4", b"unit/alpha")];
    let evolve = Submit { retry_key: perpetual_key(12), ops: next_ops.clone(), ..retry_submit };
    for target in [&mut restored, &mut forked] {
        assert_eq!(target.submit(&evolve, [4; 32], &DecisionScope::unrestricted(), Timestamp(12)),
            Err(Refusal::ReservationDeferred { until: Timestamp(500) }), "the snapshot keeps the reservation");
        target.reservations.finish(Some(3));
    }
    assert_eq!(apply(&mut restored, 12, next_ops.clone()), apply(&mut forked, 12, next_ops));
    assert_eq!(restored.cut(), forked.cut());
    assert_eq!(restored.structural_epochs(), forked.structural_epochs());
    assert_eq!(restored.state.sections, forked.state.sections);
    assert_eq!(read_table(&restored, &table(), None, ValidSelect::All), read_table(&forked, &table(), None, ValidSelect::All));
    assert_eq!(hits(&restored, None), hits(&forked, None));

    // Reclaim honors the preserved feed pin at cut 4 on both restored and forked.
    assert_eq!(restored.reclaim(Version(restored.head)).unwrap().floor, forked.reclaim(Version(forked.head)).unwrap().floor);
    assert_eq!(restored.retention.floor, 4);
    assert_eq!(restored.retention.floor, forked.retention.floor);
}

#[test]
fn a_snapshot_of_another_format_is_refused_by_name_and_opens_nothing() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "fox", b"unit/one")]);
    type Open = fn([u8; 32], &[u8]) -> Result<MemoryDatabase>;
    let kinds: [(Vec<u8>, Open); 2] = [
        (db.export_snapshot_bytes().unwrap(), MemoryDatabase::from_snapshot_bytes),
        (db.export_full_snapshot_bytes().unwrap(), MemoryDatabase::from_full_snapshot_bytes),
    ];
    for (bytes, open) in kinds {
        assert!(open([9; 32], &bytes).is_ok());
        let format = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
        for other in [format - 1, format + 1] {
            let mut frame = bytes.clone();
            frame[8..10].copy_from_slice(&other.to_le_bytes());
            assert_eq!(open([9; 32], &frame).err().unwrap().code, rtdb_typed::errors::EMBEDDED_FORMAT);
        }
        let mut foreign = bytes.clone();
        foreign[0] ^= 1;
        assert_ne!(open([9; 32], &foreign).err().unwrap().code, rtdb_typed::errors::EMBEDDED_FORMAT);
    }
}

#[test]
fn individual_images_preserve_the_writer_mode_without_copying_a_lease() {
    use super::family::{Families, ManagedFamilies};

    let key = [9; 32];
    let db = MemoryDatabase::create([1; 16], key);
    let mut directory = ManagedFamilies::default();
    directory.register_root(&db, None).unwrap();
    let frozen = db.capture_snapshot();
    let mut full = db.export_full_snapshot_bytes().unwrap();
    drop(directory);
    let mut materialized = frozen.to_bytes().unwrap();
    for mut copy in [
        db.fork_snapshot(),
        MemoryDatabase::from_full_snapshot_bytes(key, &full).unwrap(),
        MemoryDatabase::from_snapshot_bytes(key, &materialized).unwrap(),
    ] {
        assert!(copy.seal().is_err());
        assert!(copy.restore(0, Timestamp(1)).is_err());
        assert!(copy.drop_database().is_err());
        assert!(Families::default().register_root(&copy, None).is_err());
        let mut owner = ManagedFamilies::default();
        owner.register_root(&copy, None).unwrap();
        assert!(ManagedFamilies::default().register_root(&copy, None).is_err());
        drop(owner);
        assert!(copy.seal().is_err());
        ManagedFamilies::default().register_root(&copy, None).unwrap();
    }
    // First field after magic, format and database id.
    full[26] ^= 1;
    materialized[26] ^= 1;
    assert!(MemoryDatabase::from_full_snapshot_bytes(key, &full).is_err());
    assert!(MemoryDatabase::from_snapshot_bytes(key, &materialized).is_err());

    let standalone = MemoryDatabase::create([2; 16], key);
    Families::default().register_root(&standalone, None).unwrap();
    let bytes = standalone.export_snapshot_bytes().unwrap();
    let mut copy = MemoryDatabase::from_snapshot_bytes(key, &bytes).unwrap();
    assert!(ManagedFamilies::default().register_root(&copy, None).is_err());
    copy.seal().unwrap();
}

#[test]
fn full_snapshot_rejects_materialized_frames_wrong_key_and_tampering() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "fox", b"unit/one")]);
    let full_bytes = db.export_full_snapshot_bytes().unwrap();
    let materialized_bytes = db.export_snapshot_bytes().unwrap();

    // Format separation: neither decoder accepts the other format.
    assert!(MemoryDatabase::from_snapshot_bytes([9; 32], &full_bytes).is_err());
    assert!(MemoryDatabase::from_full_snapshot_bytes([9; 32], &materialized_bytes).is_err());

    // Key confidentiality, authentication, truncation, and bit-flip protection.
    assert!(!full_bytes.windows(32).any(|w| w == [9; 32]));
    assert!(MemoryDatabase::from_full_snapshot_bytes([8; 32], &full_bytes).is_err());
    for end in [0, 7, 10, full_bytes.len() / 2, full_bytes.len() - 1] {
        assert!(MemoryDatabase::from_full_snapshot_bytes([9; 32], &full_bytes[..end]).is_err());
    }
    for offset in [0, 8, full_bytes.len() / 2, full_bytes.len() - 1] {
        let mut damaged = full_bytes.clone();
        damaged[offset] ^= 1;
        assert!(MemoryDatabase::from_full_snapshot_bytes([9; 32], &damaged).is_err());
    }

    // Forked child with a distinct token key refuses standalone full export, while a child sharing
    // the lineage token key roundtrips cleanly including an awaiting ancestral erase.
    let distinct_child = db.fork([2; 16], 1, [8; 32], ForkShare::Branch(None)).unwrap();
    assert!(distinct_child.export_full_snapshot_bytes().is_err());

    let shared_child = db.fork([3; 16], 1, [9; 32], ForkShare::Branch(None)).unwrap();
    apply(&mut db, 2, vec![erase_unit(b"unit/one")]);
    let child_bytes = shared_child.export_full_snapshot_bytes().unwrap();
    let mut child_forked = shared_child.fork_snapshot();
    let mut child_restored = MemoryDatabase::from_full_snapshot_bytes([9; 32], &child_bytes).unwrap();
    assert_eq!(child_restored.cut(), child_forked.cut());
    assert_eq!(hits(&child_restored, None), hits(&child_forked, None));
    child_forked.purge(Timestamp(5)).unwrap();
    child_restored.purge(Timestamp(5)).unwrap();
    assert_eq!(child_restored.cut(), child_forked.cut());
    assert_eq!(hits(&child_restored, None), hits(&child_forked, None));
}

/// (Unrun.) A search by cosine distance cannot answer a zero vector, so none stands under such an index.
#[test]
fn a_zero_vector_stands_only_where_no_index_searches_by_its_direction() {
    use rtdb_typed::model::F32;
    let submit = |db: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>| {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))
    };
    let refused = |outcome: Result<Evidence, Refusal>| match outcome {
        Err(cause) | Ok(Evidence::Refused(cause)) => cause.site_and_cause().1.clone(),
        Ok(other) => panic!("not refused: {other:?}"),
    };
    let vector = |id: u8, components: [f32; 2]| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/subject") else { unreachable!() };
        row.columns.insert("vector".into(), Term::Value(Value::Vector(components.map(F32).to_vec())));
        Mutation::Put { table, row }
    };
    let Mutation::Define(mut plain) = definition() else { unreachable!() };
    plain.columns.push(ColumnDef { name: "vector".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    plain.indexes.clear();
    let mut indexed = plain.clone();
    indexed.indexes = vec![IndexDef {
        name: "by_vector".into(),
        kind: IndexKind::Vector { column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default() },
    }];
    let stage = |owner: &[u8]| Mutation::PrepareIndex {
        def: indexed.clone(), lease: rtdb_index::lifecycle::StageLease { owner: owner.to_vec(), expires_at_micros: 100 },
    };

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![Mutation::Define(plain.clone())]);
    assert!(matches!(refused(submit(&mut db, 2, vec![vector(1, [1.0, f32::NAN])])), Refusal::InvalidMutation { .. }));
    assert!(matches!(apply(&mut db, 3, vec![vector(1, [0.0, -0.0])]), Evidence::Applied { .. }), "no index asks for a direction");

    let batch = vec![vector(2, [0.0, 0.0]), stage(b"builder")];
    assert_eq!(refused(submit(&mut db, 4, batch)), Refusal::ZeroVector { mutation: 1 }, "put before the stage, in one batch");
    assert!(matches!(apply(&mut db, 5, vec![stage(b"builder")]), Evidence::Applied { .. }));
    assert_eq!(refused(submit(&mut db, 6, vec![vector(2, [0.0, 0.0])])), Refusal::ZeroVector { mutation: 0 }, "under a stage");
    assert!(matches!(refused(submit(&mut db, 7, vec![Mutation::Define(indexed.clone())])),
        Refusal::IndexBuilding { coverage: SectionCoverage { missing: 1, .. }, .. }), "the build stops at the row from before the stage");

    assert!(matches!(apply(&mut db, 8, vec![vector(1, [1.0, 0.0])]), Evidence::Applied { .. }));
    assert!(matches!(apply(&mut db, 9, vec![Mutation::Define(indexed.clone())]), Evidence::Applied { .. }), "the row was put right");
    assert_eq!(refused(submit(&mut db, 10, vec![vector(2, [-0.0, 0.0])])), Refusal::ZeroVector { mutation: 0 }, "under the index");
    assert!(matches!(apply(&mut db, 11, vec![put(2, "fox", b"unit/subject")]), Evidence::Applied { .. }), "a row without a vector");
}

#[test]
fn feed_keys_bind_each_birth_through_attachment_and_reopen() {
    use family::{Families, KeptCopy, Preparation, transition::ForkOrder};

    let (parent, child) = ([1; 16], [2; 16]);
    let keys = BTreeMap::from([(parent, [9; 32]), (child, [8; 32])]);
    let mut directory = Families::default();
    let root = MemoryDatabase::create(parent, keys[&parent]);
    let (home, range) = (Some([1; 32]), Some([2; 32]));
    directory.register_root(&root, home).unwrap();
    let order = ForkOrder {
        child: KeptCopy { id: child, token_key: keys[&child] }, feed_key: range,
        preparation: Preparation { key: None, began_millis: 0 },
    };
    let fork = directory.fork_at_time(&root, 0, order, ForkShare::Branch(None), Timestamp(0)).unwrap();
    assert_eq!(directory.feed_key(child), range);
    directory.attach_fork(&fork).unwrap();
    let bytes = directory.export_full_snapshot_bytes([&root, &fork]).unwrap();
    let (mut restored, mut members) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
    assert!(restored.matches_creation(parent, home));
    assert!(!restored.matches_creation(parent, None));
    assert!(!restored.matches_creation(child, range));
    for candidate in [range, home, None] {
        assert_eq!(restored.matches_fork(&members[&child], root.family_cut(), ForkShare::Branch(None), candidate).unwrap(), candidate == range);
    }
    assert!(!restored.matches_fork(&members[&child], root.family_cut(), ForkShare::Continue, range).unwrap());
    restored.drop_member(members.get_mut(&child).unwrap()).unwrap();
    restored.drop_member(members.get_mut(&parent).unwrap()).unwrap();
    let retired = Families::reopen(&restored.snapshot().unwrap()).unwrap();
    assert!(retired.matches_creation(parent, home));
    assert!(!retired.matches_creation(parent, range));
    assert!(retired.matches_retired_fork(child, root.family_cut(), range));
    assert!(!retired.matches_retired_fork(child, root.family_cut(), home));
}

#[test]
fn family_bytes_reopen_pending_erase_once_and_detach_every_opening() {
    use family::{Families, KeptCopy};

    let (parent, child) = ([1; 16], [2; 16]);
    let keys = BTreeMap::from([(parent, [9; 32]), (child, [8; 32])]);
    let mut directory = Families::default();
    let mut root = MemoryDatabase::create(parent, keys[&parent]);
    apply(&mut root, 1, vec![definition()]);
    apply(&mut root, 2, vec![put(1, "fox", b"subject")]);
    directory.register_root(&root, None).unwrap();
    let fork = directory.fork(&root, root.head, KeptCopy { id: child, token_key: keys[&child] }, ForkShare::Branch(None)).unwrap();
    let before = directory.export_full_snapshot_bytes([&root, &fork]).unwrap();
    assert!(directory.export_full_snapshot_bytes([&root]).is_err());
    assert!(directory.export_full_snapshot_bytes([&root, &fork, &root]).is_err());
    let mut wrong = keys.clone();
    wrong.insert(child, [0; 32]);
    assert!(Families::from_full_snapshot_bytes(&wrong, &before).is_err());
    wrong.remove(&child);
    assert!(Families::from_full_snapshot_bytes(&wrong, &before).is_err());
    let mut corrupted = before.clone();
    corrupted[13] ^= 1;
    assert!(Families::from_full_snapshot_bytes(&keys, &corrupted).is_err());
    assert!(Families::from_full_snapshot_bytes(&keys, &before[..before.len() - 1]).is_err());

    let (mut restored, mut members) = Families::from_full_snapshot_bytes(&keys, &before).unwrap();
    let db = members.get_mut(&parent).unwrap();
    let Evidence::Applied { erasures, .. } = apply(db, 4, vec![erase_unit(b"subject")]) else { panic!("erase") };
    restored.begin().unwrap().observe(parent, db.head, db.retention.floor).unwrap();
    assert_eq!(hits(&fork, None).len(), 1);
    assert!(hits(&members[&child], None).is_empty());
    let image = restored.export_full_snapshot_bytes(members.values()).unwrap();
    let (mut restored, mut reopened) = Families::from_full_snapshot_bytes(&keys, &image).unwrap();
    assert!(hits(&reopened[&child], None).is_empty());
    assert_eq!(reopened[&parent].purged_members(&erasures[0]),
        [(DatabaseId(parent), Some(Timestamp(4))), (DatabaseId(child), None)]);
    let branch = reopened.get_mut(&child).unwrap();
    branch.purge(Timestamp(5)).unwrap();
    let boundary = branch.head;
    branch.purge(Timestamp(6)).unwrap();
    assert_eq!(branch.head, boundary);
    restored.begin().unwrap().observe(child, boundary, branch.retention.floor).unwrap();
    let settled = restored.export_full_snapshot_bytes(reopened.values()).unwrap();
    let (_, settled) = Families::from_full_snapshot_bytes(&keys, &settled).unwrap();
    assert_eq!(settled[&parent].purged_members(&erasures[0]),
        [(DatabaseId(parent), Some(Timestamp(4))), (DatabaseId(child), Some(Timestamp(5)))]);
    assert_eq!(members[&parent].purged_members(&erasures[0])[1].1, None);
}

#[test]
fn family_bytes_keep_row_identity_after_both_ancestors_retire() {
    use family::{Families, KeptCopy};

    let (root_id, parent, child) = ([3; 16], [4; 16], [5; 16]);
    let mut directory = Families::default();
    let mut root = MemoryDatabase::create(root_id, [1; 32]);
    apply(&mut root, 1, vec![definition(), put(1, "fox", b"subject")]);
    directory.register_root(&root, None).unwrap();
    let mut middle = directory.fork(&root, root.head, KeptCopy { id: parent, token_key: [2; 32] }, ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&middle).unwrap();
    let leaf = directory.fork(&middle, middle.head, KeptCopy { id: child, token_key: [3; 32] }, ForkShare::Branch(None)).unwrap();
    directory.drop_member(&mut middle).unwrap();
    directory.drop_member(&mut root).unwrap();
    let bytes = directory.export_full_snapshot_bytes([&leaf]).unwrap();
    let keys = BTreeMap::from([(child, [3; 32])]);
    let (reopened, live) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
    assert!(reopened.descends_from(child, root_id));
    assert!(reopened.descends_from(child, parent));
    assert!(live[&child].row_iids.same_key(&root.row_iids));
    assert_eq!(hits(&live[&child], None), hits(&leaf, None));
    assert_eq!(reopened.export_full_snapshot_bytes(live.values()).unwrap(), bytes);
}

#[test]
fn family_retries_redrive_only_the_unsettled_members_of_a_committed_erase() {
    use super::family::{Families, KeptCopy};

    let (parent, first, second) = ([1; 16], [2; 16], [3; 16]);
    let mut db = MemoryDatabase::create(parent, [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "kept", b"unit/ada")]);
    let mut directory = Families::default();
    directory.register_root(&db, None).unwrap();
    let fork = |id, key| KeptCopy { id, token_key: [key; 32] };
    let absent = directory.fork(&db, 2, fork(first, 8), ForkShare::Branch(None)).unwrap();
    let child = directory.fork(&db, 2, fork(second, 7), ForkShare::Branch(None)).unwrap();
    let mut engines = BTreeMap::from([(parent, db), (second, child)]);
    let mut turn = directory.begin().unwrap();
    let issuer = engines.get_mut(&parent).unwrap();
    apply(issuer, 4, vec![erase_unit(b"unit/ada")]);
    let decision = issuer.cut();
    let report = turn.settle(parent, &mut engines).unwrap();
    assert_eq!(report.resolved, [engines[&second].cut()]);
    assert_eq!(report.deferred.len(), 1);
    assert_eq!(report.deferred[0].0, first);
    assert!(engines[&parent].has_pending_settlement());
    engines.insert(first, absent);
    let mut turn = directory.begin().unwrap();
    let again = turn.settle(parent, &mut engines).unwrap();
    assert!(again.deferred.is_empty());
    assert_eq!(again.resolved, [engines[&first].cut()]);
    assert_eq!(engines[&second].head, 4);
    assert_eq!(engines[&parent].cut(), decision);
    assert!(!engines[&parent].has_pending_settlement());
    assert!(turn.settle(parent, &mut engines).unwrap().resolved.is_empty());
    assert_eq!(directory.head_at(first, directory.epoch()), Some(4));
}

#[test]
fn range_split_checks_every_physical_child_before_it_seals() {
    use super::family::{Families, KeptCopy, transition::{SealError, SplitTarget}};

    let (parent, first, second) = ([1; 16], [2; 16], [3; 16]);
    let mut db = MemoryDatabase::create(parent, [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let closing = db.family_cut();
    let mut directory = Families::default();
    directory.register_root(&db, None).unwrap();
    let left = ForkScopeFilter::family(table().table_ref(), b"left").unwrap();
    let right = ForkScopeFilter::family(table().table_ref(), b"right").unwrap();
    let a = directory.fork(&db, 1, KeptCopy { id: first, token_key: [2; 32] }, ForkShare::Branch(Some(&left))).unwrap();
    let b = directory.fork(&db, 1, KeptCopy { id: second, token_key: [3; 32] }, ForkShare::Branch(Some(&right))).unwrap();
    directory.attach_fork(&a).unwrap();
    let first_digest = directory.filter_digest(first).unwrap();
    let second_digest = directory.filter_digest(second).unwrap();
    assert_ne!(first_digest, second_digest);
    assert!(directory.matches_fork(&a, closing, ForkShare::Branch(Some(&left)), None).unwrap());
    assert!(!directory.matches_fork(&a, closing, ForkShare::Branch(Some(&right)), None).unwrap());
    assert!(!directory.matches_fork(&a, closing, ForkShare::Branch(None), None).unwrap());
    let target = |child, filter| SplitTarget { child, filter };
    let one = || target(first, first_digest);
    let two = || target(second, second_digest);
    assert!(matches!(directory.seal_successor(db.standalone_writer(), closing, a.standalone_writer(), family::transition::TerminalRetention::NONE),
        Err(SealError::WrongParent(_))));
    assert!(matches!(directory.seal_split(db.standalone_writer(), closing, None, &[one(), two()], family::transition::TerminalRetention::NONE),
        Err(SealError::NotReserved(id)) if id == second));
    assert!(matches!(directory.seal_split(db.standalone_writer(), closing, None, &[target(first, second_digest), two()], family::transition::TerminalRetention::NONE),
        Err(SealError::WrongFilter(id)) if id == first));
    let live = [&db, &a, &b];
    let bytes = directory.export_full_snapshot_bytes(live).unwrap();
    let keys = BTreeMap::from([(parent, [9; 32]), (first, [2; 32]), (second, [3; 32])]);
    let reopened = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
    let recovered = {
        use crate::durable::{FamilyDirectory, FamilyMetadata};

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (captured, copies) = directory.fork_members(live).unwrap();
        let members = || copies.iter().map(|(&id, db)| (id, db));
        let key = [99; 32];
        let mut writer = FamilyDirectory::create(
            rtdb_embedded::Directory::new(&path), parent, &key, &captured, members(), &FamilyMetadata::default(), || Timestamp(7),
        ).unwrap();
        let projection = FamilyMetadata::changes(&captured, vec![1], BTreeMap::new());
        writer.publish(&captured, members(), &projection, || Timestamp(8)).unwrap();
        drop(writer);
        let (writer, recovered) = FamilyDirectory::open(rtdb_embedded::Directory::new(&path), parent, &key, || Timestamp(9)).unwrap();
        let (families, copies, metadata, _) = recovered.into_parts();
        assert_eq!(metadata, vec![1]);
        drop(writer);
        std::fs::remove_dir_all(path).unwrap();
        (families, copies)
    };
    for (mut other, mut members) in [directory.fork_members(live).unwrap(), reopened, recovered] {
        assert!(other.matches_fork(&members[&first], closing, ForkShare::Branch(Some(&left)), None).unwrap());
        assert!(other.matches_fork(&a, closing, ForkShare::Branch(Some(&left)), None).is_err());
        assert_eq!(other.filter_digest(second), Some(second_digest));
        // Even a copy of the exact reservation belongs to its own opening.
        use super::family::transition::ForkReservation;
        let reserved = members.get_mut(&second).unwrap();
        assert!(directory.replay_fork(second, Some(reserved), None, Some(())).is_err());
        assert!(directory.attach_fork(reserved).is_err());
        assert!(directory.discard_fork(second, None, ForkReservation::Born(reserved)).is_err());
        let root = members.get_mut(&parent).unwrap();
        assert!(matches!(directory.seal_split(root.standalone_writer(), closing, None, &[one(), two()], family::transition::TerminalRetention::NONE), Err(SealError::Database(_))));
        assert!(matches!(other.seal_split(root.standalone_writer(), closing, None, &[one(), two()], family::transition::TerminalRetention::NONE),
            Err(SealError::NotReserved(id)) if id == second));
        assert!(!root.is_terminal());
        other.attach_fork(&members[&second]).unwrap();
        let root = members.get_mut(&parent).unwrap();
        assert_eq!(other.seal_split(root.standalone_writer(), closing, None, &[one(), two()], family::transition::TerminalRetention::NONE).unwrap(), root.cut());
        other.drop_member(members.get_mut(&first).unwrap()).unwrap();
        assert_eq!(other.fork_source(first), None);
        assert_eq!(other.filter_digest(first), None);
        assert!(!other.snapshot().unwrap().windows(32).any(|bytes| bytes == first_digest));
    }
    directory.attach_fork(&b).unwrap();
    assert!(matches!(directory.seal_split(db.standalone_writer(), closing, None, &[one(), target(second, first_digest)], family::transition::TerminalRetention::NONE),
        Err(SealError::WrongFilter(id)) if id == second));
    for (n, share) in [(8, ForkShare::Branch(None)), (9, ForkShare::Continue)] {
        let whole = directory.fork(&db, 1, KeptCopy { id: [n; 16], token_key: [n; 32] }, share).unwrap();
        directory.attach_fork(&whole).unwrap();
        assert_eq!(directory.filter_digest(whole.id), None);
        assert!(matches!(directory.seal_split(db.standalone_writer(), closing, Some(closing), &[target(whole.id, first_digest)], family::transition::TerminalRetention::NONE),
            Err(SealError::WrongFilter(id)) if id == whole.id));
    }
    // A restore copy has the right physical birth but no fork reservation.
    let copy = directory.restore(&mut db, closing, Some(KeptCopy { id: [4; 16], token_key: [4; 32] })).unwrap().copy.unwrap();
    let mut ended = directory.fork(&db, 1, KeptCopy { id: [5; 16], token_key: [5; 32] }, ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&ended).unwrap();
    let successor = directory.fork(&ended, 2, KeptCopy { id: [6; 16], token_key: [6; 32] }, ForkShare::Continue).unwrap();
    let cut = ended.family_cut();
    directory.attach_fork(&successor).unwrap();
    directory.seal_successor(ended.standalone_writer(), cut, successor.standalone_writer(), family::transition::TerminalRetention::NONE).unwrap();
    for invalid in [copy.id, ended.id, [7; 16]] {
        assert!(matches!(directory.seal_split(db.standalone_writer(), closing, None, &[one(), target(invalid, first_digest)], family::transition::TerminalRetention::NONE),
            Err(SealError::NotReserved(id)) if id == invalid));
    }
    assert!(matches!(directory.seal_split(db.standalone_writer(), closing, None, &[one(), target(successor.id, first_digest)], family::transition::TerminalRetention::NONE),
        Err(SealError::WrongCut(id)) if id == successor.id));
    assert_eq!(directory.seal_split(db.standalone_writer(), closing, None, &[one(), two()], family::transition::TerminalRetention::NONE).unwrap(), db.cut());
    assert!(matches!(db.terminal().unwrap().route,
        family::transition::TerminalRoute::Split { children, .. } if children == [one(), two()]));
    assert!(db.restore(1, Timestamp(2)).is_err());
    assert_eq!((a.head, b.head), (2, 2));
}

#[test]
fn split_source_cannot_cross_the_earliest_intervening_birth() {
    use super::family::{Families, KeptCopy, transition::{SealError, SplitTarget}};

    let mut directory = Families::default();
    let mut root = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut root, 1, vec![definition()]);
    let shared = root.family_cut();
    directory.register_root(&root, None).unwrap();
    let copy = |n| KeptCopy { id: [n; 16], token_key: [n; 32] };
    let middle = directory.fork(&root, 1, copy(2), ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&middle).unwrap();
    let writer = directory.fork(&middle, 2, copy(3), ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&writer).unwrap();
    let closing = writer.family_cut();
    let mut turn = directory.begin().unwrap();
    apply(&mut root, 2, vec![put(1, "late", b"unit/ada")]);
    turn.observe(root.id, root.head, root.retained_floor().0).unwrap();
    let divergent = root.family_cut();
    let filter = ForkScopeFilter::family(table().table_ref(), b"range").unwrap();
    let late = directory.fork(&root, 2, copy(4), ForkShare::Branch(Some(&filter))).unwrap();
    let early = directory.fork(&root, 1, copy(5), ForkShare::Branch(Some(&filter))).unwrap();
    let late_target = SplitTarget { child: late.id, filter: directory.filter_digest(late.id).unwrap() };
    directory.attach_fork(&late).unwrap();
    directory.attach_fork(&early).unwrap();
    let early_digest = directory.filter_digest(early.id).unwrap();
    let early_target = || SplitTarget { child: early.id, filter: early_digest };
    // Position two is within the writer's immediate birth but beyond the
    // middle member's birth. The matching root commitment cannot extend it.
    assert!(directory.seal_split(writer.standalone_writer(), closing, Some(divergent), &[late_target], family::transition::TerminalRetention::NONE).is_err());
    let altered = family::transition::FamilyCut { time: Some(Timestamp(9)), ..shared };
    assert!(!directory.matches_fork(&early, altered, ForkShare::Branch(Some(&filter)), None).unwrap());
    assert!(matches!(directory.seal_split(writer.standalone_writer(), closing, Some(altered), &[early_target()], family::transition::TerminalRetention::NONE),
        Err(SealError::WrongCut(id)) if id == early.id));
    assert_eq!(directory.seal_split(writer.standalone_writer(), closing, Some(shared), &[early_target()], family::transition::TerminalRetention::NONE).unwrap(), writer.cut());
}

#[test]
fn family_receipt_uses_the_first_completed_file_barrier() -> std::io::Result<()> {
    use crate::durable::LocalFamily;
    use rtdb_typed::purge::ErasureState;
    use std::{fs, io};

    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let id = [1; 16];
    let mut store = LocalFamily::create(rtdb_embedded::Directory::new(&path), id, &[7; 32], || panic!("empty directory"))?;
    let erase = store.transaction(|| Timestamp(900), |state| {
        let mut db = MemoryDatabase::create(id, [8; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "fox", b"subject")]);
        let Evidence::Applied { erasures, .. } = apply(&mut db, 3, vec![erase_unit(b"subject")])
            else { panic!("erase should apply") };
        db.reclaim(db.cut().basis.version()).map_err(io::Error::other)?;
        state.families.register_root(&db, None).map_err(io::Error::other)?;
        state.members.insert(id, db);
        assert!(matches!(state.erase_status(id, &erasures[0])?, ErasureState::Pending { .. }));
        Ok(erasures[0])
    })?;
    let receipt = store.erase_status(id, &erase)?;
    assert!(matches!(&receipt, ErasureState::Purged { observed: Timestamp(900), .. }));
    drop(store);
    let reopened = LocalFamily::open(rtdb_embedded::Directory::new(&path), id, &[7; 32], || panic!("cannot redate a settled erase"))?;
    assert_eq!(reopened.erase_status(id, &erase)?, receipt);
    drop(reopened);
    fs::remove_dir_all(path)
}

#[test]
fn a_family_receipt_interrupted_after_keeper_retirement_uses_the_recovery_barrier() -> std::io::Result<()> {
    use crate::durable::{FamilyError, FamilyMaintenance, LocalFamily};
    use rtdb_typed::purge::ErasureState;
    use std::{fs, io};

    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let id = [1; 16];
    let mut store = LocalFamily::create(rtdb_embedded::Directory::new(&path), id, &[7; 32], || panic!("empty directory"))?;
    let ledger_extent = |state: &crate::durable::FamilyState| {
        state.families.journal_controls(&[&state.members[&id]], &mut BTreeMap::new()).unwrap().len()
    };
    let mut erased = None;
    let offline = path.with_extension("offline");
    let interrupted = store.transaction(|| {
        fs::rename(&path, &offline).unwrap();
        Timestamp(500)
    }, |state| {
        let mut db = MemoryDatabase::create(id, [8; 32]);
        apply(&mut db, 1, vec![definition()]);
        apply(&mut db, 2, vec![put(1, "fox", b"subject")]);
        let Evidence::Applied { erasures, .. } = apply(&mut db, 3, vec![erase_unit(b"subject")])
            else { panic!("erase should apply") };
        db.reclaim(db.cut().basis.version()).map_err(io::Error::other)?;
        state.families.register_root(&db, None).map_err(io::Error::other)?;
        state.members.insert(id, db);
        erased = Some((erasures[0], ledger_extent(state)));
        Ok(())
    });
    let (erase, admitted) = erased.unwrap();
    assert!(matches!(interrupted, Err(FamilyError::Maintenance {
        append: Some(_), failure: FamilyMaintenance::Receipt(_), ..
    })));
    assert!(store.erase_status(id, &erase).is_err());
    drop(store);
    fs::rename(offline, &path)?;
    let store = LocalFamily::open(rtdb_embedded::Directory::new(&path), id, &[7; 32], || Timestamp(900))?;
    let receipt = store.erase_status(id, &erase)?;
    assert!(matches!(&receipt, ErasureState::Purged { observed: Timestamp(900), .. }));
    assert_eq!(store.observe(ledger_extent)?, admitted, "recovery must fit the exact pre-retirement budget");
    let seq = store.sequence();
    drop(store);
    let reopened = LocalFamily::open(rtdb_embedded::Directory::new(&path), id, &[7; 32], || panic!("already settled"))?;
    assert_eq!(reopened.sequence(), seq);
    assert_eq!(reopened.erase_status(id, &erase)?, receipt);
    drop(reopened);
    fs::remove_dir_all(path)
}

#[test]
fn durable_family_reopens_pending_erase_after_issuer_retirement() -> std::io::Result<()> {
    use std::{fs, io};
    use crate::durable::LocalFamily;
    use family::KeptCopy;

    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let (parent, child) = ([1; 16], [2; 16]);
    let mut store = LocalFamily::create(rtdb_embedded::Directory::new(&path), parent, &[7; 32], || Timestamp(100))?;
    store.transaction(|| Timestamp(100), |state| {
        let mut root = MemoryDatabase::create(parent, [8; 32]);
        apply(&mut root, 1, vec![definition()]);
        apply(&mut root, 2, vec![put(1, "fox", b"subject")]);
        state.families.register_root(&root, None).map_err(io::Error::other)?;
        let branch = state.families.fork(&root, root.head, KeptCopy {
            id: child, token_key: [9; 32],
        }, ForkShare::Branch(None)).map_err(io::Error::other)?;
        assert_eq!(hits(&branch, None).len(), 1);
        apply(&mut root, 4, vec![erase_unit(b"subject")]);
        state.families.begin().map_err(io::Error::other)?.observe(parent, root.head, root.retention.floor)
            .map_err(io::Error::other)?;
        state.families.drop_member(&mut root).map_err(io::Error::other)?;
        assert!(branch.has_pending_progress());
        state.members.insert(child, branch);
        Ok(())
    })?;
    drop(store);
    let store = LocalFamily::open(rtdb_embedded::Directory::new(&path), parent, &[7; 32], || Timestamp(100))?;
    let reopened = store.snapshot()?;
    assert!(reopened.families.descends_from(child, parent));
    assert!(hits(&reopened.members[&child], None).is_empty());
    assert!(!reopened.members[&child].has_pending_progress());
    let settled = reopened.members[&child].cut();
    drop(store);
    let again = LocalFamily::open(rtdb_embedded::Directory::new(&path), parent, &[7; 32], || Timestamp(100))?;
    assert_eq!(again.snapshot()?.members[&child].cut(), settled);
    drop(again);
    fs::remove_dir_all(path)
}

#[test]
fn family_retry_compares_receipts_and_expiry_at_the_last_epoch() {
    use super::family::Families;
    use rtdb_value::retry_identity::RetryIdentity;
    let id = [1; 16];
    let db = MemoryDatabase::create(id, [3; 32]);
    let mut directory = Families::default();
    directory.register_root(&db, None).unwrap();
    let mut members = BTreeMap::from([(id, db)]);
    let principal = [4; 32];
    let visibility = DecisionScope::unrestricted();
    let request = Submit {
        database_id: LogId::of(DatabaseId(id)).bytes(),
        retry_key: RetryIdentity::bounded(Timestamp(100), [5; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], alternative: None, within: None,
        ops: vec![definition()],
    };
    let submit = |directory: &mut Families, members: &mut BTreeMap<_, _>, request: &Submit, time| {
        directory.submit(id, members, request, principal, &visibility, LocalClock::external(Timestamp(time)))
    };
    directory.simulate_remaining_turns(1);
    let mut future = request.clone();
    future.within = Some(rtdb_typed::submit::HistoryWindow::NotBefore(Timestamp(12)));
    assert!(matches!(submit(&mut directory, &mut members, &future, 10).unwrap().0, Err(StampRefusal::WindowPending)));
    assert_eq!(directory.epoch(), u64::MAX - 1);
    let first = submit(&mut directory, &mut members, &request, 11).unwrap().0.unwrap().unticketed().unwrap();
    let head = members[&id].cut();
    assert_eq!(directory.epoch(), u64::MAX);
    let repeated = submit(&mut directory, &mut members, &request, 20).unwrap().0.unwrap().unticketed().unwrap();
    assert_eq!(repeated, first);
    let mut changed = request.clone();
    changed.ops = vec![put(1, "other", b"unit/other")];
    assert!(matches!(submit(&mut directory, &mut members, &changed, 21).unwrap().0, Ok(SubmitOrder::Refused(_))));
    changed.retry_key = perpetual_key(25);
    assert!(submit(&mut directory, &mut members, &changed, 22).is_err());
    for witness in [100, 19] {
        assert!(matches!(submit(&mut directory, &mut members, &request, witness).unwrap().0,
            Ok(SubmitOrder::Refused(Refusal::KeyExpired))));
    }
    assert_eq!(members[&id].cut(), head);
    assert_eq!(directory.epoch(), u64::MAX);
}

#[test]
fn collected_restore_reading_survives_reopen_and_a_branch_birth() {
    let mut db = MemoryDatabase::create([1; 16], [3; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "undone", b"unit/ada")]);
    db.restore(1, Timestamp(4)).unwrap();
    let link = db.undone_by(2).unwrap();
    assert_eq!(link.cap_time, Some(Timestamp(1)));
    db.reclaim(Version(3)).unwrap();
    for bytes in [db.export_full_snapshot_bytes().unwrap(), db.export_snapshot_bytes().unwrap()] {
        let reopened = if bytes.starts_with(b"RTDBTFUL") {
            MemoryDatabase::from_full_snapshot_bytes(db.key, &bytes).unwrap()
        } else {
            MemoryDatabase::from_snapshot_bytes(db.key, &bytes).unwrap()
        };
        assert_eq!(reopened.restore_history().next_back(), Some(link));
        let child = reopened.fork([2; 16], 3, [5; 32], ForkShare::Branch(None)).unwrap();
        assert_eq!(child.inherited_restore(), Some(link));
        assert!(child.restore_history().next().is_none());
    }
}

#[test]
fn copying_and_reopening_rebind_fork_holds_without_rewinding_a_child_clock() {
    use super::family::{Families, KeptCopy};

    let (parent, child) = ([1; 16], [2; 16]);
    let keys = BTreeMap::from([(parent, [8; 32]), (child, [9; 32])]);
    let mut db = MemoryDatabase::create(parent, keys[&parent]);
    apply(&mut db, 1, vec![definition()]);
    let mut directory = Families::default();
    directory.register_root(&db, None).unwrap();
    let mut branch = directory.fork(&db, 1, KeptCopy { id: child, token_key: keys[&child] }, ForkShare::Branch(None)).unwrap();
    apply(&mut db, 3, vec![put(1, "after", b"unit/ada")]);
    directory.begin().unwrap().observe(parent, db.head, db.retained_floor().0).unwrap();
    db.witness_time(Timestamp(100));
    branch.witness_time(Timestamp(200));
    directory.attach_fork(&branch).unwrap();
    let live = BTreeMap::from([(parent, db), (child, branch)]);
    let bytes = directory.export_full_snapshot_bytes(live.values()).unwrap();
    let reopened = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
    let copied = directory.fork_members(live.values()).unwrap();
    for (mut directory, mut members) in [copied, reopened] {
        assert_eq!(members[&child].storage_witness(), Some(Timestamp(200)));
        assert_eq!(members.get_mut(&parent).unwrap().reclaim(Version(2)).unwrap().floor.basis.position(), 1);
        directory.drop_member(members.get_mut(&child).unwrap()).unwrap();
        assert_eq!(members.get_mut(&parent).unwrap().reclaim(Version(2)).unwrap().floor.basis.position(), 2);
    }
}

#[test]
fn family_admission_binds_the_body_before_lending_the_issuer() {
    use family::{Families, transaction::{Admission, Attempt}};
    let id = [1; 16];
    let db = MemoryDatabase::create(id, [3; 32]);
    let mut families = Families::default();
    families.register_root(&db, None).unwrap();
    let mut members = BTreeMap::from([(id, db)]);
    let request = Submit {
        database_id: LogId::of(DatabaseId(id)).bytes(), retry_key: perpetual_key(1),
        fence_lineage: None, blinding: None, guards: vec![], alternative: None, within: None,
        ops: vec![definition()],
    };
    let attempt = || Attempt {
        principal: [4; 32], key: &request.retry_key, clock: LocalClock::external(Timestamp(42)),
    };
    let original = members[&id].cut();
    let epoch = families.epoch();
    for changed in [
        Submit { retry_key: perpetual_key(2), ..request.clone() },
        Submit { database_id: LogId::of(DatabaseId([7; 16])).bytes(), ..request.clone() },
    ] {
        let result = families.transact(id, &mut members, attempt(), Ok::<_, ()>(&changed), |_| -> () {
            panic!("mismatched admission reached the host")
        });
        assert!(result.is_err());
        assert_eq!(members[&id].cut(), original);
        assert_eq!(families.epoch(), epoch);
    }
    let visibility = DecisionScope::unrestricted();
    let (answer, _) = families.transact(id, &mut members, attempt(), Ok::<_, ()>(&request), |admission| {
        let Admission::Fresh(fresh) = admission else { panic!("expected fresh admission") };
        fresh.execute(&visibility).unwrap().unticketed().unwrap()
    }).unwrap();
    let cut = members[&id].cut();
    assert_eq!(cut.system_time, Timestamp(42));
    assert_eq!(families.epoch(), epoch + 1);
    let (again, _) = families.submit(id, &mut members, &request, [4; 32], &visibility, LocalClock::Logical).unwrap();
    assert_eq!(again.unwrap().unticketed().unwrap(), answer);
    assert_eq!(members[&id].cut(), cut);
}

#[test]
fn native_change_admission_binds_stamp_database_and_restore_window() {
    use rtdb_typed::changes::page::InvalidPage;
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let admit = |id, reply: &Changes| db.admit_change_page(
        id, ChangeCursor::Commit(Version(0)), 1, ChangeLimits::default(), reply,
    );
    let mut page = Changes::Page {
        through: db.cut(), cursor: ChangeCursor::Commit(Version(1)),
        groups: Vec::new(), range_completeness: Vec::new(),
    };
    assert_eq!(admit([1; 16], &page), Ok(Some(db.cut())));
    assert_eq!(admit([2; 16], &page), Err(InvalidPage::Window));
    if let Changes::Page { through, .. } = &mut page { through.system_time = Timestamp(17); }
    assert_eq!(admit([1; 16], &page), Err(InvalidPage::Window));
    let future = Changes::Restored { cap: Version(0), at: Version(2), cap_time: None };
    assert_eq!(admit([1; 16], &future), Err(InvalidPage::Window));
}

#[test]
fn collected_restore_intervals_survive_two_births_but_stop_at_a_filtered_birth() {
    use rtdb_history::{basis::Selection, fork_scope::ForkScopeFilter};
    use rtdb_value::place::Selector;

    let mut db = MemoryDatabase::create([1; 16], [3; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![put(1, "first", b"unit/ada")]);
    db.restore(1, Timestamp(3)).unwrap();
    apply(&mut db, 4, vec![put(2, "second", b"unit/ada")]);
    db.restore(3, Timestamp(5)).unwrap();
    db.reclaim(Version(5)).unwrap();
    let child = db.fork([2; 16], 5, [4; 32], ForkShare::Branch(None)).unwrap();
    let copy = child.fork([3; 16], 5, [3; 32], ForkShare::Continue).unwrap();
    let reopened = MemoryDatabase::from_full_snapshot_bytes([3; 32], &copy.export_full_snapshot_bytes().unwrap()).unwrap();
    for member in [&db, &child, &copy, &reopened] {
        for (at, marker) in [(2, 3), (4, 5)] {
            assert!(matches!(member.basis_selection(at), Selection::Undone(link) if link.marker.0 == marker));
            assert!(matches!(member.fork_cut(at, Timestamp(0)), family::transition::ForkCut::Undone(link) if link.marker.0 == marker));
        }
        assert!(matches!(member.basis_selection(1), Selection::Retired));
        assert!(matches!(member.basis_selection(5), Selection::Admitted));
        assert!(matches!(member.basis_selection(6), Selection::Ahead));
    }
    let filter = ForkScopeFilter::builder().select(table().table_ref(), Selector::Places([b"one".to_vec()].into())).unwrap().build().unwrap();
    let filtered = db.fork([4; 16], 5, [6; 32], ForkShare::Branch(Some(&filter))).unwrap();
    assert!(filtered.inherited_restore().is_none());
    assert!(matches!(filtered.basis_selection(2), Selection::Retired));
}

#[test]
fn stamps_bind_the_live_retained_line_even_when_a_hold_keeps_undone_frames() {
    let mut db = MemoryDatabase::create([1; 16], [1; 32]);
    let genesis = db.cut();
    assert!(db.admits_stamp(genesis));
    assert!(!db.admits_stamp(TimedCut { system_time: Timestamp(42), ..genesis }));
    apply(&mut db, 1, vec![definition()]);
    let cap = db.cut();
    apply(&mut db, 2, vec![put(2, "row", b"subject")]);
    let undone = db.cut();
    assert!(db.admits_stamp(undone));
    assert!(!db.admits_stamp(TimedCut { basis: Cut::new([2; 16], 2), ..undone }));
    assert!(!db.admits_stamp(TimedCut { system_time: Timestamp(1), ..undone }));
    assert_eq!(db.retained_stamp(3), None);
    let marker = db.restore(1, Timestamp(3)).unwrap();
    assert!(db.history.contains_key(&2));
    assert!(!db.admits_stamp(undone));
    assert!(db.admits_stamp(marker));
    assert!(db.admits_stamp(cap));
    db.reclaim(Version(1)).unwrap();
    assert!(!db.admits_stamp(genesis));
    assert!(db.admits_stamp(cap));
}

#[test]
fn historical_birth_separates_exact_cuts_from_minimums_and_skips_the_parent_root() {
    use rtdb_history::basis::Selection;
    use rtdb_history::fork_scope::ForkScopeFilter;

    let mut parent = MemoryDatabase::create([1; 16], [1; 32]);
    apply(&mut parent, 1, vec![definition()]);
    for at in 2..=19 { apply(&mut parent, at, vec![put(at, "row", b"subject")]); }
    parent.restore(10, Timestamp(20)).unwrap();
    apply(&mut parent, 21, vec![put(21, "next", b"subject")]);
    let filter = ForkScopeFilter::family(table().table_ref(), b"range").unwrap();
    for (id, cut, share) in [
        (2, 9, ForkShare::Branch(None)),
        (3, 10, ForkShare::Branch(None)),
        (4, 10, ForkShare::Branch(Some(&filter))),
        (5, 21, ForkShare::Continue),
    ] {
        let mut branch = parent.fork_with_birth([id; 16], cut, [1; 32], share).unwrap();
        assert_eq!(branch.first_frame_position(), Some(22));
        use super::local_receipt::CutWitness;
        let digest = branch.local_retained_frame(22).unwrap().1;
        assert_eq!(branch.retained_witness(cut), Some(CutWitness::Birth { position: 22, digest }));
        assert_eq!(branch.retained_witness(22), Some(CutWitness::Record { digest }));
        assert_eq!(branch.historical_witness(23), None);
        if cut < 21 {
            assert_eq!(branch.historical_witness(21), None);
            assert_eq!(branch.retained_witness(21), None);
        }
        let birth = TimedCut { basis: Cut::new([id; 16], cut), system_time: Timestamp(cut as i64) };
        assert!(branch.admits_stamp(birth));
        assert!(branch.admits_stamp(branch.cut()));
        assert_eq!(branch.comparison_base(cut), 21);
        assert_eq!(branch.comparison_base(22), 22);
        assert_eq!(branch.inherited_restore().is_some(), matches!(id, 3 | 5));
        assert!(matches!(branch.basis_selection(22), Selection::Admitted));
        for position in [11, 15, 19] {
            assert_eq!(matches!(branch.basis_selection(position), Selection::Undone(link) if link.cap.0 == 10),
                matches!(id, 3 | 5));
            assert_eq!(matches!(branch.floor_selection(position), Selection::Undone(link) if link.marker.0 == 20), id != 4);
            assert!(branch.retained(position).is_err());
        }
        let frames = branch.evidence_retention().frame_positions().collect::<Vec<_>>();
        assert_eq!(frames, [Version(cut), Version(22)]);
        if cut < 21 {
            assert_eq!(branch.retained_stamp(21), None);
            assert!(branch.reclaim(Version(15)).is_err());
            assert!(branch.feed_span(Version(15), None, None, &ScopeFilter::Unrestricted).is_err());
            assert!(branch.feed_span(Version(cut), Some(Version(15)), None, &ScopeFilter::Unrestricted).is_err());
            assert!(matches!(branch.admit_feed_span(crate::memory::FeedOpening::Live { empty_at: None }, ChangeCursor::Commit(Version(cut)), None, 1,
                None, &ScopeFilter::Unrestricted).unwrap(), FeedSpan::Covered(22)));
        }
        apply(&mut branch, 23, vec![put(23, "branch", b"subject")]);
        assert!(branch.retained(23).is_ok());
        let reopened = MemoryDatabase::from_full_snapshot_bytes([1; 32], &branch.export_full_snapshot_bytes().unwrap()).unwrap();
        assert_eq!(reopened.retained_positions().collect::<Vec<_>>(), [cut, 22, 23]);
        assert!(reopened.admits_stamp(birth));
        assert_eq!(reopened.inherited_restore(), branch.inherited_restore());
        assert_eq!(matches!(reopened.floor_selection(15), Selection::Undone(_)), id != 4);
        branch.reclaim(Version(23)).unwrap();
        let compact = MemoryDatabase::from_full_snapshot_bytes([1; 32], &branch.export_full_snapshot_bytes().unwrap()).unwrap();
        assert_eq!(compact.retained_floor(), Version(23));
        assert!(!compact.admits_stamp(birth));
        assert_eq!(matches!(compact.floor_selection(15), Selection::Undone(_)), id != 4);
    }
}

#[test]
fn a_fork_at_a_restore_cap_keeps_its_coordinates_through_journal_and_checkpoint() -> std::io::Result<()> {
    use crate::durable::LocalFamily;
    use family::KeptCopy;
    use std::{fs, io};

    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let (parent, child) = ([1; 16], [2; 16]);
    let mut store = LocalFamily::create(rtdb_embedded::Directory::new(&path), parent, &[7; 32], || Timestamp(100))?;
    store.transaction(|| Timestamp(100), |state| {
        let mut root = MemoryDatabase::create(parent, [8; 32]);
        apply(&mut root, 1, vec![definition()]);
        for at in 2..=12 { apply(&mut root, at, vec![put(at, "row", b"subject")]); }
        root.restore(3, Timestamp(13)).map_err(io::Error::other)?;
        state.families.register_root(&root, None).map_err(io::Error::other)?;
        let branch = state.families.fork(&root, 3, KeptCopy {
            id: child, token_key: [9; 32],
        }, ForkShare::Branch(None)).map_err(io::Error::other)?;
        state.families.attach_fork(&branch).map_err(io::Error::other)?;
        state.members.insert(parent, root);
        state.members.insert(child, branch);
        Ok(())
    })?;
    store.transaction(|| Timestamp(100), |state| {
        // A later restore on the parent cannot enter the child's birth prefix.
        let root = state.members.get_mut(&parent).unwrap();
        let selected = family::transition::FamilyCut { database: parent, position: 2, time: root.retained(2).map_err(io::Error::other)?.time };
        state.families.restore(root, selected, None).map(|_| ()).map_err(io::Error::other)
    })?;
    for checkpoint in [false, true] {
        if checkpoint { store.checkpoint()?; }
        drop(store);
        store = LocalFamily::open(rtdb_embedded::Directory::new(&path), parent, &[7; 32], || Timestamp(100))?;
        let state = store.snapshot()?;
        let branch = &state.members[&child];
        assert_eq!(branch.retained_positions().collect::<Vec<_>>(), [3, 14]);
        assert_eq!(branch.first_frame_position(), Some(14));
        assert_eq!(branch.undone_by(7).unwrap().marker.0, 13);
        assert!(branch.retained(3).is_ok());
        assert!(branch.retained(14).is_ok());
    }
    drop(store);
    fs::remove_dir_all(path)
}

#[test]
fn reopening_rejects_receipts_that_disagree_with_native_history() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let key = rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(1));
    let mut receipt = db.receipts[&key].clone();
    let MemoryReceipt::Comparable { commitment, .. } = &mut receipt else { panic!("expected a receipt") };
    commitment[0] ^= 1;
    db.receipts.insert(key, receipt);
    let bytes = db.export_full_snapshot_bytes().unwrap();
    assert!(MemoryDatabase::from_full_snapshot_bytes([9; 32], &bytes).is_err());
    let bytes = db.export_snapshot_bytes().unwrap();
    assert!(MemoryDatabase::from_snapshot_bytes([9; 32], &bytes).is_err());
}

#[test]
fn local_commit_evidence_binds_database_secret_position_clock_and_kind() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    assert!(db.local_commit(0).is_none());
    apply(&mut db, 1, vec![definition(), put(1, "one", b"u/one")]);
    let first = db.cut();
    let pin = db.local_writer();
    let envelope = db.local_commit(1).unwrap();
    assert_eq!(pin.open(1, &envelope.seal), Some((first.system_time.0, envelope.digest)));
    let mut other = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut other, 1, vec![definition(), put(1, "other", b"u/one")]);
    assert_ne!(other.local_commit(1).unwrap().digest, envelope.digest);
    let bytes = db.export_full_snapshot_bytes().unwrap();
    let reopened = MemoryDatabase::from_full_snapshot_bytes([9; 32], &bytes).unwrap();
    assert_eq!(reopened.local_commit(1).unwrap().seal, envelope.seal);
    let held = reopened.retained_applied_frames()[&Version(1)];
    assert_eq!(held.horizon, None);
    assert_eq!(held.digest, envelope.digest);
    assert_eq!(reopened.recorded_cut(held.head), Some(first));
    assert!(pin.open(2, &envelope.seal).is_none());
    assert!(pin.open_restore(1, &envelope.seal).is_none());
    assert!(MemoryDatabase::create([1; 16], [8; 32]).local_writer().open(1, &envelope.seal).is_none());
    assert!(MemoryDatabase::create([2; 16], [9; 32]).local_writer().open(1, &envelope.seal).is_none());
    for i in [0, 1, 9, 41] {
        let mut changed = envelope.seal.clone();
        changed[i] ^= 1;
        assert!(pin.open(1, &changed).is_none());
    }
    let mut trailing = envelope.seal;
    trailing.push(0);
    assert!(pin.open(1, &trailing).is_none());
    apply(&mut db, 2, vec![put(2, "two", b"u/two")]);
    let marker = db.restore(1, Timestamp(30)).unwrap().basis.position();
    assert!(db.local_commit(2).is_none());
    assert!(!db.retained_applied_frames().contains_key(&Version(2)));
    let rewind = db.local_restore(marker).unwrap();
    assert_eq!(pin.open_restore(marker, &rewind.seal), Some((Some(first.system_time.0), rewind.digest)));
    assert!(pin.open(marker, &rewind.seal).is_none());
    assert_eq!(db.local_commit(marker).unwrap().digest, rewind.digest);
    assert!(db.attest_local_purge(&[0; 16], false).is_none());
}
