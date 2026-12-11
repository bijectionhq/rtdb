use super::*;

/// At N = 2 a scoped transaction is refused definitely before any shard decides it: its receipt is
/// projected by counting the `rtdb$batches` rows that write a label the scope reads up to its cut, which at N > 1 are
/// every shard's, so it is never inside one place, and §6, which reads rows rather than batches, does not count them
/// across streams. Nothing reaches home's log, and the shards go on writing.
#[tokio::test]
async fn a_database_of_two_shards_refuses_a_scoped_transaction_definitely_and_appends_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "row")).await.unwrap();
    ShardPlane::default().start(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let log = writer.segment_log().clone();
    let before = log.head().await.unwrap();
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);
    let labels = || rtdb_value::labels::LabelScope { read: BTreeSet::new(), write: BTreeSet::new() };

    let scoped = pipeline.transact_scoped(put(2, 2, "scoped"), labels(), [7; 32], rtdb_value::labels::ReaderScope::scoped(labels()).for_decision()).await.unwrap_err();
    assert_eq!(scoped.code.name, crate::SHARD_UNSUPPORTED, "{scoped:?}");

    assert_eq!(log.head().await.unwrap(), before);

    // A restricted decision reaches the shard writer (SHARD-v2 §4): the table is ungoverned, so nothing it reads is hidden.
    let mut guarded = put(3, 3, "restricted decision");
    guarded.guards.push(rtdb_tx::transact::Guard::Version {
        table: rtdb_value::id::TableRef::new("public", "notes"),
        id: rtdb_value::id::EntityId::Integer(3),
        valid_at: None,
        expect: rtdb_tx::transact::Version::Absent,
    });
    pipeline.transact_admitted(guarded, rtdb_value::labels::ReaderScope::PublicOnly.for_decision()).await.unwrap();

    let unscoped = pipeline.transact(put(4, 4, "unscoped")).await.unwrap();
    assert!(unscoped.basis.position() > 0, "the refusal left the shards writing");
}

/// SHARD-v2 R62 (unrun; the fixture times are guesses): a cursor pin on a database of shards is ordered by the writer and held by home on
/// every owner, with the same enrollment, acknowledgement and refusal rules as at N = 1, and a consumer near its lapse enrolls again at its
/// current cursor without the floor ever moving down or a gap opening.
#[tokio::test]
async fn a_cursor_pin_on_a_sharded_database_is_held_by_home_and_re_enrolled_before_its_lapse() {
    use rtdb_history::history_pin::CursorPinCommand::{Acknowledge, Enroll};
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut positions = Vec::new();
    for key in 1..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        positions.push(Version(writer.apply_transaction(&put(key, i64::from(key), "held")).await.unwrap().basis.position()));
    }
    let [first, second, third] = [positions[0], positions[1], positions[2]];
    ShardPlane::default().start(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let floor = |writer: &WriterCore| writer.sharded().unwrap().home().cursor_floor();

    let grant = writer.forks().update_cursor_pin("feed".into(), Enroll { after: first }).await.expect("a sharded database enrolls a cursor pin");
    assert_eq!(floor(&writer), Some(first), "home holds the enrolled cut on every owner");
    let ack = Acknowledge { enrollment: grant.enrollment, after: second };
    writer.forks().update_cursor_pin("feed".into(), ack).await.unwrap();
    writer.forks().update_cursor_pin("feed".into(), ack).await.unwrap();
    assert_eq!(floor(&writer), Some(second), "an acknowledgement moves the hold up, and a repeat changes nothing");

    // Near the lapse the consumer enrolls again at its current cursor: a new hold that supersedes the old.
    cell.at(grant.window.warn_at.0 + 1);
    let lower = writer.forks().update_cursor_pin("feed".into(), Enroll { after: first }).await;
    assert!(lower.is_err(), "a re-enrollment below the held cut would move the floor down");
    assert_eq!(floor(&writer), Some(second));
    let renewed = writer.forks().update_cursor_pin("feed".into(), Enroll { after: second }).await.unwrap();
    assert!(renewed.enrollment > grant.enrollment && renewed.window.expires >= grant.window.expires);
    assert_eq!(floor(&writer), Some(second), "the floor did not move and no gap opened");
    assert!(writer.forks().update_cursor_pin("feed".into(), ack).await.is_err(), "the old enrollment is superseded, its deadline never extended");
    let moved = writer.forks().update_cursor_pin("feed".into(), Acknowledge { enrollment: renewed.enrollment, after: third }).await.unwrap();
    assert_eq!((moved.enrollment, moved.window), (renewed.enrollment, renewed.window));
    assert_eq!(floor(&writer), Some(third));

    // Past the new hold's fixed deadline it holds nothing, and acknowledging it is refused.
    cell.at(renewed.window.expires.0 + 1_000_000);
    assert!(writer.forks().update_cursor_pin("feed".into(), Acknowledge { enrollment: renewed.enrollment, after: third }).await.is_err());
}
