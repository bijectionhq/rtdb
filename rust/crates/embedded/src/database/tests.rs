//! One database in a directory.

use std::{collections::BTreeSet, fs, path::Path};

use super::{common::*, test_data::texts};
use crate::{
    Decided, EmbeddedConfig, Standalone, Lifetime, OpenError, SubmitError, WhenAbsent, replica::{InstallError, Page, Position},
};

use rtdb_schema::model::TableName;
use rtdb_submit::submit::{Evidence, Mutation, Submit};
use crate::engine::MAX_IMAGE_LIMIT;
use {rtdb_storage_encoding::coord::Version, rtdb_value::timestamp::Timestamp, rtdb_domain::scope::DecisionScope};

fn decide(database: &mut Standalone, request: &Submit) -> Decided {
    let decided = database.submit(request, PRINCIPAL, &DecisionScope::unrestricted()).unwrap();
    assert!(decided.applied(), "{:?}", decided.outcome);
    assert!(decided.interrupted.is_none(), "{:?}", decided.interrupted);
    decided
}

fn existing(config: EmbeddedConfig) -> EmbeddedConfig { EmbeddedConfig { when_absent: WhenAbsent::Refuse, ..config } }

#[test]
fn a_refused_barrier_reopens_on_the_same_handle() {
    use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
    use bijection_effects::{Entropy, EntropyFailed};
    use crate::decision_log::Refusal;

    struct Draws {
        source: Arc<dyn Entropy>,
        refuse: AtomicBool,
    }
    impl Entropy for Draws {
        fn fill_bytes(&self, out: &mut [u8]) -> Result<(), EntropyFailed> {
            if self.refuse.load(Ordering::Relaxed) { return Err(EntropyFailed); }
            self.source.fill_bytes(out)
        }
    }

    let parent = tempfile::tempdir().unwrap();
    let mut config = config();
    let draws = Arc::new(Draws { source: config.effects.entropy().clone(), refuse: AtomicBool::new(false) });
    config.effects = rtdb_effects::Effects::new(
        config.effects.monotonic().clone(), config.effects.wall().clone(), draws.clone(), config.effects.cpu().cloned(),
    );
    let mut database = Standalone::open_local(parent.path().join("db"), config).unwrap();
    let before = database.tip().unwrap();
    draws.refuse.store(true, Ordering::Relaxed);
    let error = database.resumed().unwrap().local.witness_time(Timestamp(START)).unwrap_err();
    assert!(matches!(error.get_ref().unwrap().downcast_ref::<SubmitError>(), Some(SubmitError::Refused(Refusal::NotSent))));
    assert!(database.stopped());
    draws.refuse.store(false, Ordering::Relaxed);
    database.resume().unwrap();
    assert_eq!(database.tip().unwrap(), before);
    decide(&mut database, &request(1, vec![define(), put(1, "kept")]));
    assert_eq!(texts(&database), ["kept"]);
}

#[test]
fn a_withheld_reply_ends_retries_but_cannot_be_reported_as_not_applied() {
    use super::database_w40_step::{asks_again, failed, replaces_first};
    use crate::session::undelivered;
    use rtdb_client_api::SubmitError as ClientError;

    let withheld = SubmitError::Withheld { held: None, delivery: std::io::ErrorKind::BrokenPipe.into(), interrupted: None };
    assert!(!asks_again(failed(&withheld), true));
    assert!(replaces_first(failed(&withheld), false));
    assert!(matches!(undelivered(withheld), ClientError::Unknown(_)));

    let storage = SubmitError::Storage(std::io::ErrorKind::BrokenPipe.into());
    assert!(asks_again(failed(&storage), true));
    assert!(!replaces_first(failed(&storage), false));
    assert!(matches!(undelivered(storage), ClientError::Unknown(_)));
    assert!(matches!(undelivered(SubmitError::TooLarge), ClientError::NotApplied(_)));

    let rejected = SubmitError::Rejected(rtdb_value::error::Anomaly::from_code(
        rtdb_budget::errors::READ_OVER_MEMORY, "read exceeded memory budget",
    ));
    assert!(!asks_again(failed(&rejected), true));
    assert!(!replaces_first(failed(&rejected), false));
    assert!(replaces_first(failed(&rejected), true));
    let ClientError::NotApplied(anomaly) = undelivered(rejected) else { panic!("expected NotApplied") };
    assert_eq!(anomaly.code, rtdb_budget::errors::READ_OVER_MEMORY);
}

#[test]
fn an_undecided_retry_can_replace_a_doubt_only_after_refusal() {
    use super::database_w40_step::{Failed, Settlement, excludes_append, replaces_first};

    for settlement in [Ok(Settlement::Held), Ok(Settlement::Unknown), Err(())] {
        let excluded = excludes_append::<u8, _>(settlement).unwrap();
        assert!(!replaces_first(Failed::Undecided, excluded));
    }
    let excluded = excludes_append::<u8, ()>(Ok(Settlement::Refused)).unwrap();
    assert!(replaces_first(Failed::Undecided, excluded));
    assert_eq!(excludes_append::<u8, ()>(Ok(Settlement::DeclaredLoss(7))), Err(7));
}

#[test]
fn either_zero_budget_caps_the_image_at_zero() {
    use super::database_w47_step::image_limit;

    assert_eq!(image_limit(usize::MAX, 0), 0);
    assert_eq!(image_limit(0, usize::MAX), 0);
    assert_eq!(image_limit(0, 0), 0);
    assert_eq!(image_limit(1, 1), 1);
}

#[test]
fn an_erase_needs_a_known_position_and_an_inclusive_checkpoint_floor() {
    assert_eq!(super::erase_pending(None, u64::MAX), None);
    assert_eq!(super::erase_pending(Some(7), 6), Some(true));
    assert_eq!(super::erase_pending(Some(7), 7), Some(false));
    assert_eq!(super::erase_pending(Some(7), 8), Some(false));
}

#[test]
fn an_unknown_erase_is_refused_even_at_genesis() {
    use rtdb_value::error::{IncorrectKind, Kind};
    let parent = tempfile::tempdir().unwrap();
    let database = Standalone::open_local(parent.path().join("db"), config()).unwrap();
    let error = database.is_erase_pending(&[7; 16]).unwrap().unwrap_err();
    assert!(matches!(error.kind, Kind::Incorrect(IncorrectKind::Invalid)));
}

#[test]
fn a_reopened_database_has_every_decision_and_its_receipts() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put(1, "a")]));
    let second = request(2, vec![put(2, "b")]);
    let first_time = decide(&mut database, &second).outcome;
    let (cut, tip) = (database.cut().unwrap(), database.tip().unwrap());
    drop(database);

    let mut database = Standalone::open_local(&path, existing(config())).unwrap();
    assert_eq!((database.cut().unwrap(), database.tip().unwrap()), (cut, tip));
    assert_eq!(texts(&database), ["a", "b"]);
    assert_eq!(decide(&mut database, &second).outcome, first_time);
    assert_eq!(database.cut().unwrap(), cut);
    database.checkpoint().unwrap();
    drop(database);

    let mut database = Standalone::open_local(&path, existing(config())).unwrap();
    assert_eq!(database.cut().unwrap(), cut);
    assert_eq!(decide(&mut database, &second).outcome, first_time);
    decide(&mut database, &request(3, vec![put(3, "c")]));
    assert_eq!(texts(&database), ["a", "b", "c"]);
}

#[test]
fn a_key_names_its_database() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open(&path, KEY).unwrap();
    let id = database.cut().unwrap().basis.database_id();
    database.checkpoint().unwrap();
    drop(database);

    assert_eq!(Standalone::open(&path, KEY).unwrap().cut().unwrap().basis.database_id(), id);
    assert!(matches!(Standalone::open(&path, [8; 32]), Err(OpenError::Storage(_))));
    assert_ne!(EmbeddedConfig::of_key([8; 32], rtdb_effects::system::effects()).id, id);
    assert_eq!(EmbeddedConfig::of_key(KEY, rtdb_effects::system::effects()).id, id);
}

#[test]
fn a_database_is_open_once_and_only_its_own_key_opens_it() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    assert!(matches!(Standalone::open_local(&path, existing(config())), Err(OpenError::Absent)));
    assert!(!path.exists());
    let database = Standalone::open_local(&path, config()).unwrap();
    assert!(matches!(Standalone::open_local(&path, config()), Err(OpenError::AlreadyOpen)));
    // An answer that is still being delivered keeps the others out as well.
    let (_, guard) = database.guard_cut().unwrap();
    drop(database);
    assert!(matches!(Standalone::open_local(&path, config()), Err(OpenError::AlreadyOpen)));
    drop(guard);
    assert!(matches!(
        Standalone::open_local(&path, EmbeddedConfig { key: [8; 32].into(), ..config() }), Err(OpenError::Storage(_))
    ));
    assert!(matches!(
        Standalone::open_local(&path, EmbeddedConfig { id: [8; 16], ..config() }), Err(OpenError::Storage(_))
    ));
    assert!(Standalone::open_local(&path, existing(config())).is_ok());
}

#[test]
fn live_replies_exclude_takeover_after_the_session_file_disappears() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    let (cut, first) = database.guard_cut().unwrap();
    fs::remove_file(path.join("session.lock")).unwrap();
    let (_, second) = database.guard_cut().unwrap();
    let reopen = || Standalone::open_local(&path, existing(config()));
    assert!(matches!(reopen(), Err(OpenError::AlreadyOpen)));
    assert_eq!(database.checkpoint().unwrap_err().kind(), std::io::ErrorKind::ResourceBusy);
    drop((database, first));
    assert!(matches!(reopen(), Err(OpenError::AlreadyOpen)));
    drop(second);
    let mut successor = reopen().unwrap();
    assert_eq!(successor.cut().unwrap(), cut);
    successor.checkpoint().unwrap();
}

#[test]
fn a_superseded_writer_withholds_clock_and_maintenance_answers() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut first = Standalone::open_local(&path, config()).unwrap();
    fs::remove_file(path.join("session.lock")).unwrap();
    let second = Standalone::open_local(&path, existing(config())).unwrap();
    assert!(first.checkpoint_due().is_err());
    assert!(first.clock().is_err());
    assert!(first.confirm_clock(Timestamp(START)).is_err());
    assert!(second.checkpoint_due().is_ok());
}

#[test]
fn declared_loss_preserves_coverage_without_deciding_packet_admission() {
    for covered in [true, false] {
        let error = SubmitError::DeclaredLoss(crate::decision_log::DeclaredLoss { covered });
        let SubmitError::DeclaredLoss(loss) = error else { panic!("missing database loss") };
        assert_eq!(loss.covers_positions(), covered);
        assert!(loss.to_string().contains("append outcome undetermined"));
    }
}

#[test]
fn the_evidence_shows_the_newest_version_also_behind_a_stationary_decision() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put(1, "a")]));
    let (shown, frame) = database.evidence().unwrap();
    assert_eq!(shown.version, Version(1));
    assert_eq!(frame.cursor().database().0, ID);
    let position = frame.cursor().through();

    let later = Timestamp(database.cut().unwrap().system_time.0 + 1);
    database.resumed().unwrap().local.witness_time(later).unwrap();
    let tip = database.tip().unwrap();
    assert!(tip.sequence > shown.sequence && tip.version == shown.version && tip.ordinal > 0);
    let (behind, frame) = database.evidence().unwrap();
    assert_eq!((behind, frame.cursor().through()), (shown, position));
    drop(database);

    let database = Standalone::open_local(&path, config()).unwrap();
    let (opened, frame) = database.evidence().unwrap();
    assert_eq!(opened, tip);
    assert!(frame.cursor().through() > position);
}

/// Everything that is in the files below `path`. Empty lock files and 4-byte `RKX2` key-home tombstones hold no key or image.
fn contents(path: &Path) -> BTreeSet<Vec<u8>> {
    let mut found = BTreeSet::new();
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() { found.extend(contents(&path)); } else { found.insert(fs::read(path).unwrap()); }
    }
    found.remove(&Vec::new());
    found.remove(b"RKX2".as_slice());
    found
}

#[test]
fn checkpoint_and_tail_restore_the_same_transaction_head() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put(1, "first")]));
    database.checkpoint().unwrap();
    let tail = request(2, vec![put(2, "second")]);
    decide(&mut database, &tail);
    let before = database.snapshot().unwrap();
    drop(database);

    let mut database = Standalone::open_local(&path, existing(config())).unwrap();
    decide(&mut database, &tail);
    let after = database.snapshot().unwrap();
    assert_eq!(before.cut(), after.cut());
    assert_eq!(before.commits, after.commits);
    assert_eq!(before.head().meta.index().table_versions(), after.head().meta.index().table_versions());
    assert_eq!(texts(&database), ["first", "second"]);
}

#[test]
fn an_erase_reports_purged_and_retires_its_old_images() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put(1, "kept"), put_of(2, "a secret", b"unit/ada")]));
    database.checkpoint().unwrap();
    decide(&mut database, &request(2, vec![put_of(3, "another secret", b"unit/ada")]));
    let images = path.join("images");
    let before = contents(&images);
    assert!(!before.is_empty());

    let Ok(Evidence::Applied { erasures, .. }) = decide(&mut database, &request(3, vec![erase(b"unit/ada")])).outcome else {
        panic!("applied");
    };
    assert_eq!(texts(&database), ["kept"]);
    assert!(!database.is_erase_pending(&erasures[0]).unwrap().unwrap());
    let snapshot = database.snapshot().unwrap();
    let image = crate::checkpoint::Image::capture(&snapshot, database.tip().unwrap()).unwrap();
    let bytes = crate::local::encode(&image).unwrap();
    assert!(!bytes.windows(6).any(|window| window == b"secret"));
    assert!(contents(&images).is_disjoint(&before));
    drop(database);

    let database = Standalone::open_local(&path, existing(config())).unwrap();
    assert!(contents(&images).is_disjoint(&before));
    assert_eq!(texts(&database), ["kept"]);
    assert!(!database.is_erase_pending(&erasures[0]).unwrap().unwrap());
}

#[test]
fn an_erased_unit_stays_closed_and_its_rows_stay_hidden_across_checkpoints_and_openings() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put(1, "kept"), put_of(2, "a secret", b"unit/ada")]));
    decide(&mut database, &request(2, vec![erase(b"unit/ada")]));
    for retry in [3, 5] {
        let again = request(retry, vec![put_of(4, "again", b"unit/ada")]);
        let refused = database.submit(&again, PRINCIPAL, &DecisionScope::unrestricted()).unwrap().outcome;
        assert!(matches!(refused, Ok(Evidence::Unrecorded(rtdb_submit::submit::Refusal::Erased { .. }))), "{refused:?}");
        decide(&mut database, &request(retry + 1, vec![put(1, "kept")]));
        database.checkpoint().unwrap();
        drop(database);
        database = Standalone::open_local(&path, existing(config())).unwrap();
        assert_eq!(texts(&database), ["kept"]);
    }
}

/// Until the floor reaches an erase, the feed and the retained cuts below it name its rows. So an image keeps their keys and
/// nothing else of them. Then the keys go from the rows and from each index entry, but not those of another row at the place.
#[test]
fn an_image_keeps_the_key_of_an_erased_row_until_the_floor_reaches_the_erase() {
    use crate::{checkpoint::Image, local::encode};

    let parent = tempfile::tempdir().unwrap();
    let mut database = Standalone::open_local(parent.path().join("db"), config()).unwrap();
    let mut secret = put_of(2, "a secret", b"unit/ada");
    let Mutation::Put { row, .. } = &mut secret else { panic!("a put") };
    row.key.suffix = b"the key of ada".to_vec();
    let submit = |database: &mut Standalone, request: &Submit, now: i64| {
        let local = &mut database.resumed().unwrap().local;
        assert!(matches!(local.submit_witnessed(request, PRINCIPAL, &DecisionScope::unrestricted(), Timestamp(now)).unwrap().outcome, Ok(Evidence::Applied { .. })));
    };
    let holds = |database: &Standalone, text: &[u8]| {
        let image = encode(&Image::capture(&database.snapshot().unwrap(), database.tip().unwrap()).unwrap()).unwrap();
        image.windows(text.len()).any(|window| window == text)
    };
    let mut other = put_of(3, "no secret", b"unit/bob");
    let Mutation::Put { row, .. } = &mut other else { panic!("a put") };
    row.key.suffix = b"the key of bob".to_vec();
    submit(&mut database, &request(1, vec![define(), other, secret]), START);
    assert!(holds(&database, b"a secret") && holds(&database, b"the key of ada"));
    submit(&mut database, &request(2, vec![erase(b"unit/ada")]), START + 1_000);
    let local = &mut database.resumed().unwrap().local;
    assert!(local.checkpoint_due().unwrap());
    local.checkpoint().unwrap();
    assert!(!holds(&database, b"a secret") && holds(&database, b"the key of ada"));
    assert!(database.checkpoint_due().unwrap());
    database.checkpoint().unwrap();
    assert!(!holds(&database, b"the key of ada") && !database.checkpoint_due().unwrap());
    assert!(holds(&database, b"no secret") && holds(&database, b"the key of bob"));
    drop(database);
    let database = Standalone::open_local(parent.path().join("db"), config()).unwrap();
    assert!(!holds(&database, b"the key of ada") && holds(&database, b"the key of bob"));
}

#[test]
fn an_erase_waits_for_an_answer_that_is_still_being_delivered_and_then_ends() {
    let parent = tempfile::tempdir().unwrap();
    let mut database = Standalone::open_local(parent.path().join("db"), config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put_of(1, "a secret", b"unit/ada")]));
    let (_, guard) = database.guard_cut().unwrap();
    let decided = database.submit(&request(2, vec![erase(b"unit/ada")]), PRINCIPAL, &DecisionScope::unrestricted()).unwrap();
    assert_eq!(decided.interrupted.map(|error| error.kind()), Some(std::io::ErrorKind::ResourceBusy));
    let Ok(Evidence::Applied { erasures, .. }) = decided.outcome else { panic!("applied") };
    assert!(database.is_erase_pending(&erasures[0]).unwrap().unwrap());
    drop(guard);
    decide(&mut database, &request(3, vec![put(2, "next")]));
    assert!(!database.is_erase_pending(&erasures[0]).unwrap().unwrap());
}

#[test]
fn a_clock_that_jumps_by_more_than_a_day_ends_no_lifetime_until_it_is_confirmed() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
    decide(&mut database, &request(1, vec![
        define(), put_until(1, "short", START + HOUR), put_of(2, "a secret", b"unit/ada"),
    ]));

    dial.set(START + 2 * DAY);
    let Lifetime::HeldBack(reading) = database.sweep().unwrap() else { panic!("the sweep believed the clock") };
    assert_eq!(reading.withheld, Some(Timestamp(START + 2 * DAY)));
    assert!(reading.now < Timestamp(START + HOUR));
    decide(&mut database, &request(2, vec![put(3, "meanwhile")]));
    assert!(database.cut().unwrap().system_time < Timestamp(START + HOUR));

    let Ok(Evidence::Applied { erasures, .. }) = decide(&mut database, &request(3, vec![erase(b"unit/ada")])).outcome else {
        panic!("applied");
    };
    assert!(!database.is_erase_pending(&erasures[0]).unwrap().unwrap());
    assert_eq!(texts(&database), ["short", "meanwhile"]);

    assert!(!database.confirm_clock(Timestamp(START + 2 * DAY + HOUR)).unwrap());
    assert!(matches!(database.sweep().unwrap(), Lifetime::HeldBack(_)));
    assert!(database.confirm_clock(Timestamp(START + 2 * DAY + MINUTE)).unwrap());
    let Lifetime::Done(Ok(swept)) = database.sweep().unwrap() else { panic!("the clock is confirmed") };
    assert!(swept.cut.is_some());
    assert_eq!(texts(&database), ["meanwhile"]);
}

fn position(at: u8) -> Position { Position { cut: vec![at; 24], cursor: vec![at, at] } }

#[test]
fn a_page_and_the_position_behind_it_are_one_decision() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    assert_eq!(wait(database.position()).unwrap(), None);
    let page = |tag: u8, after: Option<u8>, ops| Page {
        after: after.map(position), position: position(tag), rows: request(tag, ops),
    };
    assert!(wait(database.install_page(page(1, None, vec![define(), put(1, "a")]), PRINCIPAL)).unwrap().applied());
    assert_eq!(database.cut().unwrap().basis.version(), Version(1));
    assert_eq!(wait(database.position()).unwrap(), Some(position(1)));

    let elsewhere = wait(database.install_page(page(3, Some(2), vec![put(3, "c")]), PRINCIPAL));
    assert!(matches!(elsewhere, Err(InstallError::Elsewhere { position: Some(found) }) if found == position(1)));
    let unknown = Mutation::Put { table: TableName::new("app", "nothing").unwrap(), row: row(3, "c") };
    assert!(!wait(database.install_page(page(2, Some(1), vec![put(2, "b"), unknown]), PRINCIPAL)).unwrap().applied());
    assert_eq!(wait(database.position()).unwrap(), Some(position(1)));
    assert_eq!(texts(&database), ["a"]);

    // A page without changes still moves the position.
    assert!(wait(database.install_page(page(4, Some(1), vec![]), PRINCIPAL)).unwrap().applied());
    drop(database);
    let mut database = Standalone::open_local(&path, existing(config())).unwrap();
    assert_eq!(wait(database.position()).unwrap(), Some(position(4)));

    let reserved = Mutation::DropTable { table: TableName::new("sys", "replica_position").unwrap(), permit: [1; 32] };
    let direct = database.submit(&request(5, vec![reserved.clone()]), PRINCIPAL, &DecisionScope::unrestricted());
    assert!(matches!(direct, Err(SubmitError::Reserved)));
    let inside = wait(database.install_page(page(5, Some(4), vec![reserved]), PRINCIPAL));
    assert!(matches!(inside, Err(InstallError::Submit(rtdb_client_api::SubmitError::NotApplied(_)))));
}

#[test]
fn ordinary_writes_bound_the_image_and_recovery_and_checkpoint_remeasure_it() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    let sizes = |database: &Standalone| {
        let local = &database.running().unwrap().local;
        let image = crate::checkpoint::Image::capture(&local.snapshot().unwrap(), local.tip().unwrap()).unwrap();
        (crate::local::encode(&image).unwrap().len() as u64, local.image_bound().unwrap())
    };
    let (birth, bound) = sizes(&database);
    assert_eq!(birth, bound);
    decide(&mut database, &request(1, vec![define(), put_of(1, "first", b"one")]));
    let mut incremental = 0;
    for tag in 2..12 {
        let mut op = put_of(tag, &"x".repeat(251 * tag as usize), b"one");
        if tag == 8 && let Mutation::Put { row, .. } = &mut op { row.columns.clear(); }
        decide(&mut database, &request(tag, vec![op]));
        let (actual, upper) = sizes(&database);
        assert!(actual <= upper, "{tag}: {actual} > {upper}");
        if actual < upper { incremental += 1; }
    }
    assert!(incremental >= 8);
    drop(database);
    let mut database = Standalone::open_local(&path, existing(config())).unwrap();
    let (actual, upper) = sizes(&database);
    assert_eq!(actual, upper);
    decide(&mut database, &request(12, vec![put_of(12, "tail", b"one")]));
    let (actual, upper) = sizes(&database);
    assert!(actual < upper);
    database.raise_floor(Version(5)).unwrap().unwrap();
    database.checkpoint().unwrap();
    let (actual, upper) = sizes(&database);
    assert_eq!(actual, upper);
    decide(&mut database, &request(13, vec![erase(b"one")]));
    let (actual, upper) = sizes(&database);
    assert!(actual <= upper);
}

#[test]
fn struct_columns_bound_the_image_incrementally() {
    use std::collections::BTreeMap;
    use rtdb_schema::model::{ColumnDef, ColumnType, FieldType, PrimaryKey, TableDef, Value};
    use rtdb_submit::submit::{PutRow, Term};

    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let mut database = Standalone::open_local(&path, config()).unwrap();
    let sizes = |database: &Standalone| {
        let local = &database.running().unwrap().local;
        let image = crate::checkpoint::Image::capture(&local.snapshot().unwrap(), local.tip().unwrap()).unwrap();
        (crate::local::encode(&image).unwrap().len() as u64, local.image_bound().unwrap())
    };
    let inner_ty = ColumnType::Struct(vec![
        FieldType { name: "label".into(), ty: ColumnType::Utf8, nullable: false },
        FieldType { name: "score".into(), ty: ColumnType::Int64, nullable: false },
    ]);
    let outer_ty = ColumnType::Struct(vec![
        FieldType { name: "inner".into(), ty: inner_ty.clone(), nullable: true },
        FieldType { name: "note".into(), ty: ColumnType::Utf8, nullable: true },
    ]);
    let def = Mutation::Define(TableDef {
        table: table(),
        columns: vec![
            ColumnDef { name: "meta".into(), ty: outer_ty, nullable: true, backfill: None },
            ColumnDef { name: "items".into(), ty: ColumnType::List(Box::new(inner_ty)), nullable: true, backfill: None },
        ],
        indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    });
    let make_put = |tag: u8, with_struct: bool, payload_len: usize| {
        let mut columns = BTreeMap::new();
        if with_struct {
            let inner = Value::Struct(BTreeMap::from([
                ("label".into(), Value::Utf8("x".repeat(payload_len))),
                ("score".into(), Value::Int64(tag as i64)),
            ]));
            columns.insert("meta".into(), Term::Value(Value::Struct(BTreeMap::from([
                ("inner".into(), inner.clone()),
                ("note".into(), Value::Utf8(format!("n-{tag}"))),
            ]))));
            columns.insert("items".into(), Term::Value(Value::List(vec![inner])));
        }
        Mutation::Put {
            table: table(),
            row: PutRow {
                key: PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: vec![tag] },
                columns,
                units: Default::default(),
                valid_from: None,
                valid_to: None,
                expires: None,
            },
        }
    };
    decide(&mut database, &request(1, vec![def, make_put(1, true, 16)]));
    let mut incremental = 0;
    for tag in 2..12 {
        let with_struct = tag != 5 && tag != 8;
        decide(&mut database, &request(tag, vec![make_put(tag, with_struct, 128 * tag as usize)]));
        let (actual, upper) = sizes(&database);
        assert!(actual <= upper, "{tag}: {actual} > {upper}");
        if actual < upper { incremental += 1; }
    }
    assert!(incremental >= 8, "expected incremental ImageBound for Struct columns, got {incremental}");
}

#[test]
fn a_conservative_overrun_measures_the_successor_and_rejects_only_above_the_limit() {
    use crate::engine::{Decision, inline};
    use rtdb_frame_evidence::frame_header::DecisionKind;

    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let scope = DecisionScope::unrestricted();
    let now = Timestamp(START);
    let more = request(3, vec![put(3, "three")]);
    let exact = {
        let mut database = Standalone::open_local(&path, config()).unwrap();
        let local = &mut database.resumed().unwrap().local;
        for seed in [request(1, vec![define(), put(1, "one")]), request(2, vec![put(2, "two")])] {
            local.submit_witnessed(&seed, PRINCIPAL, &scope, now).unwrap();
        }
        drop(database);
        let database = Standalone::open_local(&path, existing(config())).unwrap();
        let local = &database.running().unwrap().local;
        let db = local.snapshot().unwrap();
        let Decision::Append { next, .. } = inline(db.prepare(&more, PRINCIPAL, &scope, now)).unwrap() else { panic!("append") };
        let tip = local.tip().unwrap().after(DecisionKind::Submit, next.cut().basis.version()).unwrap();
        crate::local::encode(&crate::checkpoint::Image::capture(&next, tip).unwrap()).unwrap().len()
    };
    for limit in [exact - 1, exact] {
        let mut database = Standalone::open_local(&path, existing(EmbeddedConfig { image_limit: limit, ..config() })).unwrap();
        let local = &mut database.resumed().unwrap().local;
        let before = (local.tip().unwrap(), local.image_bound());
        let result = local.submit(&more, PRINCIPAL, &scope, now);
        if limit == exact {
            assert!(matches!(result.unwrap().outcome, Ok(Evidence::Applied { .. })));
            assert_eq!(local.image_bound(), Some(exact as u64));
        } else {
            assert!(matches!(result, Err(SubmitError::TooLarge)));
            assert_eq!((local.tip().unwrap(), local.image_bound()), before);
        }
    }
}

#[test]
fn a_database_at_its_limit_refuses_to_grow_and_goes_on() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let limit = MAX_IMAGE_LIMIT + 1;
    assert!(matches!(
        Standalone::open_local(&path, EmbeddedConfig { image_limit: limit, ..config() }),
        Err(OpenError::ImageLimit { asked }) if asked == limit
    ));
    assert!(!path.exists());
    let mut database = Standalone::open_local(&path, config()).unwrap();
    decide(&mut database, &request(1, vec![define(), put(1, "a")]));
    drop(database);

    let mut database = Standalone::open_local(&path, EmbeddedConfig { image_limit: 1, ..config() }).unwrap();
    let cut = database.cut().unwrap();
    let more = request(2, vec![put(2, "b")]);
    let refused = database.submit(&more, PRINCIPAL, &DecisionScope::unrestricted());
    assert!(matches!(refused, Err(SubmitError::TooLarge)));
    assert_eq!(database.cut().unwrap(), cut);
    let delete = Mutation::Delete { table: table(), key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: vec![1] }, units: Default::default() };
    decide(&mut database, &request(3, vec![delete]));
    assert_eq!(texts(&database), [] as [String; 0]);
}

#[test]
fn directory_keeper_uses_the_supplied_timeline_even_when_it_has_no_executor() {
    use bijection_effects::{Monotonic, Pause, Tick};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Clock(std::sync::Arc<dyn Monotonic>, AtomicUsize);
    impl Monotonic for Clock {
        fn now(&self) -> Tick {
            self.1.fetch_add(1, Ordering::Relaxed);
            self.0.now()
        }
        fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.0.sleep_until(deadline) }
        fn yield_now(&self) -> Pause<'_> { self.0.yield_now() }
        fn cooperate(&self) -> Pause<'_> { self.0.cooperate() }
        fn through_suspend(&self) -> Option<std::time::Duration> { self.0.through_suspend() }
    }
    let parent = tempfile::tempdir().unwrap();
    let timeline = std::sync::Arc::new(Clock(rtdb_effects::system::monotonic(), AtomicUsize::new(0)));
    let mut config = EmbeddedConfig::new([1; 16], [2; 32], rtdb_effects::system::effects());
    config.effects = rtdb_effects::Effects::new(
        timeline.clone(), config.effects.wall().clone(), config.effects.entropy().clone(), config.effects.cpu().cloned(),
    );
    let database = Standalone::open_local(parent.path().join("db"), config).unwrap();
    assert!(timeline.1.load(Ordering::Relaxed) > 0);
    drop(database);
}

#[test]
fn keeper_work_outlives_the_runtime_that_created_the_config() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let outer = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let config = outer.block_on(async { EmbeddedConfig::new([1; 16], [2; 32], rtdb_effects::system::effects()) });
    assert!(config.effects.monotonic().parallel());
    drop(outer);
    let mut database = Standalone::open_local(&path, config.clone()).unwrap();
    database.checkpoint().unwrap();
    let cut = database.cut().unwrap();
    drop(database);
    let reopened = Standalone::open_local(&path, config).unwrap();
    assert_eq!(reopened.cut().unwrap(), cut);
}

#[test]
fn with_budget_binds_engine_memory_buffer_pool_and_checkpoint() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("db");
    let configured = 128 << 20;
    let mut database = Standalone::open_local(&path, config().with_budget(configured)).unwrap();
    let snap = database.snapshot().unwrap();
    assert_eq!(snap.memory_limit(), configured);
    assert_eq!(snap.buffers().scan_byte_limit(), configured);
    assert_eq!(snap.read_files_limit(configured), configured);
    database.checkpoint().unwrap();
    let after = database.snapshot().unwrap();
    assert_eq!(after.memory_limit(), configured);
    assert_eq!(after.buffers().scan_byte_limit(), configured);
    drop(database);

    let tight = 8 << 20;
    let database = Standalone::open_local(&path, existing(config().with_budget(tight))).unwrap();
    let snap = database.snapshot().unwrap();
    assert_eq!(snap.memory_limit(), rtdb_format::batch::MAX_LAYOUT_BYTES);
    assert_eq!(snap.buffers().scan_byte_limit(), rtdb_format::batch::MAX_LAYOUT_BYTES);
    assert_eq!(snap.read_files_limit(tight), tight);
}

#[test]
fn pre_append_prepare_anomaly_is_reported_as_not_applied_with_original_code() {
    use crate::session::undelivered;
    use rtdb_client_api::SubmitError as ClientError;
    use rtdb_storage_encoding::coord::{DatabaseId, LogId};

    let parent = tempfile::tempdir().unwrap();
    let mut database = Standalone::open_local(parent.path().join("db"), config()).unwrap();
    let mut foreign = request(1, vec![define()]);
    foreign.database_id = LogId::of(DatabaseId([99; 16])).bytes();
    let error = database.submit(&foreign, PRINCIPAL, &DecisionScope::unrestricted()).unwrap_err();
    assert!(matches!(error, SubmitError::Rejected(_)), "{error:?}");
    let ClientError::NotApplied(anomaly) = undelivered(error) else { panic!("expected NotApplied") };
    assert_eq!(
        anomaly.code,
        rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
    );
}

#[test]
fn sweep_expired_recomputes_next_expiry_past_full_page() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
    let mut ops = vec![define()];
    let total = rtdb_submit::submit::SWEEP_PAGE_SIZE + 6;
    for i in 0..total {
        ops.push(put_until(i as u8, "row", START + MINUTE + i as i64));
    }
    decide(&mut database, &request(1, ops));
    dial.set(START + 2 * MINUTE);

    let Lifetime::Done(Ok(first)) = database.sweep().unwrap() else { panic!("first sweep") };
    assert!(first.cut.is_some());
    assert_eq!(first.next, Some(Timestamp(START + MINUTE + rtdb_submit::submit::SWEEP_PAGE_SIZE as i64)));

    let Lifetime::Done(Ok(second)) = database.sweep().unwrap() else { panic!("second sweep") };
    assert!(second.cut.is_some());
    assert_eq!(second.next, None);
    assert_eq!(texts(&database), Vec::<String>::new());
}

#[test]
fn a_sweep_that_starts_over_names_the_next_expiry_without_the_passed_row() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
    decide(&mut database, &request(1, vec![
        define(), put_until(1, "passed", START + MINUTE), put_until(2, "later", START + HOUR),
    ]));
    dial.set(START + 2 * MINUTE);
    database.resumed().unwrap().local.pass_expiry(Timestamp(START + MINUTE)).unwrap();

    let Lifetime::Done(Ok(passed)) = database.sweep().unwrap() else { panic!("nothing is due behind the passed row") };
    assert!(passed.cut.is_none());
    assert_eq!(passed.next, Some(Timestamp(START + HOUR)));

    let Lifetime::Done(Ok(again)) = database.sweep().unwrap() else { panic!("the sweep starts over") };
    assert!(again.cut.is_some());
    assert_eq!(again.next, Some(Timestamp(START + HOUR)));
    assert_eq!(texts(&database), ["later"]);
}

#[test]
fn a_sweep_that_starts_over_still_names_a_due_row_before_the_passed_one() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
    decide(&mut database, &request(1, vec![
        define(), put_until(1, "before", START + MINUTE), put_until(2, "passed", START + MINUTE + 1),
        put_until(3, "later", START + HOUR),
    ]));
    dial.set(START + 2 * MINUTE);
    database.resumed().unwrap().local.pass_expiry(Timestamp(START + MINUTE + 1)).unwrap();

    let Lifetime::Done(Ok(passed)) = database.sweep().unwrap() else { panic!("nothing is due behind the passed row") };
    assert!(passed.cut.is_none());
    assert_eq!(passed.next, Some(Timestamp(START + MINUTE)));
}

/// (Unrun.)
#[test]
fn a_sweep_that_ends_the_last_due_row_behind_the_passed_one_starts_over() {
    for before in [None, Some(Timestamp(START + MINUTE))] {
        let parent = tempfile::tempdir().unwrap();
        let dial = Dial::at(START);
        let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
        let mut ops = vec![define(), put_until(2, "passed", START + MINUTE + 1), put_until(3, "behind", START + MINUTE + 2)];
        if let Some(at) = before { ops.push(put_until(1, "before", at.0)); }
        decide(&mut database, &request(1, ops));
        dial.set(START + 2 * MINUTE);
        database.resumed().unwrap().local.pass_expiry(Timestamp(START + MINUTE + 1)).unwrap();

        let Lifetime::Done(Ok(behind)) = database.sweep().unwrap() else { panic!("the row behind the passed one is due") };
        assert!(behind.cut.is_some());
        assert_eq!(behind.next, before, "the passed row asks for no sweep of its own");

        let Lifetime::Done(Ok(again)) = database.sweep().unwrap() else { panic!("the sweep starts over") };
        assert!(again.cut.is_some(), "the next sweep tries the passed row again");
        assert_eq!(again.next, None);
    }
}

/// (Unrun.)
#[test]
fn passing_the_last_due_row_names_an_earlier_row_that_no_sweep_tried_and_no_passed_one() {
    let (first, second, now) = (Timestamp(START + MINUTE + 1), Timestamp(START + MINUTE + 2), Timestamp(START + 2 * MINUTE));
    for (before, later) in [
        (None, None), (None, Some(Timestamp(START + HOUR))),
        (Some(Timestamp(START + MINUTE)), None), (Some(Timestamp(START + MINUTE)), Some(Timestamp(START + HOUR))),
    ] {
        let parent = tempfile::tempdir().unwrap();
        let dial = Dial::at(START);
        let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
        let mut ops = vec![define(), put_until(2, "first", first.0), put_until(3, "second", second.0)];
        if let Some(at) = later { ops.push(put_until(4, "later", at.0)); }
        decide(&mut database, &request(1, ops));

        let local = &mut database.resumed().unwrap().local;
        assert_eq!(local.next_after_passing(first, now).unwrap(), Some(second), "the second row is due behind the first");
        if let Some(at) = before { decide(&mut database, &request(2, vec![put_until(1, "before", at.0)])); }
        let local = &mut database.resumed().unwrap().local;
        assert_eq!(local.next_after_passing(second, now).unwrap(), before.or(later), "no passed row asks for a sweep");

        dial.set(now.0);
        let Lifetime::Done(Ok(again)) = database.sweep().unwrap() else { panic!("the sweep starts over") };
        assert!(again.cut.is_some(), "the next sweep begins with the first due row");
        assert_eq!(again.next, later);
    }
}

/// (Unrun.)
#[test]
fn a_sweep_that_starts_over_finds_the_next_expiry_behind_a_full_page_of_passed_rows() {
    let parent = tempfile::tempdir().unwrap();
    let dial = Dial::at(START);
    let mut database = Standalone::open_local(parent.path().join("db"), at(&dial)).unwrap();
    let page = rtdb_submit::submit::SWEEP_PAGE_SIZE as i64;
    let mut ops = vec![define(), put_until(page as u8, "later", START + HOUR)];
    ops.extend((0..page).map(|i| put_until(i as u8, "passed", START + MINUTE + i)));
    decide(&mut database, &request(1, ops));

    let local = &mut database.resumed().unwrap().local;
    for i in 0..page - 1 { local.pass_expiry(Timestamp(START + MINUTE + i)).unwrap(); }
    let next = local.next_after_passing(Timestamp(START + MINUTE + page - 1), Timestamp(START + 2 * MINUTE)).unwrap();
    assert_eq!(next, Some(Timestamp(START + HOUR)));
}

#[test]
fn a_log_that_reaches_its_byte_limit_is_compacted_by_the_next_write() {
    let parent = tempfile::tempdir().unwrap();
    let mut database = Standalone::open_local(parent.path().join("db"), config()).unwrap();
    decide(&mut database, &request(1, vec![define()]));
    let mut compacted = 0;
    for tag in 2..=200 {
        let due = database.checkpoint_due().unwrap();
        decide(&mut database, &request(tag, vec![put_of(1, &format!("{tag}{}", "x".repeat(400_000)), b"one")]));
        if due { compacted += 1; }
    }
    assert!(compacted >= 1);
}
