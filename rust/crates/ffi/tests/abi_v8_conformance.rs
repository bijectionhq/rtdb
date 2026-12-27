//! What `include/rtdb.h` promises, asked through the table as a C caller asks it.

mod common;

use std::sync::Arc;
use arrow_array::{Array, ffi::FFI_ArrowArray};
use arrow_schema::{Schema, ffi::FFI_ArrowSchema};
use common::*;
use prost::Message;
use rtdb_ffi::{RtdbAbi, rtdb_abi_v8};
use rtdb_typed_model::query::Shape;

const SLOTS: usize = 35;

#[test]
fn the_table_says_its_major_and_size_and_has_every_slot() {
    let table = rtdb_abi_v8();
    assert_eq!(table, rtdb_abi_v8());
    assert_eq!((abi().major, abi().size), (8, size_of::<RtdbAbi>()));
    assert_eq!((std::mem::offset_of!(RtdbAbi, major), std::mem::offset_of!(RtdbAbi, size)), (0, size_of::<usize>()));
    let head = std::mem::offset_of!(RtdbAbi, retain);
    assert_eq!(size_of::<RtdbAbi>(), head + SLOTS * size_of::<usize>());
    let slots = unsafe { std::slice::from_raw_parts(table.cast::<u8>().add(head).cast::<usize>(), SLOTS) };
    assert!(slots.iter().all(|slot| *slot != 0));
}

/// The names of the header's table, in order, are those of the Rust table.
#[test]
fn the_header_declares_the_same_slots_in_the_same_order() {
    let header = include_str!("../include/rtdb.h");
    let source = include_str!("../src/lib.rs");
    let declared: Vec<&str> = header.lines().filter_map(|line| line.split_once("int32_t (*")).filter(|(before, _)| before.contains("*/"))
        .map(|(_, rest)| rest.split_once(')').unwrap().0).collect();
    let body = source.split_once("pub struct RtdbAbi {").unwrap().1.split_once("\n}").unwrap().0;
    let slots: Vec<&str> = body.lines().filter(|line| line.contains(": unsafe extern \"C\" fn("))
        .map(|line| line.trim().strip_prefix("pub ").unwrap().split_once(':').unwrap().0).collect();
    assert_eq!(slots.len(), SLOTS);
    assert_eq!(declared, slots);
}

#[test]
fn the_library_exports_one_symbol_and_the_header_declares_it() {
    let sources = [
        include_str!("../src/lib.rs"), include_str!("../src/sql.rs"), include_str!("../src/arrow.rs"), include_str!("../src/keystore.rs"),
    ];
    let exported = sources.iter().map(|source| source.matches("no_mangle").count() + source.matches("export_name").count()).sum::<usize>();
    assert_eq!(exported, 1);
    let header = include_str!("../include/rtdb.h");
    let declared: Vec<&str> = header.lines().filter(|line| line.contains("(void);")).collect();
    assert_eq!(declared.len(), 1);
    assert!(declared[0].starts_with("const RtdbAbi *rtdb_abi_v8(void);"), "{declared:?}");
}

#[test]
fn every_generic_slot_refuses_what_is_no_handle() {
    for (handle, code) in [(0, "invalid_handle"), (0xB2 << 56 | 1 << 32, "foreign_handle"), (0xDB << 56 | 1 << 32 | 0xFFFF_FFFF, "stale_handle")] {
        let (mut out, mut slice, mut error) = (5, NOTHING, 0);
        let status = unsafe { (abi().retain)(handle, &mut out, &mut error) };
        refused(status, error, code);
        assert_eq!(out, 0);
        let status = unsafe { (abi().close)(handle, &mut error) };
        refused(status, error, code);
        let status = unsafe { (abi().cancel)(handle, &mut error) };
        refused(status, error, code);
        let status = unsafe { (abi().bytes)(handle, &mut slice, &mut error) };
        refused(status, error, code);
        let status = unsafe { (abi().error_bytes)(handle, &mut slice, &mut error) };
        refused(status, error, code);
        if handle != 0 {
            let status = unsafe { (abi().release)(handle, &mut error) };
            refused(status, error, code);
        }
    }
}

#[test]
fn work_beyond_the_memory_is_refused_before_it_starts_and_the_write_goes_on() {
    let parent = tempfile::tempdir().unwrap();
    let database = open(&parent.path().join("notes"));
    seed(database, &[(1, "one")]);
    let next = write(database, 9);
    // The charge comes before the decoding, so these bytes need not be a message.
    let large = vec![0; MEMORY / 2];
    let mut error = 0;
    let status = unsafe { (abi().write_change)(next, given(&large), &mut error) };
    refused(status, error, "rtdb/memory-budget-exceeded");
    let (status, error) = put(next, "app.notes", &rows(&[(2, "two")], None));
    done(status, error);
    receipt(abi().write_commit, next);
    assert_eq!(read(database), ["one", "two"]);
    release(next);
    release(database);
}

#[test]
fn a_cancel_of_a_directory_and_of_its_write_is_done_and_leaves_them_as_they_were() {
    let parent = tempfile::tempdir().unwrap();
    let database = open(&parent.path().join("notes"));
    seed(database, &[(1, "one")]);
    let next = write(database, 9);
    let (status, error) = put(next, "app.notes", &rows(&[(2, "two")], None));
    done(status, error);
    let mut error = 0;
    for handle in [database, next] { done(unsafe { (abi().cancel)(handle, &mut error) }, error); }
    receipt(abi().write_commit, next);
    assert_eq!(read(database), ["one", "two"]);

    let mut status_bytes = 0;
    done(unsafe { (abi().database_status)(database, &mut status_bytes, &mut error) }, error);
    let status = unsafe { (abi().cancel)(status_bytes, &mut error) };
    refused(status, error, "wrong_handle");
    for handle in [status_bytes, next, database] { release(handle); }
}

#[test]
fn a_directory_keeps_its_rows_from_one_opening_to_the_next() {
    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    let first = open(&directory);
    seed(first, &[(1, "one"), (2, "two")]);
    assert_eq!(read(first), ["one", "two"]);
    close(first);
    release(first);

    let second = open(&directory);
    assert_eq!(read(second), ["one", "two"]);
    let status: wire::DatabaseStatus = {
        let (mut status, mut error) = (0, 0);
        done(unsafe { (abi().database_status)(second, &mut status, &mut error) }, error);
        value(status)
    };
    let cut = status.databases[0].cut.as_ref().unwrap();
    assert_eq!(cut.database_id[..], ID[..]);
    assert!(cut.position > Some(0));
    assert_eq!(status.memory_limit_bytes, MEMORY as u64);
    let report: wire::DriveReport = {
        let request = wire::DriveRequest { checkpoint: true, clock_confirmed_about_micros: None }.encode_to_vec();
        let (mut report, mut error) = (0, 0);
        done(unsafe { (abi().database_drive)(second, given(&request), &mut report, &mut error) }, error);
        value(report)
    };
    assert!(!report.more);
    assert_eq!(read(second), ["one", "two"]);
    // The last handle closes the database too.
    release(second);
    release(open(&directory));
}

#[test]
fn a_directory_is_open_once() {
    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    let database = open(&directory);
    let keys = Arc::<Keys>::default();
    let (status, second, error) = try_open(&config(&directory), &keys, MEMORY);
    assert_eq!(second, 0);
    refused(status, error, "already_open");
    assert_eq!(keys.seen(), [Called::Release], "nothing was asked of the keys");
    close(database);
    let again = open(&directory);
    release(again);
    release(database);
}

#[test]
fn a_keystore_wraps_once_unwraps_later_and_is_released_last() {
    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    let keys = Arc::<Keys>::default();
    let (status, database, error) = try_open(&config(&directory), &keys, MEMORY);
    done(status, error);
    assert_eq!(keys.seen(), [Called::Wrap, Called::Release], "the open lets go of the keystore before it returns");
    assert_eq!(*keys.reentered.lock().unwrap(), Some(REFUSED), "a callback may not call the library");
    release(database);

    let (status, database, error) = try_open(&config(&directory), &keys, MEMORY);
    done(status, error);
    assert_eq!(keys.seen(), [Called::Wrap, Called::Release, Called::Unwrap, Called::Release]);
    let contexts = keys.contexts.lock().unwrap().clone();
    assert_eq!(contexts[0], contexts[1]);
    assert!(contexts[0].ends_with(&ID));
    release(database);

    for (answer, status_wanted, code) in [(1, REFUSED, "keystore_refused"), (3, FAILED, "keystore_failed")] {
        *keys.answer.lock().unwrap() = answer;
        keys.calls.lock().unwrap().clear();
        let (status, none, error) = try_open(&config(&directory), &keys, MEMORY);
        assert_eq!((status, none), (status_wanted, 0));
        assert_eq!(told(status, error).code, code);
        assert_eq!(keys.seen(), [Called::Unwrap, Called::Release]);
    }
    assert_eq!(Arc::strong_count(&keys), 1);
}

#[test]
fn an_open_that_is_refused_still_releases_a_keystore_that_it_took() {
    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    let whole = config(&directory);
    let other = |change: &dyn Fn(&mut wire::OpenConfig)| { let mut config = whole.clone(); change(&mut config); config };
    for (config, memory, code) in [
        (other(&|config| config.directory = "notes".into()), MEMORY, "rtdb.ffi/invalid-argument"),
        (other(&|config| config.database_id = vec![0; 16]), MEMORY, "rtdb.ffi/invalid-argument"),
        (other(&|config| config.host_key = None), MEMORY, "rtdb.ffi/invalid-argument"),
        (other(&|config| config.host_key.as_mut().unwrap().algorithm = 1), MEMORY, "rtdb.ffi/invalid-argument"),
        (other(&|config| config.must_exist = true), MEMORY, "rtdb.ffi/database-absent"),
        (whole.clone(), 0, "rtdb.ffi/invalid-argument"),
    ] {
        let keys = Arc::<Keys>::default();
        let (status, none, error) = try_open(&config, &keys, memory);
        assert_eq!(none, 0);
        refused(status, error, code);
        assert_eq!(keys.seen(), [Called::Release]);
    }
    assert!(!directory.exists());

    let keys = Arc::<Keys>::default();
    let (bytes, mut database, mut error) = (whole.encode_to_vec(), 0, 0);
    let mut callbacks = keys.callbacks();
    callbacks.size -= 1;
    let status = unsafe { (abi().database_open)(given(&bytes), &callbacks, MEMORY, &mut database, &mut error) };
    refused(status, error, "invalid_keystore");
    let status = unsafe { (abi().database_open)(given(&bytes), std::ptr::null(), MEMORY, &mut database, &mut error) };
    refused(status, error, "invalid_keystore");
    assert!(keys.seen().is_empty(), "what the library did not take, it does not release");
    unsafe { callbacks.release.unwrap()(callbacks.ctx) };
}

#[test]
fn a_directory_opens_only_under_its_own_identity_and_with_its_key() {
    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    release(open(&directory));

    let mut other = config(&directory);
    other.database_id = vec![8; 16];
    let (status, _, error) = try_open(&other, &Arc::default(), MEMORY);
    refused(status, error, "rtdb.ffi/invalid-argument");

    std::fs::remove_file(directory.join("rtdb.key")).unwrap();
    let (status, _, error) = try_open(&config(&directory), &Arc::default(), MEMORY);
    failed(status, error, "rtdb.ffi/directory-key");

    let foreign = parent.path().join("foreign");
    std::fs::create_dir(&foreign).unwrap();
    std::fs::write(foreign.join("letter"), "not ours").unwrap();
    let (status, _, error) = try_open(&config(&foreign), &Arc::default(), MEMORY);
    refused(status, error, "rtdb.ffi/invalid-argument");
    assert_eq!(std::fs::read(foreign.join("letter")).unwrap(), b"not ours");
}

#[test]
fn a_write_is_decided_once_and_settled_by_its_request_after_a_reopen() {
    use wire::receipt::Outcome;

    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    let first = open(&directory);
    seed(first, &[(1, "one")]);
    let build = |database, text| {
        let write = write(database, 9);
        let (status, error) = put(write, "app.notes", &rows(&[(3, text)], None));
        done(status, error);
        write
    };
    let sent = build(first, "three");
    let applied = receipt(abi().write_commit, sent);
    assert_eq!(applied.outcome(), Outcome::Applied);
    assert_eq!(receipt(abi().write_commit, sent), applied, "a repeat is answered and not done again");
    let (status, error) = put(sent, "app.notes", &rows(&[(4, "four")], None));
    refused(status, error, "rtdb.ffi/write-sealed");
    close(first);
    release(sent);
    release(first);

    let second = open(&directory);
    let settled = build(second, "three");
    assert_eq!(receipt(abi().commit_settle, settled), applied);
    release(settled);

    let another = build(second, "another text");
    let (mut none, mut error) = (0, 0);
    let status = unsafe { (abi().commit_settle)(another, &mut none, &mut error) };
    assert_eq!((status, none), (REFUSED, 0));
    let reason = told(status, error);
    assert_eq!(reason.code, "rtdb.ffi/write-refused");
    assert!(reason.refusal.unwrap().reason.is_some());
    release(another);

    let never = write(second, 10);
    let (status, error) = put(never, "app.notes", &rows(&[(5, "five")], None));
    done(status, error);
    assert_eq!(receipt(abi().commit_settle, never).outcome(), Outcome::Excluded);
    assert_eq!(read(second), ["one", "three"], "to settle writes nothing");
    assert_eq!(receipt(abi().write_commit, never).outcome(), Outcome::Applied);
    assert_eq!(read(second), ["one", "three", "five"]);
    release(never);
    release(second);
}

#[test]
fn a_refused_change_leaves_the_write_as_it_was() {
    let parent = tempfile::tempdir().unwrap();
    let database = open(&parent.path().join("notes"));
    seed(database, &[(1, "one")]);
    let next = write(database, 9);
    let mut error = 0;
    let status = unsafe { (abi().write_change)(next, given(b"not a change"), &mut error) };
    refused(status, error, "rtdb.ffi/invalid-argument");
    let (status, error) = put(next, "notes", &rows(&[(2, "two")], None));
    refused(status, error, "rtdb.ffi/invalid-argument");
    let lacking = arrow_array::StructArray::from(vec![(
        Arc::new(arrow_schema::Field::new("text", arrow_schema::DataType::Utf8, true)),
        Arc::new(arrow_array::StringArray::from(vec!["no id"])) as arrow_array::ArrayRef,
    )]);
    let (status, error) = put(next, "app.notes", &lacking);
    refused(status, error, "rtdb.ffi/invalid-argument");
    let (status, error) = put(next, "app.notes", &rows(&[(2, "two")], None));
    done(status, error);
    receipt(abi().write_commit, next);
    assert_eq!(read(database), ["one", "two"]);
    release(next);
    release(database);
}

#[test]
fn an_erased_unit_is_gone_for_every_later_read() {
    use rtdb_adapter_api::data::v1 as data;

    let parent = tempfile::tempdir().unwrap();
    let database = open(&parent.path().join("notes"));
    seed(database, &[(1, "one")]);
    let unit = b"a unit that nobody guesses";
    let owned = write(database, 3);
    let (status, error) = put(owned, "app.notes", &rows(&[(2, "a subject's")], Some(unit)));
    done(status, error);
    receipt(abi().write_commit, owned);
    release(owned);
    assert_eq!(read(database).len(), 2);

    let erase = |spared, listed| change(wire::change::Change::Erase(data::EraseUnits {
        units: vec![unit.to_vec().into()], permit_digest: vec![1; 32].into(), spared, generation_units: vec![],
        requested_micros: None, listed,
    }));
    let none = Some(data::erase_units::Spared::NoHold(Default::default()));
    let write = write(database, 4);
    let mut error = 0;
    for lacking in [erase(None, Some(1)), erase(none.clone(), None)] {
        let status = unsafe { (abi().write_change)(write, given(&lacking), &mut error) };
        refused(status, error, "rtdb.ffi/invalid-argument");
    }
    let whole = erase(none, Some(1));
    done(unsafe { (abi().write_change)(write, given(&whole), &mut error) }, error);
    let erased = receipt(abi().write_commit, write);
    assert_eq!(erased.erasures.len(), 1);
    assert_eq!(erased.erasures[0].len(), 16);
    assert_eq!(read(database), ["one"]);
    release(write);
    release(database);
}

#[test]
fn a_cursor_gives_its_schema_first_pages_at_one_cut_and_ends() {
    let parent = tempfile::tempdir().unwrap();
    let database = open(&parent.path().join("notes"));
    seed(database, &[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]);
    let cursor = query(database, &notes(2));
    let later = write(database, 9);
    let (status, error) = put(later, "app.notes", &rows(&[(6, "f")], None));
    done(status, error);
    receipt(abi().write_commit, later);
    release(later);

    let (mut schema, mut error) = (FFI_ArrowSchema::empty(), 0);
    done(unsafe { (abi().cursor_schema)(cursor, &mut schema, &mut error) }, error);
    let declared = Schema::try_from(&schema).unwrap();
    assert!(declared.metadata().contains_key("rtdb.position"));
    let (mut found, mut batches) = (Vec::new(), 0);
    while let Some((rows, schema)) = next(cursor) {
        assert_eq!(schema, declared);
        assert!(rows.len() <= 2);
        found.extend(texts(&rows));
        batches += 1;
    }
    assert_eq!((found.concat().as_str(), batches), ("abcde", 3));
    assert!(next(cursor).is_none());
    release(cursor);

    let count = query(database, &rtdb_typed_model::query::Query { shape: Shape::Count, ..notes(1) });
    let (rows, _) = next(count).unwrap();
    assert_eq!(rows.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().value(0), 6);
    release(count);

    let cancelled = query(database, &notes(2));
    done(unsafe { (abi().cancel)(cancelled, &mut error) }, error);
    let (mut array, mut present) = (FFI_ArrowArray::empty(), 0);
    for _ in 0..2 {
        let status = unsafe { (abi().cursor_next_array)(cancelled, &mut array, &mut present, &mut error) };
        refused(status, error, "rtdb.ffi/interrupted");
        assert_eq!(present, 0);
    }
    release(cancelled);
    release(database);
}

#[test]
fn close_ends_the_database_and_leaves_bytes_arrays_and_errors_with_their_holders() {
    let parent = tempfile::tempdir().unwrap();
    let directory = parent.path().join("notes");
    let database = open(&directory);
    seed(database, &[(1, "kept")]);
    let (mut status, mut error) = (0, 0);
    done(unsafe { (abi().database_status)(database, &mut status, &mut error) }, error);
    let mut slice = NOTHING;
    done(unsafe { (abi().bytes)(status, &mut slice, &mut error) }, error);
    let before = unsafe { lent(slice) }.to_vec();
    let cursor = query(database, &notes(10));
    let (rows, _) = next(cursor).unwrap();
    let draft = write(database, 9);
    let mut alias = 0;
    done(unsafe { (abi().retain)(database, &mut alias, &mut error) }, error);

    close(database);
    close(database);
    // The directory is free although handles are left.
    release(open(&directory));
    assert_eq!(unsafe { lent(slice) }, before);
    let mut again = NOTHING;
    done(unsafe { (abi().bytes)(status, &mut again, &mut error) }, error);
    assert_eq!((again.data, again.length), (slice.data, slice.length));
    assert_eq!(texts(&rows), ["kept"]);

    let mut none = 0;
    let refusal = unsafe { (abi().database_status)(alias, &mut none, &mut error) };
    let kept = error;
    assert_eq!(refusal, REFUSED);
    let refusal = unsafe { (abi().write_commit)(draft, &mut none, &mut error) };
    refused(refusal, error, "rtdb.ffi/closed");
    let refusal = unsafe { (abi().close)(status, &mut error) };
    refused(refusal, error, "wrong_handle");
    for handle in [cursor, draft, alias, database] { release(handle); }
    refused(REFUSED, kept, "rtdb.ffi/closed");
    assert_eq!(unsafe { lent(slice) }, before, "the bytes stay until their own release");
    release(status);
}

#[test]
fn a_handle_is_told_from_a_stale_a_wrong_a_foreign_and_no_handle() {
    let parent = tempfile::tempdir().unwrap();
    let database = open(&parent.path().join("notes"));
    let draft = write(database, 1);
    let (mut out, mut error) = (0, 0);
    let mut asks = |handle, code: &str| {
        let status = unsafe { (abi().database_status)(handle, &mut out, &mut error) };
        assert_eq!(out, 0);
        refused(status, error, code);
    };
    asks(draft, "wrong_handle");
    asks(0, "invalid_handle");
    asks(0xB2 << 56 | 1 << 32, "foreign_handle");
    release(draft);
    asks(draft, "stale_handle");
    // A new object may take the slot, and never the number.
    let next = write(database, 2);
    assert_ne!(next, draft);
    asks(draft, "stale_handle");
    let status = unsafe { (abi().release)(draft, &mut error) };
    refused(status, error, "stale_handle");
    release(next);
    release(0);
    release(1);

    let status = unsafe { (abi().session_open)(database, given("notes"), given("test"), &mut out, &mut error) };
    refused(status, error, "wrong_handle");
    release(database);
}

#[test]
fn a_call_without_an_error_pointer_answers_the_same_status() {
    let mut out = 5;
    assert_eq!(unsafe { (abi().database_status)(0, &mut out, std::ptr::null_mut()) }, REFUSED);
    assert_eq!(out, 0);
    let mut error = 0;
    let status = unsafe { (abi().database_status)(0, std::ptr::null_mut(), &mut error) };
    refused(status, error, "rtdb.ffi/invalid-argument");
    let mut place = [7_u64; 2];
    let askew = place.as_mut_ptr().wrapping_byte_add(1);
    let status = unsafe { (abi().database_status)(0, askew, &mut error) };
    refused(status, error, "rtdb.ffi/invalid-argument");
    assert_eq!(unsafe { (abi().database_status)(0, &mut out, askew) }, REFUSED);
    assert_eq!(place, [7; 2], "nothing is written to an output that is not aligned");
}
