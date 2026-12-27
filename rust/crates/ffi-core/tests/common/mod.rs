//! What a C caller of the table writes for itself, and a keystore that records its calls.
#![allow(dead_code, reason = "each test binary uses its own part")]

use std::{ffi::c_void, path::Path, sync::{Arc, Mutex}};
use arrow_array::{
    Array, ArrayRef, BinaryArray, StringArray, StructArray, builder::{BinaryBuilder, ListBuilder}, cast::AsArray,
    ffi::{FFI_ArrowArray, from_ffi},
};
use arrow_schema::{DataType, Field, Schema, ffi::FFI_ArrowSchema};
use prost::Message;
use rtdb_adapter_api::{data::v1 as data, typed};
use rtdb_ffi_core::{RtdbKey, RtdbKeystore, RtdbSlice};
#[cfg(feature = "ephemeral")]
use rtdb_ffi_core::{RtdbAbi, ephemeral_abi};
use rtdb_typed_model::{
    filter::{Predicate, ValidSelect}, model::{ColumnDef, ColumnType, TableDef, TableName},
    query::{Projection, Query, Shape},
};

/// The messages of `include/rtdb.proto`, as another program would generate them.
pub mod wire {
    #![allow(clippy::all, reason = "generated")]
    include!(concat!(env!("OUT_DIR"), "/rtdb.embedded.v1.rs"));
}

pub const DONE: i32 = 0;
pub const REFUSED: i32 = 1;
pub const UNKNOWN: i32 = 2;
pub const FAILED: i32 = 3;
pub const MEMORY: usize = 64 << 20;
pub const ID: [u8; 16] = [7; 16];
pub const NOTHING: RtdbSlice = RtdbSlice { data: std::ptr::null(), length: 0 };

#[cfg(all(feature = "sql", not(feature = "ephemeral")))]
pub fn abi() -> &'static rtdb_ffi_core::RtdbEmbeddedAbi { rtdb_ffi_core::sql_abi().directory }
#[cfg(feature = "ephemeral")]
pub fn abi() -> &'static RtdbAbi { unsafe { &*ephemeral_abi() } }
pub fn given(value: &(impl AsRef<[u8]> + ?Sized)) -> RtdbSlice {
    let value = value.as_ref();
    RtdbSlice { data: value.as_ptr(), length: value.len() }
}
/// # Safety
/// The library lends the slice, and still does.
pub unsafe fn lent<'a>(slice: RtdbSlice) -> &'a [u8] { unsafe { std::slice::from_raw_parts(slice.data, slice.length) } }

/// The error of a call that is not done, released.
#[track_caller]
pub fn told(status: i32, error: u64) -> wire::Error {
    assert_ne!(status, DONE);
    assert_ne!(error, 0);
    let mut slice = NOTHING;
    assert_eq!(unsafe { (abi().error_bytes)(error, &mut slice, std::ptr::null_mut()) }, DONE);
    let told = wire::Error::decode(unsafe { lent(slice) }).unwrap();
    assert_eq!(unsafe { (abi().release)(error, std::ptr::null_mut()) }, DONE);
    assert_eq!(told.status, status as u32, "{told:?}");
    told
}
#[track_caller]
pub fn done(status: i32, error: u64) {
    if status != DONE { panic!("{:?}", told(status, error)); }
    assert_eq!(error, 0);
}
#[track_caller]
pub fn refused(status: i32, error: u64, code: &str) {
    assert_eq!(status, REFUSED);
    assert_eq!(told(status, error).code, code);
}
#[track_caller]
pub fn failed(status: i32, error: u64, code: &str) {
    assert_eq!(status, FAILED);
    assert_eq!(told(status, error).code, code);
}

#[track_caller]
pub fn close(handle: u64) {
    let mut error = 0;
    done(unsafe { (abi().close)(handle, &mut error) }, error);
}
#[track_caller]
pub fn release(handle: u64) {
    let mut error = 0;
    done(unsafe { (abi().release)(handle, &mut error) }, error);
}
/// Decodes a byte value and releases it.
#[track_caller]
pub fn value<M: Message + Default>(handle: u64) -> M {
    let (mut slice, mut error) = (NOTHING, 0);
    done(unsafe { (abi().bytes)(handle, &mut slice, &mut error) }, error);
    let value = M::decode(unsafe { lent(slice) }).unwrap();
    release(handle);
    value
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Called { Wrap, Unwrap, Other, Release }

/// A keystore that hides a key behind one byte, and writes down what it was asked.
#[derive(Default)]
pub struct Keys {
    pub calls: Mutex<Vec<Called>>,
    pub contexts: Mutex<Vec<Vec<u8>>>,
    /// What a callback answers instead of doing its work.
    pub answer: Mutex<i32>,
    /// What the library answered to a callback that called it.
    pub reentered: Mutex<Option<i32>>,
}

impl Keys {
    pub fn seen(&self) -> Vec<Called> { self.calls.lock().unwrap().clone() }
    /// The struct over these keys, which counts as one owner until `release`.
    pub fn callbacks(self: &Arc<Self>) -> RtdbKeystore {
        RtdbKeystore {
            size: size_of::<RtdbKeystore>(), ctx: Arc::into_raw(Arc::clone(self)).cast_mut().cast(),
            sign: Some(sign), agree: Some(agree), wrap: Some(wrap), unwrap: Some(unwrap), destroy: None, release: Some(released),
        }
    }
}

unsafe fn keys<'a>(ctx: *mut c_void) -> &'a Keys { unsafe { &*ctx.cast::<Keys>() } }
unsafe extern "C" fn sign(ctx: *mut c_void, _: RtdbKey, _: RtdbSlice, _: RtdbSlice, _: *mut u8) -> i32 {
    unsafe { keys(ctx) }.calls.lock().unwrap().push(Called::Other);
    FAILED
}
unsafe extern "C" fn agree(ctx: *mut c_void, _: RtdbKey, _: RtdbSlice, _: RtdbSlice, _: *mut u8) -> i32 {
    unsafe { keys(ctx) }.calls.lock().unwrap().push(Called::Other);
    FAILED
}
unsafe extern "C" fn wrap(
    ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, directory_key: *const u8, out: *mut u8, capacity: usize, written: *mut usize,
) -> i32 {
    unsafe {
        let keys = keys(ctx);
        keys.calls.lock().unwrap().push(Called::Wrap);
        keys.contexts.lock().unwrap().push(lent(context).to_vec());
        *keys.reentered.lock().unwrap() = Some((abi().release)(0, std::ptr::null_mut()));
        assert_eq!((lent(key.id), key.algorithm), (b"host-key".as_slice(), 32));
        assert!(capacity >= 32);
        let answer = *keys.answer.lock().unwrap();
        if answer != DONE { return answer; }
        for at in 0..32 { *out.add(at) = *directory_key.add(at) ^ 0x5a; }
        *written = 32;
    }
    DONE
}
unsafe extern "C" fn unwrap(ctx: *mut c_void, key: RtdbKey, context: RtdbSlice, wrapped: RtdbSlice, directory_key: *mut u8) -> i32 {
    unsafe {
        let keys = keys(ctx);
        keys.calls.lock().unwrap().push(Called::Unwrap);
        keys.contexts.lock().unwrap().push(lent(context).to_vec());
        assert_eq!((lent(key.id), key.algorithm, wrapped.length), (b"host-key".as_slice(), 32, 32));
        let answer = *keys.answer.lock().unwrap();
        if answer != DONE { return answer; }
        for (at, byte) in lent(wrapped).iter().enumerate() { *directory_key.add(at) = byte ^ 0x5a; }
    }
    DONE
}
unsafe extern "C" fn released(ctx: *mut c_void) {
    let keys = unsafe { Arc::from_raw(ctx.cast::<Keys>()) };
    keys.calls.lock().unwrap().push(Called::Release);
}

pub fn config(directory: &Path) -> wire::OpenConfig {
    wire::OpenConfig {
        directory: directory.to_str().unwrap().to_owned(), database_id: ID.to_vec(),
        host_key: Some(wire::open_config::HostKey { id: b"host-key".to_vec(), algorithm: 32 }), must_exist: false,
    }
}
/// Opens a directory: the status, the database and the error.
pub fn try_open(config: &wire::OpenConfig, keys: &Arc<Keys>, memory: usize) -> (i32, u64, u64) {
    let (config, callbacks) = (config.encode_to_vec(), keys.callbacks());
    let (mut database, mut error) = (0, 0);
    let status = unsafe { (abi().database_open)(given(&config), &callbacks, memory, &mut database, &mut error) };
    (status, database, error)
}
#[track_caller]
pub fn open(directory: &Path) -> u64 {
    let (status, database, error) = try_open(&config(directory), &Arc::default(), MEMORY);
    done(status, error);
    database
}

pub fn table() -> TableName { TableName::new("app", "notes").unwrap() }
pub fn define() -> Vec<u8> {
    let def = TableDef {
        table: table(), columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
    };
    change(wire::change::Change::Define(typed::definition_to_wire(&def, None)))
}
pub fn change(change: wire::change::Change) -> Vec<u8> { wire::Change { change: Some(change) }.encode_to_vec() }
/// Every note, in the order of their ids, with `limit` rows in a batch.
pub fn notes(limit: u32) -> Query {
    Query {
        predicate: Predicate {
            table: table(), places: [b"one".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: vec![], limit, after: None },
        staged: Default::default(), section_after: None,
    }
}
#[track_caller]
pub fn query(database: u64, query: &Query) -> u64 {
    let request = wire::QueryRequest { query: Some(typed::query_to_wire(query, None).unwrap()), position: None }.encode_to_vec();
    let (mut cursor, mut error) = (0, 0);
    done(unsafe { (abi().database_query)(database, given(&request), &mut cursor, &mut error) }, error);
    cursor
}
/// The next batch of a cursor: its rows and the metadata of its schema.
#[track_caller]
pub fn next(cursor: u64) -> Option<(StructArray, Schema)> {
    let (mut array, mut schema) = (FFI_ArrowArray::empty(), FFI_ArrowSchema::empty());
    let (mut present, mut error) = (9, 0);
    done(unsafe { (abi().cursor_next)(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
    if present == 0 {
        assert!(array.release().is_none() && schema.release().is_none());
        return None;
    }
    let declared = Schema::try_from(&schema).unwrap();
    Some((StructArray::from(unsafe { from_ffi(array, &schema) }.unwrap()), declared))
}
pub fn texts(rows: &StructArray) -> Vec<String> {
    rows.column_by_name("text").unwrap().as_string::<i32>().iter().map(|text| text.unwrap().to_owned()).collect()
}
/// Reads every note of the database.
#[track_caller]
pub fn read(database: u64) -> Vec<String> {
    let cursor = query(database, &notes(100));
    let mut found = Vec::new();
    while let Some((rows, _)) = next(cursor) { found.extend(texts(&rows)); }
    release(cursor);
    found
}

/// Notes as rows of the table: the system columns, then the text.
pub fn rows(notes: &[(u8, &str)], unit: Option<&[u8]>) -> StructArray {
    let mut units = ListBuilder::new(BinaryBuilder::new()).with_field(Field::new("item", DataType::Binary, false));
    for _ in notes {
        if let Some(unit) = unit { units.values().append_value(unit); }
        units.append(true);
    }
    let units = units.finish();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from_iter_values(notes.iter().map(|(id, _)| [*id]))),
        Arc::new(BinaryArray::from_iter_values(notes.iter().map(|_| b"one"))),
        Arc::new(units.clone()),
        Arc::new(StringArray::from_iter_values(notes.iter().map(|(_, text)| *text))),
    ];
    let fields = vec![
        Field::new("_id", DataType::Binary, false), Field::new("_place", DataType::Binary, false),
        Field::new("_units", units.data_type().clone(), false), Field::new("text", DataType::Utf8, true),
    ];
    StructArray::new(fields.into(), columns, None)
}
/// Lends rows to a write, and checks that both structures stay with their caller.
pub fn put(write: u64, table: &str, rows: &StructArray) -> (i32, u64) {
    let array = FFI_ArrowArray::new(&rows.to_data());
    let schema = FFI_ArrowSchema::try_from(&Schema::new(rows.fields().clone())).unwrap();
    let mut error = 0;
    let status = unsafe { (abi().write_rows)(write, given(table), &array, &schema, &mut error) };
    assert!(array.release().is_some() && schema.release().is_some(), "the library only borrows");
    (status, error)
}
pub type Decide = unsafe extern "C" fn(u64, *mut u64, *mut u64) -> i32;
#[track_caller]
pub fn receipt(decide: Decide, write: u64) -> wire::Receipt {
    let (mut receipt, mut error) = (0, 0);
    done(unsafe { decide(write, &mut receipt, &mut error) }, error);
    value(receipt)
}
/// A database with its table of notes and these notes.
#[track_caller]
pub fn seed(database: u64, notes: &[(u8, &str)]) {
    let (definition, mut error) = (define(), 0);
    let first = write(database, 1);
    done(unsafe { (abi().write_change)(first, given(&definition), &mut error) }, error);
    assert_eq!(receipt(abi().write_commit, first).outcome(), wire::receipt::Outcome::Applied);
    release(first);
    let second = write(database, 2);
    let (status, error) = put(second, "app.notes", &rows(notes, None));
    done(status, error);
    assert_eq!(receipt(abi().write_commit, second).outcome(), wire::receipt::Outcome::Applied);
    release(second);
}

pub fn retry_key(tag: u8) -> data::RetryKey {
    data::RetryKey { kind: Some(data::retry_key::Kind::Perpetual(vec![tag; 16].into())) }
}
#[track_caller]
pub fn write(database: u64, tag: u8) -> u64 {
    let request = wire::WriteRequest { retry_key: Some(retry_key(tag)), guards: Vec::new() }.encode_to_vec();
    let (mut write, mut error) = (0, 0);
    done(unsafe { (abi().write_open)(database, given(&request), &mut write, &mut error) }, error);
    write
}
