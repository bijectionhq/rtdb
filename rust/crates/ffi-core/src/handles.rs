//! Each ABI table owns a separate handle registry.
//!
//! A handle names a slot of the table, the generation of that slot and this library. Releasing one ends its generation, so
//! it never names a later object.
#![forbid(unsafe_code)]

use std::sync::{Arc, LazyLock};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use parking_lot::Mutex;
use prost::Message as _;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_ipc::funded::RetainedBytes;
use rtdb_value::error::{Anomaly, Result};
#[cfg(feature = "ephemeral")]
use crate::{region::DatabaseHandle, statement::{CursorHandle, SessionHandle, StatementHandle}};
#[cfg(feature = "ephemeral")]
use tokio_util::sync::CancellationToken;
use crate::{
    arrow, durable::{Durable, DurableHandle, TypedCursor, Write}, errors, fault::{Answer, Fault, Standing, Status}, wire,
};

pub(crate) struct Diagnostic { #[cfg(test)] pub error: Anomaly, pub wire: RetainedBytes }
/// Bytes that a slot gave. They keep the standing of the database they came from.
pub(crate) struct NativeBytes { pub value: RetainedBytes, pub memory: Arc<MemoryBudget>, pub standing: Arc<Standing> }
#[cfg(feature = "ephemeral")]
pub(crate) struct OperationToken { pub token: CancellationToken, pub session: Arc<SessionHandle>, pub _reservation: Arc<MemoryReservation> }
#[cfg(feature = "ephemeral")]
impl Drop for OperationToken { fn drop(&mut self) { self.token.cancel(); } }

#[derive(Clone)]
pub(crate) enum Handle {
    #[cfg(feature = "ephemeral")]
    Database(Arc<DatabaseHandle>),
    Durable(Arc<DurableHandle>),
    #[cfg(feature = "ephemeral")]
    Session(Arc<SessionHandle>),
    #[cfg(feature = "ephemeral")]
    Statement(Arc<StatementHandle>),
    #[cfg(feature = "ephemeral")]
    Cursor(Arc<CursorHandle>),
    TypedCursor(Arc<TypedCursor>),
    Write(Arc<Write>),
    #[cfg(feature = "ephemeral")]
    Cancellation(Arc<OperationToken>),
    Error(Arc<Diagnostic>),
    Bytes(Arc<NativeBytes>),
}
impl Handle {
    fn memory<'a>(&'a self, handles: &'a Handles) -> &'a Arc<MemoryBudget> {
        match self {
            #[cfg(feature = "ephemeral")]
            Self::Database(value) => value.0.memory(),
            Self::Durable(value) => value.0.memory(),
            #[cfg(feature = "ephemeral")]
            Self::Session(value) => value.region.memory(),
            #[cfg(feature = "ephemeral")]
            Self::Statement(value) => value.session.region.memory(),
            #[cfg(feature = "ephemeral")]
            Self::Cursor(value) => value.region.memory(),
            Self::TypedCursor(value) => value.durable().memory(),
            Self::Write(value) => value.durable().memory(),
            #[cfg(feature = "ephemeral")]
            Self::Cancellation(value) => value.session.region.memory(),
            Self::Error(_) => &handles.errors,
            Self::Bytes(value) => &value.memory,
        }
    }
    /// An error outlives the database it tells of, also after that stopped.
    fn standing(&self) -> Option<&Standing> {
        match self {
            #[cfg(feature = "ephemeral")]
            Self::Database(value) => Some(value.0.standing()),
            Self::Durable(value) => Some(value.0.standing()),
            #[cfg(feature = "ephemeral")]
            Self::Session(value) => Some(value.region.standing()),
            #[cfg(feature = "ephemeral")]
            Self::Statement(value) => Some(value.session.region.standing()),
            #[cfg(feature = "ephemeral")]
            Self::Cursor(value) => Some(value.region.standing()),
            Self::TypedCursor(value) => Some(value.durable().standing()),
            Self::Write(value) => Some(value.durable().standing()),
            #[cfg(feature = "ephemeral")]
            Self::Cancellation(value) => Some(value.session.region.standing()),
            Self::Error(_) => None,
            Self::Bytes(value) => Some(&value.standing),
        }
    }
    fn kind(&self) -> &'static str {
        match self {
            #[cfg(feature = "ephemeral")]
            Self::Database(_) => "an ephemeral database",
            Self::Durable(_) => "a database of a directory",
            #[cfg(feature = "ephemeral")]
            Self::Session(_) => "a session",
            #[cfg(feature = "ephemeral")]
            Self::Statement(_) => "a statement",
            #[cfg(feature = "ephemeral")]
            Self::Cursor(_) => "a cursor",
            Self::TypedCursor(_) => "a cursor",
            Self::Write(_) => "a write",
            #[cfg(feature = "ephemeral")]
            Self::Cancellation(_) => "an operation",
            Self::Error(_) => "an error",
            Self::Bytes(_) => "a byte value",
        }
    }
}

/// The handles that a library holds at most, beside those of its errors.
pub(crate) const MAX_LIVE: usize = 1 << 18;
pub(crate) static DIRECTORY: Handles = Handles::new(0xDC);
#[cfg(feature = "sql")]
pub(crate) static SQL: Handles = Handles::new(0xDD);
#[cfg(feature = "ephemeral")]
pub(crate) static EPHEMERAL: Handles = Handles::new(0xDB);
const LAST_GENERATION: u32 = (1 << 24) - 1;

pub(crate) struct Entry { value: Handle, _reservation: Arc<MemoryReservation> }
struct Slot { generation: u32, entry: Option<Entry> }
struct Registry { tag: u8, slots: Vec<Slot>, free: Vec<u32>, live: usize }
pub(crate) struct Handles {
    registry: Mutex<Registry>,
    errors: LazyLock<Arc<MemoryBudget>>,
}

impl Handles {
    const fn new(tag: u8) -> Self {
        Self {
            registry: Mutex::new(Registry::new(tag)),
            errors: LazyLock::new(|| MemoryBudget::new(16 * 1024 * 1024)),
        }
    }
}

impl Registry {
    const fn new(tag: u8) -> Self { Self { tag, slots: Vec::new(), free: Vec::new(), live: 0 } }
    fn compose(&self, generation: u32, index: u32) -> u64 {
        u64::from(self.tag) << 56 | u64::from(generation) << 32 | u64::from(index)
    }
    fn place(&mut self, entry: Entry) -> Option<u64> {
        let index = match self.free.pop() {
            Some(index) => index,
            None => {
                let index = u32::try_from(self.slots.len()).ok()?;
                self.slots.push(Slot { generation: 1, entry: None });
                index
            }
        };
        let slot = self.slots.get_mut(index as usize)?;
        slot.entry = Some(entry);
        let generation = slot.generation;
        Some(self.compose(generation, index))
    }
    fn held(&mut self, id: u64) -> Answer<&mut Slot> {
        if id <= 1 { return Err(Fault::refused(errors::INVALID_HANDLE, "The number names no object")); }
        if id >> 56 != u64::from(self.tag) { return Err(Fault::refused(errors::FOREIGN_HANDLE, "Another library issued the handle")); }
        let generation = (id >> 32) as u32 & LAST_GENERATION;
        self.slots.get_mut(id as u32 as usize).filter(|slot| slot.generation == generation && slot.entry.is_some())
            .ok_or_else(|| Fault::refused(errors::STALE_HANDLE, "The handle was released, or never issued"))
    }
    fn take(&mut self, id: u64) -> Answer<Option<Entry>> {
        let slot = self.held(id)?;
        let entry = slot.entry.take();
        let last = slot.generation == LAST_GENERATION;
        if !last { slot.generation += 1; self.free.push(id as u32); }
        if !matches!(&entry, Some(Entry { value: Handle::Error(_), .. })) { self.live -= 1; }
        Ok(entry)
    }
}

/// Room for one handle, taken before the work whose result it names. So no work is lost for want of a handle.
pub(crate) struct Room { handles: &'static Handles, reservation: Arc<MemoryReservation>, refund_on_drop: bool }
impl Drop for Room { fn drop(&mut self) { if self.refund_on_drop { self.handles.registry.lock().live -= 1; } } }
impl Room {
    pub(crate) fn take(handles: &'static Handles, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(std::mem::size_of::<Entry>() + 512)?;
        let mut registry = handles.registry.lock();
        if registry.live >= MAX_LIVE { return Err(Anomaly::from_code(errors::HANDLE_LIMIT, "The library holds as many handles as it may")); }
        registry.live += 1;
        Ok(Self { handles, reservation, refund_on_drop: true })
    }
    pub(crate) fn fill(mut self, value: Handle) -> Result<u64> {
        let diagnostic = matches!(&value, Handle::Error(_));
        let entry = Entry { value, _reservation: Arc::clone(&self.reservation) };
        let placed = self.handles.registry.lock().place(entry);
        let id = placed.ok_or_else(|| Anomaly::from_code(errors::HANDLE_LIMIT, "Every handle has been used"))?;
        // A retained diagnostic is charged only to the diagnostic budget, like the original.
        self.refund_on_drop = diagnostic;
        Ok(id)
    }
}

impl Handles {
    pub(crate) fn insert(&'static self, value: Handle) -> Result<u64> { Room::take(self, value.memory(self))?.fill(value) }
    /// The object of a handle, also of a database that has stopped.
    pub(crate) fn any(&self, id: u64) -> Answer<Handle> {
        let mut registry = self.registry.lock();
        registry.held(id)?.entry.as_ref().map(|entry| entry.value.clone())
            .ok_or_else(|| Fault::refused(errors::STALE_HANDLE, "The handle was released"))
    }
    /// The object of a handle, unless its database has stopped.
    pub(crate) fn get(&self, id: u64) -> Answer<Handle> {
        let value = self.any(id)?;
        if let Some(standing) = value.standing() { standing.check()?; }
        Ok(value)
    }
    pub(crate) fn retain(&'static self, id: u64) -> Answer<u64> {
        if id == 1 { return Ok(1); }
        Ok(self.insert(self.get(id)?)?)
    }
    pub(crate) fn close(&self, id: u64) -> Answer<()> {
        match self.any(id)? {
            #[cfg(feature = "ephemeral")]
            Handle::Database(value) => value.0.close()?,
            Handle::Durable(value) => value.0.close(),
            #[cfg(feature = "ephemeral")]
            Handle::Session(value) => value.close(),
            #[cfg(feature = "ephemeral")]
            Handle::Statement(value) => value.close(),
            #[cfg(feature = "ephemeral")]
            Handle::Cursor(value) => value.close(),
            Handle::TypedCursor(value) => value.close(),
            Handle::Write(value) => value.close(),
            #[cfg(feature = "ephemeral")]
            Handle::Cancellation(value) => value.token.cancel(),
            Handle::Error(_) | Handle::Bytes(_) => {
                return Err(Fault::refused(errors::WRONG_HANDLE, "Immutable values are released, not closed"));
            }
        }
        Ok(())
    }
    pub(crate) fn cancel(&self, id: u64) -> Answer<()> {
        match self.get(id)? {
            #[cfg(feature = "ephemeral")]
            Handle::Database(value) => value.0.calls().cancel_all(),
            #[cfg(feature = "ephemeral")]
            Handle::Session(value) => value.region.calls().cancel_of_session(&value),
            #[cfg(feature = "ephemeral")]
            Handle::Statement(value) => value.session.region.calls().cancel_of_statement(&value),
            #[cfg(feature = "ephemeral")]
            Handle::Cancellation(value) => value.token.cancel(),
            #[cfg(feature = "ephemeral")]
            Handle::Cursor(value) => value.close(),
            Handle::TypedCursor(value) => value.close(),
            // Their calls wait for nothing but the disk, and an append that has left cannot be taken back.
            Handle::Durable(_) | Handle::Write(_) => {}
            Handle::Error(_) | Handle::Bytes(_) => {
                return Err(Fault::refused(errors::WRONG_HANDLE, "No call waits on an immutable value"));
            }
        }
        Ok(())
    }
    pub(crate) fn cursor_consumer_error(&self, id: u64) -> Answer<()> {
        match self.any_cursor(id)? {
            #[cfg(feature = "ephemeral")]
            AnyCursor::Sql(cursor) => cursor.consumer_error(),
            AnyCursor::Typed(cursor) => cursor.consumer_error(),
        }
        Ok(())
    }
    pub(crate) fn release(&self, id: u64) -> Answer<()> {
        if id == 0 || id == 1 { return Ok(()); }
        let removed = self.registry.lock().take(id)?;
        // Outside the table's lock: the object may close a database here.
        drop(removed);
        Ok(())
    }
}

/// Room for one message and its handle, taken before the work. So a slot that did something never says that it did not.
pub(crate) struct Reply { room: Room, reservation: Arc<MemoryReservation>, memory: Arc<MemoryBudget>, standing: Arc<Standing> }
impl Reply {
    /// For a message of at most `bytes`.
    pub(crate) fn reserve(handles: &'static Handles, bytes: usize, memory: &Arc<MemoryBudget>, standing: &Arc<Standing>) -> Result<Self> {
        let reservation = memory.reserve(bytes)?;
        Ok(Self { room: Room::take(handles, memory)?, reservation, memory: Arc::clone(memory), standing: Arc::clone(standing) })
    }
    pub(crate) fn give(self, message: &impl prost::Message) -> Result<u64> {
        let Self { room, reservation, memory, standing } = self;
        let value = RetainedBytes::with_reservation(message.encode_to_vec(), reservation)?;
        room.fill(Handle::Bytes(Arc::new(NativeBytes { value, memory, standing })))
    }
}

impl crate::durable::Publisher for Handles {
    fn database_room(&'static self, memory: &Arc<MemoryBudget>) -> Result<impl FnOnce(Durable) -> Result<u64>> {
        let room = Room::take(self, memory)?;
        Ok(move |database| room.fill(Handle::Durable(Arc::new(DurableHandle(Arc::new(database))))))
    }

    fn reply<M: prost::Message>(&'static self, bytes: usize, database: &Durable) -> Result<impl FnOnce(&M) -> Result<u64>> {
        let reply = Reply::reserve(self, bytes, database.memory(), database.standing())?;
        Ok(move |message: &M| reply.give(message))
    }
}

/// An error as the caller reads it.
pub(crate) fn told(status: Status, anomaly: &Anomaly, detail: crate::fault::Detail) -> wire::Error {
    wire::Error {
        status: status as u32,
        code: anomaly.code.name.to_owned(),
        error: Some(rtdb_wire::error_codec::encode_anomaly(anomaly)),
        refusal: detail.refusal,
        settlement_key: detail.settlement_key,
    }
}
/// What stands for an error that found no room.
pub(crate) fn untold() -> wire::Error {
    let anomaly = Anomaly::from_code(errors::DIAGNOSTIC_BUDGET, "The bounded diagnostic budget is exhausted");
    told(Status::Refused, &anomaly, Default::default())
}
static EMERGENCY_ERROR_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| untold().encode_to_vec());
pub(crate) fn emergency_error_bytes() -> &'static [u8] { EMERGENCY_ERROR_BYTES.as_slice() }

impl Handles {
    /// Keeps an error for the caller. 1 stands for one that found no room.
    pub(crate) fn diagnostic(&self, fault: Fault) -> u64 {
        let Fault { status, anomaly, detail } = fault;
        let bytes = told(status, &anomaly, detail.map_or_else(Default::default, |detail| *detail)).encode_to_vec();
        let kept = RetainedBytes::new(bytes, &self.errors).and_then(|wire| {
            let reservation = self.errors.reserve(std::mem::size_of::<Entry>() + 512)?;
            let kept = Diagnostic { #[cfg(test)] error: *anomaly, wire };
            Ok(Entry { value: Handle::Error(Arc::new(kept)), _reservation: reservation })
        });
        kept.ok().and_then(|entry| self.registry.lock().place(entry)).unwrap_or(1)
    }
}

fn wrong(expected: &str, found: &Handle) -> Fault {
    Fault::refused(errors::WRONG_HANDLE, format!("Expected {expected}, and the handle names {}", found.kind()))
}
pub(crate) enum AnyCursor {
    #[cfg(feature = "ephemeral")]
    Sql(Arc<CursorHandle>),
    Typed(Arc<TypedCursor>),
}

impl Handles {
    pub(crate) fn cursor_next(&self, id: u64, accept: impl FnOnce((FFI_ArrowArray, FFI_ArrowSchema))) -> Answer<()> {
        match self.any_cursor(id)? {
            #[cfg(feature = "ephemeral")]
            AnyCursor::Sql(cursor) => cursor.region.reads(|| {
                cursor.deliver(|batch| arrow::export_declared_batch(batch, cursor.region.memory()), accept)?;
                Ok(())
            }),
            AnyCursor::Typed(cursor) => {
                if let Some(given) = cursor.deliver(|batch| arrow::export_batch(batch, cursor.durable().memory()))? { accept(given); }
                Ok(())
            }
        }
    }

    pub(crate) fn cursor_next_array(&self, id: u64, accept: impl FnOnce(FFI_ArrowArray)) -> Answer<()> {
        match self.any_cursor(id)? {
            #[cfg(feature = "ephemeral")]
            AnyCursor::Sql(cursor) => cursor.region.reads(|| {
                cursor.deliver(|batch| arrow::export_declared_array(batch, cursor.region.memory()), accept)?;
                Ok(())
            }),
            AnyCursor::Typed(cursor) => {
                let given = cursor.deliver(|batch| Ok(arrow::export_batch(batch, cursor.durable().memory())?.0))?;
                if let Some(array) = given { accept(array); }
                Ok(())
            }
        }
    }

    #[cfg(feature = "ephemeral")]
    pub(crate) fn database(&self, id: u64) -> Answer<Arc<DatabaseHandle>> { match self.get(id)? { Handle::Database(value) => Ok(value), found => Err(wrong("an ephemeral database", &found)) } }
    pub(crate) fn durable(&self, id: u64) -> Answer<Arc<Durable>> { match self.get(id)? { Handle::Durable(value) => Ok(Arc::clone(&value.0)), found => Err(wrong("a database of a directory", &found)) } }
    pub(crate) fn write(&self, id: u64) -> Answer<Arc<Write>> { match self.get(id)? { Handle::Write(value) => Ok(value), found => Err(wrong("a write", &found)) } }
    #[cfg(feature = "ephemeral")]
    pub(crate) fn session(&self, id: u64) -> Answer<Arc<SessionHandle>> { match self.get(id)? { Handle::Session(value) => Ok(value), found => Err(wrong("a session", &found)) } }
    #[cfg(feature = "ephemeral")]
    pub(crate) fn statement(&self, id: u64) -> Answer<Arc<StatementHandle>> { match self.get(id)? { Handle::Statement(value) => Ok(value), found => Err(wrong("a statement", &found)) } }
    #[cfg(test)]
    #[cfg(feature = "ephemeral")]
    pub(crate) fn cursor(&self, id: u64) -> Answer<Arc<CursorHandle>> { match self.get(id)? { Handle::Cursor(value) => Ok(value), found => Err(wrong("a cursor", &found)) } }
    pub(crate) fn any_cursor(&self, id: u64) -> Answer<AnyCursor> {
        match self.get(id)? {
            #[cfg(feature = "ephemeral")]
            Handle::Cursor(value) => Ok(AnyCursor::Sql(value)),
            Handle::TypedCursor(value) => Ok(AnyCursor::Typed(value)),
            found => Err(wrong("a cursor", &found)),
        }
    }
    #[cfg(feature = "ephemeral")]
    pub(crate) fn cancellation(&self, id: u64, session: &Arc<SessionHandle>) -> Answer<CancellationToken> {
        match self.get(id)? {
            Handle::Cancellation(value) if Arc::ptr_eq(&value.session, session) => Ok(value.token.clone()),
            Handle::Cancellation(_) => Err(Fault::refused(errors::WRONG_HANDLE, "The operation belongs to another session")),
            found => Err(wrong("an operation", &found)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> Entry {
        let wire = RetainedBytes::new(vec![1], &DIRECTORY.errors).unwrap();
        Entry { value: Handle::Error(Arc::new(Diagnostic { error: crate::invalid("kept"), wire })), _reservation: DIRECTORY.errors.reserve(1).unwrap() }
    }

    #[test]
    fn retaining_the_emergency_diagnostic_needs_no_registry_slot() {
        static HANDLES: Handles = Handles::new(0xDC);
        assert_eq!(HANDLES.retain(1).unwrap(), 1);
        HANDLES.release(1).unwrap();
        assert!(HANDLES.registry.lock().slots.is_empty());
    }

    #[test]
    fn refusing_handle_operations_leaves_the_diagnostic_live() {
        static HANDLES: Handles = Handles::new(0xDC);
        let id = HANDLES.diagnostic(crate::invalid("diagnostic").into());
        assert_ne!(id, 1);
        assert_eq!(HANDLES.close(id).unwrap_err().anomaly.code, errors::WRONG_HANDLE);
        assert_eq!(HANDLES.cancel(id).unwrap_err().anomaly.code, errors::WRONG_HANDLE);
        assert_eq!(HANDLES.cursor_consumer_error(id).unwrap_err().anomaly.code, errors::WRONG_HANDLE);
        HANDLES.release(id).unwrap();
        assert_eq!(HANDLES.retain(id).unwrap_err().anomaly.code, errors::STALE_HANDLE);
    }

    #[test]
    fn refused_cursor_deliveries_never_publish_outputs() {
        static HANDLES: Handles = Handles::new(0xDC);
        let id = HANDLES.diagnostic(crate::invalid("diagnostic").into());
        assert_ne!(id, 1);
        let mut published = false;
        assert_eq!(HANDLES.cursor_next(id, |_| published = true).unwrap_err().anomaly.code, errors::WRONG_HANDLE);
        assert_eq!(HANDLES.cursor_next_array(id, |_| published = true).unwrap_err().anomaly.code, errors::WRONG_HANDLE);
        HANDLES.release(id).unwrap();
        assert_eq!(HANDLES.cursor_next(id, |_| published = true).unwrap_err().anomaly.code, errors::STALE_HANDLE);
        assert_eq!(HANDLES.cursor_next_array(id, |_| published = true).unwrap_err().anomaly.code, errors::STALE_HANDLE);
        assert!(!published);
    }

    #[test]
    fn retaining_a_diagnostic_returns_the_reserved_live_slot() {
        static HANDLES: Handles = Handles::new(0xDC);
        let id = HANDLES.diagnostic(crate::invalid("diagnostic").into());
        let retained = HANDLES.retain(id).unwrap();
        HANDLES.release(id).unwrap();
        HANDLES.release(retained).unwrap();
        assert_eq!(HANDLES.registry.lock().live, 0);
    }

    #[test]
    fn a_slot_is_used_again_under_another_handle_and_never_after_its_last_generation() {
        let mut registry = Registry::new(0xDC);
        let first = registry.place(entry()).unwrap();
        assert!(registry.held(first).is_ok());
        registry.take(first).unwrap();
        let second = registry.place(entry()).unwrap();
        assert_eq!(second as u32, first as u32);
        assert_ne!(second, first);
        assert_eq!(registry.held(first).err().unwrap().anomaly.code, errors::STALE_HANDLE);

        registry.slots[0].generation = LAST_GENERATION;
        registry.take(registry.compose(LAST_GENERATION, 0)).unwrap();
        assert_eq!(registry.place(entry()).unwrap() as u32, 1);
    }

    #[test]
    fn a_number_of_another_library_is_told_from_a_stale_one() {
        let mut registry = Registry::new(0xDC);
        for (id, code) in [
            (0, errors::INVALID_HANDLE), (1, errors::INVALID_HANDLE), (0xB2 << 56 | 1 << 32, errors::FOREIGN_HANDLE),
            (registry.compose(1, 7), errors::STALE_HANDLE),
        ] {
            assert_eq!(registry.held(id).err().unwrap().anomaly.code, code);
        }
    }
}
