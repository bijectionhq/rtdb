//! The writer: the one thread that appends extents to regions, seals them, and evicts to make room.
//! Readers hand it buffered extents and never wait for it; closing the cache drains it.

use std::{collections::{HashMap, VecDeque}, sync::{Arc, mpsc}};

use bytes::Bytes;
use parking_lot::Mutex;

use super::{Shared, index::{Hot, Queued}, region::{HEADER, Log, Placed, Record, Region, TRAILER}};
use crate::storage::{ReadReservation, RetainedBytes};
use rtdb_types::store::Result;

/// Tombstones appended since the file was last rewritten, before the writer rewrites it.
const TOMBSTONE_REWRITE: usize = 4096;

pub(super) enum Command { Write(Queued), Flush(tokio::sync::oneshot::Sender<()>) }

/// The handle readers send to; stopping it, or dropping it, lets the thread drain and joins it.
pub(super) struct Writer {
    sender: Mutex<Option<mpsc::Sender<Command>>>,
    stopped: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Writer {
    pub fn start(shared: Arc<Shared>) -> Result<Self> {
        let (sender, commands) = mpsc::channel();
        let (finished, stopped) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new().name("rtdb-disk-cache-writer".into()).spawn(move || {
            Thread { shared, open: HashMap::new(), pending: VecDeque::new(), stranded: false }.run(commands);
            let _ = finished.send(());
        }).map_err(|error| rtdb_types::store::Error::Task(error.to_string()))?;
        Ok(Self { sender: Mutex::new(Some(sender)), stopped: Mutex::new(Some(stopped)), thread: Mutex::new(Some(thread)) })
    }

    /// Hands the writer a command, or returns it where the writer has stopped.
    pub fn send(&self, command: Command) -> std::result::Result<(), Command> {
        match self.sender.lock().as_ref() {
            Some(sender) => sender.send(command).map_err(|error| error.0),
            None => Err(command),
        }
    }

    /// Stops taking commands and waits for the writer to drain those it has.
    pub async fn stop(&self) {
        self.sender.lock().take();
        let stopped = self.stopped.lock().take();
        if let Some(stopped) = stopped { let _ = stopped.await; }
    }
}

/// The cache's directory lock is released after its writer, so a dropped cache never writes beside the next owner.
impl Drop for Writer {
    fn drop(&mut self) {
        self.sender.get_mut().take();
        if let Some(thread) = self.thread.get_mut().take() { let _ = thread.join(); }
    }
}

/// The region a queue appends to, and the records it holds for its footer.
struct Open { region: Arc<Region>, length: u64, placed: Vec<Placed> }

/// `stranded` is set once an evicted region's file could not be removed; its records outlive the index, so the tombstones are kept whole until a restart.
struct Thread { shared: Arc<Shared>, open: HashMap<Log, Open>, pending: VecDeque<Queued>, stranded: bool }

impl Thread {
    fn run(mut self, commands: mpsc::Receiver<Command>) {
        for command in commands {
            match command {
                Command::Write(queued) => self.pending.push_back(queued),
                Command::Flush(done) => { self.drain(); let _ = done.send(()); continue; }
            }
            self.drain();
        }
        self.drain();
        for log in [Log::Probation, Log::Main] {
            if let Err(error) = self.seal(log) { tracing::warn!(target: "rtdb_cache::disk_cache::writer", "Disk cache left a region unsealed: {error}"); }
        }
    }

    fn drain(&mut self) {
        while let Some(queued) = self.pending.pop_front() {
            if !self.shared.index.lock().wanted(&queued) { continue; }
            if let Err(error) = self.write(&queued) {
                tracing::debug!(target: "rtdb_cache::disk_cache::writer", "Disk cache kept no copy of bytes {}.. of {}: {error}", queued.first, queued.key);
                self.shared.index.lock().discard(&queued);
            }
        }
        self.rewrite_tombstones();
    }

    fn write(&mut self, queued: &Queued) -> Result<()> {
        let payload = queued.buffered.bytes.as_slice();
        let block_bytes = self.shared.geometry.block_bytes as usize;
        let record = Record { key: queued.key.clone(), seq: queued.buffered.seq, first: queued.first, object_size: queued.object_size,
            checksums: payload.chunks(block_bytes).map(crc32fast::hash).collect(), payload_len: payload.len() as u32 };
        let log = queued.buffered.log;
        let needed = record.header_len() + payload.len() as u64;
        let fits = |open: &Open| open.length + needed + Region::footer_len(&open.placed) + record.header_len() + 8 <= self.shared.region_bytes;
        if !self.open.get(&log).is_some_and(fits) {
            self.seal(log)?;
            if HEADER + needed + record.header_len() + 8 + TRAILER > self.shared.region_bytes || !self.make_room(self.shared.region_bytes) {
                return Err(rtdb_types::store::Error::Task("Disk cache has no room for another region".into()));
            }
            let region = self.shared.index.lock().open_region(&self.shared.regions, log)?;
            self.open.insert(log, Open { region, length: HEADER, placed: Vec::new() });
        }
        let open = self.open.get_mut(&log).expect("opened above");
        let (placed, length) = open.region.append(open.length, record, payload)?;
        open.length = length;
        self.shared.index.lock().placed(queued, &open.region, &placed, length);
        open.placed.push(placed);
        Ok(())
    }

    fn seal(&mut self, log: Log) -> Result<()> {
        let Some(open) = self.open.remove(&log) else { return Ok(()) };
        let sealed = open.region.seal(open.length, &open.placed);
        self.shared.index.lock().sealed(&open.region, *sealed.as_ref().unwrap_or(&open.length));
        sealed.map(drop)
    }

    /// Evicts until `needed` more bytes fit, reading back the extents of each evicted region that earned another pass.
    /// The room counts the open regions at their full size, since they will grow into it.
    fn make_room(&mut self, needed: u64) -> bool {
        let open: u64 = self.open.values().map(|open| self.shared.region_bytes - open.length.min(self.shared.region_bytes)).sum();
        loop {
            let evicted = {
                let mut index = self.shared.index.lock();
                if index.disk_bytes() + open + needed <= self.shared.maximum_bytes { return true; }
                match index.victim() { Some(id) => index.evict(id), None => return false }
            };
            let Some((region, hot)) = evicted else { return false };
            let read: Vec<(Hot, Option<RetainedBytes>)> = hot.into_iter().map(|hot| { let bytes = self.read_back(&hot); (hot, bytes) }).collect();
            let reinserted: Vec<Queued> = {
                let mut index = self.shared.index.lock();
                read.into_iter().filter_map(|(hot, bytes)| index.reinsert(hot, bytes)).collect()
            };
            self.pending.extend(reinserted);
            if !region.remove() { self.stranded = true; }
        }
    }

    fn read_back(&self, hot: &Hot) -> Option<RetainedBytes> {
        let range = hot.range();
        let length = (range.end - range.start) as usize;
        let reservation = self.shared.reserve(length).ok()?;
        let bytes = hot.stored.region.read(hot.stored.payload_offset, length, self.shared.geometry.block_bytes, &hot.stored.checksums).ok()??;
        ReadReservation::new(length, reservation).finish(Bytes::from(bytes)).ok()
    }

    /// Keeps the tombstone file to those a region may still need, once regions it outlived are removed for good.
    fn rewrite_tombstones(&self) {
        let mut tombstones = self.shared.tombstones.lock();
        if self.stranded || tombstones.appended() < TOMBSTONE_REWRITE { return; }
        let kept = crate::storage::sync_directory(&self.shared.regions, crate::storage::AppleSync::default()).map_err(|error| rtdb_types::store::Error::io(&self.shared.regions, error))
            .and_then(|()| tombstones.retain_newer_than(self.shared.index.lock().oldest_record()));
        if let Err(error) = kept { tracing::warn!(target: "rtdb_cache::disk_cache::writer", "Disk cache kept its tombstones: {error}"); }
    }
}
