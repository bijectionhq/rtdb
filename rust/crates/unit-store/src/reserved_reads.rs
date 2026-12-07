use rtdb_store::ObservedRead;
use rtdb_store::ObjectRead;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;

use crate::object_store::{ObjectReadAllocation, ReadPriority, ReadReservation, RetainedBytes, ScanFetch, ScanRange, ScanRead, ScanSink};
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use crate::LocalFile;
use rtdb_store::{ExpectedObject, ObjectStore};

#[async_trait]
pub trait ReservedReads: ObjectStore {
    /// Fills this node's cache with `key` from a zone peer where the cache holds none of it, before a read that
    /// will read the whole object in ranges. Only a copy whose stored bytes match `expected` is kept; a store with no
    /// such tiers does nothing.
    async fn prefetch_sealed(&self, _key: &ObjectKey, _expected: &ExpectedObject) -> Result<()> { Ok(()) }
    /// Drops any copy of the object held on this node, leaving the remote object untouched.
    async fn forget(&self, _key: &ObjectKey) -> Result<()> { Ok(()) }
    /// The object as a file on this node's disk, for a reader that maps it rather than holding its bytes; `None` where the store keeps no local file.
    async fn local_file(&self, _key: &ObjectKey) -> Result<Option<LocalFile>> { Ok(None) }
    /// Whether returned bytes may be reused across reads without returning to this owner.
    fn permits_shared_read_cache(&self) -> bool { false }
    /// Whether a scan can read a slice without repeatedly loading the whole object.
    fn supports_scan_ranges(&self, _key: &ObjectKey) -> bool { true }
    fn authenticated_scan_alignment(&self, _key: &ObjectKey) -> Option<u64> { None }
    /// Whether this node keeps the scan ranges it reads of `key`, so that reading one again needs no provider request.
    /// A reader of such an object can read it in windows rather than spilling it to a file of its own.
    fn keeps_scan_ranges(&self, _key: &ObjectKey) -> bool { false }
    /// Retains the allocation charge during the read and with the returned bytes.
    /// Implementations that offload work beyond this future must move the reservation into that work.
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        reservation.finish(self.read_object(key, ObjectRead::Range(range)).await?)
    }
    /// How much storage the pool must admit before reading the object body.
    fn whole_object_allocation(&self, _key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes: 0 })
    }
    /// How much storage an exact whole-object read must admit before reading the body.
    fn exact_object_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        self.whole_object_allocation(key, length)
    }
    /// Reads a whole immutable object of the reserved length.
    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.get_reserved_range(key, 0..reservation.length() as u64, reservation).await
    }
    /// Charges any expanded storage window needed for a scan's requested plaintext bytes.
    fn scan_range_allocation(&self, _key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes: 0 })
    }
    /// Reads part of an object without filling a whole-object disk cache on a miss.
    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.get_reserved_range(key, range, reservation).await
    }
    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        self.get_reserved_scan_range(key, range, reservation).await
    }
    async fn get_reserved_versioned_scan_range(
        &self, key: &ObjectKey, version: &rtdb_value::position::PhysicalObjectVersion, length: u64,
        range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        let ctx = reservation.read_context(&crate::ReadContext::foreground());
        let observed = match self.bind_read_context(&crate::ReadContextSource::fixed(ctx)) {
            Some(bound) => bound.observe_object(key, ObservedRead::Range(range)).await?,
            None => self.observe_object(key, ObservedRead::Range(range)).await?,
        };
        if observed.version.as_ref() != Some(version) {
            return Err(Error::Remote { key: key.to_string(), message: "read did not supply the published object version".into() });
        }
        reservation.finish(observed.value)
    }
    /// Reads exactly the requested provider extent while allowing reuse of cached coverage.
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, _priority: ReadPriority,
    ) -> Result<RetainedBytes> {
        match version {
            Some(version) => self.get_reserved_versioned_scan_range(key, version, length, range, reservation).await,
            None => self.get_reserved_scan_range_with_length(key, length, range, reservation).await,
        }
    }
    async fn get_reserved_scan_chunks(&self, fetch: ScanFetch, mut publish: ScanSink) -> Result<()> {
        fetch.validate()?;
        let ScanFetch { key, length, version, range, ends, reservation } = fetch;
        let bytes = match version {
            Some(version) => self.get_reserved_versioned_scan_range(&key, &version, length, range.clone(), reservation).await?,
            None => self.get_reserved_scan_range_with_length(&key, length, range.clone(), reservation).await?,
        };
        if bytes.len() as u64 != range.end - range.start {
            return Err(Error::Task("Scan fetch returned a different byte count".into()));
        }
        let mut start = range.start;
        for end in ends {
            publish(start..end, bytes.slice((start - range.start) as usize..(end - range.start) as usize))?;
            start = end;
        }
        Ok(())
    }
    fn get_reserved_scan_ranges(self: Arc<Self>, read: ScanRead) -> futures::stream::BoxStream<'static, Result<RetainedBytes>>
    where Self: 'static {
        use futures::StreamExt;
        futures::stream::iter(read.ranges).then(move |ScanRange { range, reservation, .. }| {
            let key = read.key.clone();
            let version = read.version.clone();
            let store = Arc::clone(&self);
            async move {
                store.get_reserved_exact_scan_range(&key, read.length, version.as_ref(), range, reservation, read.priority).await
            }
        }).boxed()
    }
}
