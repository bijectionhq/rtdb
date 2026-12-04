//! Sealed immutable objects with provider-owned data key slots.

pub mod cipher;
pub mod keyrings;
pub mod unit;
pub mod unit_store;
pub mod view;
pub mod plaintext_cache;
mod classic;
mod delivery;
mod passthrough;
mod publication;
pub use passthrough::{Passthrough, Register};
pub use publication::{PublicationSealing, PUBLICATION_ID_BYTES};
pub use delivery::{DeliveryDeadline, DeliveryIo, current_delivery_deadline, PlaintextDelivery, PlaintextDependencies, PlaintextReleaseCheck, PlaintextScopes, PlaintextView, ReleasePermit, drain_unit_delivery, PLAINTEXT_DELIVERY_WINDOW};
pub(crate) use classic::LOG_SEAL_OVERHEAD;
pub use classic::{ClassicKeyVault, ClassicObjectKeys, LocalErasureCustody, LocalErasureEnrollment, open_local_enrollment, KAFKA_LOG_SEAL_OVERHEAD, KafkaFrameKeys, KafkaPrefixRetirement};

/// A tempdir that ClassicKeyVault::open accepts: tempfile creates directories with the default 0755.
#[cfg(test)]
pub(crate) fn private_tempdir() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    tempfile::Builder::new().permissions(std::fs::Permissions::from_mode(0o700)).tempdir().unwrap()
}

use std::{ops::Range, path::Path, sync::Arc};
use crate::ReservedReads;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_types::{Anomaly, Result};

use crate::{
    Error, ObjectKey, ObjectObservation, ObjectRead, ObjectReadAllocation, ObjectStore, ObservedRead, ReadReservation,
    RetainedBytes, StoredObject, cache::reserve_read, object_store::{ScanRange, ScanRead},
};
use crate::cache_metrics::refused_retries;
use cipher::{
    Cipher,
    object::{self, FramedObject},
};

#[async_trait]
pub trait ObjectCipher: Send + Sync {
    async fn operate(
        &self,
        name: &ObjectKey,
        operation: UnitOperation,
    ) -> crate::Result<UnitOutput>;

    /// An enclosing provider lease can shorten a unit delivery grant.
    fn delivery_deadline(&self) -> Option<tokio::time::Instant> { None }

    async fn withdraw(&self, _name: &ObjectKey) -> crate::Result<()> {
        Err(Error::Closed(
            "The object cipher has no Classic withdrawal authority".into(),
        ))
    }

    async fn withdraw_all(&self, names: &[ObjectKey]) -> crate::Result<()> {
        for name in names { self.withdraw(name).await?; }
        Ok(())
    }
}

pub enum UnitOperation {
    Seal(Bytes),
    SealPrefixedObject { prefix: Bytes, body: Bytes },
    SealFile { prefix: Bytes, file: object::FramedFile },
    Open(Bytes),
    CompareSealed { existing: Bytes, expected: Bytes },
    OpenRetained(RetainedBytes),
    Header(Bytes),
    Frames(FramedObject, Range<usize>, Bytes),
    OpenFramedPrefix { length: usize, end: usize, sealed: Bytes },
    SealValue(String, Bytes),
    SealPrefixedValue { associated: String, prefix: Bytes, body: Bytes },
    OpenValue(String, Bytes),
    AtLogicalName(ObjectKey, Box<UnitOperation>),
    Grant,
}

impl UnitOperation {
    pub fn provisions(&self) -> bool {
        match self {
            Self::Seal(_) | Self::SealPrefixedObject { .. } | Self::SealFile { .. }
            | Self::SealValue(..) | Self::SealPrefixedValue { .. } => true,
            Self::AtLogicalName(_, operation) => operation.provisions(),
            _ => false,
        }
    }

    pub fn apply(self, key: &Cipher, name: &ObjectKey) -> crate::Result<UnitOutput> {
        match self {
            Self::Grant => Ok(UnitOutput::Granted),
            Self::Seal(body) => key.seal_object(name, &body).map(UnitOutput::Bytes),
            Self::SealPrefixedObject { prefix, body } => key
                .seal_object_prefixed(name, &prefix, &body)
                .map(UnitOutput::Bytes),
            Self::SealFile { prefix, file } => file.seal(key, name, &prefix).map(UnitOutput::Bytes),
            Self::Open(sealed) => key.open_object(name, &sealed).map(UnitOutput::Bytes),
            Self::CompareSealed { existing, expected } => {
                let existing_plaintext = key.open_object(name, &existing)?;
                drop(existing);
                let expected = key.open_object(name, &expected)?;
                Ok(UnitOutput::Matches(existing_plaintext == expected))
            }
            Self::OpenRetained(sealed) => key
                .open_object(name, sealed.as_slice())
                .map(UnitOutput::Bytes),
            Self::Header(sealed) => {
                FramedObject::open_header(key, name, &sealed).map(UnitOutput::Header)
            }
            Self::Frames(layout, frames, sealed) => layout
                .open_frames(key, name, frames, &sealed)
                .map(UnitOutput::Bytes),
            Self::OpenFramedPrefix { length, end, sealed } => {
                let (header, frames) = sealed.split_at_checked(object::SEALED_HEADER_BYTES)
                    .ok_or_else(|| Error::ConflictingObject(name.to_string()))?;
                let layout = FramedObject::open_header(key, name, header)?;
                if layout.length() != length { return Err(Error::ConflictingObject(name.to_string())); }
                let covering = layout.covering_frames(name, &(0..end as u64))?;
                let plaintext = layout.open_frames(key, name, covering, frames)?;
                if plaintext.len() == end { return Ok(UnitOutput::Bytes(plaintext)); }
                let wanted = plaintext.get(..end).ok_or_else(|| Error::ConflictingObject(name.to_string()))?;
                Ok(UnitOutput::Bytes(Bytes::copy_from_slice(wanted)))
            }
            Self::SealValue(associated, body) => key
                .seal_deterministic(&associated, &body)
                .map(UnitOutput::Bytes),
            Self::SealPrefixedValue { associated, prefix, body } => key
                .seal_deterministic_prefixed(&associated, &prefix, &body)
                .map(UnitOutput::Bytes),
            Self::OpenValue(associated, sealed) => {
                key.open(&associated, &sealed).map(UnitOutput::Bytes)
            }
            Self::AtLogicalName(logical, operation) => operation.apply(key, &logical),
        }
    }

    pub async fn apply_async(self, key: &Cipher, name: &ObjectKey) -> crate::Result<UnitOutput> {
        let mut operation = self;
        let mut logical_name = None;
        while let Self::AtLogicalName(logical, inner) = operation {
            logical_name = Some(logical);
            operation = *inner;
        }
        let name = logical_name.as_ref().unwrap_or(name);
        match operation {
            Self::SealFile { prefix, file } => file.seal_async(key, name, &prefix).await.map(UnitOutput::Bytes),
            operation => operation.apply(key, name),
        }
    }
}

pub enum UnitOutput {
    Bytes(Bytes),
    Matches(bool),
    Header(FramedObject),
    Granted,
    HeldGrant { until: Option<tokio::time::Instant>, custody: Arc<dyn Send + Sync> },
}

impl UnitOutput {
    fn matches(self) -> crate::Result<bool> {
        match self {
            Self::Matches(matches) => Ok(matches),
            _ => Err(Error::Task("Expected a sealed object comparison".into())),
        }
    }

    pub fn bytes(self) -> crate::Result<Bytes> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            _ => Err(Error::Task("Expected unit bytes".into())),
        }
    }

    fn granted(self) -> crate::Result<(Option<tokio::time::Instant>, Option<Arc<dyn Send + Sync>>)> {
        match self {
            Self::Granted => Ok((None, None)),
            Self::HeldGrant { until, custody } => Ok((until, Some(custody))),
            _ => Err(Error::Task("Expected a key owner’s delivery grant".into())),
        }
    }

    pub fn header(self) -> crate::Result<FramedObject> {
        match self {
            Self::Header(header) => Ok(header),
            _ => Err(Error::Task("Expected a sealed unit header".into())),
        }
    }
}

pub struct EncryptingStore {
    inner: Arc<dyn ObjectStore>,
    keys: ObjectKeys,
    published: Option<PublicationSealing>,
    classic_control: Option<ObjectKey>,
    local_erasure_custody: Option<Arc<LocalErasureCustody>>,
}

enum ObjectKeys {
    Deployment { cipher: Cipher, delivery: Option<Arc<dyn ObjectCipher>> },
    Units(Arc<dyn ObjectCipher>),
}

impl EncryptingStore {
    pub fn new(inner: Arc<dyn ObjectStore>, key: &[u8]) -> Result<Self> {
        Ok(Self {
            inner,
            keys: ObjectKeys::Deployment { cipher: Cipher::new(key)?, delivery: None },
            published: None,
            classic_control: None,
            local_erasure_custody: None,
        })
    }

    /// Opens a deployment-key store whose custody owner can confirm answer delivery.
    pub fn with_deployment_delivery(
        inner: Arc<dyn ObjectStore>, key: &[u8], authority: Arc<dyn ObjectCipher>,
    ) -> Result<Self> {
        Ok(Self {
            inner,
            keys: ObjectKeys::Deployment { cipher: Cipher::new(key)?, delivery: Some(authority) },
            published: None,
            classic_control: None,
            local_erasure_custody: None,
        })
    }

    pub fn with_units(inner: Arc<dyn ObjectStore>, ledger: Arc<dyn ObjectCipher>) -> Self {
        Self {
            inner,
            keys: ObjectKeys::Units(ledger),
            published: None,
            classic_control: None,
            local_erasure_custody: None,
        }
    }

    pub fn with_publications(mut self, published: PublicationSealing) -> Self {
        self.published = Some(published);
        self
    }

    pub fn published(inner: Arc<dyn ObjectStore>, sealing: PublicationSealing) -> Self {
        Self::with_units(inner, sealing.ledger()).with_publications(sealing)
    }

    fn publication(&self, key: &ObjectKey) -> Option<&PublicationSealing> {
        self.published.as_ref().filter(|scope| scope.applies(key))
    }

    fn sealed_size(&self, key: &ObjectKey, length: usize) -> crate::Result<usize> {
        object::sealed_size(key, length)?.checked_add(self.publication(key).map_or(0, |_| PUBLICATION_ID_BYTES))
            .ok_or_else(|| Error::Task("Sealed publication length overflow".into()))
    }

    fn plain(&self, stored: StoredObject) -> crate::Result<StoredObject> {
        let overhead = self.publication(&stored.key).map_or(0, |_| PUBLICATION_ID_BYTES as u64);
        let body = stored.size.checked_sub(overhead).ok_or_else(|| Error::ConflictingObject(stored.key.to_string()))?;
        Ok(StoredObject { size: object::plaintext_size(&stored.key, body)?, ..stored })
    }
    fn with_local_erasure_custody(mut self, custody: Option<Arc<LocalErasureCustody>>) -> Self {
        self.local_erasure_custody = custody;
        self
    }

    fn with_classic_control(mut self, marker: ObjectKey) -> Self {
        self.classic_control = Some(marker);
        self
    }

    async fn crypt(&self, name: &ObjectKey, operation: UnitOperation) -> crate::Result<UnitOutput> {
        match &self.keys {
            ObjectKeys::Deployment { cipher, delivery } => {
                let reads_plaintext = !operation.provisions();
                let output = operation.apply_async(cipher, name).await?;
                if reads_plaintext && let Some(authority) = delivery {
                    PlaintextView::track(authority, name)?;
                }
                Ok(output)
            }
            ObjectKeys::Units(ledger) => {
                let reads_plaintext = !operation.provisions();
                let output = ledger.operate(name, operation).await?;
                if reads_plaintext { PlaintextView::track(ledger, name)?; }
                Ok(output)
            }
        }
    }

    async fn seal(&self, key: &ObjectKey, plaintext: Bytes) -> crate::Result<Bytes> {
        if let Some(publication) = self.publication(key) {
            return publication.seal(key, plaintext).await;
        }
        self.crypt(key, UnitOperation::Seal(plaintext))
            .await?
            .bytes()
    }

    async fn open(&self, key: &ObjectKey, sealed: Bytes) -> crate::Result<Bytes> {
        if let Some(publication) = self.publication(key) {
            return publication.open(key, sealed).await;
        }
        self.crypt(key, UnitOperation::Open(sealed)).await?.bytes()
    }

    async fn open_retained(&self, key: &ObjectKey, sealed: RetainedBytes) -> crate::Result<Bytes> {
        if let Some(publication) = self.publication(key) {
            return publication.open_retained(key, sealed).await;
        }
        self.crypt(key, UnitOperation::OpenRetained(sealed)).await?.bytes()
    }

    /// The plaintext the object at `key` opens to, for a retry's comparison, opened in memory and never cached.
    /// Only an object sealed under this store's own keys can read as identical: one stored unsealed, under keys
    /// retired or destroyed, or that does not open refuses with an incident ([`refused_retry`]), and one sealed for
    /// another publication origin is a conflict.
    async fn existing_for_put(&self, key: &ObjectKey) -> crate::Result<Option<Bytes>> {
        let sealed = match self.inner.read_object(key, ObjectRead::Fresh).await {
            Ok(sealed) => sealed,
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        if let Some(publication) = self.publication(key) {
            match publication.sealed_here(&sealed) {
                Some(true) => {}
                Some(false) => return Err(Error::ConflictingObject(key.to_string())),
                None => return Err(refused_retry(key, Error::CorruptUnit { key: key.to_string(), reason: "no publication envelope".into() })),
            }
        }
        self.open(key, sealed).await.map(Some).map_err(|error| refused_retry(key, error))
    }

    async fn seal_missing(&self, key: &ObjectKey, bytes: Bytes) -> crate::Result<Option<Bytes>> {
        match self.existing_for_put(key).await? {
            Some(existing) if existing == bytes => Ok(None),
            Some(_) => Err(Error::ConflictingObject(key.to_string())),
            None => Ok(Some(self.seal(key, bytes).await?)),
        }
    }

    async fn put_framed_file(
        &self, key: &ObjectKey, source: &Path, with_publication: bool,
    ) -> crate::Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let source = source.to_path_buf();
        let file = tokio::task::spawn_blocking(move || object::prepare_file(source))
            .await.map_err(|error| Error::Task(error.to_string()))??;
        self.put_prepared_file(key, file, with_publication).await
    }

    async fn put_prepared_file(&self, key: &ObjectKey, file: object::PreparedFile, with_publication: bool)
        -> crate::Result<Option<rtdb_types::PhysicalObjectPublication>> {
        use object::PreparedFile;

        let file = match file {
            PreparedFile::Framed(file) => file,
            PreparedFile::Buffered(body) => {
                return if with_publication {
                    self.write(key, body, crate::Precondition::AbsentOrIdentical).await
                } else {
                    self.put(key, body).await.map(|()| None)
                };
            }
        };
        if (!with_publication || matches!(self.keys, ObjectKeys::Units(_)))
            && let Some(existing) = self.existing_for_put(key).await?
        {
            if !file.matches(&existing).await? {
                return Err(Error::ConflictingObject(key.to_string()));
            }
            return if with_publication { crate::provider_publication::of(&*self.inner).retirement_publication(key).await } else { Ok(None) };
        }
        let publication = self.publication(key);
        let sealed = match publication {
            Some(publication) => publication.seal_file(key, file).await?,
            None => self.crypt(key, UnitOperation::SealFile { prefix: Bytes::new(), file }).await?.bytes()?,
        };
        let written = if with_publication {
            self.inner.write(key, sealed.clone(), crate::Precondition::AbsentOrIdentical).await
        } else {
            self.inner.put(key, sealed.clone()).await.map(|()| None)
        };
        if !matches!(written, Err(Error::ConflictingObject(_))) {
            return written;
        }
        let existing = match self.inner.read_object(key, ObjectRead::Fresh).await {
            Err(Error::MissingObject(_)) => return written,
            result => result?,
        };
        let matches = match publication {
            Some(publication) => match publication.sealed_here(&existing) {
                Some(true) => publication.matches_sealed(key, existing, sealed).await,
                Some(false) => Ok(false),
                None => Err(Error::CorruptUnit { key: key.to_string(), reason: "no publication envelope".into() }),
            },
            None => self.crypt(key, UnitOperation::CompareSealed { existing, expected: sealed }).await.and_then(|output| output.matches()),
        }.map_err(|error| refused_retry(key, error))?;
        if !matches {
            return written;
        }
        if with_publication { crate::provider_publication::of(&*self.inner).retirement_publication(key).await } else { Ok(None) }
    }

    fn coalesces_scan_ranges(&self, key: &ObjectKey) -> bool {
        matches!(self.keys, ObjectKeys::Deployment { delivery: None, .. })
            && self.publication(key).is_none()
            && object::primary_data(key.as_str())
            && self.supports_scan_ranges(key)
    }

    async fn read_scan_group(
        &self, key: &ObjectKey, length: u64, priority: crate::ReadPriority,
        memory: &Arc<rtdb_types::MemoryBudget>, pages: &[ScanRange],
    ) -> crate::Result<RetainedBytes> {
        let start = pages.first().expect("nonempty scan group").range.start;
        let end = pages.last().expect("nonempty scan group").range.end;
        for page in pages { page.reservation.check_range(&page.range)?; }
        let bytes = usize::try_from(end - start)
            .map_err(|_| Error::Task("Scan group exceeds addressable memory".into()))?;
        let allocation = self.scan_range_allocation(key, bytes)?;
        let reservation = reserve_read(bytes, allocation, |requested| {
            memory.reserve(requested).map_err(|_| Error::MemoryLimit {
                requested, limit: memory.limit_bytes(), retained: memory.used_bytes(),
            })
        })?;
        tracing::trace!(target: "rtdb_storage::scan", pages = pages.len(), bytes, "Reading adjacent encrypted pages");
        self.read_published_frames(key, length, None, start..end, reservation, priority).await
    }

    async fn read_published_frames(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_types::PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: crate::ReadPriority,
    ) -> crate::Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        if range.is_empty() { return reservation.finish(Bytes::new()); }
        if !self.supports_scan_ranges(key)
            || !reservation.covers(&self.scan_range_allocation(key, reservation.length())?)
        {
            return Err(Error::Closed("Encrypted scan range has no scratch reservation".into()));
        }
        let length = usize::try_from(length).map_err(|_| Error::Task("Encrypted object length overflow".into()))?;
        let publication = self.publication(key);
        let prefix = publication.map_or(0, |_| PUBLICATION_ID_BYTES);
        let sealed_length = self.sealed_size(key, length)? as u64;
        let read = |extent: Range<u64>| async {
            let size = usize::try_from(extent.end - extent.start)
                .map_err(|_| Error::Task("Encrypted range exceeds addressable memory".into()))?;
            let source = reservation.scratch_read(size, self.inner.reserved_reads().scan_range_allocation(key, size)?)?;
            let sealed = reservation.retaining_io(self.inner.reserved_reads().get_reserved_exact_scan_range(
                key, sealed_length, version, extent, source, priority,
            )).await?;
            Ok::<_, Error>(Bytes::from_owner(sealed))
        };
        let plaintext = if range.start == 0 {
            let end = reservation.length();
            let sealed_end = prefix + object::sealed_prefix_end(key, length, end)?;
            let sealed = read(0..sealed_end as u64).await?;
            match publication {
                Some(publication) => publication.open_framed_prefix(key, length, end, sealed).await?,
                None => self.crypt(key, UnitOperation::OpenFramedPrefix { length, end, sealed }).await?.bytes()?,
            }
        } else {
            let header = read(0..(prefix + object::SEALED_HEADER_BYTES) as u64).await?;
            let (layout, origin) = match publication {
                Some(publication) => {
                    let (layout, origin) = publication.header(key, header).await?;
                    (layout, Some((publication, origin)))
                }
                None => (self.crypt(key, UnitOperation::Header(header)).await?.header()?, None),
            };
            if layout.length() != length { return Err(Error::ConflictingObject(key.to_string())); }
            let frames = layout.covering_frames(key, &range)?;
            let physical = layout.physical_range(&frames);
            let sealed = read(prefix as u64 + physical.start..prefix as u64 + physical.end).await?;
            let operation = UnitOperation::Frames(layout, frames, sealed);
            let plaintext = match origin {
                Some((publication, origin)) => publication.operate(key, origin, operation).await?,
                None => self.crypt(key, operation).await?,
            }.bytes()?;
            frame_window(key, plaintext, &range)?
        };
        reservation.finish(plaintext)
    }

    async fn read_frames(
        &self,
        key: &ObjectKey,
        range: Range<u64>,
    ) -> crate::Result<ObjectObservation<Bytes>> {
        use object::SEALED_HEADER_BYTES;

        let head = self.inner.observe_head(key).await?;
        let publication = self.publication(key);
        let prefix = publication.map_or(0, |_| PUBLICATION_ID_BYTES as u64);
        let header = self
            .inner
            .observe_object(key, ObservedRead::Range(0..prefix + SEALED_HEADER_BYTES as u64))
            .await?;
        let (layout, origin) = match publication {
            Some(publication) => {
                let (layout, origin) = publication.header(key, header.value).await?;
                (layout, Some((publication, origin)))
            }
            None => (self.crypt(key, UnitOperation::Header(header.value)).await?.header()?, None),
        };
        if header.version != head.version
            || head.value.size != self.sealed_size(key, layout.length())? as u64
        {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        let frames = layout.covering_frames(key, &range)?;
        if frames.is_empty() {
            return Ok(ObjectObservation {
                value: Bytes::new(),
                version: header.version,
            });
        }
        let physical = layout.physical_range(&frames);
        let sealed = self
            .inner
            .observe_object(key, ObservedRead::Range(prefix + physical.start..prefix + physical.end))
            .await?;
        if sealed.version != header.version {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        let operation = UnitOperation::Frames(layout, frames, sealed.value);
        let plaintext = match origin {
            Some((publication, origin)) => publication.operate(key, origin, operation).await?,
            None => self.crypt(key, operation).await?,
        }.bytes()?;
        Ok(ObjectObservation {
            value: frame_window(key, plaintext, &range)?,
            version: sealed.version,
        })
    }
}

fn frame_window(key: &ObjectKey, plaintext: Bytes, range: &Range<u64>) -> crate::Result<Bytes> {
    let start = range.start as usize % object::FRAME_BYTES;
    let end = start + (range.end - range.start) as usize;
    if start == 0 && end == plaintext.len() { return Ok(plaintext); }
    let wanted = plaintext.get(start..end).ok_or_else(|| Error::ConflictingObject(key.to_string()))?;
    Ok(Bytes::copy_from_slice(wanted))
}

/// `error`, met opening the object a retry compares against: a provider failure stands, and anything else means the
/// object is not one this store sealed, so the retry refuses with an incident, counted under
/// [`refused_retries::NAME`], rather than skip the write.
fn refused_retry(key: &ObjectKey, error: Error) -> Error {
    match error {
        Error::Remote { .. } | Error::Io { .. } | Error::Closed(_) | Error::PermissionDenied { .. }
        | Error::ReadLeaseExpired { .. } | Error::MemoryLimit { .. } | Error::IoLaneFull | Error::ReadQueueFull
        | Error::ReadTransferLimit { .. } | Error::MissingObject(_) => error,
        Error::KeyPunctured { .. } | Error::UnitKeyMissing { .. } => {
            refused_retries::record_keyring_retired();
            tracing::error!(metric = refused_retries::NAME, incident = refused_retries::KEYRING_RETIRED, object = %key,
                "A retried write found its key holding an object sealed under keys retired or destroyed");
            Error::KeyPunctured { key: key.to_string() }
        }
        error => {
            refused_retries::record_unsealed();
            tracing::error!(metric = refused_retries::NAME, incident = refused_retries::UNSEALED, object = %key, %error,
                "A retried write found its key holding an object stored unsealed or not sealed under this store's keys");
            Error::CorruptUnit { key: key.to_string(), reason: "the existing object is not sealed under this store's keys".into() }
        }
    }
}

impl EncryptingStore {
    async fn observe_exact(
        &self,
        key: &ObjectKey,
        length: usize,
    ) -> crate::Result<ObjectObservation<Bytes>> {
        let exact = self.sealed_size(key, length)?;
        let observed = self.inner.observe_object(key, ObservedRead::Exact(exact)).await?;
        Ok(ObjectObservation {
            value: self.open(key, observed.value).await?,
            version: observed.version,
        })
    }
    async fn plain_range(&self, key: &ObjectKey, range: Range<u64>) -> crate::Result<Bytes> {
        if object::framed(key) {
            return Ok(self.observe_plain_range(key, range).await?.value);
        }
        let plaintext = self.read_object(key, ObjectRead::Whole).await?;
        let length = plaintext.len() as u64;
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange {
                key: key.to_string(),
                start: range.start,
                end: range.end,
                length,
            });
        }
        Ok(plaintext.slice(range.start as usize..range.end as usize))
    }
    async fn observe_plain_range(
        &self,
        key: &ObjectKey,
        range: Range<u64>,
    ) -> crate::Result<ObjectObservation<Bytes>> {
        if object::framed(key) {
            if !self.supports_scan_ranges(key) {
                return Err(Error::Closed(
                    "The encrypted object has no authenticated ranges".into(),
                ));
            }
            return self.read_frames(key, range).await;
        }
        let length = self.head_fresh(key).await?.size;
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange {
                key: key.to_string(),
                start: range.start,
                end: range.end,
                length,
            });
        }
        let exact = usize::try_from(length)
            .map_err(|_| Error::Task("Encrypted object length overflow".into()))?;
        let observed = self.observe_exact(key, exact).await?;
        Ok(ObjectObservation {
            value: observed
                .value
                .slice(range.start as usize..range.end as usize),
            version: observed.version,
        })
    }
}

#[async_trait]
impl ObjectStore for EncryptingStore {
    fn search_staging(&self) -> Option<&dyn crate::search_staging::SearchStaging> { Some(self) }
    fn provider_publication(&self) -> Option<&dyn crate::provider_publication::ProviderPublication> { Some(self) }
    fn catalog_authority(&self) -> Option<&dyn crate::catalog_authority::CatalogAuthority> { Some(self) }
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    fn reclamation(&self) -> Option<&dyn crate::reclaim::Reclamation> { Some(self) }
    fn apple_sync(&self) -> crate::AppleSync { self.inner.apple_sync() }
    fn local_maintenance_store(&self) -> Option<&crate::LocalStore> {
        if self.classic_control.is_some() {
            self.inner.local_maintenance_store()
        } else {
            None
        }
    }

    async fn require_erasure_catalog(&self, cut: Option<rtdb_types::CatalogCut>) -> Result<()> {
        if self.local_erasure_custody.is_some() {
            let local = self.inner.local_maintenance_store().ok_or_else(|| Anomaly::unsupported(
                "rtdb.storage/erasure-catalog", "The original Local catalog is unavailable"))?;
            local.require_erasure_catalog(cut).await?;
        }
        Ok(())
    }

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> crate::Result<()> {
        if self.local_erasure_custody.is_some() {
            return Err(Error::Closed("An enrolled Local erasure enrollment cannot copy payloads to a separate custody".into()));
        }
        self.put(destination, self.read_object(source, ObjectRead::Whole).await?).await
    }

    fn local_erasure_custody(&self) -> Option<&Arc<LocalErasureCustody>> {
        self.local_erasure_custody.as_ref()
    }

    fn syncs_checkpoints(&self) -> bool {
        self.classic_control.is_some() && self.inner.syncs_checkpoints()
    }
    async fn head(&self, key: &ObjectKey) -> crate::Result<StoredObject> {
        self.inner.head(key).await.and_then(|stored| self.plain(stored))
    }
    async fn head_fresh(&self, key: &ObjectKey) -> crate::Result<StoredObject> {
        self.inner.head_fresh(key).await.and_then(|stored| self.plain(stored))
    }
    async fn observe_head(
        &self,
        key: &ObjectKey,
    ) -> crate::Result<ObjectObservation<StoredObject>> {
        let observed = self.inner.observe_head(key).await?;
        Ok(ObjectObservation {
            value: self.plain(observed.value)?,
            version: observed.version,
        })
    }

    /// Unchecked against a digest: the catalog digest covers the bytes as stored, which this store decrypts without
    /// exposing, and the classic deployments it serves have no zone peers whose copies would need checking.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> crate::Result<Bytes> {
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) => self.open(key, self.inner.read_object(key, ObjectRead::Whole).await?).await,
            ObjectRead::Expecting(sha256) => crate::object_store::read_expecting(self, key, sha256).await,
            ObjectRead::Fresh => self.open(key, self.inner.read_object(key, ObjectRead::Fresh).await?).await,
            ObjectRead::FreshExact(length) => {
                let exact = self.sealed_size(key, length)?;
                self.open(key, self.inner.read_object(key, ObjectRead::FreshExact(exact)).await?).await
            }
            ObjectRead::Range(range) => self.plain_range(key, range).await,
        }
    }
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> crate::Result<ObjectObservation<Bytes>> {
        match read {
            ObservedRead::Exact(length) => self.observe_exact(key, length).await,
            ObservedRead::Range(range) => self.observe_plain_range(key, range).await,
        }
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> crate::Result<()> {
        if object::framed(key) {
            return self.put_framed_file(key, source, false).await.map(|_| ());
        }
        let bytes = tokio::fs::read(source)
            .await
            .map_err(|error| Error::Task(format!("cannot read {}: {error}", source.display())))?;
        self.put(key, Bytes::from(bytes)).await
    }
    async fn put_unit(&self, name: &crate::UnitName, _form: crate::ObjectForm, bytes: Bytes) -> crate::Result<crate::StoredUnit> { crate::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &crate::UnitName, _form: crate::ObjectForm, source: &std::path::Path) -> crate::Result<crate::StoredUnit> { crate::raw_unit::put_file(self, name, source).await }

    async fn write(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
        precondition: crate::Precondition,
    ) -> crate::Result<Option<rtdb_types::PhysicalObjectPublication>> {
        if precondition == crate::Precondition::Absent {
            return self.inner.write(key, self.seal(key, bytes).await?, precondition).await;
        }
        let sealed = if matches!(&self.keys, ObjectKeys::Units(_)) {
            match self.seal_missing(key, bytes.clone()).await? {
                Some(sealed) => sealed,
                None => return crate::provider_publication::of(&*self.inner).retirement_publication(key).await,
            }
        } else {
            self.seal(key, bytes.clone()).await?
        };
        match self.inner.write(key, sealed, precondition).await {
            Err(Error::ConflictingObject(_)) if self.existing_for_put(key).await?.as_ref() == Some(&bytes) => {
                crate::provider_publication::of(&*self.inner).retirement_publication(key).await
            }
            written => written,
        }
    }
    async fn put_file_with_publication(
        &self,
        key: &ObjectKey,
        source: &Path,
    ) -> crate::Result<Option<rtdb_types::PhysicalObjectPublication>> {
        if object::framed(key) {
            return self.put_framed_file(key, source, true).await;
        }
        let bytes = tokio::fs::read(source)
            .await
            .map_err(|error| Error::Task(format!("cannot read {}: {error}", source.display())))?;
        self.write(key, Bytes::from(bytes), crate::Precondition::AbsentOrIdentical).await
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> crate::Result<Vec<StoredObject>> {
        self.inner
            .list(directory)
            .await?
            .into_iter()
            .filter(|object| self.classic_control.as_ref() != Some(&object.key))
            .map(|stored| self.plain(stored))
            .collect()
    }
    async fn delete(&self, key: &ObjectKey) -> crate::Result<()> {
        if self.classic_control.as_ref() == Some(key) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        self.inner.delete(key).await
    }
    async fn forget(&self, key: &ObjectKey) -> crate::Result<()> {
        self.inner.forget(key).await
    }
}

#[async_trait]
impl crate::provider_publication::ProviderPublication for EncryptingStore {
    fn s3_publication_address(&self, key: &ObjectKey) -> Option<(rtdb_types::S3ObjectNamespace, String)> {
        crate::provider_publication::of(&*self.inner).s3_publication_address(key)
    }
    async fn retirement_version(&self, key: &ObjectKey) -> crate::Result<Option<rtdb_types::PhysicalObjectVersion>> {
        crate::provider_publication::of(&*self.inner).retirement_version(key).await
    }
    async fn retirement_publication(&self, key: &ObjectKey) -> crate::Result<Option<rtdb_types::PhysicalObjectPublication>> {
        crate::provider_publication::of(&*self.inner).retirement_publication(key).await
    }
}

#[async_trait::async_trait]
impl crate::search_staging::SearchStaging for EncryptingStore {
    async fn search_staging_owner(&self) -> Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        crate::search_staging::of(&*self.inner).search_staging_owner().await
    }
    fn requires_search_publication(&self) -> bool { crate::search_staging::of(&*self.inner).requires_search_publication() }
}

#[async_trait::async_trait]
impl crate::catalog_authority::CatalogAuthority for EncryptingStore {
    async fn catalog_delivery_lease(&self) -> Result<Option<Arc<crate::ReadLease>>> {
        if self.local_erasure_custody.is_some() {
            return Ok(Some(Arc::new(crate::ReadLease::until(
                tokio::time::Instant::now() + PLAINTEXT_DELIVERY_WINDOW,
            ))));
        }
        Ok(None)
    }
    async fn admit_catalog(
        &self, cut: Option<rtdb_types::CatalogCut>, checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> Result<Option<Arc<dyn Send + Sync>>> {
        crate::catalog_authority::of(&*self.inner).admit_catalog(cut, checkpoint).await
    }
    fn defers_trie_releases(&self) -> bool {
        crate::catalog_authority::of(&*self.inner).defers_trie_releases()
    }
    async fn advance_catalog_floor(&self, installed: rtdb_types::CatalogCut) -> Result<bool> {
        crate::catalog_authority::of(&*self.inner).advance_catalog_floor(installed).await
    }
}

#[async_trait::async_trait]
impl ReservedReads for EncryptingStore {
    fn supports_scan_ranges(&self, key: &ObjectKey) -> bool {
        object::framed(key) && self.inner.reserved_reads().supports_scan_ranges(key)
    }
    fn authenticated_scan_alignment(&self, key: &ObjectKey) -> Option<u64> {
        self.supports_scan_ranges(key).then_some(object::FRAME_BYTES as u64)
    }
    fn keeps_scan_ranges(&self, key: &ObjectKey) -> bool {
        self.coalesces_scan_ranges(key) && self.inner.reserved_reads().keeps_scan_ranges(key)
    }
    fn whole_object_allocation(
        &self,
        key: &ObjectKey,
        length: usize,
    ) -> crate::Result<ObjectReadAllocation> {
        let sealed = self.sealed_size(key, length)?;
        let source = self.inner.reserved_reads().whole_object_allocation(key, sealed)?;
        let scratch_bytes = source
            .retained_bytes
            .checked_add(source.scratch_bytes)
            .ok_or_else(|| Error::Task("Encrypted object allocation size overflow".into()))?;
        Ok(ObjectReadAllocation {
            retained_bytes: length,
            scratch_bytes,
        })
    }
    async fn get_reserved_object(
        &self,
        key: &ObjectKey,
        mut reservation: ReadReservation,
    ) -> crate::Result<RetainedBytes> {
        if !reservation.covers(&ObjectReadAllocation {
            retained_bytes: reservation.length(),
            scratch_bytes: 0,
        }) {
            return Err(Error::Closed(
                "Encrypted object read has no retained reservation".into(),
            ));
        }
        let sealed_length = self.sealed_size(key, reservation.length())?;
        let allocation = self.inner.reserved_reads().whole_object_allocation(key, sealed_length)?;
        let source = reservation.take_scratch_read(sealed_length, allocation)?;
        let sealed = reservation
            .retaining_io(self.inner.reserved_reads().get_reserved_object(key, source))
            .await?;
        let plaintext = reservation
            .retaining_io(self.open_retained(key, sealed))
            .await?;
        reservation.finish(plaintext)
    }
    fn exact_object_allocation(
        &self,
        key: &ObjectKey,
        length: usize,
    ) -> crate::Result<ObjectReadAllocation> {
        let sealed = self.sealed_size(key, length)?;
        let scratch_bytes = sealed
            .checked_mul(3)
            .ok_or_else(|| Error::Task("Encrypted object allocation size overflow".into()))?;
        Ok(ObjectReadAllocation {
            retained_bytes: sealed,
            scratch_bytes,
        })
    }
    async fn get_reserved_range(
        &self,
        key: &ObjectKey,
        range: Range<u64>,
        reservation: ReadReservation,
    ) -> crate::Result<RetainedBytes> {
        if object::framed(key) {
            return self.get_reserved_scan_range(key, range, reservation).await;
        }
        reservation.check_range(&range)?;
        let bytes = reservation.retaining_io(self.read_object(key, ObjectRead::Range(range))).await?;
        reservation.finish(bytes)
    }
    fn scan_range_allocation(
        &self,
        key: &ObjectKey,
        length: usize,
    ) -> crate::Result<ObjectReadAllocation> {
        let overflow = || Error::Task("Encrypted range allocation size overflow".into());
        if !object::framed(key) {
            return Ok(ObjectReadAllocation {
                retained_bytes: length,
                scratch_bytes: 0,
            });
        }
        // Round both edges outwards and allow coexisting provider, decoded and
        // resealed archive buffers. The retained value owns just the requested bytes.
        let expanded = length
            .checked_add(2 * (object::FRAME_BYTES - 1))
            .ok_or_else(overflow)?;
        let scratch_bytes = self.sealed_size(key, expanded)?
            .checked_mul(4)
            .ok_or_else(overflow)?;
        Ok(ObjectReadAllocation {
            retained_bytes: length,
            scratch_bytes,
        })
    }
    async fn get_reserved_scan_range(
        &self,
        key: &ObjectKey,
        range: Range<u64>,
        reservation: ReadReservation,
    ) -> crate::Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if !self.supports_scan_ranges(key)
            || !reservation.covers(&self.scan_range_allocation(key, reservation.length())?)
        {
            return Err(Error::Closed(
                "Encrypted scan range has no scratch reservation".into(),
            ));
        }
        let plaintext = reservation.retaining_io(self.read_object(key, ObjectRead::Range(range))).await?;
        reservation.finish(plaintext)
    }
    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> crate::Result<RetainedBytes> {
        if object::primary_data(key.as_str()) || range.start == 0 && object::run_index(key.as_str()) {
            return self.read_published_frames(key, length, None, range, reservation, crate::ReadPriority::Interactive).await;
        }
        if range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        self.get_reserved_scan_range(key, range, reservation).await
    }
    async fn get_reserved_versioned_scan_range(
        &self, key: &ObjectKey, version: &rtdb_types::PhysicalObjectVersion, length: u64,
        range: Range<u64>, reservation: ReadReservation,
    ) -> crate::Result<RetainedBytes> {
        if object::primary_data(key.as_str()) || range.start == 0 && object::run_index(key.as_str()) {
            return self.read_published_frames(key, length, Some(version), range, reservation, crate::ReadPriority::Interactive).await;
        }
        reservation.check_range(&range)?;
        if range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        let observed = reservation.retaining_io(self.observe_object(key, ObservedRead::Range(range))).await?;
        if observed.version.as_ref() != Some(version) {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        reservation.finish(observed.value)
    }
    fn get_reserved_scan_ranges(self: Arc<Self>, read: ScanRead)
        -> futures::stream::BoxStream<'static, crate::Result<RetainedBytes>> {
        use futures::{StreamExt, TryStreamExt};
        let ScanRead { priority, key, length, version, ranges, query_memory } = read;
        let memory = query_memory.filter(|_| priority == crate::ReadPriority::Scan && version.is_none()
            && self.coalesces_scan_ranges(&key));
        let mut groups: Vec<Vec<ScanRange>> = Vec::new();
        const MAX_GROUP_BYTES: u64 = 2 << 20;
        for page in ranges {
            let adjacent = memory.is_some() && groups.last().is_some_and(|group| {
                let first = &group[0].range;
                let last = &group.last().expect("nonempty scan group").range;
                last.end == page.range.start
                    && page.range.end.checked_sub(first.start).is_some_and(|size| size <= MAX_GROUP_BYTES)
            });
            if adjacent {
                groups.last_mut().expect("adjacent scan group").push(page);
            } else {
                groups.push(vec![page]);
            }
        }
        futures::stream::iter(groups).then(move |pages| {
            let store = Arc::clone(&self);
            let key = key.clone();
            let version = version.clone();
            let memory = memory.clone();
            async move {
                let mut merged = None;
                if let Some(memory) = memory.filter(|_| pages.len() > 1) {
                    match store.read_scan_group(&key, length, priority, &memory, &pages).await {
                        Ok(bytes) => merged = Some((pages[0].range.start, bytes)),
                        Err(Error::MemoryLimit { .. } | Error::ReadTransferLimit { .. }
                            | Error::ConflictingObject(_) | Error::Task(_)) => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(futures::stream::iter(pages).then(move |page| {
                    let store = Arc::clone(&store);
                    let key = key.clone();
                    let version = version.clone();
                    let slice = merged.as_ref().map(|(start, bytes)| {
                        bytes.slice((page.range.start - start) as usize..(page.range.end - start) as usize)
                    });
                    async move {
                        match slice {
                            Some(bytes) => Ok(bytes),
                            None => store.get_reserved_exact_scan_range(
                                &key, length, version.as_ref(), page.range, page.reservation, priority,
                            ).await,
                        }
                    }
                }))
            }
        }).try_flatten().boxed()
    }
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_types::PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: crate::ReadPriority,
    ) -> crate::Result<RetainedBytes> {
        if object::primary_data(key.as_str()) || range.start == 0 && object::run_index(key.as_str()) {
            return self.read_published_frames(key, length, version, range, reservation, priority).await;
        }
        match version {
            Some(version) => self.get_reserved_versioned_scan_range(key, version, length, range, reservation).await,
            None => self.get_reserved_scan_range_with_length(key, length, range, reservation).await,
        }
    }
}

#[async_trait]
impl crate::reclaim::Reclamation for EncryptingStore {
    fn open_ledger(
        &self,
        database: crate::reclaim::kernel::DatabaseId,
        cipher: Arc<crate::sealing::cipher::Cipher>,
    ) -> rtdb_types::Result<crate::reclaim::ledger::ReclamationLedger> {
        crate::reclaim::of(self.inner.as_ref()).open_ledger(database, cipher)
    }

    async fn delete_granted(
        &self,
        deletion: crate::reclaim::deletion::GrantedDeletion,
    ) -> crate::Result<crate::reclaim::deletion::ConfirmedDeletion> {
        crate::reclaim::of(self.inner.as_ref()).delete_granted(deletion).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReservedReads;
    use crate::{ExpectedObject, IoRegion, MemoryStore};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct MeasuredStore {
        inner: MemoryStore,
        gets: AtomicUsize,
        heads: AtomicUsize,
        ranges: std::sync::Mutex<Vec<Range<u64>>>,
        racing_body: std::sync::Mutex<Option<Bytes>>,
    }

    #[async_trait]
    impl ObjectStore for MeasuredStore {
        fn reserved_reads(&self) -> &dyn ReservedReads { self }
        fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
        async fn head(&self, key: &ObjectKey) -> crate::Result<StoredObject> {
            self.heads.fetch_add(1, Ordering::Relaxed);
            self.inner.head(key).await
        }
        async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> crate::Result<()> { self.inner.prefetch_sealed(key, expected).await }
        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> crate::Result<Bytes> {
            match read {
                ObjectRead::Range(range) => {
                    self.ranges.lock().unwrap().push(range.clone());
                    self.inner.read_object(key, ObjectRead::Range(range)).await
                }
                ObjectRead::Fresh => self.read_object(key, ObjectRead::Whole).await,
                ObjectRead::FreshExact(length) => crate::object_store::read_fresh_exact(self, key, length).await,
                read => {
                    self.gets.fetch_add(1, Ordering::Relaxed);
                    self.inner.read_object(key, read).await
                }
            }
        }
        async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: crate::Precondition)
            -> crate::Result<Option<rtdb_types::PhysicalObjectPublication>> {
            let racing_body = self.racing_body.lock().unwrap().take();
            if let Some(racing_body) = racing_body {
                self.inner.put(key, racing_body).await?;
                return Err(Error::ConflictingObject(key.to_string()));
            }
            self.inner.write(key, bytes, precondition).await
        }
        async fn put_file(&self, key: &ObjectKey, source: &Path) -> crate::Result<()> {
            self.inner.put_file(key, source).await
        }
        async fn put_unit(&self, name: &crate::UnitName, _form: crate::ObjectForm, bytes: Bytes) -> crate::Result<crate::StoredUnit> { crate::raw_unit::put(self, name, bytes).await }
        async fn put_unit_file(&self, name: &crate::UnitName, _form: crate::ObjectForm, source: &std::path::Path) -> crate::Result<crate::StoredUnit> { crate::raw_unit::put_file(self, name, source).await }
        async fn list(&self, directory: Option<&ObjectKey>) -> crate::Result<Vec<StoredObject>> {
            self.inner.list(directory).await
        }
        async fn delete(&self, key: &ObjectKey) -> crate::Result<()> {
            self.inner.delete(key).await
        }
    }

    impl ReservedReads for MeasuredStore {
        fn permits_shared_read_cache(&self) -> bool { self.inner.reserved_reads().permits_shared_read_cache() }
    }

    struct MeasuredCipher {
        cipher: Cipher,
        last_frames: AtomicUsize,
    }

    #[async_trait]
    impl ObjectCipher for MeasuredCipher {
        async fn operate(&self, name: &ObjectKey, operation: UnitOperation) -> crate::Result<UnitOutput> {
            let opens_frames = matches!(&operation, UnitOperation::Frames(..));
            let result = operation.apply(&self.cipher, name)?;
            if opens_frames && let UnitOutput::Bytes(bytes) = &result {
                self.last_frames.store(bytes.as_ptr() as usize, Ordering::Relaxed);
            }
            Ok(result)
        }
    }

    struct RetirableCipher {
        cipher: Cipher,
        retired: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl ObjectCipher for RetirableCipher {
        async fn operate(&self, name: &ObjectKey, operation: UnitOperation) -> crate::Result<UnitOutput> {
            if self.retired.load(Ordering::Relaxed) && !operation.provisions() {
                return Err(Error::KeyPunctured { key: name.to_string() });
            }
            operation.apply(&self.cipher, name)
        }
    }

    #[tokio::test]
    async fn a_retried_put_of_identical_plaintext_under_the_same_keys_writes_nothing() {
        let raw = Arc::new(MemoryStore::default());
        let store = EncryptingStore::new(raw.clone(), &[7; 32]).unwrap();
        let key = ObjectKey::new("tables/data").unwrap();
        store.put(&key, Bytes::from_static(b"plaintext")).await.unwrap();
        let stored = raw.read_object(&key, ObjectRead::Whole).await.unwrap();

        store.put(&key, Bytes::from_static(b"plaintext")).await.unwrap();
        assert_eq!(raw.read_object(&key, ObjectRead::Whole).await.unwrap(), stored, "the retry keeps the first sealed bytes");
        assert!(matches!(store.put(&key, Bytes::from_static(b"other")).await, Err(Error::ConflictingObject(_))));
    }

    #[tokio::test]
    async fn a_retried_put_over_an_object_stored_unsealed_refuses_rather_than_skip() {
        let raw = Arc::new(MemoryStore::default());
        let store = EncryptingStore::new(raw.clone(), &[7; 32]).unwrap();
        let key = ObjectKey::new("tables/data").unwrap();
        raw.put(&key, Bytes::from_static(b"plaintext")).await.unwrap();
        let before = refused_retries::unsealed();

        assert!(matches!(store.put(&key, Bytes::from_static(b"plaintext")).await, Err(Error::CorruptUnit { .. })));
        assert!(refused_retries::unsealed() > before, "the refusal is counted");
        assert_eq!(raw.read_object(&key, ObjectRead::Whole).await.unwrap(), Bytes::from_static(b"plaintext"));
    }

    #[tokio::test]
    async fn a_retried_put_over_an_object_whose_keys_are_retired_refuses_rather_than_skip() {
        let raw = Arc::new(MemoryStore::default());
        let cipher = Arc::new(RetirableCipher { cipher: Cipher::new(&[7; 32]).unwrap(), retired: Default::default() });
        let store = EncryptingStore::with_units(raw.clone(), cipher.clone());
        let key = ObjectKey::new("tables/data").unwrap();
        store.put(&key, Bytes::from_static(b"plaintext")).await.unwrap();
        let stored = raw.read_object(&key, ObjectRead::Whole).await.unwrap();
        cipher.retired.store(true, Ordering::Relaxed);
        let before = refused_retries::keyring_retired();

        assert!(matches!(store.put(&key, Bytes::from_static(b"plaintext")).await, Err(Error::KeyPunctured { .. })));
        assert!(refused_retries::keyring_retired() > before, "the refusal is counted");
        assert_eq!(raw.read_object(&key, ObjectRead::Whole).await.unwrap(), stored);
    }

    #[tokio::test]
    async fn encrypted_scan_coalesces_adjacent_pages_and_preserves_sparse_reads() -> Result<()> {
        use futures::TryStreamExt;
        let raw = Arc::new(MeasuredStore::default());
        let store = Arc::new(EncryptingStore::new(raw.clone(), &[7; 32])?);
        let key = ObjectKey::new("tables/orders/data/l00-rc-b00.arrow")?;
        let frame = object::FRAME_BYTES as u64;
        let length = 4 * frame;
        let body = Bytes::from((0..length).map(|position| (position / frame) as u8).collect::<Vec<_>>());
        store.put(&key, body.clone()).await?;
        let memory = rtdb_types::MemoryBudget::new(24 << 20);
        for (ranges, expected) in [(vec![frame..2*frame, 2*frame..3*frame, 3*frame..4*frame], 2),
                                   (vec![frame..2*frame, 3*frame..4*frame], 4)] {
            raw.ranges.lock().unwrap().clear();
            let requests = ranges.iter().map(|range| {
                let bytes = (range.end - range.start) as usize;
                let allocation = store.reserved_reads().scan_range_allocation(&key, bytes)?;
                let reservation = reserve_read(bytes, allocation, |bytes| memory.reserve(bytes)
                    .map_err(|error| Error::Task(error.to_string())))?;
                Ok(ScanRange { range: range.clone(), reservation, digest: None })
            }).collect::<crate::Result<Vec<_>>>()?;
            let pages = Arc::clone(&store).get_reserved_scan_ranges(ScanRead {
                priority: crate::ReadPriority::Scan, key: key.clone(), length, version: None, ranges: requests,
                query_memory: Some(Arc::clone(&memory)),
            }).try_collect::<Vec<_>>().await?;
            assert_eq!(raw.ranges.lock().unwrap().len(), expected);
            for (page, range) in pages.iter().zip(ranges) {
                assert_eq!(page.as_slice(), &body[range.start as usize..range.end as usize]);
            }
            drop(pages);
            assert_eq!(memory.used_bytes(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn encrypted_scan_returns_the_requested_page_before_a_later_ciphertext_fault() -> Result<()> {
        use futures::StreamExt;
        let raw = Arc::new(MemoryStore::default());
        let store = Arc::new(EncryptingStore::new(raw.clone(), &[7; 32])?);
        let key = ObjectKey::new("tables/orders/data/l00-rc-b00.arrow")?;
        let frame = object::FRAME_BYTES;
        let body = Bytes::from(vec![5; 3 * frame]);
        store.put(&key, body).await?;
        let mut ciphertext = raw.read_object(&key, ObjectRead::Whole).await?.to_vec();
        let corrupt = object::SEALED_HEADER_BYTES + 2 * (frame + cipher::SEALED_OVERHEAD) + 32;
        ciphertext[corrupt] ^= 1;
        raw.delete(&key).await?;
        raw.put(&key, ciphertext.into()).await?;

        let memory = rtdb_types::MemoryBudget::new(8 << 20);
        let mut ranges = Vec::new();
        for index in 1..3 {
            let allocation = store.reserved_reads().scan_range_allocation(&key, frame)?;
            let reservation = reserve_read(frame, allocation, |bytes| memory.reserve(bytes)
                .map_err(|error| Error::Task(error.to_string())))?;
            ranges.push(ScanRange { range: (index * frame) as u64..((index + 1) * frame) as u64,
                reservation, digest: None });
        }
        let mut pages = store.get_reserved_scan_ranges(ScanRead {
            priority: crate::ReadPriority::Scan, key, length: (3 * frame) as u64, version: None, ranges,
            query_memory: Some(memory),
        });
        assert_eq!(pages.next().await.unwrap()?.as_slice(), vec![5; frame]);
        assert!(pages.next().await.unwrap().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn sealed_run_index_prefix_uses_one_range_and_checks_the_authenticated_length() -> Result<()> {
        let raw = Arc::new(MeasuredStore::default());
        let store = EncryptingStore::new(raw.clone(), &[7; 32])?;
        let key = ObjectKey::new("tables/orders/meta/l00-rc-b00.arrow")?;
        let body = Bytes::from(vec![19; object::FRAME_BYTES + 100]);
        store.put(&key, body.clone()).await?;
        let memory = rtdb_types::MemoryBudget::new(4 << 20);
        let length = body.len() as u64;
        let heads_before_read = raw.heads.load(Ordering::Relaxed);
        let read = |bytes: usize| -> Result<ReadReservation> {
            let allocation = store.reserved_reads().scan_range_allocation(&key, bytes)?;
            Ok(ReadReservation::funded(bytes, memory.reserve(allocation.retained_bytes)?, Some(memory.reserve(allocation.scratch_bytes)?)))
        };

        for end in [1024, object::FRAME_BYTES + 1, body.len()] {
            raw.ranges.lock().unwrap().clear();
            let value = store.reserved_reads().get_reserved_scan_range_with_length(&key, length, 0..end as u64, read(end)?).await?;
            let expected_end = object::sealed_prefix_end(&key, body.len(), end)? as u64;
            assert_eq!(raw.ranges.lock().unwrap().as_slice(), [0..expected_end]);
            assert_eq!(value.as_slice(), &body[..end]);
            assert_eq!(memory.used_bytes(), end);
            drop(value);
            assert_eq!(memory.used_bytes(), 0);
        }
        assert_eq!(raw.heads.load(Ordering::Relaxed), heads_before_read);
        let mismatched = store.reserved_reads().get_reserved_scan_range_with_length(&key, length + 1, 0..1024, read(1024)?).await;
        assert!(matches!(mismatched, Err(Error::ConflictingObject(_))));
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn sealed_run_index_prefix_keeps_its_exact_ciphertext_extent_in_the_disk_cache() -> Result<()> {
        let raw = Arc::new(MeasuredStore::default());
        let directory = tempfile::tempdir().unwrap();
        let memory = rtdb_types::MemoryBudget::new(8 << 20);
        let cache = crate::disk_cache::DiskCache::open(directory.path(), 8 << 20, Arc::clone(&memory))?;
        let cached = cache.scope(ObjectKey::new("scope")?, raw.clone())?;
        let store = EncryptingStore::new(cached, &[7; 32])?;
        let key = ObjectKey::new("tables/orders/meta/l00-rc-b00.arrow")?;
        let body = Bytes::from(vec![37; 3 * object::FRAME_BYTES]);
        store.put(&key, body.clone()).await?;
        let prefix = 1536;
        let allocation = store.reserved_reads().scan_range_allocation(&key, prefix)?;
        for _ in 0..2 {
            let reservation = ReadReservation::funded(prefix, memory.reserve(allocation.retained_bytes)?,
                Some(memory.reserve(allocation.scratch_bytes)?));
            let opened = store.reserved_reads().get_reserved_scan_range_with_length(&key, body.len() as u64, 0..prefix as u64, reservation).await?;
            assert_eq!(opened.as_slice(), &body[..prefix]);
        }
        let sealed_end = object::sealed_prefix_end(&key, body.len(), prefix)? as u64;
        assert_eq!(raw.ranges.lock().unwrap().as_slice(), [0..sealed_end]);
        cache.close_and_wait().await;
        Ok(())
    }

    #[tokio::test]
    async fn published_primary_range_reuses_its_authenticated_header_and_frames() -> Result<()> {
        let raw = Arc::new(MeasuredStore::default());
        let directory = tempfile::tempdir().unwrap();
        let memory = rtdb_types::MemoryBudget::new(8 << 20);
        let cache = crate::disk_cache::DiskCache::open(directory.path(), 8 << 20, Arc::clone(&memory))?;
        let cached = cache.scope(ObjectKey::new("scope")?, raw.clone())?;
        let store = EncryptingStore::new(cached, &[7; 32])?;
        let key = ObjectKey::new("tables/orders/data/l00-rc-b00.arrow")?;
        let frame_bytes = object::FRAME_BYTES;
        let body = Bytes::from((0..3 * frame_bytes).map(|byte| (byte % 251) as u8).collect::<Vec<_>>());
        store.put(&key, body.clone()).await?;
        let before = raw.heads.load(Ordering::Relaxed);
        let extent = frame_bytes + 19..frame_bytes + 79;
        let allocation = store.reserved_reads().scan_range_allocation(&key, extent.len())?;
        for _ in 0..2 {
            let reservation = ReadReservation::funded(extent.len(), memory.reserve(allocation.retained_bytes)?,
                Some(memory.reserve(allocation.scratch_bytes)?));
            let opened = store.reserved_reads().get_reserved_scan_range_with_length(
                &key, body.len() as u64, extent.start as u64..extent.end as u64, reservation,
            ).await?;
            assert_eq!(opened.as_slice(), &body[extent.clone()]);
        }
        let first = object::sealed_prefix_end(&key, body.len(), frame_bytes)? as u64;
        let last = object::sealed_prefix_end(&key, body.len(), 2 * frame_bytes)? as u64;
        assert_eq!(raw.ranges.lock().unwrap().as_slice(), [0..object::SEALED_HEADER_BYTES as u64, first..last]);
        assert_eq!(raw.heads.load(Ordering::Relaxed), before);
        cache.close_and_wait().await;
        Ok(())
    }

    #[tokio::test]
    async fn sealed_ranges_reuse_exact_decrypted_buffers_and_charge_only_requested_bytes() -> Result<()> {
        const FRAME: usize = object::FRAME_BYTES;
        let cipher = Arc::new(MeasuredCipher {
            cipher: Cipher::new(&[7; 32])?,
            last_frames: AtomicUsize::new(0),
        });
        let store = EncryptingStore::with_units(Arc::new(MemoryStore::default()), cipher.clone());
        let body = Bytes::from((0..2 * FRAME + 7).map(|offset| (offset % 251) as u8).collect::<Vec<_>>());
        let key = ObjectKey::new("tables/orders/data/l00-rc-b00.arrow")?;
        store.put(&key, body.clone()).await?;
        let memory = rtdb_types::MemoryBudget::new(4 << 20);

        for (range, exact) in [(FRAME..2 * FRAME, true), (2 * FRAME..body.len(), true), (FRAME - 1..FRAME + 1, false)] {
            let allocation = store.reserved_reads().scan_range_allocation(&key, range.len())?;
            let retained = memory.reserve(allocation.retained_bytes)?;
            let scratch = memory.reserve(allocation.scratch_bytes)?;
            let reservation = ReadReservation::funded(range.len(), retained, Some(scratch));
            let opened = store.reserved_reads().get_reserved_scan_range(&key, range.start as u64..range.end as u64, reservation).await?;
            assert_eq!(opened.as_slice(), &body[range.clone()]);
            assert_eq!(opened.as_slice().as_ptr() as usize == cipher.last_frames.load(Ordering::Relaxed), exact);
            assert_eq!(memory.used_bytes(), range.len());
            drop(opened);
            assert_eq!(memory.used_bytes(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn sealing_byte_path_file_put_uses_original_frame_bytes_and_reads_only_for_retries() -> Result<()> {
        let raw = Arc::new(MeasuredStore::default());
        let store = EncryptingStore::new(raw.clone(), &[7; 32])?;
        let cipher = Cipher::new(&[7; 32])?;
        let source = tempfile::NamedTempFile::new().unwrap();
        let body = vec![23; object::FRAME_BYTES * 2 + 3];
        std::fs::write(source.path(), &body).unwrap();
        let key = ObjectKey::new("tables/orders/data/l00-rc-b00.arrow")?;
        let published = ObjectKey::new("tables/orders/data/l00-rc-b01.arrow")?;
        let metadata = ObjectKey::new("blocks/b00.binpb")?;
        store.put(&metadata, Bytes::from_static(b"catalog")).await?;
        store.put_file(&key, source.path()).await?;
        store.put_file_with_publication(&published, source.path()).await?;
        assert_eq!(raw.gets.load(Ordering::Relaxed), 0);
        for key in [&key, &published] {
            assert_eq!(raw.inner.read_object(key, ObjectRead::Whole).await?, cipher.seal_object(key, &body)?);
            assert_eq!(store.read_object(key, ObjectRead::Whole).await?.as_ref(), body);
        }

        let retry = ObjectKey::new("tables/orders/data/l00-rc-b02.arrow")?;
        let sealed = cipher.seal_object(&retry, &body)?;
        let header_name = format!("\0rtdb-frame-header/v1/{}", retry.as_str());
        let header = cipher.open(&header_name, &sealed[..object::SEALED_HEADER_BYTES])?;
        let mut alternative = cipher.seal(&header_name, &header)?.to_vec();
        alternative.extend_from_slice(&sealed[object::SEALED_HEADER_BYTES..]);
        assert_ne!(alternative.as_slice(), sealed.as_ref());
        *raw.racing_body.lock().unwrap() = Some(alternative.into());
        store.put_file(&retry, source.path()).await?;
        store.put_file(&retry, source.path()).await?;
        assert_eq!(raw.gets.load(Ordering::Relaxed), 4);

        std::fs::write(source.path(), b"different").unwrap();
        assert!(matches!(
            store.put_file(&retry, source.path()).await,
            Err(Error::ConflictingObject(_)),
        ));
        assert!(matches!(
            store.put_file_with_publication(&retry, source.path()).await,
            Err(Error::ConflictingObject(_)),
        ));

        let damaged = ObjectKey::new("tables/orders/data/l00-rc-b03.arrow")?;
        let mut sealed = cipher.seal_object(&damaged, b"different")?.to_vec();
        *sealed.last_mut().unwrap() ^= 1;
        raw.inner.put(&damaged, sealed.into()).await?;
        assert!(matches!(store.put_file(&damaged, source.path()).await, Err(Error::Task(_))));
        Ok(())
    }

    #[tokio::test]
    async fn sealing_byte_path_file_publication_obeys_unit_key_custody() -> Result<()> {
        let vault_dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(vault_dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let raw = Arc::new(MeasuredStore::default());
        let vault = ClassicKeyVault::open(vault_dir.path())?;
        let keys = vault.units(raw.as_ref(), IoRegion::new(), true).await?;
        let store = EncryptingStore::with_units(raw.clone(), keys.clone());
        raw.gets.store(0, Ordering::Relaxed);
        let source = tempfile::NamedTempFile::new().unwrap();
        let body = vec![3; object::FRAME_BYTES + 1];
        std::fs::write(source.path(), &body).unwrap();
        let key = ObjectKey::new("tables/orders/data/l00-rc-b00.arrow")?;
        store.put_file_with_publication(&key, source.path()).await?;
        assert_eq!(raw.gets.load(Ordering::Relaxed), 0);
        assert_eq!(store.read_object(&key, ObjectRead::Whole).await?.as_ref(), body);
        let from_buffer = keys.operate(&key, UnitOperation::Seal(body.into())).await?.bytes()?;
        assert_eq!(raw.inner.read_object(&key, ObjectRead::Whole).await?, from_buffer);
        store.put_file_with_publication(&key, source.path()).await?;

        keys.withdraw(&key).await?;
        assert!(matches!(
            store.put_file_with_publication(&key, source.path()).await,
            Err(Error::ErasedUnderView),
        ));

        let previous = PublicationSealing::new(keys.clone(), [5; 32], object::framed);
        let active_origin = [6; 32];
        let active = PublicationSealing::new(keys, active_origin, object::framed);
        let installed = EncryptingStore::published(raw.clone(), active.clone());
        let body: Bytes = std::fs::read(source.path()).unwrap().into();
        let fresh = ObjectKey::new("tables/orders/data/l00-rc-b01.arrow")?;
        installed.put_file(&fresh, source.path()).await?;
        let wire = raw.inner.read_object(&fresh, ObjectRead::Whole).await?;
        let publication = rtdb_types::ServingPublication::from_prefix(&wire).unwrap();
        assert_eq!(publication.origin, active_origin);
        let original_envelope = active.operate(&fresh, publication, UnitOperation::Seal(body.clone()))
            .await?.bytes()?;
        assert_eq!(&wire[PUBLICATION_ID_BYTES..], original_envelope.as_ref());
        assert_eq!(installed.read_object(&fresh, ObjectRead::Whole).await?, body);

        let raced = ObjectKey::new("tables/orders/data/l00-rc-b02.arrow")?;
        let winner = previous.seal(&raced, body.clone()).await?;
        *raw.racing_body.lock().unwrap() = Some(winner.clone());
        installed.put_file_with_publication(&raced, source.path()).await?;
        assert_eq!(raw.inner.read_object(&raced, ObjectRead::Whole).await?, winner);
        assert_eq!(installed.read_object(&raced, ObjectRead::Whole).await?, body);
        Ok(())
    }
}
