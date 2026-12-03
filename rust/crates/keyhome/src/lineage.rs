//! Lineage keys: one per fork family, wrapped by KMS and stored in the key home. A fork shares its parent's lineage key
//! and keyrings, so a change to a keyring reaches every member of the family with nothing running.

use std::{collections::HashMap, sync::Arc};

use futures::future::BoxFuture;

use crate::{
    BootClock, Error, Key32, KeyHome, L_KEY, LeaseClock, Result,
    clock::Leased,
};

/// Wraps and unwraps key material under one KMS key; `context` binds the wrapping to what it wraps.
pub trait Kms: Send + Sync {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>>;
    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>>;
}

/// A fork family: the database at its root names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LineageId(pub [u8; 16]);

impl LineageId {
    pub(crate) fn hex(self) -> String { self.0.iter().map(|byte| format!("{byte:02x}")).collect() }

    fn path(self) -> String { format!("lineage/{}", self.hex()) }

    fn context(self) -> Vec<u8> { [&b"rtdb/keyhome/lineage/v1/"[..], &self.0].concat() }
}

pub struct LineageSecrets {
    home: Arc<KeyHome>,
    kms: Arc<dyn Kms>,
    clock: Arc<dyn LeaseClock>,
    slots: parking_lot::Mutex<HashMap<LineageId, Slot>>,
}

type Slot = Arc<tokio::sync::Mutex<Option<Leased<Key32>>>>;

impl LineageSecrets {
    pub fn new(home: Arc<KeyHome>, kms: Arc<dyn Kms>) -> Self { Self::with_clock(home, kms, Arc::new(BootClock)) }

    pub fn with_clock(home: Arc<KeyHome>, kms: Arc<dyn Kms>, clock: Arc<dyn LeaseClock>) -> Self {
        Self { home, kms, clock, slots: parking_lot::Mutex::default() }
    }

    pub(crate) fn home(&self) -> &Arc<KeyHome> { &self.home }

    /// Creates `lineage`'s key, or keeps the one a concurrent creator stored first; refuses [`Error::Punctured`] for a
    /// lineage that was deleted.
    pub async fn create(&self, lineage: LineageId) -> Result<()> {
        if self.home.read(&lineage.path()).await?.is_some() { return Ok(()); }
        let key = Key32::random()?;
        let wrapped = self.kms.wrap(&lineage.context(), &key).await?;
        match self.home.write(&lineage.path(), None, &wrapped).await {
            Ok(()) | Err(Error::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn slot(&self, lineage: LineageId) -> Slot { Arc::clone(self.slots.lock().entry(lineage).or_default()) }

    /// `lineage`'s key, unwrapped at most [`L_KEY`] ago on the lease clock; concurrent callers share one unwrap. It
    /// never leaves the crate.
    pub(crate) async fn key(&self, lineage: LineageId) -> Result<Key32> {
        let slot = self.slot(lineage);
        let mut held = slot.lock().await;
        if let Some(key) = held.as_ref().and_then(|leased| leased.live(self.clock.as_ref())) {
            return Ok(key);
        }
        let started = self.clock.now();
        let stored = self.home.read(&lineage.path()).await?
            .ok_or_else(|| Error::Invalid(format!("lineage {} has no key", lineage.hex())))?;
        let key = self.kms.unwrap(&lineage.context(), &stored.payload).await?;
        *held = Some(Leased { value: key.clone(), until: started + L_KEY });
        Ok(key)
    }

    /// A secret shared by every database of `lineage`'s family, derived from its lineage key, for keyed hashes such as
    /// row iids. It is underivable once the lineage key is deleted.
    pub async fn lineage_secret(&self, lineage: LineageId) -> Result<Key32> {
        Ok(crate::page::expand(b"rtdb/keyhome/lineage-secret/v1", self.key(lineage).await?.as_bytes(), &[&lineage.0[..]]))
    }

    /// Deletes `lineage`'s key from the key home, once nothing of the family remains, leaving a tombstone: the lineage
    /// is never created again.
    pub async fn delete(&self, lineage: LineageId) -> Result<()> {
        let slot = self.slot(lineage);
        let mut held = slot.lock().await;
        *held = None;
        self.home.tombstone(&lineage.path()).await
    }
}

/// A KMS that wraps under a key held in memory, for tests and single-process tools.
pub struct MemoryKms(Key32);

impl MemoryKms {
    pub fn new(key: Key32) -> Self { Self(key) }
}

impl Kms for MemoryKms {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move { crate::seal(&self.0, context, key.as_bytes()) })
    }

    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, Result<Key32>> {
        Box::pin(async move {
            let bytes = crate::open(&self.0, context, wrapped)?;
            Ok(Key32::new(bytes.try_into().map_err(|_| Error::Corrupt("a wrapped key is not 32 bytes".into()))?))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyBucket, MemoryKeyBucket};

    #[tokio::test]
    async fn the_lineage_secret_is_stable_per_lineage_and_is_not_the_lineage_key() {
        let (a, b): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = Arc::new(KeyHome::open("d", a, b).await.unwrap());
        let keys = LineageSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]))));
        let (one, two) = (LineageId([1; 16]), LineageId([2; 16]));
        keys.create(one).await.unwrap();
        keys.create(two).await.unwrap();
        let secret = keys.lineage_secret(one).await.unwrap();
        assert_eq!(keys.lineage_secret(one).await.unwrap(), secret);
        assert_ne!(keys.lineage_secret(two).await.unwrap(), secret);
        assert_ne!(keys.key(one).await.unwrap(), secret);
    }

    #[tokio::test]
    async fn a_deleted_lineage_refuses_create_and_its_key() {
        let (a, b): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = Arc::new(KeyHome::open("d", a, b).await.unwrap());
        let keys = LineageSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]))));
        let lineage = LineageId([3; 16]);
        keys.create(lineage).await.unwrap();
        keys.delete(lineage).await.unwrap();
        assert!(matches!(keys.create(lineage).await, Err(Error::Punctured)));
        assert!(matches!(keys.key(lineage).await, Err(Error::Punctured)));
        assert!(matches!(keys.lineage_secret(lineage).await, Err(Error::Punctured)));
    }
}
