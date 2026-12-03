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

pub struct LineageKeys {
    home: Arc<KeyHome>,
    kms: Arc<dyn Kms>,
    clock: Arc<dyn LeaseClock>,
    cache: parking_lot::Mutex<HashMap<LineageId, Leased<Key32>>>,
}

impl LineageKeys {
    pub fn new(home: Arc<KeyHome>, kms: Arc<dyn Kms>) -> Self { Self::with_clock(home, kms, Arc::new(BootClock)) }

    pub fn with_clock(home: Arc<KeyHome>, kms: Arc<dyn Kms>, clock: Arc<dyn LeaseClock>) -> Self {
        Self { home, kms, clock, cache: parking_lot::Mutex::default() }
    }

    pub(crate) fn home(&self) -> &Arc<KeyHome> { &self.home }

    /// Creates `lineage`'s key, or keeps the one a concurrent creator stored first.
    pub async fn create(&self, lineage: LineageId) -> Result<()> {
        if self.home.read(&lineage.path()).await?.is_some() { return Ok(()); }
        let key = Key32::random()?;
        let wrapped = self.kms.wrap(&lineage.context(), &key).await?;
        match self.home.write(&lineage.path(), None, &wrapped).await {
            Ok(()) | Err(Error::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// `lineage`'s key, unwrapped at most [`L_KEY`] ago on the lease clock.
    pub async fn key(&self, lineage: LineageId) -> Result<Key32> {
        if let Some(key) = self.cache.lock().get(&lineage).and_then(|leased| leased.live(self.clock.as_ref())) {
            return Ok(key);
        }
        let started = self.clock.now();
        let stored = self.home.read(&lineage.path()).await?
            .ok_or_else(|| Error::Invalid(format!("lineage {} has no key", lineage.hex())))?;
        let key = self.kms.unwrap(&lineage.context(), &stored.payload).await?;
        self.cache.lock().insert(lineage, Leased { value: key.clone(), until: started + L_KEY });
        Ok(key)
    }

    /// Deletes `lineage`'s key from the key home, once nothing of the family remains.
    pub async fn delete(&self, lineage: LineageId) -> Result<()> {
        self.cache.lock().remove(&lineage);
        self.home.delete(&lineage.path()).await
    }
}

/// A KMS stand-in that wraps under a key held in memory, for tests and single-process tools.
#[cfg(test)]
pub(crate) struct TestKms(pub(crate) Key32);

#[cfg(test)]
impl Kms for TestKms {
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
