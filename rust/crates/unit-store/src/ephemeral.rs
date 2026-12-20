//! Ephemeral custody: the lease space's one writer.
//!
//! A record is in one of two custodies ([`Custody`]), and its family decides which. A durable record is a Settlement fact
//! and is written through [`UnitStore`]'s barrier-synced writes; a record in ephemeral custody is a Lease's holding and is
//! written here, with no barrier. [`EphemeralCustody`] names no durable write: it holds the provider's lease space and
//! reads, and nothing else, so a holder of it alone (a read, its witness custody) cannot reach a barrier-synced write.
//!
//! ```compile_fail
//! use bytes::Bytes;
//! use rtdb_blob::ObjectKey;
//! use rtdb_unit_store::ephemeral::EphemeralCustody;
//!
//! // A read's witness custody cannot publish a durable record: there is no barrier-synced write to name.
//! async fn barrier_in_a_read(custody: &EphemeralCustody, key: &ObjectKey) {
//!     let _ = custody.put(key, Bytes::from_static(b"root")).await;
//! }
//! ```
//!
//! ```compile_fail
//! use rtdb_unit_store::ephemeral::EphemeralCustody;
//! use rtdb_unit_store::unit_store::UnitStore;
//!
//! // Nor can it be turned back into the store it came from.
//! fn durable_from_ephemeral(custody: EphemeralCustody) -> UnitStore { custody.into() }
//! ```
//!
//! [`Custody`]: crate::unit_name::Custody
//! [`UnitStore`]: crate::unit_store::UnitStore

use std::sync::Arc;

use bytes::Bytes;
use rtdb_blob::{ListContinuation, ListPage, ReadContextSource, error::Error, error::Result, key::ObjectKey};
use rtdb_store::{ObjectRead, StoredObject};

use crate::unit_name::{Custody, FamilySpace, KeyFamily};
use crate::unit_store::ProviderBackend;

/// The holder of records in ephemeral custody (read witnesses) on one provider, and a reader of what they are judged by.
///
/// It is made only by [`crate::unit_store::UnitStore::ephemeral_custody`]. Its write, [`Self::hold`], admits only a key of
/// [`Custody::Ephemeral`]; its reads admit a lease and a durable register (the floor a lease is judged at), never a unit.
#[derive(Clone)]
pub struct EphemeralCustody {
    inner: Arc<ProviderBackend>,
    read_ctx: ReadContextSource,
}

impl EphemeralCustody {
    pub(crate) fn new(inner: Arc<ProviderBackend>, read_ctx: ReadContextSource) -> Self { Self { inner, read_ctx } }

    /// The lease `key` names, refusing any key in durable custody.
    fn lease(key: &ObjectKey) -> Result<()> {
        match KeyFamily::of(key)?.custody() {
            Custody::Ephemeral => Ok(()),
            Custody::Durable => Err(Error::InvalidKey(key.to_string())),
        }
    }

    /// Holds `bytes` at the lease `key`, create-only and without a durability barrier; an identical existing record is a
    /// completed retry, and other bytes are `Error::ConflictingObject`.
    pub async fn hold(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        Self::lease(key)?;
        self.inner.hold(key, bytes).await
    }

    /// The lease `key`'s current size, or `Error::MissingObject` once it is lost or retired.
    pub async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        Self::lease(key)?;
        self.inner.head_fresh(key, &self.read_ctx.current()).await
    }

    /// The lease `key`'s bytes, exactly `length` of them.
    pub async fn read_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        Self::lease(key)?;
        self.inner.read_object(key, ObjectRead::FreshExact(length), &self.read_ctx.current()).await
    }

    /// One unordered page of the leases under `directory`.
    pub async fn list_page(&self, directory: &ObjectKey, after: Option<&ListContinuation>, limit: usize) -> Result<ListPage> {
        if KeyFamily::directory_space(directory) != Some(FamilySpace::Lease) {
            return Err(Error::InvalidKey(directory.to_string()));
        }
        self.inner.list_page(directory, after, limit, &self.read_ctx.current()).await
    }

    /// The bytes of the durable register `key`, read and never written: the Settlement fact a lease is judged at (its
    /// floor).
    pub async fn read_register(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
        if KeyFamily::of(key)?.space() != FamilySpace::Register {
            return Err(Error::InvalidKey(key.to_string()));
        }
        Ok(self.inner.get_tagged(key, &self.read_ctx.current()).await?.map(|(bytes, _)| bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ephemeral_custody_holds_only_leases_and_the_durable_store_refuses_them() {
        let store = crate::memory::units();
        let custody = store.ephemeral_custody();
        let lease = ObjectKey::new("held-answers/db/0000000000000001/digest").unwrap();
        let root = ObjectKey::new("db/a/roots/1").unwrap();

        custody.hold(&lease, Bytes::from_static(b"witness")).await.unwrap();
        custody.hold(&lease, Bytes::from_static(b"witness")).await.unwrap();
        assert_eq!(custody.read_exact(&lease, 7).await.unwrap(), Bytes::from_static(b"witness"));
        assert!(matches!(custody.hold(&root, Bytes::from_static(b"root")).await, Err(Error::InvalidKey(_))),
            "a Settlement fact is never held without its barrier");
        assert!(matches!(store.put(&lease, Bytes::from_static(b"witness")).await, Err(Error::InvalidKey(_))),
            "a lease is never written through a durable write");
        assert!(matches!(custody.read_register(&lease).await, Err(Error::InvalidKey(_))));
    }
}
