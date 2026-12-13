//! Capabilities published by the current owner of a seated stream.

use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use rtdb_history::evidence::PlacedEvidence;
use rtdb_value::{coord::Version, error::Result};

use crate::turns::TurnAuthority;
use super::{AnchoredReceipt, OwnerFeed};

pub type HomeReceipt<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<rtdb_tx::transact::Receipt>>> + Send + 'a>>;

#[async_trait]
pub trait SeatedRead: OwnerFeed {
    fn applied_head(&self) -> Result<rtdb_fold_persisted::head::HeadState>;
    async fn fork_certificate(&self, cut: Version) -> Result<Option<PlacedEvidence>>;
    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>, home: HomeReceipt<'_>) -> Result<Option<rtdb_tx::transact::Receipt>>;
}

/// Held by the stream owner for its tenure.
pub struct SeatedBinding {
    reader: Arc<dyn SeatedRead>,
    turns: Arc<dyn TurnAuthority>,
}

/// The passive binding for one seat. Bundles can outlive a binding and observe its replacement.
#[derive(Clone, Default)]
pub struct SeatedAccess(Arc<Mutex<Weak<SeatedBinding>>>);

impl SeatedAccess {
    pub(crate) fn bind(&self, reader: Arc<dyn SeatedRead>, turns: Arc<dyn TurnAuthority>) -> Arc<SeatedBinding> {
        let binding = Arc::new(SeatedBinding { reader, turns });
        *self.0.lock().unwrap_or_else(|error| error.into_inner()) = Arc::downgrade(&binding);
        binding
    }

    pub fn capture(&self) -> Option<SeatedCapture> {
        let binding = self.binding();
        let reader = binding.upgrade().map(|bound| Arc::clone(&bound.reader))?;
        Some(SeatedCapture { access: self.clone(), binding, reader })
    }

    pub fn turns(&self) -> Option<Arc<dyn TurnAuthority>> {
        self.binding().upgrade().map(|bound| Arc::clone(&bound.turns))
    }

    fn binding(&self) -> Weak<SeatedBinding> {
        self.0.lock().unwrap_or_else(|error| error.into_inner()).clone()
    }
}

pub struct SeatedCapture {
    access: SeatedAccess,
    binding: Weak<SeatedBinding>,
    reader: Arc<dyn SeatedRead>,
}

impl SeatedCapture {
    pub fn reader(&self) -> &dyn SeatedRead { self.reader.as_ref() }

    pub fn is_current(&self) -> bool {
        self.binding.ptr_eq(&self.access.binding()) && self.binding.upgrade().is_some()
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::Notify;

    use super::*;
    use crate::turns::LocalTurns;

    fn turns() -> Arc<dyn TurnAuthority> {
        Arc::new(LocalTurns::default()).authority([0; 16], 0, Arc::new(|| rtdb_value::timestamp::Timestamp::MIN))
    }

    struct WaitingRead {
        entered: Notify,
        release: Notify,
    }

    #[async_trait]
    impl OwnerFeed for WaitingRead {
        async fn register(&self) -> Result<Box<dyn crate::runtime::OwnerFeedLease>> { unreachable!() }

        async fn request_mark(&self, through: Version, _: Option<[u8; 32]>) -> Result<Version> { Ok(through) }
    }

    #[async_trait]
    impl SeatedRead for WaitingRead {
        fn applied_head(&self) -> Result<rtdb_fold_persisted::head::HeadState> { unreachable!() }

        async fn fork_certificate(&self, _: Version) -> Result<Option<PlacedEvidence>> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(None)
        }

        async fn anchored_receipt(&self, _: AnchoredReceipt<'_>, home: HomeReceipt<'_>) -> Result<Option<rtdb_tx::transact::Receipt>> {
            home.await
        }
    }

    #[tokio::test]
    async fn a_seated_fork_cannot_answer_after_the_owner_binding_ends() {
        let reads = SeatedAccess::default();
        let reader = Arc::new(WaitingRead { entered: Notify::new(), release: Notify::new() });
        let owned = reads.bind(reader.clone(), turns());
        let capture = reads.capture().unwrap();
        let pending = tokio::spawn(async move {
            capture.reader().fork_certificate(Version(1)).await.unwrap();
            capture.is_current()
        });
        reader.entered.notified().await;
        drop(owned);
        reader.release.notify_one();
        assert!(!pending.await.unwrap());
        assert!(reads.capture().is_none());
    }

    #[test]
    fn the_bundle_reads_the_reservation_authority_of_the_current_owner() {
        let seated = SeatedAccess::default();
        let reader = Arc::new(WaitingRead { entered: Notify::new(), release: Notify::new() });
        assert!(seated.turns().is_none());
        let first = turns();
        let binding = seated.bind(reader.clone(), first.clone());
        assert!(Arc::ptr_eq(&first, &seated.turns().unwrap()));
        let captured = seated.capture().unwrap();
        let renewed = turns();
        let next = seated.bind(reader, renewed.clone());
        assert!(!captured.is_current());
        drop(binding);
        assert!(Arc::ptr_eq(&renewed, &seated.turns().unwrap()));
        drop(next);
        assert!(seated.turns().is_none());
    }
}
