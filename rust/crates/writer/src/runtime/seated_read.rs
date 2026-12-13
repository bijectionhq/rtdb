//! Read capabilities published by the current owner of a seated stream.

use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use rtdb_history::evidence::PlacedEvidence;
use rtdb_value::{coord::Version, error::Result};

#[async_trait]
pub trait SeatedRead: Send + Sync {
    async fn fork_certificate(&self, cut: Version) -> Result<Option<PlacedEvidence>>;
}

/// Held by the stream owner for as long as it can answer live reads.
pub struct SeatedReadBinding(Arc<dyn SeatedRead>);

/// The passive binding for one seat. Bundles can outlive a binding and observe its replacement.
#[derive(Clone, Default)]
pub struct SeatedReads(Arc<Mutex<Weak<SeatedReadBinding>>>);

impl SeatedReads {
    pub(crate) fn bind(&self, reader: Arc<dyn SeatedRead>) -> Arc<SeatedReadBinding> {
        let binding = Arc::new(SeatedReadBinding(reader));
        *self.0.lock().unwrap_or_else(|error| error.into_inner()) = Arc::downgrade(&binding);
        binding
    }

    pub fn capture(&self) -> Option<SeatedReadCapture> {
        let binding = self.0.lock().unwrap_or_else(|error| error.into_inner()).clone();
        let reader = binding.upgrade().map(|bound| Arc::clone(&bound.0))?;
        Some(SeatedReadCapture { binding, reader })
    }
}

pub struct SeatedReadCapture {
    binding: Weak<SeatedReadBinding>,
    reader: Arc<dyn SeatedRead>,
}

impl SeatedReadCapture {
    pub fn reader(&self) -> &dyn SeatedRead { self.reader.as_ref() }

    pub fn is_current(&self) -> bool { self.binding.upgrade().is_some() }
}

#[cfg(test)]
mod tests {
    use tokio::sync::Notify;

    use super::*;

    struct WaitingRead {
        entered: Notify,
        release: Notify,
    }

    #[async_trait]
    impl SeatedRead for WaitingRead {
        async fn fork_certificate(&self, _: Version) -> Result<Option<PlacedEvidence>> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(None)
        }
    }

    #[tokio::test]
    async fn a_seated_fork_cannot_answer_after_the_owner_binding_ends() {
        let reads = SeatedReads::default();
        let reader = Arc::new(WaitingRead { entered: Notify::new(), release: Notify::new() });
        let owned = reads.bind(reader.clone());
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
}
