use std::sync::atomic::{AtomicBool, Ordering};

use rtdb_auth::Principal;
use rtdb_session::key_births::{KeyBirths, KeyOrigin, OriginalReceipt};
use rtdb_tx_contract::transaction_api::request::Anchor;
use {rtdb_storage_encoding::coord::DatabaseId, rtdb_value::error::Result, rtdb_domain::retry_identity::RetryIdentity};

/// Key bindings of a cell whose Control can stop answering.
#[derive(Default)]
pub struct SilentControl(AtomicBool);

impl SilentControl {
    pub fn answers(&self, answers: bool) { self.0.store(!answers, Ordering::Relaxed); }
}

#[async_trait::async_trait]
impl KeyBirths for SilentControl {
    async fn bind(&self, _: &Principal, _: &RetryIdentity, _: [u8; 16], _: Option<&Anchor>) -> Result<KeyOrigin> {
        Ok(if self.0.load(Ordering::Relaxed) { KeyOrigin::Unanswered } else { KeyOrigin::Current })
    }

    async fn resolve(&self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>) -> Result<KeyOrigin> {
        self.bind(principal, key, database, anchor).await
    }

    async fn original_receipt(&self, _: &Principal, _: &RetryIdentity, _: DatabaseId) -> Result<OriginalReceipt> {
        panic!("no key is rebound")
    }
}
