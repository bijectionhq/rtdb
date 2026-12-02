use std::sync::Arc;

use bytes::Bytes;
use rtdb_crypt::{Generation, Kms, tokens::WrappedPageKey};
use rtdb_store::StoredPageKeys;
use rtdb_types::{Result, Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{MultiDatabase, VerifiedBackup, backup_too_large, invalid_backup};

const MAX_PAGE_CAPTURE: usize = 1 << 20;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ArchivedPageKeys {
    history: Uuid,
    keys: Vec<WrappedPageKey>,
}

impl ArchivedPageKeys {
    pub(super) fn split(body: &[u8], custody: Generation, through: u64) -> Result<(Self, usize)> {
        let length = body.get(..4).ok_or_else(invalid_backup)?;
        let length = u32::from_be_bytes(length.try_into().map_err(|_| invalid_backup())?) as usize;
        if length == 0 || length > MAX_PAGE_CAPTURE { return Err(invalid_backup()); }
        let end = 4 + length;
        let capture: Self = serde_json::from_slice(body.get(4..end).ok_or_else(invalid_backup)?)
            .map_err(|_| invalid_backup())?;
        if capture.history.is_nil() || capture.keys.windows(2).any(|pair| pair[0].id() >= pair[1].id())
            || capture.keys.iter().any(|key| key.id().history != capture.history
                || key.custody() != custody || key.retained_through() > through)
        {
            return Err(invalid_backup());
        }
        Ok((capture, end))
    }

    pub(super) fn frame(&self, body: &[u8], limit: usize) -> Result<Bytes> {
        let capture = serde_json::to_vec(self).map_err(|_| invalid_backup())?;
        if capture.len() > MAX_PAGE_CAPTURE || body.len() > limit.saturating_sub(4 + capture.len()) {
            return Err(backup_too_large());
        }
        let mut framed = Vec::with_capacity(4 + capture.len() + body.len());
        framed.extend_from_slice(&(capture.len() as u32).to_be_bytes());
        framed.extend_from_slice(&capture);
        framed.extend_from_slice(body);
        Ok(framed.into())
    }
}

pub struct PageKeyReclamation {
    keys: Arc<dyn Kms>,
    generation: Generation,
    unreadable_by: i64,
}

impl PageKeyReclamation {
    pub async fn reclaim(self) -> Result<()> {
        self.keys.destroy_expired(self.generation, self.unreadable_by).await
    }
}

impl MultiDatabase {
    pub async fn expired_page_key_custody(&self) -> Result<Option<PageKeyReclamation>> {
        if self.stream.staging_prepared_restore || self.authority().is_err()
            || !self.stream.kms.supports_durable_generation_retirement()
        {
            return Ok(None);
        }
        let Some(unreadable_by) = self.applied_backup()?.and_then(|backup| {
            backup.page_custody()?;
            backup.page_keys_unreadable_by()
        }).filter(|deadline| *deadline <= self.lower()) else { return Ok(None); };
        self.confirm_clock().await?;
        Ok((unreadable_by <= self.lower() && self.authority().is_ok()).then(|| PageKeyReclamation {
            keys: self.stream.kms.clone(), generation: StoredPageKeys::custody_generation(self.options.database), unreadable_by,
        }))
    }

    pub(super) async fn archive_page_keys(&self, custody: Generation, through: u64) -> Result<Option<ArchivedPageKeys>> {
        let Some(history) = self.tokens.portable_history() else { return Ok(None); };
        let now = (self.clock)();
        let kms = self.stream.kms.as_ref();
        let source = StoredPageKeys::new(self.store.clone(), self.options.database, history);
        let mut keys = Vec::new();
        for key in self.token_keys.readable_page_keys(kms, history).await? {
            keys.push(key.wrap(kms, custody, through).await?);
        }
        for key in source.readable(kms, now).await? {
            keys.push(key.wrap(kms, custody, through).await?);
        }
        keys.sort_unstable_by_key(WrappedPageKey::id);
        Ok(Some(ArchivedPageKeys { history, keys }))
    }
}

impl VerifiedBackup {
    pub async fn transfer_archived_page_keys(
        &self, destination: &dyn Kms, custody: Generation, history: Uuid, now: Timestamp, deadline: Timestamp,
    ) -> Result<Option<Vec<WrappedPageKey>>> {
        let Some(capture) = &self.portable_page_keys else { return Ok(None); };
        if capture.history != history { return Err(invalid_backup()); }
        let through = self.source_basis().position();
        let mut keys = Vec::new();
        for key in &capture.keys {
            let key = match key.open(self.custody_keys.as_ref(), key.id(), now).await {
                Ok(key) => key,
                Err(error) if matches!(error.code.as_str(), "rtdb/cursor-expired" | "rtdb/erased-under-view") => continue,
                Err(error) => return Err(error),
            };
            keys.push(key.expiring_by(deadline).wrap(destination, custody, through).await?);
        }
        Ok(Some(keys))
    }
}
