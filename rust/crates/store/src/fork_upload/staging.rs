use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Condition, ObjectStore, PutOutcome, Tag, fork_upload::{ForkUpload, UploadFence}, register::{Db, Millis, RegisterStore, Tagged, check_component, decode_envelope, encode_envelope}};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

const FORMAT: u32 = 2;

async fn read_at(store: &RegisterStore, key: &str, format: u32) -> Result<Option<Tagged<ForkStagingPhase>>> {
    match store.get_tagged(key).await? {
        None => Ok(None),
        Some((bytes, tag)) => Ok(Some(Tagged { value: decode_envelope(format, &bytes)?, tag })),
    }
}

async fn cas_at(store: &RegisterStore, key: &str, observed: Option<&Tag>, value: &ForkStagingPhase, format: u32) -> Result<PutOutcome> {
    let expect = observed.map_or(Condition::Absent, |tag| Condition::Matches(tag.clone()));
    store.put_if(key, encode_envelope(format, value)?, expect).await
}

fn component(what: &str, value: &str) -> Result<()> {
    if value.contains('/') {
        return Err(Anomaly::incorrect("rtdb.directory/key", format!("A {what} cannot contain '/'")));
    }
    check_component(value)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkStagingPhase {
    Preparing { deadline: Millis },
    Writing { deadline: Millis, uploads: BTreeMap<Uuid, ForkUpload> },
    Draining { uploads: BTreeMap<Uuid, ForkUpload> },
    Finished,
}

impl ForkStagingPhase {
    pub fn deadline(&self) -> Option<Millis> {
        match self {
            Self::Writing { deadline, .. } => Some(*deadline),
            Self::Preparing { .. } | Self::Draining { .. } | Self::Finished => None,
        }
    }

    fn has_writers(&self) -> bool {
        matches!(self, Self::Writing { .. } | Self::Draining { .. })
    }
}

pub struct PendingForkStaging {
    attempt: Uuid,
    deadline: Millis,
    tag: Tag,
}

/// Explicit fork-staging parameter for legacy `ObjectStore` uploads (Pass G §3.2, §6).
#[derive(Clone, Copy)]
pub enum UploadStaging<'a> {
    Plain,
    Fork(&'a WritingForkStaging),
}

impl<'a> UploadStaging<'a> {
    pub fn fork(self) -> Option<&'a WritingForkStaging> {
        match self {
            Self::Plain => None,
            Self::Fork(staging) => Some(staging),
        }
    }
}

#[derive(Clone)]
pub struct WritingForkStaging {
    staging: ForkStaging,
    attempt: Uuid,
}

impl WritingForkStaging {

    /// The provider reserves a fence before this CAS and sends no bytes until it succeeds.
    pub async fn admit(&self, upload: &ForkUpload) -> Result<()> {
        self.staging.update(self.attempt, |phase| {
            let ForkStagingPhase::Writing { uploads, .. } = phase else { return Err(staging_pending()); };
            if let Some(recorded) = uploads.get(&upload.id) {
                return if recorded == upload { Ok(false) } else { Err(staging_pending()) };
            }
            uploads.insert(upload.id, upload.clone());
            Ok(true)
        }).await
    }

    /// Once the attempt has closed, a staged upload can no longer issue its final publication request.
    pub async fn arm_attachment(&self, upload: &mut ForkUpload) -> Result<()> {
        let fence = match &upload.fence {
            UploadFence::AzureStaging(id) => UploadFence::AzureAttaching(*id),
            UploadFence::GcsResumable(uri) => UploadFence::GcsAttaching(uri.clone()),
            UploadFence::Multipart(_) | UploadFence::Local | UploadFence::AzureAttaching(_) | UploadFence::GcsAttaching(_) => {
                return Err(staging_pending());
            }
        };
        let mut attaching = upload.clone();
        attaching.fence = fence;
        self.staging.update(self.attempt, |phase| {
            let ForkStagingPhase::Writing { uploads, .. } = phase else { return Err(staging_pending()); };
            if uploads.get(&upload.id) != Some(&*upload) { return Err(staging_pending()); }
            uploads.insert(upload.id, attaching.clone());
            Ok(true)
        }).await?;
        *upload = attaching;
        Ok(())
    }

    /// Removes a publication only after a provider success or an observed and fenced outcome.
    pub async fn resolved(&self, upload: &ForkUpload) -> Result<()> {
        self.staging.resolve(self.attempt, upload).await
    }

    pub async fn finish(self) -> Result<()> {
        self.staging.update(self.attempt, |phase| match phase {
            ForkStagingPhase::Writing { uploads, .. } if uploads.is_empty() => {
                *phase = ForkStagingPhase::Finished;
                Ok(true)
            }
            ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. } | ForkStagingPhase::Draining { .. } | ForkStagingPhase::Finished => Err(staging_pending()),
        }).await
    }
}

#[derive(Clone)]
pub struct ForkStaging {
    store: RegisterStore,
    prefix: String,
}

impl ForkStaging {
    pub fn new(store: &RegisterStore, domain: &str, child: Db) -> Result<Self> {
        component("domain", domain)?;
        Ok(Self { store: store.clone(), prefix: format!("placed-reclaim/{domain}/fork-staging/{child}/") })
    }

    fn key(&self, attempt: Uuid) -> String { format!("{}{}", self.prefix, attempt.simple()) }

    pub async fn prepare(&self, attempt: Uuid, deadline: Millis) -> Result<PendingForkStaging> {
        let PutOutcome::Applied(tag) = cas_at(&self.store, &self.key(attempt), None, &ForkStagingPhase::Preparing { deadline }, FORMAT).await? else {
            return Err(staging_pending());
        };
        Ok(PendingForkStaging { attempt, deadline, tag })
    }

    pub async fn start(&self, prepared: PendingForkStaging) -> Result<WritingForkStaging> {
        let next = ForkStagingPhase::Writing { deadline: prepared.deadline, uploads: BTreeMap::new() };
        let PutOutcome::Applied(_) = cas_at(&self.store, &self.key(prepared.attempt), Some(&prepared.tag), &next, FORMAT).await? else {
            return Err(staging_pending());
        };
        Ok(WritingForkStaging { staging: self.clone(), attempt: prepared.attempt })
    }

    pub async fn observe(&self, attempt: Uuid) -> Result<Option<Tagged<ForkStagingPhase>>> {
        read_at(&self.store, &self.key(attempt), FORMAT).await
    }

    async fn update(&self, attempt: Uuid, update: impl Fn(&mut ForkStagingPhase) -> Result<bool>) -> Result<()> {
        loop {
            let Some(mut observed) = self.observe(attempt).await? else { return Err(staging_pending()); };
            if !update(&mut observed.value)? { return Ok(()); }
            if matches!(cas_at(&self.store, &self.key(attempt), Some(&observed.tag), &observed.value, FORMAT).await?, PutOutcome::Applied(_)) {
                return Ok(());
            }
        }
    }

    async fn resolve(&self, attempt: Uuid, upload: &ForkUpload) -> Result<()> {
        self.update(attempt, |phase| {
            let uploads = match phase {
                ForkStagingPhase::Writing { uploads, .. } | ForkStagingPhase::Draining { uploads } => uploads,
                ForkStagingPhase::Finished => return Ok(false),
                ForkStagingPhase::Preparing { .. } => return Err(staging_pending()),
            };
            let Some(recorded) = uploads.get(&upload.id) else { return Ok(false); };
            if recorded != upload { return Err(staging_pending()); }
            uploads.remove(&upload.id);
            Ok(true)
        }).await
    }

    /// Once the keepers witness the immutable deadline, one CAS closes admission before probing any upload.
    pub async fn close_expired(&self, attempt: Uuid, witnessed_lower: Millis) -> Result<()> {
        self.update(attempt, |phase| match phase {
            ForkStagingPhase::Writing { deadline, uploads } if witnessed_lower > *deadline => {
                *phase = ForkStagingPhase::Draining { uploads: std::mem::take(uploads) };
                Ok(true)
            }
            ForkStagingPhase::Draining { .. } | ForkStagingPhase::Finished => Ok(false),
            ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. } => Err(staging_pending()),
        }).await
    }

    /// Finishes a closed attempt. An absent provider object is usable only after fencing its upload.
    pub async fn drain(&self, attempt: Uuid, provider: &dyn ObjectStore) -> Result<()> {
        let Some(observed) = self.observe(attempt).await? else { return Ok(()); };
        let uploads = match observed.value {
            ForkStagingPhase::Draining { uploads } => uploads,
            ForkStagingPhase::Finished => return Ok(()),
            ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. } => return Err(staging_pending()),
        };
        for upload in uploads.into_values() {
            match provider.settle_fork_upload(&upload).await? {
                crate::fork_upload::UploadOutcome::Written | crate::fork_upload::UploadOutcome::Abandoned => {
                    self.resolve(attempt, &upload).await?;
                }
            }
        }
        self.update(attempt, |phase| match phase {
            ForkStagingPhase::Draining { uploads } if uploads.is_empty() => {
                *phase = ForkStagingPhase::Finished;
                Ok(true)
            }
            ForkStagingPhase::Finished => Ok(false),
            ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. } | ForkStagingPhase::Draining { .. } => Err(staging_pending()),
        }).await
    }

    /// Once the reservation is closed to new writers, a negative result permits the final disposal pass.
    pub async fn has_writers(&self) -> Result<bool> {
        let mut after = None;
        loop {
            let page = self.store.list(&self.prefix, after.as_deref(), 128).await?;
            if page.is_empty() { return Ok(false); }
            for key in &page {
                if read_at(&self.store, key, FORMAT).await?.is_some_and(|row| row.value.has_writers()) {
                    return Ok(true);
                }
            }
            after = page.into_iter().last();
        }
    }

    /// Cancel an unstarted attempt or acknowledge an observed completion after collection.
    pub async fn settle(&self, attempt: Uuid, observed: &Tagged<ForkStagingPhase>) -> Result<()> {
        if observed.value.has_writers() { return Err(staging_pending()); }
        if !self.store.delete_tagged(&self.key(attempt), &observed.tag).await? {
            return Err(staging_pending());
        }
        Ok(())
    }
}

pub fn staging_pending() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork-staging-pending", "Fork staging still has durable cleanup work")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use rtdb_blob::key::ObjectKey;
    use crate::memory::MemoryStore;

    fn registers() -> RegisterStore { RegisterStore::new(Arc::new(MemoryStore::default())) }

    fn db(n: u128) -> Db { Db(Uuid::from_u128(n)) }

    #[tokio::test]
    async fn a_collector_that_wins_before_admission_prevents_writes() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt, 50).await.unwrap();
        let observed = staging.observe(attempt).await.unwrap().unwrap();
        staging.settle(attempt, &observed).await.unwrap();
        assert!(staging.start(prepared).await.is_err());
        assert!(!staging.has_writers().await.unwrap());
    }

    #[tokio::test]
    async fn expiry_fences_new_uploads_and_keeps_unresolved_uploads() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt, 50).await.unwrap();
        let writer = staging.start(prepared).await.unwrap();
        let physical = |id| ForkUpload {
            id: Uuid::from_u128(id), key: ObjectKey::new("collection/fork-test").unwrap(),
            length: 1, digest: [0; 32], fence: UploadFence::Multipart("upload".into()),
        };
        writer.admit(&physical(3)).await.unwrap();
        assert!(staging.close_expired(attempt, 50).await.is_err());
        staging.close_expired(attempt, 51).await.unwrap();
        assert!(writer.admit(&physical(4)).await.is_err());
        assert!(staging.has_writers().await.unwrap());
        let Some(observed) = staging.observe(attempt).await.unwrap() else { panic!("missing attempt"); };
        let ForkStagingPhase::Draining { uploads } = &observed.value else { panic!("attempt is still open"); };
        assert_eq!(uploads.values().collect::<Vec<_>>(), vec![&physical(3)]);
        assert!(staging.settle(attempt, &observed).await.is_err());
    }

    #[tokio::test]
    async fn azure_cannot_arm_its_final_block_list_after_the_deadline_closes_admission() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let writer = staging.start(staging.prepare(attempt, 50).await.unwrap()).await.unwrap();
        let id = Uuid::from_u128(3);
        let mut upload = ForkUpload {
            id, key: ObjectKey::new("collection/fork-test").unwrap(),
            length: 1, digest: [0; 32], fence: UploadFence::AzureStaging(id),
        };
        writer.admit(&upload).await.unwrap();
        staging.close_expired(attempt, 51).await.unwrap();
        assert!(writer.arm_attachment(&mut upload).await.is_err());
        assert_eq!(upload.fence, UploadFence::AzureStaging(id));
    }
}
