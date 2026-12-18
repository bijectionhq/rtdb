use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    fork_upload::{ForkUpload, ForkUploadFence, ForkUploadSettler, UploadOutcome},
    register::{CasOutcome, DEFAULT_CAS_BUDGET, Db, DeleteSendOutcome, DeleteSettlement,
        GrantClass, Identified, Millis, Register, RegisterFamily, RegisterKey, RegisterPrefix,
        RegisterStore, Tagged, WriteDiscipline, is_outcome_unknown},
};
use rtdb_blob::{ForkUploadId, ForkUploadToken, Tag};
use rtdb_value::error::{Anomaly, Result};

const FAMILY: RegisterFamily = RegisterFamily::new(
    GrantClass::DomainMutable, WriteDiscipline::CasThenDelete, crate::register_owner!(), "fork-staging", 5,
);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkStagingPhase {
    Preparing { deadline: Millis },
    Writing { deadline: Millis, uploads: BTreeMap<ForkUploadId, ForkUpload> },
    Draining { uploads: BTreeMap<ForkUploadId, ForkUpload> },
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

/// Explicit fork-staging parameter for a sealed unit upload (Pass G §3.2, §6).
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
    /// Checks that this attempt is still open in [`ForkStagingPhase::Writing`] without modifying
    /// the register. Used before immutable dedup fast paths so closed attempts never succeed.
    pub async fn ensure_open(&self) -> Result<()> {
        match self.staging.observe(self.attempt).await? {
            Some(Tagged { value: ForkStagingPhase::Writing { .. }, .. }) => Ok(()),
            _ => Err(staging_pending()),
        }
    }

    /// Commits the payload-free intent before any provider allocation.
    pub async fn admit(&self, upload: &ForkUpload) -> Result<()> {
        if upload.fence != ForkUploadFence::Unarmed { return Err(staging_pending()); }
        self.staging.update(self.attempt, |phase| {
            let ForkStagingPhase::Writing { uploads, .. } = phase else { return Err(staging_pending()); };
            if let Some(recorded) = uploads.get(&upload.id) {
                return if recorded == upload { Ok(false) } else { Err(staging_pending()) };
            }
            uploads.insert(upload.id, upload.clone());
            Ok(true)
        }).await
    }

    /// Attaches one native handle to the exact admitted upload while the attempt is open.
    pub async fn attach(&self, upload: &ForkUpload, token: ForkUploadToken) -> Result<ForkUpload> {
        if upload.fence != ForkUploadFence::Unarmed || token.id() != upload.id {
            return Err(staging_pending());
        }
        let attached = ForkUpload { fence: ForkUploadFence::Attached(token), ..upload.clone() };
        let result = self.staging.update(self.attempt, |phase| {
            let ForkStagingPhase::Writing { uploads, .. } = phase else { return Err(staging_pending()); };
            let recorded = uploads.get_mut(&upload.id).ok_or_else(staging_pending)?;
            if &*recorded == &attached { return Ok(false); }
            if &*recorded != upload { return Err(staging_pending()); }
            *recorded = attached.clone();
            Ok(true)
        }).await;
        if let Err(error) = result {
            // Only an unknown transport outcome can be settled by a fresh read-back. Definite
            // refusals (closed/pending/denied) return immediately, and an interrupted read-back
            // preserves the original OUTCOME_UNKNOWN error rather than downgrading doubt.
            if !is_outcome_unknown(&error) {
                return Err(error);
            }
            let Ok(observed) = self.staging.observe(self.attempt).await else {
                return Err(error);
            };
            if !matches!(
                observed,
                Some(Tagged { value: ForkStagingPhase::Writing { uploads, .. }, .. })
                    if uploads.get(&upload.id) == Some(&attached)
            ) {
                return Err(error);
            }
        }
        Ok(attached)
    }

    /// Removes a publication only after a provider success or an observed and fenced outcome.
    pub async fn resolved(&self, upload: &ForkUpload) -> Result<()> {
        if !matches!(&upload.fence, ForkUploadFence::Attached(_)) { return Err(staging_pending()); }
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

    /// Closes an aborted or failed staging attempt immediately so collection can drain any staged uploads without
    /// waiting for the keeper-time expiry deadline.
    pub async fn abort(self) -> Result<()> {
        self.staging.update(self.attempt, |phase| match phase {
            ForkStagingPhase::Writing { uploads, .. } if uploads.is_empty() => {
                *phase = ForkStagingPhase::Finished;
                Ok(true)
            }
            ForkStagingPhase::Writing { uploads, .. } => {
                *phase = ForkStagingPhase::Draining { uploads: std::mem::take(uploads) };
                Ok(true)
            }
            ForkStagingPhase::Draining { .. } | ForkStagingPhase::Finished => Ok(false),
            ForkStagingPhase::Preparing { .. } => Err(staging_pending()),
        }).await
    }
}

#[derive(Clone)]
pub struct ForkStaging {
    register: Register<ForkStagingPhase>,
    domain: String,
    child: String,
    prefix: RegisterPrefix,
}

impl ForkStaging {
    pub fn new(store: &RegisterStore, domain: &str, child: Db) -> Result<Self> {
        let child = child.to_string();
        let register = store.family(FAMILY);
        let prefix = register.prefix(domain, &[&child])?;
        Ok(Self { register, domain: domain.to_owned(), child, prefix })
    }

    fn key(&self, attempt: Uuid) -> Result<RegisterKey> {
        self.register.key(&self.domain, &[&self.child, &attempt.simple().to_string()])
    }

    pub async fn prepare(&self, attempt: Uuid, deadline: Millis) -> Result<PendingForkStaging> {
        let CasOutcome::Applied(tag) = self.register.create(&self.key(attempt)?, &ForkStagingPhase::Preparing { deadline }).await? else {
            return Err(staging_pending());
        };
        Ok(PendingForkStaging { attempt, deadline, tag })
    }

    pub async fn start(&self, prepared: PendingForkStaging) -> Result<WritingForkStaging> {
        let next = ForkStagingPhase::Writing { deadline: prepared.deadline, uploads: BTreeMap::new() };
        let CasOutcome::Applied(_) = self.register.cas(&self.key(prepared.attempt)?, Some(&prepared.tag), &next).await? else {
            return Err(staging_pending());
        };
        Ok(WritingForkStaging { staging: self.clone(), attempt: prepared.attempt })
    }

    pub async fn observe(&self, attempt: Uuid) -> Result<Option<Tagged<ForkStagingPhase>>> {
        self.register.read(&self.key(attempt)?).await
    }

    pub async fn observe_identified(&self, attempt: Uuid) -> Result<Option<Identified<ForkStagingPhase>>> {
        self.register.read_identified(&self.key(attempt)?).await
    }

    async fn update(&self, attempt: Uuid, update: impl Fn(&mut ForkStagingPhase) -> Result<bool>) -> Result<()> {
        let key = self.key(attempt)?;
        self.register.cas_update(&key, DEFAULT_CAS_BUDGET, |observed| {
            let mut next = observed.cloned().ok_or_else(staging_pending)?;
            Ok(update(&mut next)?.then_some(next))
        }).await?.or_contended(&key)?;
        Ok(())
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
    pub async fn drain(&self, attempt: Uuid, provider: &dyn ForkUploadSettler) -> Result<()> {
        let Some(observed) = self.observe(attempt).await? else { return Ok(()); };
        let uploads = match observed.value {
            ForkStagingPhase::Draining { uploads } => uploads,
            ForkStagingPhase::Finished => return Ok(()),
            ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. } => return Err(staging_pending()),
        };
        for upload in uploads.into_values() {
            let outcome = match &upload.fence {
                ForkUploadFence::Unarmed => UploadOutcome::Abandoned,
                ForkUploadFence::Attached(_) => provider.settle_fork_upload(&upload).await?,
            };
            match outcome {
                UploadOutcome::Written | UploadOutcome::Abandoned => self.resolve(attempt, &upload).await?,
                UploadOutcome::Pending => {}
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
        let mut cursors = rtdb_blob::object::ListingCursors::default();
        let mut continuation = None;
        loop {
            let (page, next) = self.register.scan_page(&self.prefix, continuation.as_ref(), 128).await?;
            cursors.observe(next.as_ref(), None).map_err(|_| staging_pending())?;
            for key in &page {
                if self.register.read(key).await?.is_some_and(|row| row.value.has_writers()) {
                    return Ok(true);
                }
            }
            let Some(next) = next else { return Ok(false); };
            continuation = Some(next);
        }
    }

    /// Cancel an unstarted attempt or acknowledge an observed completion after collection,
    /// binding the conditional delete to the exact observed `(tag, write)` identity.
    pub async fn settle_identified(&self, attempt: Uuid, observed: &Identified<ForkStagingPhase>) -> Result<()> {
        if observed.value.has_writers() { return Err(staging_pending()); }
        let key = self.key(attempt)?;
        let mut prepared = self.register.prepare_delete(&key, observed)?;
        match self.register.send_delete(&mut prepared).await? {
            DeleteSendOutcome::Deleted | DeleteSendOutcome::Absent => Ok(()),
            DeleteSendOutcome::Conflict => Err(staging_pending()),
            DeleteSendOutcome::Unknown => match self.register.settle_delete(&prepared).await? {
                DeleteSettlement::Absent => Ok(()),
                DeleteSettlement::Pending(_) | DeleteSettlement::Superseded(_) => Err(staging_pending()),
            },
        }
    }

    /// Cancel an unstarted attempt or acknowledge an observed completion after collection.
    pub async fn settle(&self, attempt: Uuid, observed: &Tagged<ForkStagingPhase>) -> Result<()> {
        if observed.value.has_writers() { return Err(staging_pending()); }
        let Some(current) = self.observe_identified(attempt).await? else {
            return Ok(());
        };
        if current.tag != observed.tag || current.value.has_writers() {
            return Err(staging_pending());
        }
        self.settle_identified(attempt, &current).await
    }
}

pub fn staging_pending() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_STAGING_PENDING, "Fork staging still has durable cleanup work")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_blob::key::ObjectKey;

    fn registers() -> RegisterStore { RegisterStore::in_memory() }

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
    async fn format_four_attempts_are_refused_at_the_cutover() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let old_phase = ForkStagingPhase::Writing { deadline: 50, uploads: BTreeMap::new() };
        let key = staging.key(attempt).unwrap();
        assert_eq!(key.as_str(), "rtdb/domain/domain/domain-mutable/rtdb-store/fork-staging/00000000000000000000000000000001/00000000000000000000000000000002");
        let bytes = crate::register::encode_envelope(4, &old_phase).unwrap();
        let old = registers.create(key.as_str(), bytes).await.unwrap();
        assert!(matches!(old, CasOutcome::Applied(_)));
        assert!(staging.observe(attempt).await.is_err());
        assert!(staging.has_writers().await.is_err());
    }

    #[tokio::test]
    async fn expiry_fences_new_uploads_and_keeps_unresolved_uploads() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt, 50).await.unwrap();
        let writer = staging.start(prepared).await.unwrap();
        let physical = |id| ForkUpload {
            id: ForkUploadId(Uuid::from_u128(id)), key: ObjectKey::new("collection/fork-test").unwrap(),
            length: 1, digest: [0; 32], fence: ForkUploadFence::Unarmed,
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
}
