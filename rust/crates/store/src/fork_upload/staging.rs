use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    fork_upload::{ForkObligation, ForkUpload, ForkUploadFence, ForkUploadSettler},
    register::{CasOutcome, DEFAULT_CAS_BUDGET, Db, DeleteSendOutcome, DeleteSettlement,
        GrantClass, Identified, Millis, RegisterFamily, RegisterKey, RegisterPrefix,
        RegisterStore, RemovableRegister, Tagged, WriteDiscipline, is_outcome_unknown},
};
use rtdb_blob::{ForkUploadId, ForkUploadToken, Tag};
use rtdb_value::error::{Anomaly, Result};

// Bound discovery as well as dispatch. Admission releases each slot on completion.
const MAX_LIVE_UPLOADS: usize = 64;
const SETTLEMENT_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

const FAMILY: RegisterFamily = RegisterFamily::new(
    GrantClass::DomainMutable, WriteDiscipline::CasThenDelete, crate::register_owner!(), "fork-staging", 8,
);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkStagingPhase {
    Preparing { deadline: Millis },
    Writing { deadline: Millis, uploads: BTreeMap<ForkUploadId, ForkUpload> },
    Draining { uploads: BTreeMap<ForkUploadId, ForkUpload> },
    /// Logically closed under the durable attempt fence (no new uploads, attachments, or logical
    /// birth visibility can arise from this attempt), while one or more allocated or attached provider handles
    /// remain physically owed until definite settlement
    /// (`CancelObligation::LogicallyClosedPhysicalOwed`).
    LogicallyClosed { physical_obligations: BTreeMap<ForkUploadId, ForkUpload>, after: ForkUploadId },
    Finished,
}

impl ForkStagingPhase {
    pub fn deadline(&self) -> Option<Millis> {
        match self {
            Self::Writing { deadline, .. } => Some(*deadline),
            Self::Preparing { .. }
            | Self::Draining { .. }
            | Self::LogicallyClosed { .. }
            | Self::Finished => None,
        }
    }

    /// Whether this attempt is logically closed under its durable authority fence
    /// (`LogicallyClosed` or `Finished`).
    pub fn is_logically_closed(&self) -> bool {
        matches!(self, Self::LogicallyClosed { .. } | Self::Finished)
    }

    /// Whether admission or initial logical drain is still open (`Writing` or `Draining`).
    pub fn has_open_writers(&self) -> bool {
        matches!(self, Self::Writing { .. } | Self::Draining { .. })
    }

    /// Whether physical reclamation obligations remain (open writers, un-drained uploads, or
    /// unsettled native handles retained in `LogicallyClosed`).
    pub fn has_physical_obligations(&self) -> bool {
        matches!(self, Self::Writing { .. } | Self::Draining { .. } | Self::LogicallyClosed { .. })
    }

    /// Conservative physical barrier for disposal, retirement, history collection, and erasure
    /// certification: remains `true` until every physical obligation is discharged (`Finished`).
    pub fn has_writers(&self) -> bool {
        self.has_physical_obligations()
    }

    /// The durable physical obligations remaining on a logically closed attempt.
    pub fn physical_obligations(&self) -> Option<&BTreeMap<ForkUploadId, ForkUpload>> {
        match self {
            Self::LogicallyClosed { physical_obligations, .. } => Some(physical_obligations),
            Self::Preparing { .. } | Self::Writing { .. } | Self::Draining { .. } | Self::Finished => None,
        }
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
        if rtdb_effects::buggify!("store::race_staging_close") {
            rtdb_effects::yield_now().await;
        }
        match self.staging.observe(self.attempt).await? {
            Some(Tagged { value: ForkStagingPhase::Writing { .. }, .. }) => Ok(()),
            _ => Err(staging_pending()),
        }
    }

    pub fn is_for(&self, child: Uuid) -> bool { self.staging.child == Db(child).to_string() }

    /// Reject a claim or birth for another child before it can enter the metadata store.
    pub async fn ensure_open_for(&self, child: Uuid) -> Result<()> {
        if !self.is_for(child) { return Err(staging_pending()); }
        self.ensure_open().await
    }

    /// Commits the payload-free intent before any provider allocation.
    pub async fn admit(&self, upload: &ForkUpload) -> Result<()> {
        if upload.fence != ForkUploadFence::Unarmed { return Err(staging_pending()); }
        self.staging.update(self.attempt, |phase| {
            let ForkStagingPhase::Writing { uploads, .. } = phase else { return Err(staging_pending()); };
            if let Some(recorded) = uploads.get(&upload.id) {
                return if recorded == upload { Ok(false) } else { Err(staging_pending()) };
            }
            if uploads.len() >= MAX_LIVE_UPLOADS { return Err(staging_pending()); }
            uploads.insert(upload.id, upload.clone());
            Ok(true)
        }).await
    }

    /// Record custody first. An interrupted writer leaves an exact cleanup target even
    /// if the subsequent authorization is refused or never attempted.
    pub async fn record_allocation(&self, upload: &ForkUpload, token: ForkUploadToken) -> Result<ForkUpload> {
        if upload.fence != ForkUploadFence::Unarmed || token.id() != upload.id {
            return Err(staging_pending());
        }
        self.transition(upload, ForkUploadFence::Allocated(token)).await
    }

    /// The caller can send only after this second transition wins against closure.
    pub async fn authorize(&self, allocated: &ForkUpload) -> Result<ForkUpload> {
        let ForkUploadFence::Allocated(token) = &allocated.fence else { return Err(staging_pending()); };
        self.transition(allocated, ForkUploadFence::Attached(token.clone())).await
    }

    async fn transition(&self, upload: &ForkUpload, fence: ForkUploadFence) -> Result<ForkUpload> {
        let attached = ForkUpload { fence, ..upload.clone() };
        let result = self.staging.update(self.attempt, |phase| {
            let uploads = match phase {
                ForkStagingPhase::Writing { uploads, .. } => uploads,
                ForkStagingPhase::Draining { uploads } if matches!(attached.fence, ForkUploadFence::Allocated(_)) => uploads,
                _ => return Err(staging_pending()),
            };
            let recorded = uploads.get_mut(&upload.id).ok_or_else(staging_pending)?;
            if &*recorded == &attached && matches!(attached.fence, ForkUploadFence::Allocated(_)) {
                return Ok(false);
            }
            if &*recorded != upload { return Err(staging_pending()); }
            *recorded = attached.clone();
            Ok(true)
        }).await;
        if let Err(error) = result {
            // Register::update already settled this precise WriteId. Another
            // writer can install identical Attached bytes with a different
            // WriteId. Only custody is idempotent across those callers.
            if !matches!(attached.fence, ForkUploadFence::Allocated(_)) || !is_outcome_unknown(&error) {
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
    /// A late transfer may pay its own debt, but cannot return a usable staging result.
    pub async fn resolved(
        &self, upload: &ForkUpload, receipt: rtdb_blob::spaces::ForkTransfer,
    ) -> Result<rtdb_blob::publish::Published> {
        let ForkUploadFence::Attached(token) = &upload.fence else { return Err(staging_pending()); };
        if token.id() != upload.id { return Err(staging_pending()); }
        let published = receipt.into_publication(token, &upload.key, upload.digest, upload.length)
            .ok_or_else(staging_pending)?;
        self.staging.resolve(self.attempt, upload).await?;
        self.ensure_open().await?;
        Ok(published)
    }

    pub async fn finish(self) -> Result<()> {
        self.staging.update(self.attempt, |phase| match phase {
            ForkStagingPhase::Writing { uploads, .. } if uploads.is_empty() => {
                *phase = ForkStagingPhase::Finished;
                Ok(true)
            }
            ForkStagingPhase::Preparing { .. }
            | ForkStagingPhase::Writing { .. }
            | ForkStagingPhase::Draining { .. }
            | ForkStagingPhase::LogicallyClosed { .. }
            | ForkStagingPhase::Finished => Err(staging_pending()),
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
            ForkStagingPhase::Draining { .. }
            | ForkStagingPhase::LogicallyClosed { .. }
            | ForkStagingPhase::Finished => Ok(false),
            ForkStagingPhase::Preparing { .. } => Err(staging_pending()),
        }).await
    }
}

#[derive(Clone)]
pub struct ForkStaging {
    register: RemovableRegister<ForkStagingPhase>,
    domain: String,
    child: String,
    prefix: RegisterPrefix,
}

impl ForkStaging {
    pub fn new(store: &RegisterStore, domain: &str, child: Db) -> Result<Self> {
        let child = child.to_string();
        let register = store.removable(crate::removable_family!(FAMILY));
        let prefix = register.prefix(domain, &[&child])?;
        Ok(Self { register, domain: domain.to_owned(), child, prefix })
    }

    fn key(&self, attempt: Uuid) -> Result<RegisterKey> {
        self.register.key(&self.domain, &[&self.child, &attempt.simple().to_string()])
    }

    /// Name a slot in this family. Payment still requires a matching conditional base.
    pub fn obligation(&self, attempt: Uuid, upload: ForkUpload) -> Result<ForkObligation> {
        Ok(ForkObligation { attempt: self.key(attempt)?, upload })
    }

    pub async fn prepare(&self, attempt: Uuid, deadline: Millis) -> Result<PendingForkStaging> {
        let CasOutcome::Applied(tag) = self.register.create(&self.key(attempt)?, &ForkStagingPhase::Preparing { deadline }).await? else {
            return Err(staging_pending());
        };
        Ok(PendingForkStaging { attempt, deadline, tag })
    }

    pub async fn start(&self, prepared: PendingForkStaging) -> Result<WritingForkStaging> {
        let next = ForkStagingPhase::Writing { deadline: prepared.deadline, uploads: BTreeMap::new() };
        if rtdb_effects::buggify!("store::delay_staging_start") {
            rtdb_effects::yield_now().await;
        }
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
                ForkStagingPhase::Writing { uploads, .. } => {
                    // Only this writer can resolve a live attachment. An absent slot
                    // cannot consume a receipt supplied by a different attempt.
                    if uploads.get(&upload.id) != Some(upload) { return Err(staging_pending()); }
                    uploads.remove(&upload.id);
                    return Ok(true);
                }
                ForkStagingPhase::Draining { uploads }
                | ForkStagingPhase::LogicallyClosed { physical_obligations: uploads, .. } => uploads,
                ForkStagingPhase::Finished => return Ok(false),
                ForkStagingPhase::Preparing { .. } => return Err(staging_pending()),
            };
            let Some(recorded) = uploads.get(&upload.id) else { return Ok(false); };
            if recorded != upload { return Err(staging_pending()); }
            uploads.remove(&upload.id);
            if matches!(
                phase,
                ForkStagingPhase::LogicallyClosed { physical_obligations, .. } if physical_obligations.is_empty()
            ) {
                *phase = ForkStagingPhase::Finished;
            }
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
            ForkStagingPhase::Draining { .. }
            | ForkStagingPhase::LogicallyClosed { .. }
            | ForkStagingPhase::Finished => Ok(false),
            ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. } => Err(staging_pending()),
        }).await
    }

    /// Reserve one turn before any provider I/O. A crash or dropped future loses only
    /// that turn. No new ids can enter this ordered set after the Writing CAS loses.
    /// Success completes one visit. Only a fresh identified read can authorize retirement.
    pub async fn drain(&self, attempt: Uuid, provider: &dyn ForkUploadSettler) -> Result<()> {
        use logkeeper_law::{CancelAuthority, CancelObligation, CancelSettlement, settle_cancel_obligation};

        let key = self.key(attempt)?;
        let reserved = self.register.cas_update(&key, DEFAULT_CAS_BUDGET, |observed| {
            let (owed, cursor, authority) = match observed {
                Some(ForkStagingPhase::Draining { uploads }) => {
                    // Without attachment the writer cannot send even the first payload.
                    let mut owed = uploads.clone();
                    owed.retain(|_, upload| matches!(upload.fence, ForkUploadFence::Allocated(_) | ForkUploadFence::Attached(_)));
                    (owed, None, CancelAuthority::Draining)
                }
                Some(ForkStagingPhase::LogicallyClosed { physical_obligations, after }) =>
                    (physical_obligations.clone(), Some(*after), CancelAuthority::LogicallyClosed),
                Some(ForkStagingPhase::Finished) | None => return Ok(None),
                Some(ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. }) =>
                    return Err(staging_pending()),
            };
            if owed.len() > MAX_LIVE_UPLOADS || owed.iter().any(|(id, upload)| {
                *id != upload.id || !matches!(&upload.fence, ForkUploadFence::Allocated(token) | ForkUploadFence::Attached(token) if token.id() == *id)
            }) {
                return Err(staging_pending());
            }
            let next = owed.keys().find(|id| cursor.is_none_or(|last| **id > last))
                .or_else(|| owed.keys().next()).copied();
            let Some(after) = next else { return Ok(Some(ForkStagingPhase::Finished)); };
            match settle_cancel_obligation(authority, CancelSettlement::Pending) {
                CancelObligation::LogicallyClosedPhysicalOwed => Ok(Some(ForkStagingPhase::LogicallyClosed {
                    physical_obligations: owed, after,
                })),
                CancelObligation::Open | CancelObligation::PhysicallyDischarged(_) => Err(staging_pending()),
            }
        }).await?.or_contended(&key)?;
        let upload = match reserved.map(|row| row.value) {
            Some(ForkStagingPhase::LogicallyClosed { mut physical_obligations, after }) =>
                physical_obligations.remove(&after).ok_or_else(staging_pending)?,
            None | Some(ForkStagingPhase::Finished) => return Ok(()),
            Some(ForkStagingPhase::Preparing { .. } | ForkStagingPhase::Writing { .. }
                | ForkStagingPhase::Draining { .. }) => return Err(staging_pending()),
        };
        let obligation = self.obligation(attempt, upload)?;
        let receipt = tokio::time::timeout(SETTLEMENT_BUDGET, provider.settle_fork_upload(&obligation))
            .await.map_err(|_| staging_pending())??;
        let outcome = receipt.into_outcome(&obligation).ok_or_else(staging_pending)?;
        let upload = obligation.upload;
        use crate::fork_upload::UploadOutcome;
        let paid = match (&upload.fence, outcome) {
            (ForkUploadFence::Allocated(_), UploadOutcome::Allocation(evidence)) =>
                evidence.releases_allocation(),
            (ForkUploadFence::Attached(_), UploadOutcome::Transfer(result)) =>
                match settle_cancel_obligation(CancelAuthority::LogicallyClosed, result) {
                    CancelObligation::PhysicallyDischarged(_) => true,
                    CancelObligation::LogicallyClosedPhysicalOwed => false,
                    CancelObligation::Open => return Err(staging_pending()),
                },
            _ => return Err(staging_pending()),
        };
        if paid { self.resolve(attempt, &upload).await?; }
        Ok(())
    }

    /// A negative result covers continuously present writers under this domain and child.
    /// Start at the beginning on every call. Only a caller that has already fenced admission
    /// can use exhaustion to rule out new transfers behind the provider continuation.
    pub async fn has_writers(&self) -> Result<bool> {
        self.scan_until(|_, phase| phase.has_writers()).await
    }

    /// Diagnostic only. Logically closed attempts may still owe physical work.
    pub async fn has_open_writers(&self) -> Result<bool> {
        self.scan_until(|_, phase| phase.has_open_writers()).await
    }

    /// Lists only the durable obligations of logically closed attempts.
    pub async fn physical_obligations(&self) -> Result<Vec<ForkObligation>> {
        let mut obligations = Vec::new();
        self.scan_until(|key, phase| {
            if let Some(owed) = phase.physical_obligations() {
                obligations.extend(owed.values().cloned().map(|upload| ForkObligation {
                    attempt: key.clone(), upload,
                }));
            }
            false
        }).await?;
        Ok(obligations)
    }

    async fn scan_until(&self, mut stop: impl FnMut(&RegisterKey, &ForkStagingPhase) -> bool) -> Result<bool> {
        let mut cursors = rtdb_blob::object::ListingCursors::default();
        let mut continuation = None;
        loop {
            let (page, next) = self.register.scan_page(&self.prefix, continuation.as_ref(), 128).await?;
            if page.len() > 128 { return Err(staging_pending()); }
            cursors.observe(next.as_ref(), None).map_err(|_| staging_pending())?;
            for key in &page {
                if let Some(row) = self.register.read(key).await?
                    && stop(key, &row.value)
                {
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


}

pub fn staging_pending() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_STAGING_PENDING, "Fork staging still has durable cleanup work")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fork_upload::{UploadOutcome, UploadReceipt};
    use rtdb_blob::key::ObjectKey;

    fn registers() -> RegisterStore { RegisterStore::in_memory() }

    fn db(n: u128) -> Db { Db(Uuid::from_u128(n)) }

    #[tokio::test]
    async fn a_collector_that_wins_before_admission_prevents_writes() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt, 50).await.unwrap();
        let observed = staging.observe_identified(attempt).await.unwrap().unwrap();
        staging.settle_identified(attempt, &observed).await.unwrap();
        let replacement = staging.prepare(attempt, 50).await.unwrap();
        assert!(staging.settle_identified(attempt, &observed).await.is_err());
        assert!(staging.start(prepared).await.is_err());
        staging.start(replacement).await.unwrap().finish().await.unwrap();
        assert!(!staging.has_writers().await.unwrap());
    }

    #[tokio::test]
    async fn a_finished_visit_cannot_retire_a_replacement_at_the_same_key() {
        let registers = registers();
        let reopen = || ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let first = reopen().prepare(attempt, 50).await.unwrap();
        reopen().start(first).await.unwrap().finish().await.unwrap();
        let finished = reopen().observe_identified(attempt).await.unwrap().unwrap();
        reopen().settle_identified(attempt, &finished).await.unwrap();
        let next = reopen().prepare(attempt, 60).await.unwrap();
        let writer = reopen().start(next).await.unwrap();
        assert!(reopen().settle_identified(attempt, &finished).await.is_err());
        let current = reopen().observe_identified(attempt).await.unwrap().unwrap();
        assert!(!current.value.is_logically_closed());
        assert!(reopen().settle_identified(attempt, &current).await.is_err());
        writer.finish().await.unwrap();
        assert!(reopen().settle_identified(attempt, &finished).await.is_err());
        let fresh = reopen().observe_identified(attempt).await.unwrap().unwrap();
        reopen().settle_identified(attempt, &fresh).await.unwrap();
    }

    #[tokio::test]
    async fn format_seven_attempts_are_refused_at_the_cutover() {
        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let old_phase = ForkStagingPhase::Writing { deadline: 50, uploads: BTreeMap::new() };
        let key = staging.key(attempt).unwrap();
        assert_eq!(key.as_str(), "rtdb/domain/domain/domain-mutable/rtdb-store/fork-staging/00000000000000000000000000000001/00000000000000000000000000000002");
        let bytes = crate::register::encode_envelope(7, &old_phase).unwrap();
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
        let Some(observed) = staging.observe_identified(attempt).await.unwrap() else { panic!("missing attempt"); };
        let ForkStagingPhase::Draining { uploads } = &observed.value else { panic!("attempt is still open"); };
        assert_eq!(uploads.values().collect::<Vec<_>>(), vec![&physical(3)]);
        assert!(staging.settle_identified(attempt, &observed).await.is_err());
    }

    #[tokio::test]
    async fn drain_never_admits_unarmed_and_resolve_discharges_last_logically_closed_obligation() {
        struct PendingSettler;
        #[async_trait::async_trait]
        impl ForkUploadSettler for PendingSettler {
            async fn settle_fork_upload(&self, obligation: &ForkObligation) -> rtdb_blob::error::Result<UploadReceipt> {
                Ok(UploadReceipt { obligation: obligation.clone(), outcome: UploadOutcome::Transfer(logkeeper_law::CancelSettlement::Pending) })
            }
        }

        let registers = registers();
        let staging = ForkStaging::new(&registers, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(9);
        let prepared = staging.prepare(attempt, 50).await.unwrap();
        let writer = staging.start(prepared).await.unwrap();
        let key_a = ObjectKey::new("collection/fork-a").unwrap();
        let key_b = ObjectKey::new("collection/fork-b").unwrap();
        let unarmed = ForkUpload {
            id: ForkUploadId(Uuid::from_u128(10)),
            key: key_a,
            length: 4,
            digest: [1; 32],
            fence: ForkUploadFence::Unarmed,
        };
        let to_attach = ForkUpload {
            id: ForkUploadId(Uuid::from_u128(11)),
            key: key_b.clone(),
            length: 4,
            digest: [2; 32],
            fence: ForkUploadFence::Unarmed,
        };
        writer.admit(&unarmed).await.unwrap();
        writer.admit(&to_attach).await.unwrap();
        let token = ForkUploadToken::mint(
            to_attach.id,
            rtdb_blob::NamespaceId::from_probe("test"),
            key_b,
            b"rtdb/test-upload/v1\0",
            b"h1",
        );
        let allocated = writer.record_allocation(&to_attach, token).await.unwrap();
        let attached = writer.authorize(&allocated).await.unwrap();
        assert!(writer.authorize(&allocated).await.is_err());
        staging.close_expired(attempt, 51).await.unwrap();

        // Drain discharges the Unarmed upload and moves ONLY the Attached handle to LogicallyClosed.
        staging.drain(attempt, &PendingSettler).await.unwrap();
        assert_eq!(staging.observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 1);
        let closed = staging.observe_identified(attempt).await.unwrap().unwrap();
        assert!(closed.value.is_logically_closed());
        assert!(!closed.value.has_open_writers());
        assert!(closed.value.has_physical_obligations());
        assert!(closed.value.has_writers());
        assert_eq!(staging.physical_obligations().await.unwrap(), vec![staging.obligation(attempt, attached.clone()).unwrap()]);
        assert!(staging.settle_identified(attempt, &closed).await.is_err());

        // Late writer resolution of the last attached obligation discharges LogicallyClosed -> Finished atomically.
        staging.resolve(attempt, &attached).await.unwrap();
        assert!(writer.finish().await.is_err());
        let finished = staging.observe_identified(attempt).await.unwrap().unwrap();
        assert_eq!(finished.value, ForkStagingPhase::Finished);
        assert!(!staging.has_writers().await.unwrap());
        assert!(staging.physical_obligations().await.unwrap().is_empty());
        staging.settle_identified(attempt, &finished).await.unwrap();
        assert!(staging.observe(attempt).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn draining_salvages_empty_custody_but_rejects_payload_and_foreign_evidence() {
        struct Reply(UploadOutcome);
        #[async_trait::async_trait]
        impl ForkUploadSettler for Reply {
            async fn settle_fork_upload(&self, obligation: &ForkObligation) -> rtdb_blob::error::Result<UploadReceipt> {
                Ok(UploadReceipt { obligation: obligation.clone(), outcome: self.0 })
            }
        }

        let store = registers();
        let reopen = || ForkStaging::new(&store, "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let writer = reopen().start(reopen().prepare(attempt, 50).await.unwrap()).await.unwrap();
        let upload = ForkUpload {
            id: ForkUploadId(Uuid::from_u128(3)), key: ObjectKey::new("collection/empty").unwrap(),
            length: 1, digest: [1; 32], fence: ForkUploadFence::Unarmed,
        };
        writer.admit(&upload).await.unwrap();
        let token = ForkUploadToken::mint(upload.id, rtdb_blob::NamespaceId::from_probe("test"),
            upload.key.clone(), b"rtdb/test-upload/v1\0", &[1]);
        writer.clone().abort().await.unwrap();
        let allocated = writer.record_allocation(&upload, token).await.unwrap();
        assert!(writer.authorize(&allocated).await.is_err());
        let wrong = Reply(UploadOutcome::Transfer(logkeeper_law::CancelSettlement::Committed));
        assert!(reopen().drain(attempt, &wrong).await.is_err());
        let pending = Reply(UploadOutcome::Allocation(rtdb_blob::ForkCancellation::Unconfirmed));
        reopen().drain(attempt, &pending).await.unwrap();
        assert_eq!(reopen().observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 1);
        assert_eq!(reopen().physical_obligations().await.unwrap(), vec![reopen().obligation(attempt, allocated).unwrap()]);
        let released = Reply(UploadOutcome::Allocation(rtdb_blob::ForkCancellation::AllocationReleased));
        reopen().drain(attempt, &released).await.unwrap();
        assert_eq!(reopen().observe(attempt).await.unwrap().unwrap().value, ForkStagingPhase::Finished);
        assert!(writer.finish().await.is_err());
    }

    #[tokio::test]
    async fn admission_bounds_the_live_set_before_provider_allocation() {
        let staging = ForkStaging::new(&registers(), "domain", db(1)).unwrap();
        let writer = staging.start(staging.prepare(Uuid::from_u128(2), 50).await.unwrap()).await.unwrap();
        for n in 0..=MAX_LIVE_UPLOADS {
            let upload = ForkUpload {
                id: ForkUploadId(Uuid::from_u128(n as u128)),
                key: ObjectKey::new("collection/bounded").unwrap(),
                digest: [0; 32], length: 1, fence: ForkUploadFence::Unarmed,
            };
            assert_eq!(writer.admit(&upload).await.is_ok(), n < MAX_LIVE_UPLOADS);
        }
    }

    #[tokio::test]
    async fn failed_first_handle_cannot_block_a_sibling_after_restart() {
        struct Interrupted(tokio::sync::Notify);
        #[async_trait::async_trait]
        impl ForkUploadSettler for Interrupted {
            async fn settle_fork_upload(&self, _: &ForkObligation) -> rtdb_blob::error::Result<UploadReceipt> {
                self.0.notify_one();
                std::future::pending().await
            }
        }

        struct Provider;
        #[async_trait::async_trait]
        impl ForkUploadSettler for Provider {
            async fn settle_fork_upload(&self, obligation: &ForkObligation) -> rtdb_blob::error::Result<UploadReceipt> {
                let upload = obligation.upload();
                if upload.id.0.as_u128() == 1 {
                    return Err(rtdb_blob::error::Error::PermissionDenied {
                        key: upload.key.to_string(), message: "cancel denied".into(),
                    });
                }
                Ok(UploadReceipt { obligation: obligation.clone(), outcome: UploadOutcome::Transfer(logkeeper_law::CancelSettlement::Committed) })
            }
        }

        let store = registers();
        let reopen = || ForkStaging::new(&store, "domain", db(7)).unwrap();
        let attempt = Uuid::from_u128(8);
        let writer = reopen().start(reopen().prepare(attempt, 50).await.unwrap()).await.unwrap();
        let key = ObjectKey::new("collection/same").unwrap();
        for n in 1..=3 {
            let id = ForkUploadId(Uuid::from_u128(n));
            let upload = ForkUpload {
                id, key: key.clone(), length: 1, digest: [1; 32], fence: ForkUploadFence::Unarmed,
            };
            writer.admit(&upload).await.unwrap();
            let allocated = writer.record_allocation(&upload, ForkUploadToken::mint(
                id, rtdb_blob::NamespaceId::from_probe("test"), key.clone(), b"rtdb/test-upload/v1\0", &[n as u8],
            )).await.unwrap();
            writer.authorize(&allocated).await.unwrap();
        }
        writer.clone().abort().await.unwrap();
        assert!(reopen().drain(attempt, &Provider).await.is_err());
        let left = reopen().physical_obligations().await.unwrap();
        assert_eq!(left.len(), 3);
        let mut wrong = left[0].upload.clone();
        wrong.fence = left[1].upload.fence.clone();
        assert!(reopen().resolve(attempt, &wrong).await.is_err());
        let held = left[1].upload();
        for other in [
            reopen().obligation(Uuid::from_u128(9), held.clone()).unwrap(),
            ForkStaging::new(&store, "domain", db(8)).unwrap().obligation(attempt, held.clone()).unwrap(),
            ForkStaging::new(&store, "foreign", db(7)).unwrap().obligation(attempt, held.clone()).unwrap(),
        ] {
            let receipt = Provider.settle_fork_upload(&other).await.unwrap();
            assert!(receipt.into_outcome(&left[1]).is_none());
        }
        let other_token = ForkUploadToken::mint(
            held.id, rtdb_blob::NamespaceId::from_probe("test"), key.clone(), b"rtdb/test-upload/v1\0", &[99],
        );
        for changed in [
            ForkUpload { key: ObjectKey::new("collection/other").unwrap(), ..held.clone() },
            ForkUpload { fence: ForkUploadFence::Attached(other_token), ..held.clone() },
            ForkUpload { digest: [0; 32], ..held.clone() },
            ForkUpload { length: 2, ..held.clone() },
        ] {
            let receipt = Provider.settle_fork_upload(&left[1]).await.unwrap();
            assert!(receipt.into_outcome(&reopen().obligation(attempt, changed.clone()).unwrap()).is_none());
            assert!(reopen().resolve(attempt, &changed).await.is_err());
        }
        assert_eq!(reopen().physical_obligations().await.unwrap(), left);
        let interrupted = Interrupted(tokio::sync::Notify::new());
        let stage = reopen();
        tokio::select! {
            _ = interrupted.0.notified() => {}
            result = stage.drain(attempt, &interrupted) => panic!("unexpected settlement: {result:?}"),
        }
        assert_eq!(reopen().physical_obligations().await.unwrap(), left);
        reopen().drain(attempt, &Provider).await.unwrap();
        assert_eq!(reopen().observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 2);
        assert_eq!(reopen().physical_obligations().await.unwrap(), left[..2]);
        assert!(reopen().drain(attempt, &Provider).await.is_err());
        reopen().drain(attempt, &Provider).await.unwrap();
        assert_eq!(reopen().observe(attempt).await.unwrap().unwrap().value.physical_obligations().unwrap().len(), 1);
        assert!(reopen().drain(attempt, &Provider).await.is_err());
        assert_eq!(reopen().physical_obligations().await.unwrap(), vec![left[0].clone()]);
        assert!(writer.finish().await.is_err());
    }
}
