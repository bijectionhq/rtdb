use crate::QueryView;
use std::{
    future::Future,
    sync::{Arc, Weak},
};

use parking_lot::Mutex;
use rtdb_columnar::MemoryBudget;
use rtdb_keys::storage::sealing::DeliveryDeadline;
use rtdb_tx::transact::{
    ClosureRoute, EpochCloseRetirementRequest, FactCloseRetirementRequest, OriginalEpochClose, OriginalFactClose,
    NativeClosureCoverage, OriginalClosureRequest, TrustedCustodyAdmission,
};
use rtdb_types::Timestamp;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;
use rtdb_erasure::custody_retirement::{
    ClosureSurvivorAttestation, ClosureSurvivorRequest, DerivativeEnrollmentSeal,
    EpochEvidenceSource, EpochRetirement, EpochRetirementFrame, FactRetirementFrame, FactRetirementScan,
    InheritedContributor, InheritedFamily, InheritedFamilyPoint, OriginalCarrierObservations, OriginalWriterPoint,
    PredecessorClosingStore, PredecessorEnrollmentSeal, RetiredEpochSource, RetiredFactCloseRequest,
    confirms_mounted_epoch_terminal, confirms_survivor_readiness, custody_frame_commitment, same_original_installation,
};
use rtdb_cell::{LocalAttachment, LocalCatalog};
use rtdb_keys::storage::crypt::tokens::TokenAuthority;

mod inherited;

use crate::{CustodyContributors, cut::QuerySource};

#[derive(Clone)]
pub struct CustodyProviderInstallation {
    pub authority: CustodyCarrierAuthority,
    pub writer: OriginalWriterPoint,
    pub observations: Arc<dyn OriginalCarrierObservations>,
}

struct InstalledProvider {
    id: Uuid,
    installation: CustodyProviderInstallation,
    lifetime: CancellationToken,
}

#[derive(Default)]
pub struct CustodyProviderSlot(Mutex<Option<Arc<InstalledProvider>>>);

impl CustodyProviderSlot {
    pub fn close(&self, database: &CancellationToken) {
        let mut state = self.0.lock();
        database.cancel();
        if let Some(provider) = state.take() {
            provider.lifetime.cancel();
        }
    }
}

pub trait CustodyAttachment: LocalAttachment {
    fn serving_driver(&self) -> &dyn ServingDriver;
    fn custody_provider(&self) -> &CustodyProviderSlot;
    fn custody_cancellation(&self) -> &CancellationToken;
    fn token_authority(&self) -> Result<TokenAuthority>;
}

fn original_custody_carrier_log<'a>(
    attachment: &'a impl CustodyAttachment,
    authority: CustodyCarrierAuthority,
    writer: OriginalWriterPoint,
    original: &'a dyn OriginalCarrierObservations,
) -> Result<AttachedCustodyCarrierLog<'a>> {
    let serving = attachment.serving_driver();
    if attachment.custody_cancellation().is_cancelled() || !serving.features().contains(&"transact") {
        return Err(release_unavailable());
    }
    AttachedCustodyCarrierLog::new(serving, authority, writer, original)
}

#[must_use = "dropping the mount withdraws its provider"]
pub struct CustodyProviderMount<A: CustodyAttachment> {
    database: Weak<A>,
    provider: Arc<InstalledProvider>,
}

impl<A: CustodyAttachment> CustodyProviderMount<A> {
    pub fn is_for(&self, attachment: &Arc<A>) -> bool {
        !self.provider.lifetime.is_cancelled() && self.database.ptr_eq(&Arc::downgrade(attachment))
    }
}

impl<A: CustodyAttachment> Drop for CustodyProviderMount<A> {
    fn drop(&mut self) {
        if let Some(database) = self.database.upgrade() {
            let mut state = database.custody_provider().0.lock();
            if state
                .as_ref()
                .is_some_and(|provider| Arc::ptr_eq(provider, &self.provider))
            {
                *state = None;
            }
            self.provider.lifetime.cancel();
        } else {
            self.provider.lifetime.cancel();
        }
    }
}

pub struct CustodyResponseOwner<A: CustodyAttachment> {
    catalog: Arc<LocalCatalog<A>>,
    database: Arc<A>,
    provider: Arc<InstalledProvider>,
}

impl<A: CustodyAttachment> CustodyProviderMount<A> {
    pub async fn install(
        catalog: &Arc<LocalCatalog<A>>,
        database: &str,
        installation: CustodyProviderInstallation,
        clock: &dyn Clock,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let attachment = catalog.database(database)?;
        let lifetime = attachment.custody_cancellation().child_token();
        let db_log = original_custody_carrier_log(
            attachment.as_ref(),
            installation.authority,
            installation.writer.clone(),
            installation.observations.as_ref(),
        )?;
        let custody = attachment
            .serving_driver()
            .custody()
            .ok_or_else(release_unavailable)?;
        cancellation
            .run_until_cancelled(async {
                let writer = db_log.writer_fence(cancellation).await?;
                let head = custody.current_custody(cancellation).await?;
                if !writer_matches(custody, &head, &writer, clock.now(), cancellation).await? {
                    return Err(release_unavailable());
                }
                Ok(())
            })
            .await
            .ok_or_else(release_unavailable)??;
        catalog.with_current_attachment(&attachment, || {
            let mut state = attachment.custody_provider().0.lock();
            if state.is_some() || lifetime.is_cancelled() || cancellation.is_cancelled() {
                return Err(release_unavailable());
            }
            let provider = Arc::new(InstalledProvider {
                id: Uuid::new_v4(),
                installation,
                lifetime,
            });
            *state = Some(Arc::clone(&provider));
            Ok(CustodyProviderMount {
                database: Arc::downgrade(&attachment),
                provider,
            })
        })
    }
}

impl<A: CustodyAttachment> CustodyResponseOwner<A> {
    pub fn acquire(catalog: &Arc<LocalCatalog<A>>, database: &str) -> Result<Self> {
        let attachment = catalog.database(database)?;
        catalog.with_current_attachment(&attachment, || {
            let state = attachment.custody_provider().0.lock();
            let provider = state
                .as_ref()
                .filter(|provider| !provider.lifetime.is_cancelled())
                .ok_or_else(release_unavailable)?;
            Ok(CustodyResponseOwner {
                catalog: Arc::clone(catalog),
                database: Arc::clone(&attachment),
                provider: Arc::clone(provider),
            })
        })
    }
}

pub struct CapturedCustodyRank {
    provider: Arc<InstalledProvider>,
    view: QueryView,
}

impl CapturedCustodyRank {
    pub fn view(&self) -> &QueryView {
        &self.view
    }
}

pub struct MountedResponseRelease<'a, A: CustodyAttachment> {
    runtime_clock: &'static dyn rtdb_types::HostClock,
    owner: &'a CustodyResponseOwner<A>,
    db_log: AttachedCustodyCarrierLog<'a>,
    clock: &'a dyn Clock,
    cancellation: &'a CancellationToken,
}

pub struct MountedFactRetirement<'read, 'mount, A: CustodyAttachment> {
    reader: &'read MountedResponseRelease<'mount, A>,
    memory: &'read Arc<MemoryBudget>,
    original: Option<OriginalFactClose>,
    writer: CustodyWriterFence,
    scan: Option<FactRetirementScan>,
}

fn optional_native_coverage(observed: Result<Option<NativeClosureCoverage>>) -> Option<NativeClosureCoverage> {
    observed.unwrap_or_else(|error| {
        tracing::warn!(%error, "The Original native closure roster is unavailable");
        None
    })
}

impl<A: CustodyAttachment> MountedFactRetirement<'_, '_, A> {
    pub async fn next(&mut self) -> Result<Option<FactRetirementFrame>> {
        let reader = self.reader;
        let installed = &reader.owner.provider.installation;
        let authority = installed.authority;
        let release = reader.release();
        loop {
            let Some(scan) = &mut self.scan else { return Ok(None) };
            if scan.is_exhausted() {
                let all_rebuilt = scan.all_rebuilt();
                let receipt = self.scan.take().and_then(FactRetirementScan::finish);
                let Some(mut receipt) = receipt else { return Ok(Some(FactRetirementFrame::Pending)) };
                let (head, after) = reader.while_mounted(release.current_with_writer(authority)).await?;
                let original_matches = match &self.original {
                    Some(original) => reader.while_mounted(custody_lookup(release.custody()?, &head, BTreeSet::new(), reader.cancellation, |set| {
                        OriginalFactClose::authenticate_at(&head, set, original.request())
                    })).await?.as_ref() == Some(original),
                    None => true, // A retired scan used the exact signed provider request on every page.
                };
                let exact = self.writer == after && original_matches;
                if exact && all_rebuilt && let Some(original) = &self.original {
                    receipt.set_native_coverage(optional_native_coverage(custody_lookup(release.custody()?, &head, BTreeSet::new(), reader.cancellation, |set| {
                        original.native_coverage_at_head(&head, set)
                    }).await));
                }
                reader.owner.with_live_mount(|| release.require_authority(authority))?;
                return Ok(Some(if exact { FactRetirementFrame::Retired { receipt } } else { FactRetirementFrame::Pending }));
            }
            let page = reader.while_mounted(async {
                let observation = installed.observations.fact_close_derivative_retirement_page(scan.request(), reader.cancellation).await?;
                let head = release.custody()?.current_custody(reader.cancellation).await?;
                Ok(if writer_matches(release.custody()?, &head, &self.writer, reader.clock.now(), reader.cancellation).await? { observation } else { None })
            }).await?;
            reader.owner.with_live_mount(|| release.require_authority(authority))?;
            let Some(page) = page else {
                self.scan = None;
                return Ok(Some(FactRetirementFrame::Pending));
            };
            let backing = page.reserve_retention(self.memory)?;
            if scan.advance(&page).is_none() {
                self.scan = None;
                return Ok(Some(FactRetirementFrame::Pending));
            }
            if !page.keys.is_empty() {
                return Ok(Some(FactRetirementFrame::Page { keys: page.keys, _backing: backing }));
            }
        }
    }
}

pub struct MountedEpochRetirement<'read, 'mount, A: CustodyAttachment> {
    reader: &'read MountedResponseRelease<'mount, A>,
    memory: &'read Arc<MemoryBudget>,
    original: Option<OriginalEpochClose>,
    writer: CustodyWriterFence,
    source: EpochEvidenceSource,
    scan: Option<EpochRetirement>,
}

impl<A: CustodyAttachment> MountedEpochRetirement<'_, '_, A> {
    pub async fn next(&mut self) -> Result<Option<EpochRetirementFrame>> {
        let reader = self.reader;
        let installed = &reader.owner.provider.installation;
        let authority = installed.authority;
        let release = reader.release();
        let Some(scan) = &mut self.scan else { return Ok(None) };
        if scan.is_complete() {
            let all_rebuilt = scan.all_rebuilt();
            let epoch = self.scan.take().and_then(EpochRetirement::finish);
            let Some(mut epoch) = epoch else { return Ok(Some(EpochRetirementFrame::Pending)) };
            let (head, after) = reader.while_mounted(release.current_with_writer(authority)).await?;
            let original_matches = match &self.original {
                Some(original) => reader.while_mounted(custody_lookup(release.custody()?, &head, BTreeSet::new(), reader.cancellation, |set| {
                    OriginalEpochClose::authenticate_at(&head, set, original.request())
                })).await?.as_ref() == Some(original),
                None => true,
            };
            let frame = if confirms_mounted_epoch_terminal(self.writer == after, original_matches) {
                if all_rebuilt && matches!(self.source, EpochEvidenceSource::Live) && let Some(original) = &self.original {
                    epoch.set_native_coverage(optional_native_coverage(custody_lookup(release.custody()?, &head, BTreeSet::new(), reader.cancellation, |set| {
                        original.native_coverage_at_head(&head, set)
                    }).await));
                }
                EpochRetirementFrame::Retired { receipt: self.source.receipt(authority.database_id, epoch) }
            } else {
                EpochRetirementFrame::Pending
            };
            reader.owner.with_live_mount(|| release.require_authority(authority))?;
            return Ok(Some(frame));
        }
        let page = reader.while_mounted(async {
            let page = scan.next_page(authority, self.writer.written, installed.observations.as_ref(), &self.source, self.memory, reader.cancellation).await?;
            let head = release.custody()?.current_custody(reader.cancellation).await?;
            Ok(if writer_matches(release.custody()?, &head, &self.writer, reader.clock.now(), reader.cancellation).await? { page } else { None })
        }).await?;
        reader.owner.with_live_mount(|| release.require_authority(authority))?;
        if page.is_none() {
            self.scan = None;
        }
        Ok(Some(page.unwrap_or(EpochRetirementFrame::Pending)))
    }
}

impl<A: CustodyAttachment> CustodyResponseOwner<A> {
    pub fn mount_id(&self) -> Uuid {
        self.provider.id
    }

    pub fn is_for(&self, attachment: &Arc<A>, authority: CustodyCarrierAuthority) -> bool {
        Arc::ptr_eq(attachment, &self.database)
            && self.provider.installation.authority == authority
            && !self.provider.lifetime.is_cancelled()
    }

    pub fn response_release<'a>(
        &'a self,
        clock: &'a dyn Clock,
        runtime_clock: &'static dyn rtdb_types::HostClock,
        cancellation: &'a CancellationToken,
    ) -> Result<MountedResponseRelease<'a, A>> {
        let installed = &self.provider.installation;
        let db_log = original_custody_carrier_log(
            self.database.as_ref(), installed.authority, installed.writer.clone(), installed.observations.as_ref(),
        )?.with_lifetime(&self.provider.lifetime)?;
        Ok(MountedResponseRelease {
            owner: self,
            db_log,
            runtime_clock,
            clock,
            cancellation,
        })
    }

    fn with_live_mount(&self, handoff: impl FnOnce() -> Result<()>) -> Result<()> {
        self.catalog.with_current_attachment(&self.database, || {
            let state = self.database.custody_provider().0.lock();
            if self.provider.lifetime.is_cancelled()
                || !state
                    .as_ref()
                    .is_some_and(|provider| Arc::ptr_eq(provider, &self.provider))
            {
                return Err(release_unavailable());
            }
            handoff()
        })
    }
}

impl<'mount, A: CustodyAttachment> MountedResponseRelease<'mount, A> {
    pub fn release(&self) -> ResponseRelease<'_> {
        ResponseRelease {
            driver: self.db_log.attachment(),
            original: &self.db_log,
            clock: self.clock,
            cancellation: self.cancellation,
        }
    }

    async fn while_mounted<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        self.owner
            .provider
            .lifetime
            .run_until_cancelled(self.cancellation.run_until_cancelled(work))
            .await
            .flatten()
            .ok_or_else(release_unavailable)?
    }

    pub async fn require_original_writer(&self) -> Result<()> {
        self.original_writer_fence().await.map(drop)
    }

    pub async fn original_writer_fence(&self) -> Result<CustodyWriterFence> {
        let release = self.release();
        let authority = self.owner.provider.installation.authority;
        let (_, writer) = self.while_mounted(release.current_with_writer(authority))
            .await?;
        self.owner.with_live_mount(|| release.require_authority(authority))?;
        Ok(writer)
    }

    pub async fn closure_survivors_ready(
        &self, close: OriginalClosureRequest, partition: [u8; 16], local_enrollment: DerivativeEnrollmentSeal,
        predecessor_enrollment: Option<PredecessorEnrollmentSeal>,
    ) -> Result<Option<ClosureSurvivorAttestation>> {
        let installed = &self.owner.provider.installation;
        let authority = installed.authority;
        if close.original() != authority.database_id || !local_enrollment.is_canonical() { return Ok(None); }
        let release = self.release();
        let attestation = self.while_mounted(async {
            let (head, writer) = release.current_with_writer(authority).await?;
            let observed_at = head.cut().basis.position();
            let Some(store_writer) = head.meta.store().writers().writer_claim_at(observed_at) else { return Ok(None); };
            let Some(native) = custody_lookup(release.custody()?, &head, BTreeSet::new(), self.cancellation, |set| {
                close.native_readiness_at(&head, set, observed_at, partition)
            }).await? else { return Ok(None); };
            drop(head);
            let request = ClosureSurvivorRequest { authority, presenter_written: writer.written.to_bytes(),
                store_generation: store_writer.generation, close, partition, native, local_enrollment, predecessor_enrollment };
            if !request.matches_presenter(authority) { return Ok(None); }
            let Some(attestation) = installed.observations.closure_survivors(&request, self.cancellation).await? else { return Ok(None); };
            let (head, after) = release.current_with_writer(authority).await?;
            let exact = head.meta.store().writers().writer_claim_at(head.cut().basis.position()) == Some(store_writer)
                && custody_lookup(release.custody()?, &head, BTreeSet::new(), self.cancellation, |set| {
                    request.close.native_readiness_at(&head, set, observed_at, request.partition)
                }).await?.as_ref() == Some(&request.native);
            Ok(confirms_survivor_readiness(writer == after, exact, attestation.matches(&request)).then_some(attestation))
        }).await?;
        self.owner.with_live_mount(|| release.require_authority(authority))?;
        Ok(attestation)
    }

    pub async fn open_fact_retirement<'read>(
        &'read self, request: FactCloseRetirementRequest, memory: &'read Arc<MemoryBudget>,
    ) -> Result<Option<MountedFactRetirement<'read, 'mount, A>>> {
        let installed = &self.owner.provider.installation;
        let authority = installed.authority;
        if request.original != authority.database_id {
            return Ok(None);
        }
        let release = self.release();
        let (head, writer) = self.while_mounted(release.current_with_writer(authority)).await?;
        let Some(original) = self.while_mounted(custody_lookup(release.custody()?, &head, BTreeSet::new(), self.cancellation, |set| {
            OriginalFactClose::authenticate_at(&head, set, &request)
        })).await? else { return Ok(None) };
        let Some(scan) = FactRetirementScan::for_original(&original, authority, writer.written) else { return Ok(None) };
        self.owner.with_live_mount(|| release.require_authority(authority))?;
        Ok(Some(MountedFactRetirement { reader: self, memory, original: Some(original), writer, scan: Some(scan) }))
    }

    pub async fn open_retired_fact_retirement<'read>(
        &'read self, request: RetiredFactCloseRequest, memory: &'read Arc<MemoryBudget>,
    ) -> Result<Option<MountedFactRetirement<'read, 'mount, A>>> {
        let authority = self.owner.provider.installation.authority;
        let release = self.release();
        let (_, writer) = self.while_mounted(release.current_with_writer(authority)).await?;
        let Some(scan) = FactRetirementScan::for_retired(request, authority, writer.written) else { return Ok(None) };
        self.owner.with_live_mount(|| release.require_authority(authority))?;
        Ok(Some(MountedFactRetirement { reader: self, memory, original: None, writer, scan: Some(scan) }))
    }

    pub async fn open_epoch_retirement<'read>(
        &'read self, close: EpochCloseRetirementRequest, retired: Option<(RetiredEpochSource, Vec<ClosureRoute>)>,
        predecessor: Option<RetiredEpochSource>, memory: &'read Arc<MemoryBudget>,
    ) -> Result<Option<MountedEpochRetirement<'read, 'mount, A>>> {
        let installed = &self.owner.provider.installation;
        let authority = installed.authority;
        let closing = retired.as_ref().map(|(source, _)| *source);
        let closing_matches = match closing {
            Some(source) => source.describes(authority.database_id, &close),
            None => close.original == authority.database_id,
        };
        if !closing_matches || predecessor.is_some_and(|source| {
            source.original == authority.database_id || !source.describes_predecessor_of(close.original, &close)
        }) {
            return Ok(None);
        }
        let release = self.release();
        let opened = self.while_mounted(async {
            let (head, writer) = release.current_with_writer(authority).await?;
            let (original, scan, source) = match retired {
                Some((retired, routes)) => {
                    let Some(scan) = EpochRetirement::for_retired(close, routes) else { return Ok(None) };
                    (None, scan, EpochEvidenceSource::Retired(retired))
                },
                None => {
                    let Some(original) = custody_lookup(release.custody()?, &head, BTreeSet::new(), self.cancellation, |set| {
                        OriginalEpochClose::authenticate_at(&head, set, &close)
                    }).await? else { return Ok(None) };
                    let scan = EpochRetirement::new(&original);
                    (Some(original), scan, EpochEvidenceSource::Live)
                },
            };
            drop(head);
            let (scan, source) = if let Some(predecessor) = predecessor {
                let closing = closing.map_or(PredecessorClosingStore::Live, |source| PredecessorClosingStore::Retired { source });
                let Some(retirement) = scan.for_predecessor(
                    closing, predecessor, authority, writer.written, installed.observations.as_ref(), self.cancellation,
                ).await? else { return Ok(None) };
                retirement
            } else {
                (scan, source)
            };
            Ok(Some(MountedEpochRetirement { reader: self, memory, original, writer, source, scan: Some(scan) }))
        }).await?;
        self.owner.with_live_mount(|| release.require_authority(authority))?;
        Ok(opened)
    }

    pub async fn capture_ranked(&self, source: QuerySource) -> Result<CapturedCustodyRank> {
        let release = self.release();
        let authority = self.owner.provider.installation.authority;
        let view = self
            .while_mounted(async {
                release.current_with_writer(authority).await?;
                self.db_log
                    .attachment()
                    .query(source, false, self.clock.now(), self.cancellation)
                    .await
            })
            .await?;
        if view.cut.basis.database_id() != authority.database_id
            || view.custody_contributors.is_none()
        {
            return Err(release_unavailable());
        }
        self.owner
            .with_live_mount(|| release.require_authority(authority))?;
        Ok(CapturedCustodyRank {
            provider: Arc::clone(&self.owner.provider),
            view,
        })
    }

    pub async fn handoff_ranked(
        &self,
        reads: &[&CapturedCustodyRank],
        registrations: &[CustodyReleaseRegistration],
        frame: &[u8],
        enqueue: impl FnOnce(&[u8], DeliveryDeadline) -> Result<()>,
    ) -> Result<()> {
        let first = reads.first().ok_or_else(release_unavailable)?;
        let mut contributors = CustodyContributors::new();
        for read in reads {
            if !Arc::ptr_eq(&read.provider, &self.owner.provider)
                || read.view.cut != first.view.cut
                || read.view.key_generation != first.view.key_generation
            {
                return Err(release_unavailable());
            }
            let selected = read
                .view
                .custody_contributors
                .as_ref()
                .ok_or_else(release_unavailable)?;
            for &contributor in selected {
                if contributors.insert(contributor) && contributors.len() > 512 {
                    return Err(release_unavailable());
                }
            }
        }
        let admission = CustodyResponseAdmission {
            registrations: registrations.to_vec(),
            frame_sha256: custody_frame_commitment(frame),
            read_proofs_sha256: None,
            selected_basis: first.view.cut.basis,
            key_generation: first.view.key_generation,
        };
        let first = admission
            .registrations
            .first()
            .copied()
            .ok_or_else(release_unavailable)?;
        let deadline = self.response_deadline(first)?;
        let receipt = self
            .admit_registered_response(&contributors, admission)
            .await?;
        if receipt.replayed {
            return Err(release_unavailable());
        }
        self.owner.with_live_mount(|| {
            self.release().require_authority(first.authority)?;
            first.require_live_time(self.clock.now())?;
            if !deadline.is_live() {
                return Err(release_unavailable());
            }
            enqueue(frame, deadline)
        })
    }

    pub async fn check_clear_response(
        &self, part: CustodyResponsePart, frame_sha256: [u8; 32],
        read_proofs_sha256: [u8; 32], proof_expires_at: Timestamp,
    ) -> Result<()> {
        self.registered_scoped_cutoff(part, frame_sha256, read_proofs_sha256, &CustodyContributors::new(), proof_expires_at)
            .await.map(drop)
    }

    pub async fn registered_scoped_cutoff(
        &self, part: CustodyResponsePart, frame_sha256: [u8; 32], read_proofs_sha256: [u8; 32],
        contributors: &CustodyContributors, latest_cutoff: Timestamp,
    ) -> Result<Timestamp> {
        let installation = &self.owner.provider.installation;
        let authority = installation.authority;
        let cutoff = self.while_mounted(async {
            self.require_original_writer().await?;
            let frame = installation.observations.registered_response(authority, part, self.cancellation).await?;
            if frame.authority != authority || frame.part != part || frame.frame_sha256 != frame_sha256
                || frame.read_proofs_sha256 != Some(read_proofs_sha256) || frame.contributors != *contributors
                || frame.expires_at > latest_cutoff
            {
                return Err(release_unavailable());
            }
            self.require_original_writer().await?;
            if frame.expires_at <= self.clock.now() { return Err(release_unavailable()); }
            Ok(frame.expires_at)
        }).await?;
        self.owner.with_live_mount(|| self.release().require_authority(authority))?;
        Ok(cutoff)
    }

    pub async fn prepare_scoped_registrations(
        &self, admission: &CustodyResponseAdmission, promote: bool,
    ) -> Result<()> {
        let first = admission.registrations.first().copied().ok_or_else(release_unavailable)?;
        let deadline = self.response_deadline(first)?;
        let release = self.release();
        tokio::time::timeout_at(deadline.instant(), self.while_mounted(async {
            let (head, writer) = release.current_with_writer(first.authority).await?;
            let mut groups = BTreeSet::new();
            let mut pending = Vec::new();
            for &registration in &admission.registrations {
                if registration.authority != first.authority || registration.part != first.part
                    || registration.expires_at != first.expires_at
                {
                    return Err(release_unavailable());
                }
                release.require_live_registration(registration).await?;
                require_live_group(&head.meta, registration)?;
                match head.meta.custody_release_phase(registration)? {
                    None | Some(CustodyReleasePhase::Private) => pending.push(registration),
                    Some(CustodyReleasePhase::Promoted) => (),
                    _ => return Err(release_unavailable()),
                }
                groups.insert(registration.group);
            }
            release.custody()?.check_custody_release_delivery(&groups, &writer, admission.key_generation, self.cancellation).await?;
            if promote {
                for registration in pending {
                    release.stage(registration).await?;
                    release.promote(registration).await?;
                }
            }
            Ok(())
        })).await.map_err(|_| release_unavailable())??;
        self.finish_response(first, deadline)
    }

    pub async fn check_registered_response(
        &self,
        contributors: &CustodyContributors,
        admission: &CustodyResponseAdmission,
    ) -> Result<()> {
        let first = admission
            .registrations
            .first()
            .copied()
            .ok_or_else(release_unavailable)?;
        let deadline = self.response_deadline(first)?;
        tokio::time::timeout_at(
            deadline.instant(),
            self.while_mounted(self.check_response_writer(first, contributors, admission)),
        )
        .await
        .map_err(|_| release_unavailable())??;
        self.finish_response(first, deadline)
    }

    pub async fn admit_registered_response(
        &self,
        contributors: &CustodyContributors,
        mut admission: CustodyResponseAdmission,
    ) -> Result<Receipt> {
        admission
            .registrations
            .sort_unstable_by_key(|registration| (registration.group, registration.occurrence));
        let first = admission
            .registrations
            .first()
            .copied()
            .ok_or_else(release_unavailable)?;
        let deadline = self.response_deadline(first)?;
        let receipt = tokio::time::timeout_at(
            deadline.instant(),
            self.while_mounted(async {
                let writer = self
                    .check_response_writer(first, contributors, &admission)
                    .await?;
                let generation = admission.key_generation;
                let release = self.release();
                let receipt = release
                    .order_command(TrustedCustodyCommand::Admit(TrustedCustodyAdmission {
                        admission,
                        writer,
                    }))
                    .await?;
                if !receipt.replayed {
                    release
                        .driver
                        .check_read_delivery(generation, &BTreeSet::new(), self.cancellation)
                        .await?;
                }
                Ok(receipt)
            }),
        )
        .await
        .map_err(|_| release_unavailable())??;
        self.finish_response(first, deadline)?;
        Ok(receipt)
    }

    fn response_deadline(&self, first: CustodyReleaseRegistration) -> Result<DeliveryDeadline> {
        first.require_live_time(self.clock.now())?;
        u64::try_from(first.expires_at.0)
            .ok()
            .and_then(|micros| micros.checked_mul(1_000))
            .and_then(|until| DeliveryDeadline::from_wire_nanos(until, self.runtime_clock))
            .ok_or_else(release_unavailable)
    }

    async fn check_response_writer(
        &self,
        first: CustodyReleaseRegistration,
        contributors: &CustodyContributors,
        admission: &CustodyResponseAdmission,
    ) -> Result<CustodyWriterFence> {
        let release = self.release();
        release.require_authority(first.authority)?;
        let manifest = self
            .owner
            .provider
            .installation
            .observations
            .registered_response(first.authority, first.part, self.cancellation)
            .await?;
        manifest.require_frame(first, contributors, admission.frame_sha256)?;
        if manifest.read_proofs_sha256 != admission.read_proofs_sha256 {
            return Err(release_unavailable());
        }
        release
            .check_contributors(
                contributors,
                &admission.registrations,
                admission.key_generation,
            )
            .await
    }

    fn finish_response(
        &self,
        first: CustodyReleaseRegistration,
        cutoff: DeliveryDeadline,
    ) -> Result<()> {
        self.owner.with_live_mount(|| {
            self.release().require_authority(first.authority)?;
            if !cutoff.is_live() {
                return Err(release_unavailable());
            }
            first.require_live_time(self.clock.now())
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_erasure::custody_retirement::RegisteredCustodyResponse;
    use std::num::NonZeroU64;

    use super::*;

    #[test]
    fn registered_frame_rejects_omitted_contributors_and_transport_substitution() {
        let registration = CustodyReleaseRegistration {
            authority: CustodyCarrierAuthority {
                database_id: [1; 16],
                source_history: [2; 32],
                installation: [3; 16],
                registry: [4; 32],
                original_writer: [5; 32],
            },
            part: CustodyResponsePart {
                transport_history: [6; 16],
                producer: [7; 16],
                consumer: [8; 16],
                response: [9; 16],
                ordinal: NonZeroU64::MIN,
            },
            group: [10; 16],
            original: [11; 32],
            occurrence: [12; 32],
            carrier_receipt_sha256: [13; 32],
            expires_at: Timestamp(14),
        };
        let reported = (registration.group, registration.occurrence);
        let contributors = [reported, ([15; 16], [16; 32])].into();
        let frame_sha256 = custody_frame_commitment(b"zero hits");
        let manifest = RegisteredCustodyResponse {
            authority: registration.authority,
            part: registration.part,
            expires_at: registration.expires_at,
            frame_sha256,
            read_proofs_sha256: None,
            contributors,
        };
        assert!(
            manifest
                .require_frame(registration, &manifest.contributors, frame_sha256)
                .is_ok()
        );
        assert!(
            manifest
                .require_frame(registration, &[reported].into(), frame_sha256)
                .is_err()
        );
        assert!(
            manifest
                .require_frame(
                    registration,
                    &manifest.contributors,
                    custody_frame_commitment(b"other frame")
                )
                .is_err()
        );
        let changed_part = CustodyResponsePart {
            ordinal: NonZeroU64::new(2).unwrap(),
            ..registration.part
        };
        assert!(
            manifest
                .require_frame(
                    CustodyReleaseRegistration {
                        part: changed_part,
                        ..registration
                    },
                    &manifest.contributors,
                    frame_sha256
                )
                .is_err()
        );
    }
}
