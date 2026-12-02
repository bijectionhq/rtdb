//! RTDB admission and replay for Logkeeper's ordered writer grants.

use rtdb_stream_journal::{
    Epoch, GrantChange, GrantOutcome, HistoricalPublishedCut, JournalError, OrderedWriterCut,
    ReleasedGrant, WriterGrant, WriterRoster,
};
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use rtdb_storage::read_lease::continuous_now;

use crate::{ServingPermit, journal::WriterFunding};

use super::{
    Committed, IoClass, IoRegion, Lease, MultiDatabase, Role, WriterAssignment, journal_error,
    no_writer,
};

const MAX_FUNDED_SERVING_WINDOW: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub struct FundedServing {
    funding: Arc<WriterFunding>,
    journal: Arc<rtdb_stream_journal::StreamJournal>,
    stream: rtdb_stream_journal::StreamId,
    window: Duration,
}

#[derive(Clone, Copy)]
pub struct OrderedWriterIdentity {
    pub actor: [u8; 32],
    pub principal: [u8; 32],
}

impl FundedServing {
    pub fn commitment(&self) -> [u8; 32] { self.funding.commitment }
    pub fn is_closed(&self) -> bool { self.funding.is_closed() }

    pub async fn acquire(&self) -> Result<ServingPermit> {
        let started = continuous_now().ok_or_else(no_writer)?;
        self.require_open().await?;
        let funding = Arc::clone(&self.funding);
        ServingPermit::bounded(started, self.window, Arc::new(move || {
            (!funding.is_closed()).then(continuous_now).flatten()
        }))
    }

    pub async fn writer_epoch(&self) -> Result<u64> {
        let grant = self.admitted_grant().await?;
        if !grant.holds(self.journal.grant_actor()) { return Err(no_writer()); }
        Ok(grant.generation.0)
    }

    async fn require_open(&self) -> Result<()> {
        self.admitted_grant().await.map(drop)
    }

    async fn admitted_grant(&self) -> Result<WriterGrant> {
        if self.funding.is_closed() { return Err(no_writer()); }
        let observed = self.journal.grant_admission_cut(self.stream).await.map_err(journal_error)?;
        let grants = observed.proof.verified_grant_history(self.journal.anchor())
            .map_err(|_| journal_error(JournalError::Corrupted))?;
        if grants.is_closed() { self.funding.observe_close(); }
        grants.tip().filter(|grant| self.funding.admits(Some(*grant), self.journal.grant_actor())).ok_or_else(no_writer)
    }
}

impl WriterFunding {
    fn admits(&self, grant: Option<WriterGrant>, actor: [u8; 32]) -> bool {
        !self.is_closed() && grant.is_some_and(|grant| grant.pause.is_none() && grant.roster
            .is_some_and(|roster| roster.funding() == self.commitment && roster.contains(actor)))
    }
}

impl MultiDatabase {
    /// Enables ordered grants for this signed application stream. All serving
    /// residences of the stream must opt in before the first stabilization.
    pub fn with_ordered_writer_grants(mut self) -> Self {
        self.stream.ordered_writer_grants = true;
        self
    }

    /// Identifies this candidate as the destination of a named application handoff.
    pub fn ordered_writer_actor(&self) -> Option<[u8; 32]> {
        self.ordered_writer_identity().map(|identity| identity.actor)
    }

    pub fn ordered_writer_identity(&self) -> Option<OrderedWriterIdentity> {
        if !self.stream.ordered_writer_grants { return None; }
        let journal = self.stream.history.as_ref()?;
        Some(OrderedWriterIdentity { actor: journal.grant_actor(), principal: journal.funding_authority() })
    }

    pub fn pin_commissioning_proposer(&mut self, proposer: [u8; 32]) -> Result<()> {
        if proposer == [0; 32] || self.commissioning_proposer.is_some_and(|pinned| pinned != proposer) {
            return Err(no_writer());
        }
        let actual = self.ordered_writer_actor().ok_or_else(no_writer)?;
        self.commissioning_proposer = Some(proposer);
        if actual != proposer {
            self.withdraw_writer();
            return Err(no_writer());
        }
        Ok(())
    }

    /// Present the exact release token previously issued to this writer.
    pub fn with_ordered_writer_handoff(mut self, token: u128) -> Self {
        self.ordered_handoff = Some(token);
        self
    }

    /// Grants application-side admission after verifying this residence and its funding in the signed journal.
    pub async fn with_funded_application_writer(mut self, funding: [u8; 32]) -> Result<Self> {
        self.enable_funded_application_writer(funding).await?;
        Ok(self)
    }

    pub async fn enable_funded_application_writer(&mut self, commitment: [u8; 32]) -> Result<FundedServing> {
        if !self.stream.ordered_writer_grants || self.startup_only || self.handoff_fence.is_some()
            || self.stream.staging_prepared_restore
        {
            return Err(no_writer());
        }
        if let Some(existing) = self.funded_serving() {
            return (existing.commitment() == commitment).then_some(existing).ok_or_else(no_writer);
        }
        let funded = self.funded_admission(Arc::new(WriterFunding::new(commitment))).ok_or_else(no_writer)?;
        funded.require_open().await?;
        if let Some(authority) = self.stream.serving_authority.as_ref() {
            authority.prepare_lineage().await?;
        }
        self.stream.writer_funding = Some(funded.funding.clone());
        Ok(funded)
    }

    pub fn funded_serving(&self) -> Option<FundedServing> {
        self.funded_admission(self.stream.writer_funding.as_ref()?.clone())
    }

    fn funded_admission(&self, funding: Arc<WriterFunding>) -> Option<FundedServing> {
        Some(FundedServing {
            funding, journal: self.stream.history.as_ref()?.clone(),
            stream: self.stream.id,
            window: Duration::from_micros((self.options.lease_micros - 2 * self.options.drift_micros) as u64)
                .min(MAX_FUNDED_SERVING_WINDOW),
        })
    }

    /// Commits the exact funded candidates under the incumbent's live writer grant.
    pub async fn order_writer_roster(&mut self, operation: u128, roster: WriterRoster) -> Result<()> {
        if !self.stream.ordered_writer_grants {
            return Err(no_writer());
        }
        if self.stream.writer_funding.as_ref().is_some_and(|funding| roster.funding() != funding.commitment) {
            return Err(no_writer());
        }
        self.stream.require_serving().await?;
        let lease = self.authority()?;
        let cut = self.owned_grant_cut(lease.epoch).await?;
        if !self.before(lease.until) {
            return Err(no_writer());
        }
        let result = self.stream.change_writer_grant(&cut, operation, GrantChange::SetRoster(roster))
            .await.map_err(journal_error)?;
        match result {
            GrantOutcome::Applied(grant) if grant.roster == Some(roster) => Ok(()),
            _ => Err(no_writer()),
        }
    }

    /// Drain the writer and name the only proposer that may consume this release.
    pub async fn release_ordered_writer_to(
        &mut self,
        recipient: [u8; 32],
        token: u128,
    ) -> Result<()> {
        if !self.stream.ordered_writer_grants || recipient == [0; 32] || token == 0 {
            return Err(no_writer());
        }
        let lease = self.authority()?;
        self.refuse_pending(lease).await?;
        self.finish_pending_erasure().await?;
        self.change_ordered_release(lease, ReleasedGrant { recipient, token })
            .await?;
        self.withdraw_writer();
        Ok(())
    }

    pub(super) async fn tick_ordered_writer(
        &mut self,
        assignment: &dyn WriterAssignment,
    ) -> Result<Role> {
        let history = self.stream.history.as_ref().ok_or_else(no_writer)?.clone();
        if self.commissioning_proposer.is_some_and(|proposer| proposer != history.grant_actor()) {
            self.withdraw_writer();
            return Ok(self.defer_grant_retry());
        }
        let selected = self.assigned_follower.strong_count() == 0
            && (assignment.preferred(self.options.database) == Some(self.options.node)
                || !assignment.is_known() && self.stream.writer_funding.is_some());
        if self.startup_only || self.handoff_fence.is_some() || self.stream.staging_prepared_restore
        {
            return Err(no_writer());
        }
        if let Some(writer) = &self.writer {
            let lease = writer.lease;
            if !self.before(lease.until) {
                self.withdraw_writer();
            } else if selected || !assignment.is_known() {
                let cut = self.owned_grant_cut(lease.epoch).await?;
                self.replay_ordered_cut(&cut.historical()).await?;
                let mut lease = lease;
                if let Some(expires) = cut.grant().expires {
                    lease.until = expires;
                    self.writer.as_mut().ok_or_else(no_writer)?.lease = lease;
                }
                self.recover_writer().await?;
                self.refuse_pending(lease).await?;
                self.finish_pending_erasure().await?;
                if self.upper().saturating_add(self.options.lease_micros / 2) >= lease.until {
                    self.renew_ordered_writer(lease).await?;
                }
                return Ok(self.role());
            } else {
                self.release_ordered_writer(lease).await?;
                self.withdraw_writer();
                return Ok(Role::Follower);
            }
        }

        let mut actor = history.grant_actor();
        match history.historical_published_cut(self.stream.id).await {
            Ok(cut) => {
                self.replay_ordered_cut(&cut).await?;
                let grant = cut
                    .proof
                    .verified_grant_history(history.anchor())
                    .map_err(|_| journal_error(JournalError::Corrupted))?
                    .tip();
                if !selected
                    || !self.matches_writer_funding(grant, actor)
                    || self.state().retired.is_some()
                    || self.has_staged_custody_hold()
                    || self.cannot_consume_release(grant, actor)
                    || !self.observed_lapse() && grant.is_none_or(|grant| !grant.holds(actor))
                {
                    return Ok(self.defer_grant_retry());
                }
                if let Some(grant) = grant.filter(|grant| grant.holder == Some(actor))
                    && self.observed_lapse()
                {
                    if grant.roster.is_some() || self.commissioning_proposer.is_some() {
                        return Ok(self.defer_grant_retry());
                    }
                    actor = self.rotate_expired_proposer()?;
                }
            }
            Err(JournalError::Unavailable) if selected => {
                if self.stream.writer_funding.is_some() {
                    let grant = history.verified_writer_grant(self.stream.id).await.map_err(journal_error)?;
                    if !self.matches_writer_funding(grant, actor) || self.cannot_consume_release(grant, actor)
                        || grant.is_some_and(|grant| !grant.holds(actor) && grant.expires.is_some_and(|until| self.lower() <= until))
                    {
                        return Ok(self.defer_grant_retry());
                    }
                }
            }
            Err(error) => return Err(journal_error(error)),
        }

        let cut = self
            .stream
            .stabilize_writer_grant()
            .await
            .map_err(journal_error)?;
        self.replay_ordered_cut(&cut.historical()).await?;
        if self.state().retired.is_some() || self.has_staged_custody_hold() {
            return Ok(Role::Follower);
        }
        let prior = cut.grant();
        if !self.matches_writer_funding(Some(prior), actor) {
            return Ok(self.defer_grant_retry());
        }
        if prior.holds(actor) {
            // A lost response can leave the acquisition chosen. Reopen the
            // same logical generation if its verified lease still serves.
            if let Some((epoch, until)) = self
                .state()
                .lease
                .filter(|(epoch, _)| *epoch == prior.generation)
                && self.before(until)
            {
                self.confirm_clock().await?;
                return self.activate_ordered_writer(Lease { epoch, until }).await;
            }
            if self.observed_lapse() && prior.roster.is_none() && self.commissioning_proposer.is_none() {
                self.rotate_expired_proposer()?;
            }
            return Ok(self.defer_grant_retry());
        }
        if !self.observed_lapse() {
            return Ok(Role::Follower);
        }
        let next = Epoch(prior.generation.0.checked_add(1).ok_or_else(no_writer)?);
        self.state()
            .reachability(&self.stream, self.store.as_ref(), next)
            .await?;
        self.confirm_clock().await?;
        let until = self.lease_end();
        let change = GrantChange::Acquire {
            elapsed: self.lower(),
            expires: until,
            handoff: self.ordered_handoff,
        };
        let operation = self.grant_operation(actor, prior.generation, until, 1);
        let outcome = self
            .stream
            .change_writer_grant(&cut, operation, change)
            .await
            .map_err(journal_error)?;
        let GrantOutcome::Applied(grant) = outcome else {
            return Ok(self.defer_grant_retry());
        };
        self.ordered_handoff = None;
        self.committed
            .as_mut()
            .expect("replayed the ordered cut")
            .apply_writer_grant(grant);
        self.activate_ordered_writer(Lease {
            epoch: grant.generation,
            until: grant.expires.ok_or_else(no_writer)?,
        })
        .await
    }

    fn rotate_expired_proposer(&mut self) -> Result<[u8; 32]> {
        let history = self.stream.history.as_ref().ok_or_else(no_writer)?;
        let proposer = history.new_proposer().map_err(journal_error)?;
        let actor = proposer.grant_actor();
        self.stream = self.stream.clone().with_history(Arc::new(proposer));
        Ok(actor)
    }

    fn matches_writer_funding(&self, grant: Option<WriterGrant>, actor: [u8; 32]) -> bool {
        self.stream.writer_funding.as_ref().is_none_or(|funding| funding.admits(grant, actor))
    }

    fn cannot_consume_release(&self, grant: Option<WriterGrant>, actor: [u8; 32]) -> bool {
        grant.and_then(|grant| grant.release).is_some_and(|release| {
            release.recipient != [0; 32] && (release.recipient != actor || self.ordered_handoff != Some(release.token))
        })
    }

    fn defer_grant_retry(&mut self) -> Role {
        self.historical_retry_at = Some(
            (self.clock)()
                .0
                .saturating_add(super::HISTORICAL_RETRY_MICROS),
        );
        Role::Follower
    }

    async fn activate_ordered_writer(&mut self, lease: Lease) -> Result<Role> {
        if !self.before(lease.until) {
            return Ok(Role::Follower);
        }
        self.state()
            .reachability(&self.stream, self.store.as_ref(), lease.epoch)
            .await?;
        self.last_allocated = lease.epoch;
        self.open_writer(lease)?;
        if let Err(error) = async {
            self.refuse_pending(lease).await?;
            self.finish_pending_erasure().await
        }
        .await
        {
            self.withdraw_writer();
            return Err(error);
        }
        Ok(self.role())
    }

    pub(super) async fn owned_grant_cut(&mut self, epoch: Epoch) -> Result<OrderedWriterCut> {
        let history = self.stream.history.as_ref().ok_or_else(no_writer)?.clone();
        let cut = match history.ordered_writer_cut(self.stream.id).await {
            Ok(cut) => cut,
            Err(JournalError::Unavailable | JournalError::Fenced { .. }) => {
                if let Some(known) = history
                    .verified_writer_grant(self.stream.id)
                    .await
                    .map_err(journal_error)?
                    && (known.generation != epoch || !known.holds(history.grant_actor())
                        || !self.matches_writer_funding(Some(known), history.grant_actor()))
                {
                    self.withdraw_writer();
                    return Err(no_writer());
                }
                self.stream
                    .stabilize_writer_grant()
                    .await
                    .map_err(journal_error)?
            }
            Err(error) => return Err(journal_error(error)),
        };
        if cut.grant().generation != epoch || !cut.grant().holds(history.grant_actor())
            || !self.matches_writer_funding(Some(cut.grant()), history.grant_actor())
        {
            self.withdraw_writer();
            return Err(no_writer());
        }
        Ok(cut)
    }

    async fn renew_ordered_writer(&mut self, lease: Lease) -> Result<()> {
        self.confirm_clock_to_renew().await?;
        let until = self.lease_end();
        if until <= lease.until {
            return Ok(());
        }
        let cut = self.owned_grant_cut(lease.epoch).await?;
        let actor = self
            .stream
            .history
            .as_ref()
            .ok_or_else(no_writer)?
            .grant_actor();
        let operation = self.grant_operation(actor, lease.epoch, until, 2);
        let outcome = self
            .stream
            .change_writer_grant(&cut, operation, GrantChange::Renew { expires: until })
            .await
            .map_err(journal_error)?;
        let GrantOutcome::Applied(grant) = outcome else {
            return Err(journal_error(JournalError::Unavailable));
        };
        self.committed
            .as_mut()
            .expect("renewing writer has replayed")
            .apply_writer_grant(grant);
        self.writer.as_mut().ok_or_else(no_writer)?.lease.until = until;
        Ok(())
    }

    pub(super) async fn release_ordered_writer(&mut self, lease: Lease) -> Result<()> {
        let actor = self
            .stream
            .history
            .as_ref()
            .ok_or_else(no_writer)?
            .grant_actor();
        let token = self.grant_operation(actor, lease.epoch, lease.until, 3);
        self.change_ordered_release(
            lease,
            ReleasedGrant {
                token,
                recipient: [0; 32],
            },
        )
        .await
    }

    async fn change_ordered_release(&mut self, lease: Lease, release: ReleasedGrant) -> Result<()> {
        let cut = self.owned_grant_cut(lease.epoch).await?;
        let command = GrantChange::Release(release);
        let result = self
            .stream
            .change_writer_grant(&cut, release.token, command)
            .await
            .map_err(journal_error)?;
        let GrantOutcome::Applied(grant) = result else {
            return Err(journal_error(JournalError::Unavailable));
        };
        self.committed
            .as_mut()
            .expect("releasing writer has replayed")
            .apply_writer_grant(grant);
        Ok(())
    }

    pub(super) async fn replay_ordered_cut(&mut self, cut: &HistoricalPublishedCut) -> Result<()> {
        if self
            .committed
            .as_ref()
            .is_some_and(|state| state.head > cut.prefix.head)
        {
            return Err(journal_error(JournalError::Unavailable));
        }
        let protected = self.store.protects_replay();
        if protected {
            self.stream.require_protected_journal().await?;
        }
        let previous = self
            .committed
            .take()
            .filter(|state| state.journal_floor == cut.prefix.floor && (!protected || !state.projected));
        let replayed = IoRegion::in_class(
            IoClass::Replay,
            Committed::read_historical(&self.stream, self.store.as_ref(), cut, previous),
        )
        .await
        .map_err(|error| match error {
            super::ReplayError::Failed { error, .. } if protected => error,
            error => self.keep_replayed(error),
        })?;
        self.require_published_replay(cut.prefix, &replayed).await?;
        self.install_committed(replayed);
        Ok(())
    }

    fn grant_operation(&self, actor: [u8; 32], epoch: Epoch, until: i64, kind: u8) -> u128 {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/multi/writer-grant-operation/v1\0");
        digest.update(self.stream.id.0.to_be_bytes());
        digest.update(actor);
        digest.update(epoch.0.to_be_bytes());
        digest.update(until.to_be_bytes());
        digest.update([kind]);
        let digest = digest.finalize();
        u128::from_be_bytes(digest[..16].try_into().expect("a 16-byte digest prefix")).max(1)
    }
}
