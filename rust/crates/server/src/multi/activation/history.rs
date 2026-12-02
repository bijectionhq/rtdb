//! The history of a control stream. It is never trimmed, so every publication
//! stays readable and provable in the stream itself (section 4.6): the record
//! that published a recovery is a record of the stream, and its proof is the
//! inclusion of its own position.

use super::{recovery::Operation, *};

use rtdb_lineage::{HistoryId, SignedLineageFloor};
use std::collections::BTreeMap;

pub(super) fn valid_floor(floor: &SignedLineageFloor, authority: Uuid, name: &str, binding: Binding) -> bool {
    floor.binding == binding && floor.authority == authority && floor.database == name && floor.source.valid()
}

fn same_source(left: &SignedLineageFloor, right: &SignedLineageFloor) -> bool {
    left.source.journal == right.source.journal && left.source.stream == right.source.stream
        && (left.source.through != right.source.through || left.source.root == right.source.root)
}

impl index::Indexed for State {
    fn index(&self) -> &index::Index { &self.history }
}

fn recovery_key(kind: &[u8], operation: Operation) -> index::Key {
    let mut hash = Sha256::new();
    hash.update(kind);
    hash.update(operation.predecessor.revision.to_be_bytes());
    hash.update(operation.predecessor.incarnation.as_bytes());
    hash.update(operation.operation_id.as_bytes());
    hash.finalize().into()
}

const SUPERSEDED: &[u8] = b"rtdb.activation.superseded/v1\0";
const SELECTED_RECOVERY_TARGET: &[u8] = b"rtdb.activation.selected-genesis/v1\0";
const CELL_ACTIVATION: &[u8] = b"rtdb.activation.cell-activation/v1\0";
const CELL_RETIREMENT: &[u8] = b"rtdb.activation.cell-retirement/v1\0";
const REGIONAL_PARK: &[u8] = b"rtdb.activation.regional-park/v1\0";
const RETIRED_INCARNATION: &[u8] = b"rtdb.activation.retired-incarnation/v1\0";

fn identity_key(kind: &[u8], identity: Uuid) -> index::Key {
    let mut hash = Sha256::new();
    hash.update(kind);
    hash.update(identity.as_bytes());
    hash.finalize().into()
}

pub(super) async fn index_change(
    shard: &ConnectedShard, stream: StreamId, head: Lsn, previous: Option<&State>, next: &mut State,
) -> Result<()> {
    next.history = previous.map(|state| state.history.carry()).unwrap_or_default();
    next.superseded_recovery = None;
    if next.predecessor_retirement == previous.and_then(|state| state.predecessor_retirement) {
        next.predecessor_retirement = None;
    }
    let (key, replace) = if let Some(record) = next.predecessor_retirement {
        (identity_key(CELL_RETIREMENT, record.source), true)
    } else if let Some(placement::Placement::Parked { park, .. }) = next.placement
        && !previous.is_some_and(|state| match state.placement {
            Some(placement::Placement::Parked { park: prior, .. }) => prior == park,
            Some(placement::Placement::Refencing { wake, .. }) => wake.park == park,
            _ => false,
        })
    {
        (identity_key(REGIONAL_PARK, park.operation_id), false)
    } else if let Some(cell) = next.serving_cell()
        && previous.is_none_or(|state| state.binding != next.binding || state.serving_cell() != Some(cell))
    {
        (identity_key(CELL_ACTIVATION, cell), true)
    } else if let Some(previous) = previous.filter(|state| state.binding == next.binding)
        && let Some(prior) = previous.recovery.map(|pending| pending.intent.operation)
        && next.recovery.is_none_or(|pending| pending.intent.operation != prior)
    {
        next.superseded_recovery = Some(prior);
        (recovery_key(SUPERSEDED, prior), false)
    } else if let Some(pending) = next.recovery
        && next.recovery_target.is_some() && previous.is_none_or(|state| state.recovery_target.is_none())
    {
        (recovery_key(SELECTED_RECOVERY_TARGET, pending.intent.operation), false)
    } else {
        return Ok(());
    };
    let mut reader = index::Reader::<State>::open(shard.journal.as_ref(), stream, head).await?;
    next.history = if replace && let Some(at) = reader.get(key).await? {
        reader.relocate(key, at).await?
    } else {
        reader.insert(key).await?.ok_or_else(corrupt)?
    };
    Ok(())
}

pub(super) async fn index_retired_incarnation(
    shard: &ConnectedShard, stream: StreamId, head: Lsn, previous: Option<&State>, next: &mut State,
) -> Result<()> {
    let Some(previous) = previous else { return Ok(()); };
    next.retired_incarnations = previous.retired_incarnations.carry();
    if next.binding == previous.binding { return Ok(()); }
    let publication = next.publication.as_ref().ok_or_else(corrupt)?;
    if publication.predecessor != previous.binding || publication.signed_segment.successor != next.binding {
        return Err(corrupt());
    }
    let mut reader = index::Reader::<State>::open_index(shard.journal.as_ref(), stream, head, |state| &state.retired_incarnations).await?;
    if retired(&mut reader, next.binding.incarnation).await? { return Err(conflict()); }
    let key = identity_key(RETIRED_INCARNATION, previous.binding.incarnation);
    next.retired_incarnations = reader.insert(key).await?.ok_or_else(corrupt)?;
    Ok(())
}

fn checked_retired_publication(state: &State, incarnation: Uuid) -> Result<&Publication> {
    let publication = state.publication.as_ref().ok_or_else(corrupt)?;
    if publication.predecessor.incarnation != incarnation || !publication.signed_segment.valid()
        || publication.predecessor != publication.signed_segment.predecessor || state.binding != publication.signed_segment.successor
    {
        return Err(corrupt());
    }
    Ok(publication)
}

async fn retired(reader: &mut index::Reader<'_, State>, incarnation: Uuid) -> Result<bool> {
    let Some(at) = reader.get(identity_key(RETIRED_INCARNATION, incarnation)).await? else { return Ok(false); };
    let (state, _) = reader.record(at).await?;
    checked_retired_publication(state, incarnation).map(|_| true)
}

pub(super) enum PredecessorBasis { Floor, Exact }

#[derive(Clone, Copy)]
enum Coverage {
    Retained(u64),
    Replaced(u64),
}

impl Coverage {
    fn prepend(self, retained: u64, replaces: bool) -> Self {
        if replaces { return Self::Replaced(u64::MAX); }
        match self {
            Self::Retained(through) => Self::Retained(through.min(retained)),
            Self::Replaced(through) => Self::Replaced(through.min(retained)),
        }
    }

    fn require(self, position: u64) -> Result<()> {
        let through = match self { Self::Retained(through) | Self::Replaced(through) => through };
        if position > through { return Err(unavailable_basis()); }
        if matches!(self, Self::Replaced(_)) { return Err(replaced_basis()); }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct PredecessorCoverage {
    floor: Coverage,
    exact: Coverage,
}

pub(super) struct CertifiedLineage {
    current: Uuid,
    predecessors: BTreeMap<Uuid, PredecessorCoverage>,
}

impl CertifiedLineage {
    pub(super) fn translate(&self, basis: Basis, mode: PredecessorBasis) -> Result<Basis> {
        let incarnation = Uuid::from_bytes(basis.incarnation());
        if incarnation == self.current { return Ok(basis); }
        let coverage = self.predecessors.get(&incarnation).ok_or_else(foreign_basis)?;
        let selected = match mode { PredecessorBasis::Floor => coverage.floor, PredecessorBasis::Exact => coverage.exact };
        selected.require(basis.position())?;
        Ok(Basis::new(*self.current.as_bytes(), basis.position()))
    }
}

impl ActivationAuthority {
    pub(super) async fn certified_lineage(&self, name: &str, binding: Binding) -> Result<CertifiedLineage> {
        let stream = self.control_stream(name)?;
        let (mut at, record) = self.read_record(name).await?;
        let (mut state, mut bytes) = record.ok_or_else(unavailable)?;
        state.require(binding)?;
        let mut lineage = CertifiedLineage { current: binding.incarnation, predecessors: BTreeMap::new() };
        let entire_history = Coverage::Retained(u64::MAX);
        let mut coverage = PredecessorCoverage { floor: entire_history, exact: entire_history };
        loop {
            self.control_proof(name, stream, at, &bytes).await?;
            let Some(publication) = state.publication else { return Ok(lineage); };
            let predecessor = publication.predecessor;
            let retained = publication.retained_through();
            let replaced = publication.replaces_funded_history();
            coverage.floor = coverage.floor.prepend(retained, replaced);
            coverage.exact = coverage.exact.prepend(retained, replaced || !publication.predecessor_was_sealed());
            if predecessor.incarnation == binding.incarnation || lineage.predecessors.insert(predecessor.incarnation, coverage).is_some() {
                return Err(corrupt());
            }
            let (prior_at, prior, prior_bytes) = self.first_record_at_revision(name, stream, at, predecessor.revision)
                .await?.ok_or_else(corrupt)?;
            if prior.binding != predecessor
                || publication.signed_segment.previous != prior.publication.as_ref().map(|prior| prior.signed_segment.digest())
            {
                return Err(corrupt());
            }
            (at, state, bytes) = (prior_at, prior, prior_bytes);
        }
    }

    pub async fn enable_portable_pages(&self, name: &str, binding: Binding) -> Result<()> {
        self.access.require_operator()?;
        self.change(name, |state| {
            let state = state.ok_or_else(super::unavailable)?;
            state.require(binding)?;
            if state.portable_pages_since.is_some() { return Ok(None); }
            if state.custody_cell() != self.serving_cell || state.hosted.is_none()
                || state.grants_closed || state.recovery.is_some() || state.retirement.is_some()
                || state.placement_is_unassigned() || state.prepared_wake.is_some()
            {
                return Err(super::conflict());
            }
            let mut next = state.clone();
            next.portable_pages_since = std::num::NonZeroU64::new(binding.revision);
            Ok(Some(next))
        }).await.map(drop)
    }

    pub(in crate::multi) async fn portable_page_history(&self, name: &str, binding: Binding) -> Result<Option<HistoryId>> {
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(super::unavailable)?;
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        if state.portable_pages_since.is_none_or(|revision| revision.get() > binding.revision) {
            return Ok(None);
        }
        self.history_id(name, binding).await.map(Some)
    }

    /// Resolves the history containing a binding from certified publications.
    pub async fn history_id(&self, name: &str, binding: Binding) -> Result<HistoryId> {
        let stream = self.control_stream(name)?;
        let (mut at, record) = self.read_record(name).await?;
        let (mut state, mut bytes) = record.ok_or_else(unavailable)?;
        if binding.revision < state.binding.revision {
            self.control_proof(name, stream, at, &bytes).await?;
            (at, state, bytes) = self.first_record_at_revision(name, stream, at, binding.revision)
                .await?.ok_or_else(corrupt)?;
        }
        state.require(binding)?;
        loop {
            self.control_proof(name, stream, at, &bytes).await?;
            let Some(publication) = state.publication.filter(Publication::predecessor_was_sealed) else {
                return Ok(HistoryId::starting_at(state.binding.incarnation));
            };
            let predecessor = publication.predecessor;
            let (prior_at, prior, prior_bytes) = self.first_record_at_revision(name, stream, at, predecessor.revision)
                .await?.ok_or_else(corrupt)?;
            if prior.binding != predecessor
                || publication.signed_segment.previous != prior.publication.as_ref().map(|prior| prior.signed_segment.digest())
            {
                return Err(corrupt());
            }
            (at, state, bytes) = (prior_at, prior, prior_bytes);
        }
    }

    pub(super) async fn translate_read_floor(&self, name: &str, binding: Binding, basis: Basis) -> Result<Basis> {
        self.translate_predecessor_basis(name, binding, basis, PredecessorBasis::Floor).await
    }

    pub(super) async fn translate_exact_basis(&self, name: &str, binding: Binding, basis: Basis) -> Result<Basis> {
        self.translate_predecessor_basis(name, binding, basis, PredecessorBasis::Exact).await
    }

    async fn translate_predecessor_basis(&self, name: &str, binding: Binding, basis: Basis, selection: PredecessorBasis) -> Result<Basis> {
        if self.control_anchor(name).is_none() { return Err(foreign_basis()); }
        let stream = self.control_stream(name)?;
        let (head, record) = self.read_record(name).await?;
        let (current, bytes) = record.ok_or_else(unavailable)?;
        current.require(binding)?;
        self.control_proof(name, stream, head, &bytes).await?;
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open_index(
            shard.journal.as_ref(), stream, head, |state| &state.retired_incarnations,
        ).await?;
        let mut incarnation = Uuid::from_bytes(basis.incarnation());
        let mut expected = None;
        while incarnation != binding.incarnation {
            let Some(at) = reader.get(identity_key(RETIRED_INCARNATION, incarnation)).await? else {
                return Err(if expected.is_some() { corrupt() } else { foreign_basis() });
            };
            let (state, bytes) = reader.record(at).await?;
            self.validate(name, state)?;
            let publication = checked_retired_publication(state, incarnation)?;
            let successor = publication.signed_segment.successor;
            if expected.is_some_and(|predecessor| publication.predecessor != predecessor)
                || successor.revision > binding.revision
                || (successor.revision == binding.revision) != (successor == binding)
            {
                return Err(corrupt());
            }
            self.control_proof(name, stream, at, bytes).await?;
            if publication.replaces_funded_history()
                || matches!(selection, PredecessorBasis::Exact) && !publication.predecessor_was_sealed()
            {
                return Err(replaced_basis());
            }
            if !publication.retains_read_floor(basis.position()) {
                return Err(unavailable_basis());
            }
            expected = Some(successor);
            incarnation = successor.incarnation;
        }
        Ok(Basis::new(*binding.incarnation.as_bytes(), basis.position()))
    }

    pub(super) async fn retired_incarnation(&self, name: &str, stream: StreamId, head: Lsn, state: &State, incarnation: Uuid) -> Result<bool> {
        if state.retired_incarnations.is_empty() { return Ok(false); }
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open_index(shard.journal.as_ref(), stream, head, |state| &state.retired_incarnations).await?;
        retired(&mut reader, incarnation).await
    }

    pub(super) async fn indexed_predecessor_retirement(
        &self, name: &str, cell: Uuid, head: Lsn,
    ) -> Result<Option<(Lsn, PredecessorRetirement, Bytes)>> {
        let stream = self.control_stream(name)?;
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open(shard.journal.as_ref(), stream, head).await?;
        let Some(at) = reader.get(identity_key(CELL_RETIREMENT, cell)).await? else { return Ok(None); };
        let (state, bytes) = reader.record(at).await?;
        self.validate(name, state)?;
        let record = state.predecessor_retirement.filter(|record| record.source == cell).ok_or_else(corrupt)?;
        Ok(Some((at, record.retirement, bytes.clone())))
    }

    pub(super) async fn last_cell_activation(&self, name: &str, cell: Uuid, head: Lsn) -> Result<Option<Lsn>> {
        let stream = self.control_stream(name)?;
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open(shard.journal.as_ref(), stream, head).await?;
        let Some(at) = reader.get(identity_key(CELL_ACTIVATION, cell)).await? else { return Ok(None); };
        let (state, _) = reader.record(at).await?;
        self.validate(name, state)?;
        if state.serving_cell() != Some(cell) { return Err(corrupt()); }
        Ok(Some(at))
    }

    pub(super) async fn recorded_hosted_park(
        &self, name: &str, operation: Uuid, head: Lsn,
    ) -> Result<Option<(HostedParkOrder, SignedApplicationCut)>> {
        let stream = self.control_stream(name)?;
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open(shard.journal.as_ref(), stream, head).await?;
        let Some(at) = reader.get(identity_key(REGIONAL_PARK, operation)).await? else { return Ok(None); };
        let (state, _) = reader.record(at).await?;
        self.validate(name, state)?;
        let Some(placement::Placement::Parked { park, cut, .. }) = state.placement else { return Err(corrupt()); };
        if park.operation_id != operation { return Err(corrupt()); }
        Ok(Some((park, cut)))
    }

    pub(super) async fn can_begin_recovery(
        &self, name: &str, state: &State, head: Lsn, intent: recovery::Intent,
    ) -> Result<bool> {
        if state.history.is_empty() { return Ok(true); }
        if self.recovery_was_superseded(name, intent.operation, head).await? { return Ok(false); }
        let Some(cell) = intent.destination_cell else { return Ok(true); };
        Ok(self.indexed_predecessor_retirement(name, cell, head).await?.is_none())
    }

    pub(super) async fn recovery_was_superseded(&self, name: &str, operation: Operation, head: Lsn) -> Result<bool> {
        let stream = self.control_stream(name)?;
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open(shard.journal.as_ref(), stream, head).await?;
        let Some(at) = reader.get(recovery_key(SUPERSEDED, operation)).await? else { return Ok(false); };
        let (state, bytes) = reader.record(at).await?;
        self.validate(name, state)?;
        if state.superseded_recovery != Some(operation) { return Err(corrupt()); }
        self.control_proof(name, stream, at, bytes).await?;
        Ok(true)
    }

    #[cfg(unix)]
    pub(super) async fn archived_recovery_target(
        &self, name: &str, operation: super::recovery::Operation, cell: Option<Uuid>, incarnation: Uuid, head: Lsn,
    ) -> Result<super::HostedApplication> {
        let (_, target) = self.selected_recovery_target_at(name, operation, cell, head).await?.ok_or_else(conflict)?;
        if target.incarnation() != incarnation { return Err(conflict()); }
        Ok(target)
    }

    pub(super) async fn selected_recovery_target_at(
        &self, name: &str, operation: Operation, cell: Option<Uuid>, head: Lsn,
    ) -> Result<Option<(Lsn, super::HostedApplication)>> {
        let stream = self.control_stream(name)?;
        let shard = self.shard(name).await?;
        let mut reader = index::Reader::<State>::open(shard.journal.as_ref(), stream, head).await?;
        let Some(at) = reader.get(recovery_key(SELECTED_RECOVERY_TARGET, operation)).await? else { return Ok(None); };
        let (state, bytes) = reader.record(at).await?;
        self.validate(name, state)?;
        if state.pending(operation)?.intent.destination_cell != cell { return Err(conflict()); }
        let target = state.recovery_target.clone().ok_or_else(corrupt)?;
        self.control_proof(name, stream, at, bytes).await?;
        Ok(Some((at, target)))
    }

    pub(super) async fn archived_hosted_application(
        &self, name: &str, incarnation: Uuid, cell: Uuid, application: &JournalTrustAnchor, head: Lsn,
    ) -> Result<ServingApplication> {
        let stream = self.control_stream(name)?;
        let mut predecessor = None;
        let mut end = head.0;
        while end >= 1 {
            let from = end.saturating_sub(SCAN_PAGE - 1).max(1);
            for (at, bytes) in self.records(name, stream, from, end).await?.into_iter().rev() {
                let state: State = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
                self.validate(name, &state)?;
                if state.binding.incarnation == incarnation {
                    let (binding, cut): (Binding, SignedApplicationCut) = predecessor.ok_or_else(conflict)?;
                    state.require(binding)?;
                    let selected = state.commissioned_hosted_application(incarnation, cell, application)?;
                    if cut.journal != application.journal().0 || cut.stream != selected.stream
                        || cut.through < selected.minimum_head
                    {
                        return Err(corrupt());
                    }
                    self.control_proof(name, stream, at, &bytes).await?;
                    return Ok(selected);
                }
                if predecessor.is_none()
                    && let Some(publication) = state.publication.filter(|publication| publication.predecessor.incarnation == incarnation)
                {
                    self.control_proof(name, stream, at, &bytes).await?;
                    predecessor = Some((publication.predecessor, publication.signed_segment.source));
                }
            }
            end = from - 1;
        }
        Err(conflict())
    }

    /// The records `[from, to]` of a control stream, read through `to`.
    pub(super) async fn records(&self, name: &str, stream: StreamId, from: u64, to: u64) -> Result<Vec<(Lsn, Bytes)>> {
        let journal = &self.shard(name).await?.journal;
        let mut records = Vec::new();
        let mut next = from;
        while next <= to {
            let wanted = usize::try_from((to - next + 1).min(SCAN_PAGE)).map_err(|_| corrupt())?;
            let page = control::read_through(
                journal.as_ref(),
                stream,
                Lsn(next),
                wanted,
                Lsn(to),
                ATTEMPTS,
            )
            .await
            .map_err(journal_error)?;
            for (at, bytes) in page.records {
                if at.0 != next || next > to {
                    return Err(corrupt());
                }
                records.push((at, bytes));
                next += 1;
            }
        }
        Ok(records)
    }

    /// Only publication advances the revision. Its receipt is the first
    /// record at the successor's revision, even when later records carry the
    /// same publication.
    pub(super) async fn publication_record(
        &self,
        name: &str,
        predecessor: Binding,
    ) -> Result<Option<(StreamId, Lsn, State, Bytes)>> {
        let stream = self.control_stream(name)?;
        let revision = match predecessor.revision.checked_add(1) {
            Some(revision) => revision,
            None => return Ok(None),
        };
        let head = match self.shard(name).await?.journal.head(stream).await {
            Ok(head) => head,
            Err(JournalError::NotFound) => Lsn(0),
            Err(error) => return Err(journal_error(error)),
        };
        let Some((at, state, bytes)) = self.first_record_at_revision(name, stream, head, revision).await? else {
            return Ok(None);
        };
        let publishes = state.publication.as_ref().is_some_and(|publication| publication.predecessor == predecessor);
        Ok(publishes.then_some((stream, at, state, bytes)))
    }

    async fn first_record_at_revision(
        &self, name: &str, stream: StreamId, head: Lsn, revision: u64,
    ) -> Result<Option<(Lsn, State, Bytes)>> {
        if head.0 == 0 {
            return Ok(None);
        }
        let mut first = 1;
        let mut last = head.0;
        while first < last {
            let middle = first + (last - first) / 2;
            let (state, _) = self.record_at(name, stream, Lsn(middle), head).await?;
            if state.binding.revision < revision {
                first = middle + 1;
            } else {
                last = middle;
            }
        }
        let at = Lsn(first);
        let (state, bytes) = self.record_at(name, stream, at, head).await?;
        Ok((state.binding.revision == revision).then_some((at, state, bytes)))
    }

    /// The recovery publication that replaced `predecessor`, read from the
    /// control history.
    pub(super) async fn archived_publication(
        &self,
        name: &str,
        predecessor: Binding,
    ) -> Result<Option<Publication>> {
        Ok(self
            .publication_record(name, predecessor)
            .await?
            .and_then(|(_, _, state, _)| state.publication))
    }

    pub(super) async fn publication_sha256(&self, name: &str, predecessor: Binding) -> Result<[u8; 32]> {
        let (_, _, _, record) = self.publication_record(name, predecessor).await?.ok_or_else(unavailable)?;
        Ok(Sha256::digest(record).into())
    }

    /// The inclusion of the control record `record` at `position`, verified
    /// against the control journal's anchor.
    pub(super) async fn control_proof(
        &self,
        name: &str,
        stream: StreamId,
        position: Lsn,
        record: &[u8],
    ) -> Result<rtdb_lineage::PublicationProof> {
        let journal = &self.shard(name).await?.journal;
        let anchor = journal.anchor().ok_or_else(unavailable)?;
        let inclusion = journal
            .inclusion(stream, position, position)
            .await
            .map_err(journal_error)?
            .ok_or_else(unavailable)?;
        let leaf = inclusion.verify(anchor).map_err(|_| corrupt())?;
        if leaf.at != position
            || leaf.stream != stream
            || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(record))
        {
            return Err(corrupt());
        }
        Ok(rtdb_lineage::PublicationProof {
            control_record: record.to_vec(),
            control_inclusion: inclusion,
        })
    }

    /// The anchor that verifies this authority's control proofs.
    pub(crate) fn control_anchor(&self, name: &str) -> Option<&rtdb_stream_journal::JournalTrustAnchor> {
        self.shards.get(self.shard_number(name).ok()?)?.anchor()
    }

    pub(crate) async fn lineage_publication_proof(
        &self,
        name: &str,
        predecessor: Binding,
    ) -> Result<(StreamId, rtdb_lineage::PublicationProof)> {
        let (stream, position, _, record) = self
            .publication_record(name, predecessor)
            .await?
            .ok_or_else(unavailable)?;
        let proof = self.control_proof(name, stream, position, &record).await?;
        Ok((stream, proof))
    }

    /// Pins the certified commissioning record of a newly installed application.
    pub async fn commission_bound_application(
        &self, name: &str, expected: Binding, application: &rtdb_stream_journal::StreamJournal,
    ) -> Result<()> {
        self.access.require_operator()?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        self.require_cell_binding(&state, expected)?;
        if expected.revision != 1 || state.grants_closed {
            return Err(conflict());
        }
        let selected = state.initial_application().ok_or_else(conflict)?;
        if selected.journal != application.anchor().journal().0 {
            return Err(conflict());
        }
        state.initial_durability().ok_or_else(corrupt)?.require_anchor(application.anchor())?;
        let stream = selected.genesis.stream_id();
        let floor = self.authenticated_floor(name, expected, application, stream, Lsn(1)).await?;
        self.commit_floor(&floor).await
    }

    /// Publishes the serving incarnation's authenticated prefix through
    /// `through` as its lineage floor and returns the control proof an issuer
    /// settles against. Every later cut keeps the floor, so `through` is a
    /// prefix the operator can restore, such as a retained backup's cut.
    pub(crate) async fn publish_signed_lineage_floor(
        &self,
        name: &str,
        expected: Binding,
        application: &rtdb_stream_journal::StreamJournal,
        stream: StreamId,
        through: Lsn,
    ) -> Result<rtdb_lineage::PublicationProof> {
        let floor = self.authenticated_floor(name, expected, application, stream, through).await?;
        self.commit_floor(&floor).await?;
        let stream = self.control_stream(name)?;
        let (position, observed) = self.read_record(name).await?;
        let (state, record) = observed.ok_or_else(unavailable)?;
        if state.floor.as_ref().is_none_or(|published| {
            published.binding != expected || published.source.through < through || !same_source(published, &floor)
        }) {
            return Err(unavailable());
        }
        self.control_proof(name, stream, position, &record).await
    }

    pub(super) async fn authenticated_floor(
        &self, name: &str, expected: Binding, application: &rtdb_stream_journal::StreamJournal,
        stream: StreamId, through: Lsn,
    ) -> Result<SignedLineageFloor> {
        self.access.require_operator()?;
        let control = self.control_anchor(name).ok_or_else(unavailable)?;
        if !control.independent_of(application.anchor()) {
            return Err(conflict());
        }
        let cut = application.cut(stream, through).await.map_err(journal_error)?;
        let source = rtdb_lineage::SignedApplicationCut::verify(
            &cut, rtdb_lineage::ApplicationStream { stream, anchor: application.anchor() },
        )?;
        if source.through != through {
            return Err(conflict());
        }
        Ok(SignedLineageFloor {
            authority: self.identity, database: name.to_owned(), binding: expected, source,
        })
    }

    async fn commit_floor(&self, floor: &SignedLineageFloor) -> Result<()> {
        let name = &floor.database;
        let expected = floor.binding;
        if !valid_floor(floor, self.identity, name, expected) {
            return Err(conflict());
        }
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.require(expected)?;
            if expected.revision == 1 && state.hosted.is_some()
                && (state.initial_application().is_none_or(|candidate| !candidate.matches(floor.source.journal, floor.source.stream))
                    || state.grants_closed && state.floor.is_none())
            {
                return Err(conflict());
            }
            if state.recovery.is_some()
                || state.signed_installation_anchor().is_some_and(|anchor| !anchor.is_in(floor.source))
            {
                return Err(conflict());
            }
            if let Some(prior) = &state.floor {
                if !same_source(prior, floor) {
                    return Err(conflict());
                }
                if prior.source.through >= floor.source.through {
                    return Ok(None);
                }
            }
            if state.retirement.is_some_and(|retirement| retirement.cut.is_some() || retirement.plan.is_some()) {
                return Err(conflict());
            }
            let mut next = state.clone();
            next.floor = Some(floor.clone());
            Ok(Some(next))
        }).await.map(drop)
    }
}

fn foreign_basis() -> Anomaly {
    Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database incarnation")
}

fn replaced_basis() -> Anomaly {
    Anomaly::incorrect("rtdb/basis-history-replaced", "The requested basis crosses a recovery with an unknown tail")
}

fn unavailable_basis() -> Anomaly {
    Anomaly::incorrect("rtdb/basis-unavailable", "The requested basis is beyond the prefix retained by recovery")
}

#[test]
fn cached_basis_reports_the_first_refusal_in_history_order() {
    let replaced = Coverage::Retained(u64::MAX).prepend(20, true);
    let older = replaced.prepend(12, false);
    assert_eq!(older.require(13).unwrap_err().code, "rtdb/basis-unavailable");
    assert_eq!(older.require(12).unwrap_err().code, "rtdb/basis-history-replaced");
    assert_eq!(replaced.require(21).unwrap_err().code, "rtdb/basis-history-replaced");
}
