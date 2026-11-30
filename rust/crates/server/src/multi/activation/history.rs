//! The history of a control stream. It is never trimmed, so every publication
//! stays readable and provable in the stream itself (section 4.6): the record
//! that published a recovery is a record of the stream, and its proof is the
//! inclusion of its own position.

use super::*;

use rtdb_lineage::SignedLineageFloor;

pub(super) fn valid_floor(floor: &SignedLineageFloor, authority: Uuid, name: &str, binding: Binding) -> bool {
    floor.binding == binding && floor.authority == authority && floor.database == name && floor.source.valid()
}

fn same_source(left: &SignedLineageFloor, right: &SignedLineageFloor) -> bool {
    left.source.journal == right.source.journal && left.source.stream == right.source.stream
        && (left.source.through != right.source.through || left.source.root == right.source.root)
}

impl ActivationAuthority {
    #[cfg(unix)]
    pub(super) async fn archived_recovery_genesis(
        &self, name: &str, operation: super::recovery::Operation, cell: Option<Uuid>, incarnation: Uuid, head: Lsn,
    ) -> Result<super::HostedGenesis> {
        let stream = self.stream_of(name).await?.ok_or_else(unavailable)?;
        let mut end = head.0;
        while end >= 1 {
            let from = end.saturating_sub(SCAN_PAGE - 1).max(1);
            for (at, bytes) in self.records(name, stream, from, end).await?.into_iter().rev() {
                let state: State = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
                self.validate(name, &state)?;
                if state.binding.revision < operation.predecessor.revision { return Err(conflict()); }
                if state.pending(operation).is_ok_and(|pending| pending.intent.destination_cell == cell)
                    && let Some(genesis) = state.recovery_genesis.filter(|genesis| genesis.incarnation() == incarnation)
                {
                    self.control_proof(name, stream, at, &bytes).await?;
                    return Ok(genesis);
                }
            }
            end = from - 1;
        }
        Err(conflict())
    }

    pub(super) async fn archived_hosted_application(
        &self, name: &str, incarnation: Uuid, cell: Uuid, application: &JournalTrustAnchor, head: Lsn,
    ) -> Result<ServingApplication> {
        let stream = self.stream_of(name).await?.ok_or_else(unavailable)?;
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

    /// The record that published the recovery of `predecessor`: reading
    /// backwards from the head, the first record of the run that carries the
    /// publication (later changes of the successor carry it too). `None` when
    /// no record publishes a recovery of `predecessor`.
    pub(super) async fn publication_record(
        &self,
        name: &str,
        predecessor: Binding,
    ) -> Result<Option<(StreamId, Lsn, State, Bytes)>> {
        let Some(stream) = self.stream_of(name).await? else {
            return Ok(None);
        };
        let head = match self.shard(name).await?.journal.head(stream).await {
            Ok(head) => head.0,
            Err(JournalError::NotFound) => 0,
            Err(error) => return Err(journal_error(error)),
        };
        let mut found = None;
        let mut end = head;
        while end >= 1 {
            let from = end.saturating_sub(SCAN_PAGE - 1).max(1);
            for (at, bytes) in self.records(name, stream, from, end).await?.into_iter().rev() {
                let state: State = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
                self.validate(name, &state)?;
                let publishes = state.publication.as_ref().is_some_and(|publication| {
                    publication.predecessor == predecessor
                });
                match (publishes, found.is_some()) {
                    (true, _) => found = Some((stream, at, state, bytes)),
                    (false, true) => return Ok(found),
                    (false, false) => (),
                }
            }
            end = from - 1;
        }
        Ok(found)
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

    /// The control stream a settlement verifies publications against.
    pub(crate) async fn control_stream(&self, name: &str) -> Result<StreamId> {
        self.stream_of(name).await?.ok_or_else(unavailable)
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
        let stream = self.control_stream(name).await?;
        let (position, observed) = self.read_record(name).await?;
        let (state, record) = observed.ok_or_else(unavailable)?;
        if state.floor.as_ref().is_none_or(|published| {
            published.binding != expected || published.source.through < through || !same_source(published, &floor)
        }) {
            return Err(unavailable());
        }
        self.control_proof(name, stream, position, &record).await
    }

    async fn authenticated_floor(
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
