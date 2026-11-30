//! The history of a control stream. It is never trimmed, so every publication
//! stays readable and provable in the stream itself (section 4.6): the record
//! that published a recovery is a record of the stream, and its proof is the
//! inclusion of its own position.

use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum ApplicationFloor {
    Signed(rtdb_lineage::SignedLineageFloor),
    Catalog(rtdb_lineage::LineageFloor),
}

impl ApplicationFloor {
    fn binding(&self) -> Binding {
        match self {
            Self::Signed(floor) => floor.binding,
            Self::Catalog(floor) => floor.binding,
        }
    }

    pub(super) fn end(&self) -> Lsn {
        match self {
            Self::Signed(floor) => floor.source.through,
            Self::Catalog(floor) => floor.end(),
        }
    }

    pub(super) fn valid_for(&self, authority: Uuid, name: &str, binding: Binding) -> bool {
        self.binding() == binding && match self {
            Self::Catalog(floor) => floor.valid(),
            Self::Signed(floor) => floor.authority == authority && floor.database == name
                && floor.source.valid(),
        }
    }

    fn same_source(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Signed(a), Self::Signed(b)) => a.source.journal == b.source.journal
                && a.source.stream == b.source.stream
                && (a.source.through != b.source.through || a.source.root == b.source.root),
            (Self::Catalog(a), Self::Catalog(b)) => a.source.catalog_root == b.source.catalog_root
                && a.source.head.catalog == b.source.head.catalog && a.source.head.stream == b.source.head.stream
                && (a.source.end() != b.source.end() || a.source.head.root == b.source.head.root),
            _ => false,
        }
    }
}

impl ActivationAuthority {
    /// The records `[from, to]` of a control stream, read through `to`.
    async fn records(&self, stream: StreamId, from: u64, to: u64) -> Result<Vec<(Lsn, Bytes)>> {
        let mut records = Vec::new();
        let mut next = from;
        while next <= to {
            let wanted = usize::try_from((to - next + 1).min(SCAN_PAGE)).map_err(|_| corrupt())?;
            let page = control::read_through(
                self.control.as_ref(),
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
    async fn publication_record(
        &self,
        name: &str,
        predecessor: Binding,
    ) -> Result<Option<(StreamId, Lsn, State, Bytes)>> {
        let Some(stream) = self.stream_of(name).await? else {
            return Ok(None);
        };
        let head = match self.control.head(stream).await {
            Ok(head) => head.0,
            Err(JournalError::NotFound) => 0,
            Err(error) => return Err(journal_error(error)),
        };
        let mut found = None;
        let mut end = head;
        while end >= 1 {
            let from = end.saturating_sub(SCAN_PAGE - 1).max(1);
            for (at, bytes) in self.records(stream, from, end).await?.into_iter().rev() {
                let state: State = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
                self.validate(name, &state)?;
                let publishes = state.publication.as_ref().is_some_and(|publication| {
                    publication.predecessor == predecessor && publication.recovery.is_some()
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
    async fn control_proof(
        &self,
        stream: StreamId,
        position: Lsn,
        record: &[u8],
    ) -> Result<rtdb_lineage::PublicationProof> {
        let anchor = self.control.anchor().ok_or_else(unavailable)?;
        let inclusion = self
            .control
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
    pub(crate) fn control_anchor(&self) -> Option<&rtdb_stream_journal::JournalTrustAnchor> {
        self.control.anchor()
    }

    pub(crate) async fn lineage_publication_proof(
        &self,
        name: &str,
        predecessor: Binding,
    ) -> Result<(StreamId, rtdb_lineage::PublicationProof)> {
        let (stream, position, state, record) = self
            .publication_record(name, predecessor)
            .await?
            .ok_or_else(unavailable)?;
        if state
            .publication
            .is_none_or(|publication| publication.segment.is_none() && publication.signed_segment.is_none())
        {
            return Err(conflict());
        }
        let proof = self.control_proof(stream, position, &record).await?;
        Ok((stream, proof))
    }

    /// Publishes the serving incarnation's authenticated prefix through
    /// `through` as its lineage floor and returns the control proof an issuer
    /// settles against. Every later cut keeps the floor, so `through` is a
    /// prefix the operator can restore, such as a retained backup's cut.
    pub(crate) async fn publish_lineage_floor(
        &self,
        name: &str,
        expected: Binding,
        application: &rtdb_stream_journal::ConsensusJournal,
        through: Lsn,
    ) -> Result<rtdb_lineage::PublicationProof> {
        self.access.require_operator()?;
        let (head, certification) = application
            .authenticated_head(StreamId(expected.incarnation.as_u128()), Some(through.0))
            .await
            .map_err(legacy_journal_error)?;
        let floor = rtdb_lineage::LineageFloor {
            binding: expected,
            source: rtdb_db::AuthenticatedCut {
                head: head.head,
                catalog_root: certification.history.genesis.root(),
            },
        };
        self.record_floor(name, ApplicationFloor::Catalog(floor)).await
    }

    pub(crate) async fn publish_signed_lineage_floor(
        &self,
        name: &str,
        expected: Binding,
        application: &rtdb_stream_journal::StreamJournal,
        stream: StreamId,
        through: Lsn,
    ) -> Result<rtdb_lineage::PublicationProof> {
        self.access.require_operator()?;
        let control = self.control_anchor().ok_or_else(unavailable)?;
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
        self.record_floor(name, ApplicationFloor::Signed(rtdb_lineage::SignedLineageFloor {
            authority: self.identity, database: name.to_owned(), binding: expected, source,
        })).await
    }

    async fn record_floor(&self, name: &str, floor: ApplicationFloor) -> Result<rtdb_lineage::PublicationProof> {
        let expected = floor.binding();
        if !floor.valid_for(self.identity, name, expected) {
            return Err(conflict());
        }
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.require(expected)?;
            if state.recovery.is_some() || state.signed_installation_anchor().is_some_and(|anchor| {
                match &floor {
                    ApplicationFloor::Signed(floor) => !anchor.is_in(floor.source),
                    ApplicationFloor::Catalog(_) => true,
                }
            }) {
                return Err(conflict());
            }
            if let Some(prior) = &state.floor {
                if !prior.same_source(&floor) {
                    return Err(conflict());
                }
                if prior.end() >= floor.end() {
                    return Ok(None);
                }
            }
            let mut next = state.clone();
            next.floor = Some(floor.clone());
            Ok(Some(next))
        })
        .await?;
        let stream = self.control_stream(name).await?;
        let (position, observed) = self.read_record(name).await?;
        let (state, record) = observed.ok_or_else(unavailable)?;
        if state
            .floor
            .as_ref()
            .is_none_or(|published| published.binding() != expected || published.end() < floor.end() || !published.same_source(&floor))
        {
            return Err(unavailable());
        }
        self.control_proof(stream, position, &record).await
    }
}
