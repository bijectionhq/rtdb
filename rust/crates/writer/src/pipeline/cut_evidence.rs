use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{BatchSeal, Checkpoint, HeldVotes, Lsn, Refusal, SegmentGenesis, SegmentRef};
use rtdb_reclaim_ledger::{collection::{TrimEvidence, TrimRefusal}, seal_archive::{Archive, KeptRecords, SegmentRange}};
use rtdb_log::seal_pack::{self, malformed as invalid_evidence};
use rtdb_log::{DatabaseLog, SegmentRetirementProbe, TrimBasis, log_error, segment_log::{commitment::StoredFrame, log_exhausted, next}};
use rtdb_log::{sealed_frame::{SealedBirth, SealedFrame}, writer_seal::WriterSeal};
use rtdb_history::commit_proof::CommitRequirement;
use rtdb_tx::log_entry::RecordLog;
use rtdb_fold_core::ancestry::Ancestor;
use rtdb_fold_persisted::history::evidence::{archived_birth, archived_frame, segment_frame};
use rtdb_lineage::lineage_secrets::replaced_regions;
use rtdb_value::{error::{Anomaly, Result}, span_walk::SpanWalk};
use pack_walk::{First, SealWalk, Through, pack_end};
use rtdb_effects::plan::{drive, lent};
use std::convert::Infallible;
use uuid::Uuid;

use super::writer::WriteView;
use rtdb_unit_store::{publication::UploadTag, unit_store::LineageStore};
use rtdb_value::coord::{Cut, DatabaseId, Version, WriterEpoch};
use std::sync::Arc;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod births_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_evidence_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_evidence_w30_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod holder_step;
mod home_archive;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod home_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keep_run;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod link_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod own_birth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix_run;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pack_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod puncture_run;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shown_run;
pub use home_archive::{HOME_OWNER,
    CertifiedHomePage, HomeArchive, as_certificate_frame, certificate_log_end, home_certificate_extent,
    owner_certificate_required, single_log_page_cut, single_log_scope_owner,
};

const ARCHIVE_PAGE: usize = 128;
pub(super) use packs::PACK_RECORDS;
#[cfg(test)]
pub(crate) use packs::{ERASURE_RESERVE_RECORDS, KEPT_EVIDENCE_QUOTAS};
use link_step::{Link, Shown, shown_by};
use shown_run::{By, Found};
use cut_evidence_w29_step::{self as step, BirthAt};
use cut_evidence_w30_step::{self as port_step, BySuccessor};
use holder_step::{Behind, Named};
use own_birth::{Before, BirthCopy, BirthWord};
use packs::{ArchivedPacks, PacksOwed};
pub(crate) use packs::{FullEvidence, PackSpan, RolledEvidence, evidence_has_room, packs_due, spent_past_limit, takes_reserve};
#[cfg(verus_keep_ghost)]
pub(crate) use packs::obligations;

enum VoteSource { Live, Stored }

/// Both vote sources share one walk. A failed page leaves the preceding links available for an earlier vote.
enum VoteLinks {
    /// Another candidate with fewer internal links can extend this prefix.
    Open(Vec<BatchSeal>),
    End(Vec<BatchSeal>),
    Unavailable(Vec<BatchSeal>, Anomaly),
}

fn links_unavailable(error: &Anomaly) -> bool {
    use rtdb_value::error::{BusyKind, Kind, NotFoundKind, UnavailableKind};
    step::is_unread(
        matches!(error.kind, Kind::Unavailable(UnavailableKind::Unavailable | UnavailableKind::PeerIo | UnavailableKind::LogUnavailable)),
        matches!(error.kind, Kind::Busy(BusyKind::Busy | BusyKind::Overloaded(_) | BusyKind::ResourceExhausted)),
        matches!(error.kind, Kind::NotFound(NotFoundKind::IncompleteHistory | NotFoundKind::MissingObject)),
    )
}

pub(super) enum HomeFrameLookup<'a> {
    Retained,
    Parked(&'a DatabaseLog),
    Acknowledged,
}

/// What opens the cut of an evidenced read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutOpening {
    /// The frame this database committed at the cut.
    Frame(Box<SealedFrame>),
    /// The signed record of this database's birth, and the cut is the one it was born at.
    Birth(Box<SealedBirth>),
    /// The same record, and the cut lies below the one it states. It signs nothing of this cut by itself: only that the
    /// history through `through`, which holds the cut, is what this database began with.
    Inherited { birth: Box<SealedBirth>, through: Version },
}

impl CutOpening {
    pub fn into_frame(self) -> Option<SealedFrame> {
        match self {
            Self::Frame(frame) => Some(*frame),
            Self::Birth(_) | Self::Inherited { .. } => None,
        }
    }
}

/// Whose line held a position of a database's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionHolder {
    /// The database's own.
    Own,
    /// That of a database it was born of, over one birth or more. The id is absent where the birth record that would name it
    /// is gone.
    Ancestor(Option<DatabaseId>),
}

/// The position of the birth record of a database that took over the history through `edge`.
fn birth_position(edge: Option<rtdb_catalog::publish::ForkEdge>) -> Result<Lsn> {
    own_birth::first(edge.map(|edge| edge.through.0)).map(Lsn).ok_or_else(log_exhausted)
}

/// The position of this database's birth record when `version` lies below it, on history the database began with.
fn born_above(state: &rtdb_tx::replay::Committed, version: Version) -> Result<Option<Lsn>> {
    let first = birth_position(state.transactions.head().meta.birth_edge())?;
    Ok(evidence_step::born_above_version(version.0, state.stream.version(first)?.0).then_some(first))
}

/// What `birth` says of a cut below the record: it states the cut, or a later one.
fn opens_inherited_cut(birth: SealedBirth, cut: Cut, facts: &dyn rtdb_history::frame_facts::FrameFacts) -> Result<CutOpening> {
    let born = birth.forked(facts)?.filter(|fork| fork.child() == cut.database).ok_or_else(invalid_evidence)?;
    let inherited = born.point().map_or(Version(0), |point| point.cut.basis.version());
    let birth = Box::new(birth);
    match own_birth::says(inherited.0, cut.version().0) {
        BirthWord::States => Ok(CutOpening::Birth(birth)),
        BirthWord::Holds => Ok(CutOpening::Inherited { birth, through: inherited }),
        BirthWord::Silent => Err(Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", cut.position().into())),
    }
}

/// Refuses evidence of a cut this database inherited, naming the version it was born at.
pub fn inherited_cut(position: u64, through: Version) -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut was inherited, and no frame of this database's log holds it")
        .with_context("position", position.into()).with_context(INHERITED_THROUGH, through.0.into())
}

/// The context of a refused cut that this database inherited: the version it was born at.
pub const INHERITED_THROUGH: &str = "inherited_through";

impl WriteView<'_> {
    /// Opens an already-applied cut: its own frame, or this database's signed birth record for history it began with.
    /// `None` when the seal is still pending.
    pub async fn read_cut_opening(&self, position: u64) -> Result<Option<CutOpening>> {
        self.open_cut(position, HomeFrameLookup::Acknowledged).await
    }

    /// [`Self::read_cut_opening`] for a view that writes nothing: `log` still reads a segment that the archive does not hold.
    pub async fn read_parked_cut_opening(&self, position: u64, log: &DatabaseLog) -> Result<Option<CutOpening>> {
        self.open_cut(position, HomeFrameLookup::Parked(log)).await
    }

    async fn open_cut(&self, position: u64, lookup: HomeFrameLookup<'_>) -> Result<Option<CutOpening>> {
        let cut = Cut::new(self.database.options.database.into_bytes(), position);
        let Some(at) = born_above(self.database.require_prefix()?, cut.version())? else {
            let frame = self.original_home_frame(cut, self.cut_lsn(cut.version())?, lookup, None).await?;
            return Ok(frame.map(|frame| CutOpening::Frame(Box::new(frame))));
        };
        let Some(birth) = self.own_birth(at, lookup).await? else { return Ok(None) };
        opens_inherited_cut(birth, cut, self.database.db_log.facts()).map(Some)
    }

    /// The signed birth record of this database, which its log holds at `at`. `None` while its seal is pending.
    async fn own_birth(&self, at: Lsn, lookup: HomeFrameLookup<'_>) -> Result<Option<SealedBirth>> {
        if let Some(birth) = kept_birth(&self.database.store, &self.database.options.domain, &self.database.db_log).await? {
            return Ok(Some(birth));
        }
        self.cut_evidence(at, lookup).await?.map(SealedBirth::from_frame).transpose()
    }

    /// The birth record of the most distant ancestor that this cell lists, and what its absence says of whoever stands behind.
    async fn oldest_birth(&self, oldest: Uuid) -> Result<(Option<SealedBirth>, Behind)> {
        let mut behind = Behind::Nobody;
        let birth = self.ancestor_birth(oldest).await?;
        if birth.is_none() && !replaced_regions(&self.database.store, oldest).await?.is_empty() { behind = Behind::Unknown; }
        Ok((birth, behind))
    }

    /// This database's own birth record, for a reader that can't answer about `position` without it.
    async fn succeeding_birth(&self, meta: &rtdb_fold_persisted::history::DbHead, position: u64) -> Result<SealedBirth> {
        let first = birth_position(meta.birth_edge())?;
        self.own_birth(first, HomeFrameLookup::Acknowledged).await?.ok_or_else(||
            Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The seal of the birth record is pending")
                .with_context("position", position.into()))
    }

    /// What stands behind the listed ancestors, with the database that an imported birth names as its source.
    async fn behind_ancestors(
        &self, meta: &rtdb_fold_persisted::history::DbHead, position: u64,
    ) -> Result<(Option<DatabaseId>, Behind)> {
        let listed = meta.ancestors();
        let (birth, behind) = match step::birth_at(listed.len(), meta.succeeds_loss().is_some()) {
            BirthAt::Listed(at) =>
                self.oldest_birth(Uuid::from_bytes(listed.get(at).ok_or_else(invalid_evidence)?.database_id)).await?,
            BirthAt::Own => (Some(self.succeeding_birth(meta, position).await?), Behind::Nobody),
            BirthAt::Nowhere => (None, Behind::Nobody),
        };
        let point = birth.map(|birth| birth.forked(self.database.db_log.facts())).transpose()?.flatten()
            .filter(|birth| birth.import_cut().is_some()).and_then(rtdb_history::lineage::ForkedBirth::point);
        Ok(match point {
            Some(point) => (Some(DatabaseId(point.cut.basis.database_id())), Behind::Source { through: point.cut.basis.position() }),
            None => (None, behind),
        })
    }

    /// Whose line held `position`, which this database's history covers ([`Ancestor::holder`]). A chain of births names the
    /// database that wrote the position and not the direct parent. The head of a regional replacement names nobody before
    /// it, because the source lies in another cell. Its birth record does. What the source itself inherited is not known here,
    /// so the source stands for all of it.
    pub async fn position_holder(&self, position: u64) -> Result<PositionHolder> {
        let meta = Arc::clone(&self.database.require_prefix()?.transactions.head().meta);
        let listed = meta.ancestors();
        let found = Ancestor::holder(listed, position);
        let (source, behind) = if holder_step::looks_behind(found, listed.len()) {
            self.behind_ancestors(&meta, position).await?
        } else {
            (None, Behind::Nobody)
        };
        Ok(match holder_step::names(found, listed.len(), behind, position) {
            Named::Own => PositionHolder::Own,
            Named::Listed(at) => PositionHolder::Ancestor(Some(DatabaseId(listed.get(at).ok_or_else(invalid_evidence)?.database_id))),
            Named::Source => PositionHolder::Ancestor(source),
            Named::Unknown => PositionHolder::Ancestor(None),
        })
    }

    /// The signed births that lead from this database to `issuer`, one of its ancestors, the nearest first. They prove to whoever
    /// asked this database that `issuer` wrote a part of its history. `None` where one of them is gone, or where the way leaves
    /// this cell before it reaches `issuer`: nobody can prove the ancestry then.
    pub async fn births_from(&self, issuer: DatabaseId) -> Result<Option<Vec<SealedBirth>>> {
        let meta = Arc::clone(&self.database.require_prefix()?.transactions.head().meta);
        let port = BirthsPort { view: self, first: birth_position(meta.birth_edge())?, births: Vec::new() };
        let (own, ancestor) = (self.database.options.database.as_u128(), u128::from_be_bytes(issuer.0));
        let Ok((led, port)) = drive(lent(births_run::begin(own, ancestor, meta.ancestors().len()), port), |(ask, mut port)| async move {
            let told = port.tell_birth(ask).await.unwrap_or_else(births_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        let led = led.map_err(|refusal| match refusal {
            births_run::Refusal::Failed(error) => error,
            births_run::Refusal::Foreign => invalid_evidence(),
        })?;
        Ok(led.then_some(port.births))
    }

    /// The signed birth record of `ancestor`, from its head register or from the archive. `None` where neither has it.
    async fn ancestor_birth(&self, ancestor: Uuid) -> Result<Option<SealedBirth>> {
        let log = &self.database.db_log;
        if let Some(seat) = log.seat()
            && let Some(registers) = seat.log.scoped_heads()
            && let Some(birth) = registers.birth(&seat.log.sibling(ancestor).db).await.map_err(log_error)?
        {
            return Ok(Some(birth));
        }
        let archive = Archive::new(&self.database.store, &self.database.options.domain, ancestor, log.replication());
        archived_birth(&archive, |_| true).await
    }

    /// Reads a retained frame with its inclusion proof under its batch's original seal.
    /// `None` means the frame committed and its seal is pending.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<SealedFrame>> {
        let cut = Cut::new(self.database.options.database.into_bytes(), position);
        self.original_home_frame(cut, self.cut_lsn(cut.version())?, HomeFrameLookup::Retained, None).await
    }

    /// Reads an already-applied cut's frame, waiting briefly for keeper commit publication before
    /// returning `None` when the seal is still pending.
    pub async fn adapter_acknowledged_cut_evidence(&self, position: u64) -> Result<Option<SealedFrame>> {
        let cut = Cut::new(self.database.options.database.into_bytes(), position);
        self.original_home_frame(cut, self.cut_lsn(cut.version())?, HomeFrameLookup::Acknowledged, None).await
    }

    pub(super) async fn original_home_frame(
        &self, cut: Cut, at: Lsn, lookup: HomeFrameLookup<'_>, time: Option<rtdb_value::timestamp::Timestamp>,
    ) -> Result<Option<SealedFrame>> {
        let frame = self.cut_evidence(at, lookup).await?;
        if let Some(frame) = &frame {
            let facts = self.database.db_log.facts();
            let opening = frame.require_home_cut(cut, at, facts)?;
            if let Some(time) = time
                && facts.clock(&opening)? != rtdb_history::frame_facts::FrameClock::Batch(time)
            {
                return Err(invalid_evidence());
            }
        }
        Ok(frame)
    }

    /// Every transaction the entry committed at `version` holds, as the log retains it: the firing gate's per-source
    /// read. `None` for an entry beyond this log's retention.
    pub(super) async fn committed_transactions(
        &self, version: Version,
    ) -> Result<Option<Vec<rtdb_tx::transact::ResolvedTransact>>> {
        let facts = self.database.db_log.record_facts();
        self.with_committed_entry(version, |record, sections| {
            rtdb_tx::log_entry::committed_transactions(record, sections, facts)
        }).await
    }

    async fn read_log_entry_bytes(log: &rtdb_log::segment_log::SegmentLog, at: Lsn) -> Result<Option<bytes::Bytes>> {
        use futures::StreamExt;
        use rtdb_log::segment_log::ScanError;

        match log.records(at..=at).next().await {
            Some(Ok((read, bytes))) if evidence_step::committed_entry_matches(read.0, at.0) => Ok(Some(bytes)),
            Some(Ok(_)) | Some(Err(ScanError::Gap | ScanError::Regressed)) => Err(Anomaly::from_code(
                crate::errors::CUT_UNSEALABLE, "The committed entry is not at its position in this log",
            ).with_context("position", at.0.into())),
            Some(Err(ScanError::Trimmed { .. })) | None => Ok(None),
            Some(Err(ScanError::Read(error))) => Err(rtdb_log::segment_log::segment_log_error(error)),
        }
    }

    /// Reads the entry committed at `version` from the committed replay prefix, else from the log. `None` for an entry
    /// beyond this log's retention: below its floor, trimmed, or inherited from a fork parent.
    async fn with_committed_entry<T>(
        &self, version: Version,
        read: impl FnOnce(&rtdb_format::log_record::ContinuingRecord, &rtdb_history::Entry) -> Result<T>,
    ) -> Result<Option<T>> {
        let state = self.database.require_prefix()?;
        let Some(at) = state.stream.lsn(version) else { return Ok(None) };
        let edge = state.transactions.head().meta.birth_edge().map(|edge| edge.through.0);
        if !own_birth::readable(at.0, state.head.0, state.log_floor.0, edge) { return Ok(None); }
        let log = &self.database.db_log;
        // A fenced writer can still answer from its committed replay prefix.
        // Entries below the opened root's replay boundary still need a log read.
        if let Some((record, sections)) = state.retained_entries(at, at).and_then(|mut entries| entries.next()) {
            return read(record, sections).map(Some);
        }
        let Some(bytes) = Self::read_log_entry_bytes(log, at).await? else { return Ok(None) };
        let entry = log.decode(at, &bytes)?;
        read(&entry.record, &entry.sections).map(Some)
    }

    /// Resolves the Home log position that the stream maps to the requested version.
    pub(super) fn cut_lsn(&self, version: Version) -> Result<Lsn> {
        let state = self.database.require_prefix()?;
        state.stream.own_lsn(version)
    }

    /// The evidence of the cut ending at the record `at`.
    async fn cut_evidence(&self, at: Lsn, lookup: HomeFrameLookup<'_>) -> Result<Option<SealedFrame>> {
        let state = self.database.require_prefix()?;
        let memory = evidence_step::evidence_uses_memory(matches!(lookup, HomeFrameLookup::Parked(_)));
        let log = &self.database.db_log;
        EvidencePort {
            store: self.database.store.as_ref(), domain: &self.database.options.domain,
            database: log.database, replication: log.replication(), seat: log.seat(),
            recent: memory.then_some(self), at, lookup, holding: None,
        }.find(state).await
    }

    /// Standard replies take the first proof that reaches the record, or return the frame unchanged if none does.
    /// A quorum request must return checked votes even if the seal already commits this frame.
    pub(super) async fn commit_shown(&self, mut frame: SealedFrame, requirement: CommitRequirement) -> Result<SealedFrame> {
        let at = frame.position()?;
        let sealed = frame.witness.seal.ok_or_else(invalid_evidence)?;
        if requirement == CommitRequirement::KeeperQuorum {
            frame.commit = self.quorum_proof(&frame.witness.genesis, &sealed, at).await?;
            return Ok(frame);
        }
        let port = ShownPort { view: self, genesis: &frame.witness.genesis, sealed, again: None, proof: Default::default(), end: sealed };
        let (shown, again, proof) = search_shown(port, at).await?;
        match shown {
            Found::Nowhere | Found::NotKnown | Found::By(By::Own) => {}
            Found::By(By::Again) => frame.witness.seal = Some(again.ok_or_else(invalid_evidence)?),
            Found::By(By::Links | By::Successor | By::Votes) => frame.commit = proof,
        }
        Ok(frame)
    }

    /// Never stop at a writer commitment before reaching the voted batch. A stand may already have moved past
    /// the link budget, so a usable set in the register gets a chance even when there are local votes.
    async fn quorum_proof(
        &self, genesis: &SegmentGenesis, seal: &BatchSeal, at: Lsn,
    ) -> Result<rtdb_history::commit_proof::CommitProof> {
        use rtdb_history::{commit_proof::{CommitProof, MAX_HELD_BYTES, link_budget}, writer_evidence::CommitEvidence};

        let unavailable = || Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "No keeper quorum proof is available for this decision");
        let seat = self.database.db_log.seat().ok_or_else(unavailable)?;
        let segment = SegmentRef::new(genesis.clone());
        let stand = seat.stand();
        let mut links = VoteLinks::Open(Vec::new());
        for source in [VoteSource::Live, VoteSource::Stored] {
            let kept = match source {
                VoteSource::Live if stand.segment.id == segment.id => stand.latest_votes(),
                VoteSource::Live => None,
                VoteSource::Stored => seat.log.kept_votes(&segment).await.map_err(log_error)?,
            };
            let Some(kept) = kept.filter(|kept| kept.last >= seal.last) else { continue };
            let Some(limit) = link_budget(Some(&kept.votes)) else { continue };
            let mut bytes = Vec::new();
            kept.votes.put(&mut bytes);
            if bytes.len() > MAX_HELD_BYTES { continue; }
            if let VoteLinks::Open(prefix) = links {
                links = self.vote_links(&seat.log, &segment, seal, kept.last, prefix, limit).await?;
            }
            let between: &[BatchSeal] = match &links {
                VoteLinks::Open(seals) | VoteLinks::End(seals) | VoteLinks::Unavailable(seals, _) => seals.as_slice(),
            };
            let Some(path) = Self::vote_path(kept.last, seal, between) else { continue };
            if path.len() > limit { continue; }
            let proof = CommitProof { links: path.to_vec(), successor: None, held: Some(kept.votes) };
            return match proof.verify(genesis, seal, at, seat.log.verifier.as_ref()) {
                Ok(CommitEvidence::KeeperQuorum) => Ok(proof),
                _ => Err(invalid_evidence()),
            };
        }
        Err(match links {
            VoteLinks::Unavailable(_, error) => error,
            VoteLinks::Open(_) | VoteLinks::End(_) => unavailable(),
        })
    }

    /// A keeper or archive can return a short page. Check the join before advancing the cursor, even when
    /// the next page fails and only a shorter path will reach the proof verifier.
    async fn vote_links(
        &self, log: &DatabaseLog, segment: &SegmentRef, seal: &BatchSeal, through: Lsn,
        mut links: Vec<BatchSeal>, limit: usize,
    ) -> Result<VoteLinks> {
        let mut end = *links.last().unwrap_or(seal);
        while end.last < through && links.len() < limit {
            let remaining = limit.saturating_sub(links.len());
            let page = match self.vote_page(log, segment, end.last, through, remaining).await {
                Ok(page) => page,
                Err(error) if links_unavailable(&error) => return Ok(VoteLinks::Unavailable(links, error)),
                Err(error) => return Err(error),
            };
            if page.is_empty() { return Ok(VoteLinks::End(links)); }
            if page.len() > remaining { return Err(invalid_evidence()); }
            for next in page {
                if !next.links_onto(&end) || next.last > through { return Err(invalid_evidence()); }
                links.push(next);
                end = next;
                if end.last == through { break; }
            }
        }
        Ok(VoteLinks::Open(links))
    }

    /// The original frame already identifies the segment. Resolving it again through the current head would
    /// make a replay depend on intermediate keepers even when the archive holds every required link.
    async fn vote_page(
        &self, log: &DatabaseLog, segment: &SegmentRef, after: Lsn, through: Lsn, max: usize,
    ) -> Result<Vec<BatchSeal>> {
        if !segment.db().same_database(&log.db) { return Err(invalid_evidence()); }
        let distance = usize::try_from(through.0.saturating_sub(after.0)).unwrap_or(usize::MAX);
        let limit = max.min(distance);
        let refused = match log.segments().seals_after(segment, after, through, limit).await {
            Ok(seals) if !seals.is_empty() => return Ok(seals),
            Ok(_) => None,
            Err(refusal) => {
                let error = log_error(refusal);
                if !links_unavailable(&error) { return Err(error); }
                Some(error)
            }
        };
        let page = self.archive_seals(after, through, limit, refused).await?;
        page.into_iter().map(|later| {
            if later.genesis != segment.genesis { return Err(invalid_evidence()); }
            later.seal.ok_or_else(invalid_evidence)
        }).collect()
    }

    /// The prefix ending at the voted batch. The caller still has to verify its seals and the votes.
    fn vote_path<'b>(last: Lsn, seal: &BatchSeal, links: &'b [BatchSeal]) -> Option<&'b [BatchSeal]> {
        let ends: Vec<u64> = links.iter().map(|link| link.last.0).collect();
        links.get(..shown_run::links_to_votes(last.0, seal.last.0, &ends)?)
    }

    /// The stored votes that hold the batch `seal` seals, with how many of the later `links` lead to the batch they were kept
    /// for. `None` when none are stored or they do not verify.
    async fn held_votes(
        log: &DatabaseLog, genesis: &SegmentGenesis, seal: &BatchSeal, links: &[BatchSeal],
    ) -> std::result::Result<Option<(usize, HeldVotes)>, Refusal> {
        let segment = SegmentRef::new(genesis.clone());
        let Some(kept) = log.kept_votes(&segment).await? else { return Ok(None) };
        let Some(path) = Self::vote_path(kept.last, seal, links) else { return Ok(None) };
        let Some(limit) = rtdb_history::commit_proof::link_budget(Some(&kept.votes)) else { return Ok(None) };
        if path.len() > limit { return Ok(None); }
        Ok(kept.votes.check(&segment, seal, path, log.verifier.as_ref()).map(|_| (path.len(), kept.votes)))
    }

    /// The seals of the batches after `after`, in order, from the keepers of the segment that holds the next record or
    /// from the archive once that segment is gone.
    async fn seals_past(&self, after: Lsn, max: usize) -> Result<Vec<WriterSeal>> {
        let refused = match self.cut_segment(next(after)?).await? {
            Some((log, segment, _)) => match log.segments().seals_after(&segment, after, segment.genesis.last_allowed, max).await {
                Ok(seals) if !seals.is_empty() => return Ok(seals.into_iter()
                    .map(|seal| WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) }).collect()),
                Ok(_) => None,
                Err(refusal) => Some(log_error(refusal)),
            },
            None => None,
        };
        self.archive_seals(after, self.database.require_prefix()?.head, max, refused).await
    }

    async fn archive_seals(
        &self, after: Lsn, through: Lsn, max: usize, refused: Option<Anomaly>,
    ) -> Result<Vec<WriterSeal>> {
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database, self.database.db_log.replication());
        let kept = archive.seals_after(after, through, max).await?;
        let page = home_step::archive_page(refused, kept)?;
        Ok(page.iter().map(|batch| batch.witness().clone()).collect())
    }

    async fn resolve_recent_seal(
        recent: &super::recent_frames::RecentFrames,
        seat: &rtdb_log::segment_log::SeatedLog,
        at: Lsn,
    ) -> Option<logkeeper_contract::BatchSeal> {
        match recent.proved(at) {
            Some(seal) => Some(seal),
            None => match seat.writer.committed_seal_holding(at).await {
                Ok(seal) => Some(seal),
                Err(_) => None,
            },
        }
    }

    /// The frame at `at` from this writer's memory, under a seal the writer signs once its commit covers the batch.
    /// `None` when either is not held here: the keepers then answer.
    async fn recent_frame(&self, at: Lsn) -> Result<Option<SealedFrame>> {
        let recent = &self.database.recent_frames;
        let seat_opt = self.database.db_log.seat();
        if !evidence_step::recent_frame_eligible(recent.holds(at), seat_opt.is_some()) { return Ok(None); }
        let Some(seat) = seat_opt else { return Ok(None) };
        let Some(seal) = Self::resolve_recent_seal(recent, seat, at).await else { return Ok(None) };
        let stand = seat.stand();
        let Some((segment, end)) = stand.segment_holding(at) else { return Ok(None) };
        if !segment.genesis.db.same_database(&seat.log.db) || !own_birth::answers(seal.commit.0, seal.last.0, end.map(|end| end.0)) {
            return Ok(None);
        }
        recent.frame(&segment.genesis, seal, at, self.database.db_log.replication())
    }

    pub(super) async fn kept_cut(&self, at: Lsn) -> Result<Option<SealedFrame>> {
        let options = &self.database.options;
        archived_frame(self.database.store.as_ref(), &options.domain, options.database, at, self.database.db_log.replication()).await
    }

    async fn cut_segment(&self, at: Lsn) -> Result<Option<(&DatabaseLog, SegmentRef, Option<Lsn>)>> {
        if !evidence_step::segment_within_head(at.0, self.database.require_prefix()?.head.0) {
            return Ok(None);
        }
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        seat_segment(seat, at).await
    }

    /// Whether `segment` starts at this log's first own position, where its birth is. A creator that stopped before its
    /// first append leaves an empty segment behind, so the birth can be on a segment that succeeds another.
    fn birth_segment(&self, segment: &SegmentRef) -> Result<bool> {
        let meta = &self.database.require_prefix()?.transactions.head().meta;
        Ok(own_birth::starts_at_birth(segment.genesis.base.0, meta.birth_edge().map(|edge| edge.through.0)))
    }

    /// What `segment` follows. Without a fold to name the birth's position, a segment that succeeds an empty one can hold it.
    fn before(&self, segment: &SegmentRef) -> Before {
        use logkeeper_contract::{Predecessor, RootBasis};
        match &segment.genesis.predecessor {
            Predecessor::Empty => Before::Nothing,
            Predecessor::Root { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. } => Before::Origin,
            Predecessor::Segment { base, end, .. } => Before::Segment { at_birth: self.birth_segment(segment).ok(), empty: end < base },
            _ => Before::Other,
        }
    }

    /// Whether this database was born from another one, by a fork or as a loss successor.
    async fn born_of_another(&self) -> Result<bool> {
        if let Some(state) = self.database.seat.phase.prefix() {
            let meta = &state.transactions.head().meta;
            return Ok(evidence_step::born_of_another_meta(meta.birth_edge().is_some(), meta.succeeds_loss().is_some()));
        }
        Ok(rtdb_lineage::lineage::lineage(
            self.database.store.as_ref(), self.database.options.database,
        ).await?.born_of.is_some())
    }

    /// Whether `segment` holds the birth the head must name before these records go. A scoped head names every birth. An
    /// unscoped log archives only a forked one.
    async fn owes_birth_copy(&self, log: &DatabaseLog, segment: &SegmentRef) -> Result<bool> {
        match own_birth::copy(self.before(segment), log.scoped_heads().is_some()) {
            BirthCopy::No => Ok(false),
            BirthCopy::Owed => Ok(true),
            BirthCopy::IfBornOfAnother => self.born_of_another().await,
        }
    }

    /// Copies the birth out of its segment. The writer that appended it can stop before the head names it, and a later
    /// writer opens from a checkpoint above it.
    async fn ensure_durable_birth(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, through: Lsn,
    ) -> Result<()> {
        let owes = through >= segment.genesis.base && self.owes_birth_copy(log, segment).await?;
        if !evidence_step::birth_copy_needed(through.0, segment.genesis.base.0, owes) {
            return Ok(());
        }
        if let Some(registers) = log.scoped_heads() {
            if registers.birth(&log.db).await.map_err(log_error)?.is_some() {
                return Ok(());
            }
            let birth = rtdb_log::sealed_frame::SealedBirth::from_batch(log.frame_batch(segment, segment.genesis.base).await?)?;
            registers.publish_birth(&birth).await.map_err(log_error)?;
            return Ok(());
        }
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication());
        if archive.birth().await?.is_some() {
            return Ok(());
        }
        self.archive_birth_batch(epoch, log, segment, &archive).await
    }

    async fn archive_birth_batch(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, archive: &Archive<'_>,
    ) -> Result<()> {
        let at = segment.genesis.base;
        let seals = pack_seals(log, segment, First(at.0), Through(at.0), Through(at.0)).await?;
        let last = seals.last().ok_or_else(invalid_evidence)?.last;
        let page = log.segments().read(segment, at, 1).await.map_err(log_error)?;
        if !evidence_step::archive_birth_page_valid(page.segment == segment.id, page.from == at, last == at, page.records.len() == 1) {
            return Err(invalid_evidence());
        }
        let [(_, record)] = page.records.as_slice() else { return Err(invalid_evidence()); };
        let opening = StoredFrame::opening(&record.bytes)?;
        if !evidence_step::archive_birth_opening_valid(opening.commitment()? == record.plain_commit, opening.header.is_genesis()) {
            return Err(invalid_evidence());
        }
        let bytes = seal_pack::encode(&segment.genesis, &seals, &[opening], log.verifier.now().replication())?;
        let publication = self.database.flush_read().publications_under(epoch)?.publication();
        let birth_range = SegmentRange { first: at, last: at, segment: segment.id.0 };
        let pack = archive.keep(publication.store.as_ref(), birth_range, bytes).await?;
        publication.keys.publish().await?;
        archive.publish(pack).await
    }

    async fn require_durable_birth(&self, log: &DatabaseLog, segment: &SegmentRef) -> Result<()> {
        let owes = own_birth::copy(self.before(segment), log.scoped_heads().is_some());
        let Ok((end, ())) = drive(lent(birth_run::begin(owes), ()), |(ask, ())| async move {
            let told = match ask {
                birth_run::Ask::Born => self.born_of_another().await,
                birth_run::Ask::Copy => self.birth_copied(log).await,
            };
            Ok::<_, Infallible>((told.map_or_else(birth_run::Told::Failed, birth_run::Told::Yes), ()))
        }).await;
        end.map_err(|refusal| match refusal {
            birth_run::Refusal::Failed(error) => error,
            birth_run::Refusal::Missing => super::restore::birth_evidence_missing(),
        })
    }

    /// Whether a copy of the birth stands outside its segment.
    async fn birth_copied(&self, log: &DatabaseLog) -> Result<bool> {
        Ok(match log.scoped_heads() {
            Some(registers) => registers.birth(&log.db).await.map_err(log_error)?.is_some(),
            None => {
                let options = &self.database.options;
                Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication()).birth().await?.is_some()
            }
        })
    }

    /// Keeps the packs of every segment `stand` holds as fenced, with the birth copies they owe. The seat's stand pairs each
    /// fenced segment with its successor, whose genesis names its end.
    pub(super) async fn keep_rolled_evidence(
        &self, epoch: super::AppendAuthority, stand: &rtdb_log::seat::Stand,
    ) -> Result<RolledEvidence> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let mut fenced = Vec::with_capacity(stand.tail.len());
        let mut kept = Vec::with_capacity(stand.tail.len());
        for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
            let end = next_segment.genesis.predecessor_end();
            fenced.push((segment.id.0, end));
            kept.push(self.keep_segment_evidence(epoch, &seat.log, segment, end).await?);
        }
        RolledEvidence::kept(
            self.database.options.database.into(), WriterEpoch(epoch.epoch.0), stand.segment.id.0, &fenced, &kept,
        ).ok_or_else(invalid_evidence)
    }

    pub(super) async fn keep_full_evidence_packs(
        &self, epoch: super::AppendAuthority, segment: &SegmentRef, through: Lsn,
    ) -> Result<FullEvidence> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        self.keep_evidence(epoch, &seat.log, segment, through, false).await.map(FullEvidence::kept)
    }

    /// Captures passive full-pack archive work at a pack boundary so the writer actor can run it
    /// concurrently while later burst groups commit. The returned work holds the obligation it discharges.
    pub(super) fn prepare_full_evidence_packs(
        &self, epoch: super::AppendAuthority, segment: &SegmentRef, through: Lsn,
    ) -> Result<(FullEvidence, Option<FullEvidenceWork>)> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let feed = self.archive_feed(epoch);
        let owed = match packs::archived(feed.span(segment, through, false), Some(segment.genesis.base)) {
            Ok(kept) => return Ok((FullEvidence::kept(kept), None)),
            Err(owed) => owed,
        };
        Ok((FullEvidence::held(&owed), Some(FullEvidenceWork {
            feed,
            seat: seat.clone(),
            segment: segment.clone(),
            owed,
            birth: self.birth_segment(segment)?,
        })))
    }

    pub(super) async fn keep_segment_evidence(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, through: Lsn,
    ) -> Result<ArchivedPacks> {
        let kept = self.keep_evidence(epoch, log, segment, through, true).await?;
        self.ensure_durable_birth(epoch, log, segment, through).await?;
        Ok(kept)
    }

    async fn keep_evidence(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, through: Lsn, closed: bool,
    ) -> Result<ArchivedPacks> {
        self.archive_feed(epoch).keep_packs(log, segment, through, closed, self.birth_segment(segment)?).await
    }

    /// Home's archive feed: its packs sealed under the publications `publications_under(epoch)` gives its flushes.
    fn archive_feed(&self, epoch: super::AppendAuthority) -> ArchiveFeed {
        let options = &self.database.options;
        ArchiveSource { store: Arc::clone(&self.database.store), domain: options.domain.clone(), units: options.units.clone() }
            .feed(options.database, WriterEpoch(epoch.epoch.0))
    }

    /// The ledger's trim decision for a checkpoint whose object opens as this database's root, since a replacement writer
    /// has nothing else to recover from.
    pub(super) async fn trim_decision(
        &self, log: &DatabaseLog, evidence: TrimEvidence, unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> Result<std::result::Result<TrimBasis, TrimRefusal>> {
        use rtdb_fold_persisted::durable_roots::{ColdRoot, RootNamed, object_at};

        let database = self.database.options.database;
        let store = self.database.store.as_ref();
        let checkpoint = evidence.checkpoint().clone();
        let opened = async {
            let image = object_at(store, database, checkpoint.through, RootNamed::Checkpoint(&checkpoint.reference())).await?;
            if logkeeper_contract::root_digest(&image.root) != checkpoint.root { return Err(invalid_evidence()); }
            let ColdRoot::Root(root) = image.decode()? else { return Err(invalid_evidence()); };
            Ok(Lsn(root.root_publish.through.0))
        };
        rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
            .trim_basis(log, evidence, self.database.options.parent_roots.as_ref(), opened, unheld).await
    }

    /// [`Self::trim_decision`] for a caller that can only try again later.
    pub(super) async fn trim_basis(
        &self, log: &DatabaseLog, evidence: TrimEvidence, unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> Result<TrimBasis> {
        self.trim_decision(log, evidence, unheld).await?.map_err(records_kept)
    }

    pub async fn drop_parked_history(
        &self, log: &DatabaseLog, segment: &SegmentRef, coverage: &logkeeper_contract::Checkpoint,
    ) -> Result<()> {
        use rtdb_log::segment_log::{DropCoveredError, DropDisposition, segment_log_error};

        let roots = &self.database.options.parent_roots;
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
        // A later writer may have settled this drop and moved the register past the parked cut.
        let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, coverage.through);
        let state = records.segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
        if matches!(state, Some(rtdb_reclaim_ledger::collection::SegmentRetirementState::Settled(_))) {
            return Ok(());
        }
        let descriptions = segment_descriptions(self.database.store.as_ref(), &self.database.options);
        let unheld = descriptions.source(log);
        let basis = &self.trim_basis(log, TrimEvidence::Parked(coverage.clone()), &unheld).await?;
        let drop = records.drop_journalled_segment(log, segment, coverage.through, basis, roots.as_ref(), &unheld,
            || self.puncture_segment_records(log, segment, coverage.through, basis, &unheld)).await;
        match drop {
            Ok(DropDisposition::Dropped) => Ok(()),
            Ok(DropDisposition::StillNeeded) => {
                Err(segment_log_error(rtdb_log::segment_log::log_error(Refusal::Needed { through: coverage.through })))
            }
            Ok(DropDisposition::Pending) => Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,
                "The parked segment has no confirmed key retirement")),
            Err(DropCoveredError::Evidence(error)) => Err(error),
            Err(DropCoveredError::Log(error)) => Err(segment_log_error(error)),
        }
    }

    /// The archive's account of `segment` through `through`. The writer that appended the segment kept its packs before it
    /// sealed a park or rolled, so a missing one means lost evidence, and the records stay.
    async fn kept_records(&self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn) -> Result<KeptRecords> {
        self.archive_account(log, segment, through).await?.ok_or_else(|| Anomaly::from_code(
            crate::errors::PARK_TAIL_RETAINED, "The archive does not hold every record of this segment",
        ))
    }

    pub(super) async fn archive_account(
        &self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn,
    ) -> Result<Option<KeptRecords>> {
        let options = &self.database.options;
        Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication())
            .kept(archive_range(segment, through)).await
    }

    /// Punctures `segment` through `through`, all below `basis` and all accounted for by the archive, and returns that
    /// account. A parked segment reads under `basis` when that is its own seal. The key of a restore's record stays for its
    /// opening, so a segment that holds nothing else is not read, and its drop needs none of its keepers.
    ///
    /// A record's key can be punctured only with its ciphertext, which only the keepers hold. Where every keeper is proven to
    /// store nothing of the segment, the keys of the records that were not read stay, and the drop goes on: it destroys the
    /// segment's own key, without which no returning copy of a keeper and no copy in the recovery history opens. One
    /// ciphertext under a record's key is outside that key: the staged filter of a filtered fork, so its key goes here.
    pub(super) async fn puncture_segment_records(
        &self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn, basis: &TrimBasis,
        unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> Result<KeptRecords> {
        let span = puncture_run::Span { base: segment.genesis.base.0, through: through.0 };
        let port = PuncturePort { view: self, log, segment, through, basis, unheld, kept: None, sealed: None, page: None };
        let Ok((end, port)) = drive(lent(puncture_run::begin(span), port), |(ask, mut port)| async move {
            let told = port.tell_puncture(ask).await.unwrap_or_else(puncture_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            puncture_run::Refusal::Failed(error) => error,
            puncture_run::Refusal::Basis | puncture_run::Refusal::Beyond | puncture_run::Refusal::Stray => invalid_evidence(),
        })?;
        port.kept.ok_or_else(invalid_evidence)
    }

    async fn puncture_staged_filter(&self) -> Result<()> {
        let options = &self.database.options;
        let birth = rtdb_fold_persisted::durable_roots::birth_object(self.database.store.as_ref(), options.database).await?;
        match birth.map(|image| image.decode()).transpose()? {
            Some(rtdb_fold_persisted::durable_roots::ColdRoot::Fork(fork)) =>
                options.record_keys.puncture_staged_filter(options.database, &fork).await,
            _ => Ok(()),
        }
    }
}

/// The calls of [`puncture_run`] over `segment` through `through`, under `basis`.
struct PuncturePort<'r> {
    view: &'r WriteView<'r>,
    log: &'r DatabaseLog,
    segment: &'r SegmentRef,
    through: Lsn,
    basis: &'r TrimBasis,
    unheld: &'r dyn logkeeper_contract::UnheldSource,
    /// The archive's account of the segment.
    kept: Option<KeptRecords>,
    /// The seal of a parked segment under its own basis, which its keepers ask for.
    sealed: Option<logkeeper_contract::NamedCheckpoint>,
    /// The page whose records lose their keys now.
    page: Option<logkeeper_contract::AcceptedPage>,
}

impl PuncturePort<'_> {
    async fn tell_puncture(&mut self, ask: puncture_run::Ask) -> Result<puncture_run::Told<Anomaly>> {
        use puncture_run::{Ask, Told};

        let Self { view, log, segment, through, basis, .. } = *self;
        let options = &view.database.options;
        match ask {
            Ask::Birth => view.require_durable_birth(log, segment).await?,
            Ask::Archive => self.kept = Some(view.kept_records(log, segment, through).await?),
            Ask::Covers => return Ok(Told::Yes(log.database() == options.database && basis.covers(&log.db, through))),
            Ask::Restore => {
                let only = log.restore_segment(&segment.genesis.header(), through).await.map_err(log_error)?.is_some();
                if !only && basis.checkpoint().genesis().id() == segment.id {
                    self.sealed = Some(log.named_read_basis(segment, basis.named(), options.parent_roots.as_ref(), self.unheld).await.map_err(log_error)?);
                }
                return Ok(Told::Yes(only));
            }
            Ask::Page { from } => {
                let from = Lsn(from);
                let read = match &self.sealed {
                    Some(checkpoint) => log.segments().read_sealed(segment, checkpoint, from, ARCHIVE_PAGE).await,
                    None => log.segments().read(segment, from, ARCHIVE_PAGE).await,
                };
                let page = match read {
                    Ok(page) => page,
                    Err(unread) => return Ok(Told::Unread(log_error(unread))),
                };
                let in_place = page.records.iter().zip(from.0..).all(|((at, _), place)| at.0 == place);
                if page.segment != segment.id || page.from != from || !in_place { return Err(invalid_evidence()); }
                let count = page.records.len() as u64;
                self.page = Some(page);
                return Ok(Told::Page { count });
            }
            Ask::Puncture { at } => {
                let page = self.page.as_ref().ok_or_else(invalid_evidence)?;
                view.database.db_log.puncture_frame(page, Lsn(at), segment, basis).await?;
            }
            Ask::Nowhere => {
                let nowhere = self.unheld.lookup(segment.id, segment.genesis.base, through).await.map_err(log_error)?
                    .is_some_and(|proof| proof.segment() == segment);
                if nowhere {
                    tracing::warn!(database = %log.database(), segment = %segment.id.0, through = through.0,
                        "No keeper stores the segment any more, so the keys of its unread records stay and its own key goes");
                }
                return Ok(Told::Yes(nowhere));
            }
            Ask::Filter => view.puncture_staged_filter().await?,
        }
        Ok(Told::Done)
    }
}

/// The segment of this database that holds `at`, by the seat's own stand or else by its log.
async fn seat_segment(
    seat: &rtdb_log::segment_log::SeatedLog, at: Lsn,
) -> Result<Option<(&DatabaseLog, SegmentRef, Option<Lsn>)>> {
    let stand = seat.stand();
    let segment = match stand.segment_holding(at) {
        Some((segment, end)) => Some((segment.clone(), end)),
        None => seat.log.segment_holding(at).await.map_err(log_error)?.into_segment_or_loss()?,
    };
    Ok(segment
        .filter(|(segment, _)| segment.genesis.db.same_database(&seat.log.db))
        .map(|(segment, end)| (&seat.log, segment, end)))
}

/// Reads for [`evidence_run`], which decides where the evidence of the record at `at` is looked for and what is said of it.
struct EvidencePort<'a> {
    store: &'a UnitStore,
    domain: &'a str,
    database: Uuid,
    replication: logkeeper_contract::Replication,
    seat: Option<&'a rtdb_log::segment_log::SeatedLog>,
    /// The writer whose recent frames are read.
    recent: Option<&'a WriteView<'a>>,
    at: Lsn,
    lookup: HomeFrameLookup<'a>,
    /// The segment that holds the position, once it was found, and the log that reads it.
    holding: Option<(&'a DatabaseLog, SegmentRef, Option<Lsn>)>,
}

impl EvidencePort<'_> {
    /// The evidence, for a reader that applied `state`. `None` while its seal is pending.
    async fn find(self, state: &rtdb_tx::replay::Committed) -> Result<Option<SealedFrame>> {
        let at = self.at;
        let wanted = evidence_run::Wanted {
            at: at.0, head: state.head.0, floor: state.log_floor.0,
            // A log position, as `at` is: the predecessor root's `through`.
            inherited: own_birth::taken_through(state.transactions.head().meta.birth_edge().map(|edge| edge.through.0)),
            seated: self.seat.is_some(), memory: self.recent.is_some(),
        };
        self.search(wanted).await
    }

    async fn search(self, wanted: evidence_run::Wanted) -> Result<Option<SealedFrame>> {
        let Ok((end, _)) = drive(lent(evidence_run::begin(wanted), self), |((ask, _), mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(evidence_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        match end {
            Ok(evidence_run::Found::Frame(frame)) => Ok(Some(frame)),
            // Either way the record is committed, and its evidence comes with a later read.
            Ok(evidence_run::Found::Pending | evidence_run::Found::NotArchived) => Ok(None),
            Err(evidence_run::Refusal::Failed(error)) => Err(error),
            Err(evidence_run::Refusal::NotApplied) =>
                Err(Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here")),
            // A retained frame whose segment is gone has an archive entry before reclamation releases the key.
            Err(evidence_run::Refusal::NotOwn) =>
                Err(Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
                    .with_context("position", wanted.at.into())),
            Err(evidence_run::Refusal::Foreign | evidence_run::Refusal::Stray) => Err(invalid_evidence()),
        }
    }

    async fn answer(&mut self, ask: evidence_run::Ask) -> Result<evidence_run::Told<SealedFrame, Anomaly>> {
        use evidence_run::{Ask, Told};

        let at = self.at;
        let frame = match ask {
            Ask::Archive => archived_frame(self.store, self.domain, self.database, at, self.replication).await?,
            Ask::Memory => match self.recent {
                Some(writer) => writer.recent_frame(at).await?,
                None => None,
            },
            Ask::Segment => return self.hold_segment().await,
            Ask::Read => self.held_frame().await?,
        };
        Ok(match frame {
            Some(frame) => {
                let fits = self.holding.as_ref().is_none_or(|(_, segment, _)| frame.witness.genesis == segment.genesis);
                Told::Frame { frame, fits }
            }
            None => Told::Nothing,
        })
    }

    /// Finds the segment that holds the position, by the seat first and by a parked log after it.
    async fn hold_segment(&mut self) -> Result<evidence_run::Told<SealedFrame, Anomaly>> {
        use evidence_run::Told;

        self.holding = match self.seat {
            Some(seat) => seat_segment(seat, self.at).await?,
            None => None,
        };
        let parked = if let HomeFrameLookup::Parked(log) = self.lookup { Some(log) } else { None };
        if self.seat.is_none() && parked.is_none() { return Ok(Told::Unlooked); }
        let asked = port_step::asks_parked_log(self.holding.is_some(), parked.is_some());
        let Some(log) = parked.filter(|_| asked) else { return Ok(Told::Holds(self.holding.is_some())); };
        self.holding = log.segment_holding(self.at).await.map_err(log_error)?.into_segment_or_loss()?
            .filter(|(segment, _)| segment.genesis.db.same_database(&log.db))
            .map(|(segment, end)| (log, segment, end));
        Ok(Told::Holds(self.holding.is_some()))
    }

    /// Reads the record from the segment that was found.
    async fn held_frame(&self) -> Result<Option<SealedFrame>> {
        let at = self.at;
        Ok(match (&self.holding, &self.lookup) {
            (Some((log, segment, segment_end)), HomeFrameLookup::Acknowledged) =>
                log.acknowledged_frame(segment, at, *segment_end).await?.into_option_or_loss()?,
            (Some((log, segment, segment_end)), HomeFrameLookup::Retained | HomeFrameLookup::Parked(_)) =>
                segment_frame(log, segment, at, *segment_end).await?,
            (None, _) => return Err(invalid_evidence()),
        })
    }
}

/// What describes the segments of this database that no keeper describes any more.
pub(super) fn segment_descriptions<'a>(
    store: &'a UnitStore, options: &'a crate::WriterOptions,
) -> rtdb_reclaim_ledger::segment_description::SegmentDescriptions<'a> {
    rtdb_reclaim_ledger::segment_description::SegmentDescriptions {
        store, domain: &options.domain, destroyed: options.destroyed_stores.as_ref(),
    }
}

/// Where the segment that `checkpoint` ended stands. Without a description its key would stay for good and no later segment
/// could be dropped, so the archive answers where no keeper stores it any more.
pub(super) async fn probe_parked_segment(
    log: &DatabaseLog, store: &UnitStore, options: &crate::WriterOptions, checkpoint: &Checkpoint,
) -> logkeeper_contract::ReadResult<Option<SegmentRetirementProbe>> {
    let descriptions = segment_descriptions(store, options);
    let unheld = descriptions.source(log);
    descriptions.probe_parked(log, checkpoint, options.parent_roots.as_ref(), &unheld).await
}

/// The copy of the birth record that outlives its segment: the scoped head's, or the archive's for an unscoped log.
async fn kept_birth(
    store: &UnitStore, domain: &str, log: &rtdb_log::segment_log::SegmentLog,
) -> Result<Option<SealedBirth>> {
    if let Some(seat) = log.seat()
        && let Some(registers) = seat.log.scoped_heads()
        && let Some(birth) = registers.birth(&seat.log.db).await.map_err(log_error)?
    {
        return Ok(Some(birth));
    }
    let archive = Archive::new(store, domain, log.database, log.replication());
    archived_birth(&archive, |_| true).await
}

pub(super) fn records_kept(refusal: TrimRefusal) -> Anomaly {
    Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED, match refusal {
        TrimRefusal::Unregistered => "The root register does not select the checkpoint that replaces these records",
        TrimRefusal::Unnamed => "The head no longer names the checkpoint that replaces these records",
    })
}

/// The store, domain, and lineage keys for the Home log's original seals.
#[derive(Clone)]
pub struct ArchiveSource {
    pub store: Arc<UnitStore>,
    pub domain: String,
    pub units: LineageStore,
}

impl ArchiveSource {
    /// Opens a cut already applied by `follower`, mirroring [`WriteView::read_cut_opening`].
    pub async fn follower_read_cut_opening(
        &self, follower: &rtdb_tx::follower::Follower, position: u64,
    ) -> Result<Option<CutOpening>> {
        let state = follower.committed().ok_or_else(||
            Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here"))?;
        let log = follower.db_log();
        let cut = Cut::new(log.database.into_bytes(), position);
        let Some(at) = born_above(state, cut.version())? else {
            return Ok(self.follower_cut_evidence(follower, position, true).await?.map(|frame| CutOpening::Frame(Box::new(frame))));
        };
        let birth = match kept_birth(&self.store, &self.domain, log).await? {
            Some(birth) => birth,
            None => match self.follower_cut_evidence(follower, state.stream.version(at)?.0, true).await? {
                Some(frame) => SealedBirth::from_frame(frame)?,
                None => return Ok(None),
            },
        };
        opens_inherited_cut(birth, cut, log.facts()).map(Some)
    }

    /// Reads the original Home frame for a cut already applied by `follower`,
    /// mirroring [`WriteView::adapter_cut_evidence`] and [`WriteView::adapter_acknowledged_cut_evidence`].
    pub async fn follower_cut_evidence(
        &self,
        follower: &rtdb_tx::follower::Follower,
        position: u64,
        wait_acknowledged: bool,
    ) -> Result<Option<SealedFrame>> {
        let Some(state) = follower.committed() else {
            return Err(Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here"));
        };
        let log = follower.db_log();
        let cut = Cut::new(log.database.into_bytes(), position);
        let at = state.stream.own_lsn(cut.version())?;
        let lookup = if wait_acknowledged { HomeFrameLookup::Acknowledged } else { HomeFrameLookup::Retained };
        let frame = EvidencePort {
            store: self.store.as_ref(), domain: &self.domain, database: log.database, replication: log.replication(), seat: log.seat(),
            recent: None, at, lookup, holding: None,
        }.find(state).await?;
        if let Some(frame) = &frame { frame.require_home_cut(cut, at, log.facts())?; }
        Ok(frame)
    }

    /// Reads the original Home frame from its live segment or retained seal pack.
    async fn frame(&self, log: &DatabaseLog, at: Lsn) -> Result<Option<SealedFrame>> {
        // Whoever archives knows the log's end and has applied nothing. The log says which segment holds the position, so its
        // answer comes before the archive's.
        let wanted = evidence_run::Wanted { at: at.0, head: at.0, floor: 0, inherited: 0, seated: true, memory: false };
        EvidencePort {
            store: self.store.as_ref(), domain: &self.domain, database: log.database(), replication: log.verifier.now().replication(),
            seat: None, recent: None, at, lookup: HomeFrameLookup::Parked(log), holding: None,
        }.search(wanted).await
    }

    /// The feed of `database`'s archive, its packs sealed under publications tagged with the writer epoch `epoch`, as a writer's
    /// own publications are.
    fn feed(&self, database: Uuid, epoch: WriterEpoch) -> ArchiveFeed {
        ArchiveFeed {
            tag: UploadTag::writer(Arc::clone(&self.store), database, epoch),
            source: self.clone(),
            database,
            epoch,
        }
    }
}

/// Passive seal-pack archiving work for one active segment at a pack boundary.
/// Owns only immutable handles and runs to completion on whichever task polls it.
pub(super) struct FullEvidenceWork {
    feed: ArchiveFeed,
    seat: rtdb_log::segment_log::SeatedLog,
    segment: SegmentRef,
    owed: PacksOwed,
    birth: bool,
}

impl FullEvidenceWork {
    pub(super) fn through(&self) -> Lsn { self.owed.span().through }

    pub(super) async fn run(self) -> Result<()> {
        let PackSpan { through, closed, .. } = self.owed.span();
        self.feed.keep_packs(&self.seat.log, &self.segment, through, closed, self.birth).await.map(drop)
    }
}

/// One database's seal archive feed under one writer epoch (R79 §3.2): what keeps the packs of the segments that writer
/// appended to.
#[derive(Clone)]
struct ArchiveFeed {
    source: ArchiveSource,
    database: Uuid,
    epoch: WriterEpoch,
    tag: UploadTag,
}

impl ArchiveFeed {
    fn span(&self, segment: &SegmentRef, through: Lsn, closed: bool) -> PackSpan {
        PackSpan { database: self.database.into(), epoch: self.epoch, segment: segment.id.0, through, closed }
    }

    /// Keeps the packs of `segment` through `through` that the archive does not hold: every one where the segment is `closed`
    /// (a roll fenced it), else only full ones. A raised floor skips none: the packs below it are the evidence of retries
    /// whose receipts have not expired ([`Archive::evidence_bound`]). `birth` says the segment's first record is the database's birth frame.
    async fn keep_packs(
        &self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn, closed: bool, birth: bool,
    ) -> Result<ArchivedPacks> {
        let port = PacksPort { feed: self, log, segment, span: self.span(segment, through, closed), birth, kept: None, stored: None };
        let Ok((end, port)) = drive(lent(keep_run::begin(segment.genesis.base.0, through.0), port), |(ask, mut port)| async move {
            let told = port.tell_packs(ask).await.unwrap_or_else(keep_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            keep_run::Refusal::Failed(error) => error,
            keep_run::Refusal::Astray | keep_run::Refusal::Stray => invalid_evidence(),
        })?;
        port.kept.ok_or_else(invalid_evidence)
    }
}

/// The calls of [`births_run`]. Each birth on the way is kept, the nearest first.
struct BirthsPort<'r, 'a> {
    view: &'r WriteView<'a>,
    /// The position of this database's own birth record.
    first: Lsn,
    births: Vec<SealedBirth>,
}

impl BirthsPort<'_, '_> {
    async fn tell_birth(&mut self, ask: births_run::Ask) -> Result<births_run::Told<Anomaly>> {
        let database = self.view.database;
        let found = if port_step::is_own_birth(ask.of, database.options.database.as_u128()) {
            self.view.own_birth(self.first, HomeFrameLookup::Acknowledged).await?
        } else {
            self.view.ancestor_birth(Uuid::from_u128(ask.of)).await?
        };
        let Some(birth) = found else { return Ok(births_run::Told::Birth(None)) };
        let Some(fork) = birth.forked(database.db_log.facts())? else { return Ok(births_run::Told::Birth(None)) };
        let Some(point) = fork.point() else { return Ok(births_run::Told::Birth(None)) };
        self.births.push(birth);
        Ok(births_run::Told::Birth(Some(births_run::Birth {
            child: u128::from_be_bytes(fork.child().0), source: u128::from_be_bytes(point.cut.basis.database_id()),
        })))
    }
}

/// The reads of [`shown_run`] for the record of one batch, and the evidence that they found.
struct ShownPort<'r, 'a> {
    view: &'r WriteView<'a>,
    genesis: &'r SegmentGenesis,
    /// The seal that the batch has.
    sealed: BatchSeal,
    /// That batch, signed again.
    again: Option<BatchSeal>,
    proof: rtdb_history::commit_proof::CommitProof,
    /// The last seal that the links lead to.
    end: BatchSeal,
}

/// Whether the writer's refusal to sign a batch again is its answer. After any other refusal it was not asked. A batch of an
/// earlier segment is `NotFound`: the writer keeps no key for it.
fn signs_no_more(refusal: &Refusal) -> bool {
    evidence_step::signs_no_more_refusal(
        matches!(refusal, Refusal::NotFound),
        matches!(refusal, Refusal::Uncommitted { .. }),
        matches!(refusal, Refusal::Fenced),
        matches!(refusal, Refusal::NotWriter),
    )
}

/// Runs [`shown_run`] for the record at `at`. Returns the way that shows its commit, with the evidence that was found on it.
async fn search_shown(
    port: ShownPort<'_, '_>, at: Lsn,
) -> Result<(Found, Option<BatchSeal>, rtdb_history::commit_proof::CommitProof)> {
    let Ok((shown, port)) = drive(lent(shown_run::begin(at.0), port), |(ask, mut port)| async move {
        let told = port.tell_shown(ask).await.unwrap_or_else(shown_run::Told::Failed);
        Ok::<_, Infallible>((told, port))
    }).await;
    let shown = shown.map_err(|refusal| match refusal {
        shown_run::Refusal::Failed(error) => error,
        shown_run::Refusal::Broken | shown_run::Refusal::Stray => invalid_evidence(),
    })?;
    Ok((shown, port.again, port.proof))
}

impl ShownPort<'_, '_> {
    async fn tell_shown(&mut self, ask: shown_run::Ask) -> Result<shown_run::Told<Anomaly>> {
        match ask.by {
            By::Own => Ok(shown_run::Told::Commit(Some(self.sealed.commit.0))),
            By::Again => Ok(self.sign_again(ask.at).await),
            By::Links => self.follow_links(ask.at).await,
            By::Successor => self.follow_successor().await,
            By::Votes => Ok(self.take_votes(ask.at).await),
        }
    }

    /// Asks this writer to sign the batch again, under a commit that may reach further.
    async fn sign_again(&mut self, at: u64) -> shown_run::Told<Anomaly> {
        self.again = match self.view.database.db_log.seat() {
            Some(seat) => match seat.writer.committed_seal_holding(Lsn(at)).await {
                Ok(fresh) => Some(fresh).filter(|fresh| fresh.reseals(&self.sealed)),
                Err(refusal) if signs_no_more(&refusal) => None,
                Err(refusal) => {
                    tracing::debug!(at, ?refusal, "The writer was not asked for a fresh seal of a batch");
                    return shown_run::Told::Unread;
                }
            },
            None => None,
        };
        shown_run::Told::Commit(self.again.as_ref().map(|fresh| fresh.commit.0))
    }

    /// Follows the later seals of the same segment.
    async fn follow_links(&mut self, at: u64) -> Result<shown_run::Told<Anomaly>> {
        use rtdb_history::commit_proof::MAX_LINKS;
        use shown_run::Told;

        let mut links = Vec::new();
        for later in self.view.seals_past(self.end.last, MAX_LINKS).await? {
            let Some(seal) = later.seal.filter(|_| later.genesis == *self.genesis) else { break };
            links.push(Link { follows: seal.links_onto(&self.end), commit: seal.commit.0 });
            self.proof.links.push(seal);
            self.end = seal;
        }
        Ok(match shown_by(&links, at) {
            Shown::By(count) => {
                self.proof.links.truncate(count);
                Told::Reaches(true)
            }
            Shown::Short => Told::Reaches(false),
            Shown::Broken => Told::Broken,
        })
    }

    /// Looks for a seal of the segment that continues the end of this one, from this writer first.
    async fn follow_successor(&mut self) -> Result<shown_run::Told<Anomaly>> {
        use rtdb_history::{commit_proof::{MAX_LINKS, predecessor_end}, writer_evidence::BatchEnd};
        use shown_run::Told;

        let first = next(self.end.last)?;
        let mut unread = false;
        let live = match self.view.database.db_log.seat() {
            Some(seat) => match seat.writer.committed_seal_holding(first).await {
                Ok(seal) => seat.stand().segment_holding(first)
                    .map(|(segment, _)| WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) }),
                Err(refusal) => {
                    unread = !signs_no_more(&refusal);
                    None
                }
            },
            None => None,
        };
        let later = match live {
            Some(live) => vec![live],
            None => self.view.seals_past(self.end.last, MAX_LINKS).await?,
        };
        let end = BatchEnd { segment: self.genesis.id(), last: self.end.last, chain: self.end.chain };
        self.proof.successor = later.into_iter().find_map(|later| {
            let seal = later.seal?;
            let onto = predecessor_end(&later.genesis) == Some(end);
            shown_run::fixes_the_end(seal.commit.0, later.genesis.base.0, onto).then(|| Box::new((later.genesis, seal)))
        });
        Ok(match port_step::by_successor(unread, self.proof.successor.is_some()) {
            BySuccessor::Unread => Told::Unread,
            BySuccessor::Reaches(found) => Told::Reaches(found),
        })
    }

    /// Takes the stored votes that hold the batch, or a batch that the links lead to.
    async fn take_votes(&mut self, at: u64) -> shown_run::Told<Anomaly> {
        use shown_run::Told;

        // Without a seat nobody here reads the stored votes.
        let Some(seat) = self.view.database.db_log.seat() else { return Told::Unread };
        let (between, votes) = match WriteView::held_votes(&seat.log, self.genesis, &self.sealed, &self.proof.links).await {
            Ok(Some(held)) => held,
            Ok(None) => return Told::Reaches(false),
            Err(refusal) => {
                tracing::debug!(at, ?refusal, "The stored votes of a segment were not read");
                return Told::Unread;
            }
        };
        self.proof.links.truncate(between);
        self.proof.held = Some(votes);
        Told::Reaches(true)
    }
}

/// The calls of [`keep_run`] for the packs of `span`.
struct PacksPort<'r> {
    feed: &'r ArchiveFeed,
    log: &'r DatabaseLog,
    segment: &'r SegmentRef,
    span: PackSpan,
    birth: bool,
    /// The evidence, once the archive settles the span.
    kept: Option<ArchivedPacks>,
    /// The pack that is stored and not named yet.
    stored: Option<(super::flush::Publication, rtdb_reclaim_ledger::seal_archive::Pack)>,
}

impl PacksPort<'_> {
    /// Seals the pack that begins at `first` and stores it. The answer is its last record.
    async fn store_pack(&mut self, first: Lsn, archive: &Archive<'_>) -> Result<Lsn> {
        let Self { feed, log, segment, span, birth, .. } = *self;
        let (last, bytes) = sealed_pack(log, segment, first, span.through, birth).await?;
        let publication = super::flush::Publications::sealed(feed.source.units.clone(), feed.tag.clone()).publication();
        let range = SegmentRange { first, last, segment: segment.id.0 };
        let pack = archive.keep(publication.store.as_ref(), range, bytes).await?;
        self.stored = Some((publication, pack));
        Ok(last)
    }

    async fn tell_packs(&mut self, ask: keep_run::Ask) -> Result<keep_run::Told<Anomaly>> {
        use keep_run::{Ask, Told};

        let Self { feed, log, segment, span, .. } = *self;
        let archive = Archive::new(feed.source.store.as_ref(), &feed.source.domain, feed.database, log.verifier.now().replication());
        Ok(match ask {
            Ask::Owes { missing } => match packs::archived(span, missing.map(Lsn)) {
                Ok(kept) => {
                    self.kept = Some(kept);
                    Told::Owes(false)
                }
                Err(PacksOwed { .. }) => Told::Owes(true),
            },
            Ask::Find { .. } => Told::Missing(archive.first_unarchived(archive_range(segment, span.through)).await?.map(|at| at.0)),
            Ask::Store { first } => Told::Stored(self.store_pack(Lsn(first), &archive).await?.0),
            Ask::Keys { .. } => {
                let (publication, _) = self.stored.as_ref().ok_or_else(invalid_evidence)?;
                publication.keys.publish().await?;
                Told::Done
            }
            Ask::Name { .. } => {
                let (_, pack) = self.stored.take().ok_or_else(invalid_evidence)?;
                archive.publish(pack).await?;
                Told::Done
            }
        })
    }
}

/// The openings of the records from `first` through `last`, each under the commitment that its record states.
async fn pack_openings(
    log: &DatabaseLog, segment: &SegmentRef, first: Lsn, last: Lsn,
) -> Result<Vec<rtdb_history::frame_header::FrameOpening>> {
    let mut walk = SpanWalk::over(first.0, last.0);
    let mut openings = Vec::new();
    while let Some(at) = walk.asks().map(Lsn) {
        let max = evidence_step::sealed_pack_read_window(at.0, last.0, ARCHIVE_PAGE as u64) as usize;
        let page = log.segments().read(segment, at, max).await.map_err(log_error)?;
        if !step::page_answers(page.records.len(), page.segment == segment.id, page.from == at) { return Err(invalid_evidence()); }
        for (found, record) in &page.records {
            if walk.asks().is_none() { break; }
            walk.take(found.0, found.0).map_err(|_| invalid_evidence())?;
            let opening = StoredFrame::opening(&record.bytes)?;
            if opening.commitment()? != record.plain_commit { return Err(invalid_evidence()); }
            openings.push(opening);
        }
    }
    Ok(openings)
}

/// The bytes of the pack that begins at `first`, with its last record. `birth` says that the segment's first record is the
/// database's birth frame.
async fn sealed_pack(
    log: &DatabaseLog, segment: &SegmentRef, first: Lsn, through: Lsn, birth: bool,
) -> Result<(Lsn, bytes::Bytes)> {
    let target = pack_end(First(first.0), PACK_RECORDS, Through(through.0));
    let seals = pack_seals(log, segment, First(first.0), target, Through(through.0)).await?;
    let last = seals.last().ok_or_else(invalid_evidence)?.last;
    let openings = pack_openings(log, segment, first, last).await?;
    let born = first == segment.genesis.base && birth;
    if born != openings.first().is_some_and(|frame| frame.header.is_genesis()) { return Err(invalid_evidence()); }
    Ok((last, seal_pack::encode(&segment.genesis, &seals, &openings, log.verifier.now().replication())?))
}

/// The seals of the batches from `first` on, through the one that holds `target`.
async fn pack_seals(
    log: &DatabaseLog, segment: &SegmentRef, first: First, target: Through, through: Through,
) -> Result<Vec<BatchSeal>> {
    let mut walk = SealWalk::begin(first, target, through).ok_or_else(invalid_evidence)?;
    let mut seals = Vec::new();
    while let Some(ask) = walk.asks() {
        let mut page = log.segments().seals_after(segment, Lsn(ask.after.0), segment.genesis.last_allowed, ask.most as usize).await.map_err(log_error)?;
        if page.is_empty() {
            page.push(log.segments().seal_holding(segment, Lsn(ask.at.0)).await.map_err(log_error)?);
        }
        for seal in page {
            let done = walk.take(Through(seal.previous_last.0), Through(seal.last.0)).map_err(|_| invalid_evidence())?;
            seals.push(seal);
            if done { break; }
        }
    }
    Ok(seals)
}

pub(super) fn archive_range(segment: &SegmentRef, through: Lsn) -> SegmentRange {
    SegmentRange { first: segment.genesis.base, last: through, segment: segment.id.0 }
}

impl super::WriterCore {
    /// A recovered root can cover a prefix of a still-held segment. Index that prefix on takeover before serving.
    pub(super) async fn recover_archive_prefix(&mut self, opened: Lsn) -> Result<()> {
        let seat = self.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        let port = PrefixPort { core: self, seat: &seat, stand: &stand, opened };
        let Ok((end, _)) = drive(lent(prefix_run::begin(stand.tail.len() as u64), port), |(ask, mut port)| async move {
            let told = port.tell_prefix(ask).await.unwrap_or_else(prefix_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            prefix_run::Refusal::Failed(error) => error,
            prefix_run::Refusal::Stuck => log_error(Refusal::Corrupted),
        })
    }
}

/// The calls of [`prefix_run`] over the segments that `stand` holds as fenced.
struct PrefixPort<'r> {
    core: &'r mut super::WriterCore,
    seat: &'r rtdb_log::segment_log::SeatedLog,
    stand: &'r rtdb_log::seat::Stand,
    opened: Lsn,
}

impl PrefixPort<'_> {
    async fn tell_prefix(&mut self, ask: prefix_run::Ask) -> Result<prefix_run::Told<Anomaly>> {
        use prefix_run::{Ask, Told};

        let Self { seat, stand, opened, .. } = *self;
        let (place, at) = match ask {
            Ask::Missing { segment } => (segment, None),
            Ask::Index { segment, at } => (segment, Some(Lsn(at))),
        };
        let place = usize::try_from(place).map_err(|_| rtdb_log::no_writer())?;
        let segment = stand.tail.get(place).ok_or_else(rtdb_log::no_writer)?;
        let next_segment = port_step::fenced_after(place, stand.tail.len())
            .and_then(|after| stand.tail.get(after)).unwrap_or(&stand.segment);
        let end = next_segment.genesis.predecessor_end();
        let Some(through) = prefix_run::covered_through(segment.genesis.base.0, end.0, opened.0).map(Lsn) else {
            return Ok(Told::From(None));
        };
        let from = match at {
            None => {
                let options = &self.core.options;
                let archive = Archive::new(self.core.store.as_ref(), &options.domain, options.database, seat.log.verifier.now().replication());
                archive.first_unarchived(archive_range(segment, through)).await?
            }
            // Authenticate the entire signed packet even when the opening
            // falls inside it. A release raced with the archive observation
            // requires a fresh opening, never a partial index hit.
            Some(at) => {
                let packet = seat.log.retained_frame_batch(segment, at, Some(end)).await?
                    .into_option_or_loss()?.ok_or_else(|| log_error(Refusal::Busy))?;
                self.core.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.index_retained_batch(&packet, at, through)?
            }
        };
        Ok(Told::From(from.map(|at| at.0)))
    }
}
