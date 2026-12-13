//! Opens a durable home Mark and the owner frames it judges (R79 §3.3).

use std::collections::BTreeSet;

use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{
    certificate::{self, Certificate, ClientState, HomeProof, OwnerEvidence, OwnerProof, OwnerTenancy, ReadKind,
        SealedOwner, Selection, TrailProof},
    mark_fold::TrailKind,
    merkle::RangeProof,
};
use rtdb_value::{cell::CellRange, coord::{Lsn, Version}, error::{Anomaly, Result}};
use rtdb_writer::errors::INCOMPLETE;
use uuid::Uuid;

use crate::{CertificateFrames, ShardDatabases};

use self::archive_plan::{
    archive_scope_owner, next_owner_boundary, plan_owner_page, single_log_page_limit, single_log_scope_owner,
};
use self::passive::{judge_row, owner_opening, required, row, selection_at, tenancy_proof, trail_at};

pub(crate) struct LogCertificateFrames(pub std::sync::Arc<dyn ShardDatabases>);

#[async_trait::async_trait]
impl CertificateFrames for LogCertificateFrames {
    async fn certificate_frame(
        &self, database: Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<certificate::SealedFrame>> {
        self.0.certificate_frame(database, shard, from, through, judge).await
    }
}

// The certificate shells bind the witness logic in this source file.
pub(crate) mod passive {
    //! Constructs openings and proofs over supplied fold state and sealed frames.

    use std::collections::BTreeSet;

    use rtdb_fold_persisted::{head::HeadState, history::{MarkFoldState, MarkOpening, TrailOpening}};
    use rtdb_history::{
        certificate::{self, PlacementProof, ProvenRow, ReadKind, RowAtU, SealedOwner, SegmentProof, Selection,
            TableClass, TenancyProof, TenureProof, TrailProof},
        frame_header::FrameStream,
        mark_fold::{FoldLeaf, OwnerRow, TableLeaf, TenancyLeaf, tree_of},
        merkle::{RangeProof, TreeRoot},
    };
    use rtdb_value::{cell::CellRange, coord::Version, error::{Anomaly, Result}};

    use crate::errors::CERTIFICATE_REQUIRED;

    pub(super) fn required(version: Version) -> Anomaly {
        Anomaly::from_code(CERTIFICATE_REQUIRED, "A verifying certificate is required for this placed cut")
            .with_context("cut", version.0.into())
    }

    fn proof<L: FoldLeaf>(rows: &[L], first: usize, n: usize) -> Option<RangeProof> {
        RangeProof::prove(&rows.iter().map(FoldLeaf::leaf).collect::<Vec<_>>(), first as u64, n as u64)
    }

    pub(super) fn row(opening: &TrailOpening, shard: u32) -> Option<ProvenRow> {
        let (row, proof) = opening.owner(shard)?;
        Some(ProvenRow { row, proof })
    }

    pub(super) fn judge_row(judge: &MarkOpening, shard: u32) -> Option<ProvenRow> {
        let (row, proof) = judge.owner(shard)?;
        Some(ProvenRow { row, proof })
    }

    pub(in crate::multi::reads) fn trail_at<'a>(
        state: &'a MarkFoldState, judge: &MarkOpening, version: Version, feed_after: Option<Version>,
    ) -> Option<(&'a TrailOpening, TrailProof)> {
        let size = usize::try_from(judge.fold.trail.size()).ok()?;
        let (&index, _) = state.trail().range(..size as u64).rev().find(|(_, leaf)| leaf.version <= version.0)?;
        let first = match feed_after {
            Some(after) => state.trail().range(..=index).rev().find(|(_, leaf)| leaf.version <= after.0)
                .map_or(0, |(&first, _)| first),
            None => index,
        };
        let end = (index + 2).min(size as u64);
        let leaves = (first..end).map(|index| state.trail().get(&index).copied()).collect::<Option<Vec<_>>>()?;
        let proof = RangeProof::prove(state.trail_hashes().get(..size)?, first, leaves.len() as u64)?;
        Some((state.trail_opening(index)?, TrailProof { leaves, proof }))
    }

    fn table(placed: &[TableLeaf], oid: u32) -> Option<TableClass> {
        if placed.is_empty() {
            return Some(TableClass { oid, run: Vec::new(), proof: None });
        }
        let (first, count) = match placed.binary_search_by_key(&oid, |leaf| leaf.oid) {
            Ok(index) => (index, 1),
            Err(0) => (0, 1),
            Err(index) if index == placed.len() => (index - 1, 1),
            Err(index) => (index - 1, 2),
        };
        Some(TableClass { oid, run: placed[first..first + count].to_vec(), proof: Some(proof(placed, first, count)?) })
    }

    pub(super) fn selection_at(opening: &TrailOpening, selection: &Selection, kind: &ReadKind) -> Option<(Vec<TableClass>, Option<PlacementProof>, BTreeSet<u32>)> {
        let tables = selection.tables.iter().copied().collect::<BTreeSet<_>>();
        let classes = tables.iter().map(|&oid| table(&opening.tables, oid)).collect::<Option<_>>()?;
        let placed = matches!(kind, ReadKind::Coverage) || opening.tables.iter().any(|table| tables.contains(&table.oid));
        let mut owners = BTreeSet::from([0]);
        if !placed {
            return Some((classes, None, owners));
        }
        let mut first = opening.placement.len();
        let mut end = 0;
        for window in &selection.windows {
            let start = opening.placement.partition_point(|leaf| leaf.end_wide() <= u128::from(window.start));
            let stop = opening.placement.partition_point(|leaf| u128::from(leaf.start) < window.end_wide());
            let run = opening.placement.get(start..stop)?;
            if !run.is_empty() {
                first = first.min(start);
                end = end.max(stop);
                owners.extend(run.iter().map(|leaf| leaf.shard));
            }
        }
        let run = opening.placement.get(first..end)?;
        let placement = PlacementProof { proof: opening.prove_placement(first, run.len())?, leaves: run.to_vec() };
        Some((classes, Some(placement), owners))
    }

    /// The two neighbours of the selected hull establish vacant gaps as well as occupied cells.
    pub(super) fn tenancy_proof(
        leaves: &[TenancyLeaf], root: TreeRoot, windows: &[CellRange], family: rtdb_value::place::FamilyId,
    ) -> Option<TenancyProof> {
        let (key, hull) = certificate::tenancy_window(windows, family)?;
        let first = leaves.partition_point(|leaf| (leaf.family_key(), leaf.cells.end_wide()) <= (key, u128::from(hull.start)))
            .saturating_sub(1);
        let end = (leaves.partition_point(|leaf| (leaf.family_key(), u128::from(leaf.cells.start)) < (key, hull.end_wide())) + 1)
            .min(leaves.len());
        let run = leaves.get(first..end)?;
        let proof = proof(leaves, first, run.len())?;
        let hashes = run.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
        proof.verifies(&hashes, &root).then(|| TenancyProof { leaves: run.to_vec(), proof })
    }

    /// Opens the retained fold against a signed single-log root.
    pub fn single_log_tenancy_proof(
        home: &HeadState, version: Version, frame: &certificate::SealedFrame, selection: &Selection,
        family: rtdb_value::place::FamilyId,
    ) -> Result<Option<TenancyProof>> {
        let leaves = home.meta.tenancy_leaves_at(version)?;
        let root = tree_of(&leaves);
        let commitment = frame.opening.header.tenancy();
        if root.size == 0 && commitment.is_none() {
            return Ok(None);
        }
        let commitment = commitment.ok_or_else(|| required(version))?;
        if commitment.tree != root || commitment.incarnation_marker.0 != home.meta.incarnation_at(version.0) {
            return Err(required(version));
        }
        tenancy_proof(&leaves, commitment.tree, &selection.windows, family)
            .map(Some).ok_or_else(|| required(version))
    }

    pub(super) fn owner_opening(
        state: &MarkFoldState, judge: &MarkOpening, current: OwnerRow, frame: certificate::SealedFrame,
    ) -> Option<SealedOwner> {
        let opened = frame.open().ok()?;
        if current.shard == 0 {
            return Some(SealedOwner { frame, row_at_u: None, segment: None, tenure: None });
        }
        let FrameStream::Shard { shard, epoch, home_epoch } = opened.header.coordinates().stream else { return None };
        if shard.get() != current.shard { return None; }
        let row_at_u = if current.database == [0; 16] || opened.version < current.epoch_from {
            let (at, trail) = trail_at(state, judge, Version(opened.version), None)?;
            Some(RowAtU { trail, row: row(at, shard.get())? })
        } else {
            None
        };
        let segments = &judge.segments;
        let index = segments.partition_point(|entry| entry.key() <= (shard.get(), epoch, opened.at)).checked_sub(1)?;
        let end = (index + 2).min(segments.len());
        let segment = SegmentProof { entries: segments[index..end].to_vec(), proof: proof(segments, index, end - index)? };
        let tenures = &judge.tenures;
        let index = tenures.iter().position(|row| row.admits(home_epoch, opened.version))?;
        let tenure = TenureProof { row: tenures[index], proof: proof(tenures, index, 1)? };
        Some(SealedOwner { frame, row_at_u, segment: Some(segment), tenure: Some(tenure) })
    }
}

impl crate::ShardReads {
    /// Certifies an admitted cut with the same verifier the wire reader uses.
    pub async fn authenticated_cut(
        &self, database: Uuid, version: Version, selection: &Selection, kind: &ReadKind, incarnation_lsn: Lsn,
    ) -> Result<Certificate> {
        let logs = self.certificate_logs.as_deref().ok_or_else(|| required(version))?;
        // A newly durable Mark can already be visible in the home writer's published state.
        let home = self.readers.get(&ShardId::HOME).and_then(|reader| reader.head());
        let placement = home.as_ref().map(|head| head.meta.shard_placement())
            .filter(|placement| placement.mark_w() > self.placement.mark_w());
        build(logs, database, placement.unwrap_or(&self.placement), home.as_ref(),
            version, selection, kind, incarnation_lsn).await
    }

    /// Proves the completed cell window of a strict scan at the scan's pinned cut.
    pub async fn authenticated_scan_page(
        &self, database: Uuid, version: Version, requested: &Selection, completed: CellRange,
        covered_from: u64, incarnation_lsn: Lsn,
    ) -> Result<Certificate> {
        let selection = certificate::scan_page_selection(requested, completed, covered_from)
            .map_err(certificate::Invalid::anomaly)?;
        let kind = ReadKind::ScanPage { covered_from };
        self.authenticated_cut(database, version, &selection, &kind, incarnation_lsn).await
    }

}

impl crate::ShardReads {
    /// The full owner and segment openings beneath the same Mark as a zero-query head reply.
    pub fn ack_roster(&self, fold: &rtdb_history::mark_fold::MarkFold) -> Result<certificate::AckRoster> {
        let placement = self.readers.get(&ShardId::HOME).and_then(|reader| reader.head())
            .map(|head| head.meta.shard_placement().clone());
        let missing = || required(Version(fold.w));
        let (state, judge) = placement.iter().chain(std::iter::once(&self.placement))
            .map(ShardPlacement::mark_fold_state)
            .find_map(|state| state.judge().filter(|judge| &judge.fold == fold).map(|judge| (state, judge)))
            .ok_or_else(missing)?;
        let size = usize::try_from(fold.trail.size()).map_err(|_| missing())?;
        let (&first, _) = state.trail().iter().next().ok_or_else(missing)?;
        let leaves: Vec<_> = state.trail().range(first..size as u64).map(|(_, step)| *step).collect();
        let historical = (first..size as u64).map(|index| state.trail_opening(index).map(|step| step.owners().copied().collect()))
            .collect::<Option<Vec<_>>>().ok_or_else(missing)?;
        let proof = RangeProof::prove(state.trail_hashes().get(..size).ok_or_else(missing)?, first, leaves.len() as u64)
            .ok_or_else(missing)?;
        Ok(certificate::AckRoster {
            owners: judge.owners().copied().collect(), segments: judge.segments.to_vec(), tenures: judge.tenures.to_vec(),
            trail: TrailProof { leaves, proof }, historical,
        })
    }

    /// Finds the original committed frame in its owner's log or Exact archive.
    pub(crate) async fn exact_applied_frame(
        &self, database: Uuid, receipt: &rtdb_tx::transact::Receipt,
    ) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        let version = receipt.basis.position();
        let unavailable = || required(Version(version));
        let logs = self.certificate_logs.as_deref().ok_or_else(unavailable)?;
        let at = if receipt.xact_opening.is_some() {
            version.checked_add(1).ok_or_else(unavailable)?
        } else {
            version
        };
        let state = self.placement.mark_fold_state();
        let (&index, _) = state.trail().iter().rfind(|(_, step)| step.version <= at).ok_or_else(unavailable)?;
        let rows = state.trail_opening(index).ok_or_else(unavailable)?.owners();
        let mut fault = None;
        for row in rows {
            if receipt.xact_opening.as_ref().is_some_and(|opening| opening.coordinator != row.shard) { continue; }
            let owner = if row.shard == 0 { database } else { Uuid::from_bytes(row.database) };
            let frame = match logs.certificate_frame(owner, ShardId(row.shard), Version(at), Version(at), None).await {
                Ok(Some(frame)) => frame,
                Ok(None) => continue,
                Err(error) => {
                    fault = Some(error);
                    continue;
                }
            };
            let opened = frame.open().map_err(certificate::Invalid::anomaly)?;
            let commits = match &receipt.xact_opening {
                Some(opening) => opening.opens(&opened, version),
                None => matches!(&opened.header, rtdb_history::frame_header::FrameHeader::Continuing(header)
                    if header.control().is_none() && header.system_time() == Some(receipt.system_time) && opened.version == version),
            };
            if commits {
                return Ok(Some(rtdb_log::sealed_frame::SealedFrame {
                    witness: rtdb_log::writer_seal::WriterSeal { genesis: frame.genesis, seal: Some(frame.seal) },
                    frame: rtdb_log::sealed_frame::FrameProof { opening: frame.opening, path: frame.path },
                }));
            }
        }
        match fault { Some(error) => Err(error), None => Ok(None) }
    }
}

/// Authenticates the full placement of a retained lifecycle cut without appending to its home.
pub async fn authenticate_retained_cut(
    logs: &dyn CertificateFrames, database: Uuid, placement: &ShardPlacement, version: Version,
) -> Result<Option<Box<Certificate>>> {
    let state = placement.mark_fold_state();
    let first = state.placed_from();
    if first == 0 || version.0 < first { return Ok(None); }
    let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
    build(logs, database, placement, None, version, &selection, &ReadKind::Coverage, state.incarnation().marker_position())
        .await.map(Box::new).map(Some)
}

/// A certified archive cut before a handoff, or the dedicated page at the boundary.
pub enum ArchiveOwnerCut {
    Page { certificate: ArchiveOwnerCertificate, owner: certificate::VerifiedOwnerPage },
    Boundary(Certificate),
    TenancyBoundary(Certificate),
}

pub enum ArchiveOwnerCertificate {
    SingleLog { version: u64, frame: Box<certificate::SealedFrame>, witness: Option<certificate::SingleLogTimeWitness> },
    Placed { certificate: Box<Certificate>, witness: Option<certificate::TimeWitness> },
}

impl ArchiveOwnerCertificate {
    pub fn version(&self) -> u64 {
        match self {
            Self::SingleLog { version, .. } => *version,
            Self::Placed { certificate, .. } => certificate.version,
        }
    }

    pub fn owner_database(&self, owner: ShardId) -> Option<Uuid> {
        match self {
            Self::SingleLog { frame, .. } if owner == ShardId::HOME => Some(Uuid::from_u128(frame.genesis.db.db.0)),
            Self::SingleLog { .. } => None,
            Self::Placed { certificate, .. } if owner == ShardId::HOME => {
                Some(Uuid::from_u128(certificate.judge.frame.genesis.db.db.0))
            }
            Self::Placed { certificate, .. } => certificate.owners.iter().find(|row| row.at_v.row.shard == owner.0)
                .map(|row| Uuid::from_bytes(row.at_v.row.database)),
        }
    }
}

impl crate::LogShardDatabases {
    /// Plans and proves a page using a durable Home head and retained owner seals. This call never takes a writer seat.
    pub async fn certify_archive_owner_page(
        &self, home: &rtdb_fold_persisted::HeadState, applied: Version, after: Version, through: Version, selection: &Selection, owner_hint: Option<ShardId>,
        tenancy: Option<OwnerTenancy>, partial: bool,
    ) -> Result<ArchiveOwnerCut> {
        let missing = || required(through);
        let [window] = selection.windows.as_slice() else { return Err(missing()) };
        let [oid] = selection.tables.as_slice() else { return Err(missing()) };
        let database = Uuid::from_bytes(home.cut().basis.database_id());
        let placement = home.meta.shard_placement();
        let state = placement.mark_fold_state();
        let placed_from = state.placed_from();
        if let Some(limit) = single_log_page_limit(after, through, home.cut().basis.version(), placed_from, partial) {
            let owner = single_log_scope_owner(window, owner_hint)?;
            let top = through.min(applied);
            let marker = Version(home.meta.index().last_restore_marker().unwrap_or(0));
            let idle = if placed_from == 0 && !partial && after >= limit && top > after {
                let checkpoint = self.idle_time_checkpoint(database).await?;
                self.latest_owner_certificate_frame(database, owner, top, Some(limit.max(after).max(marker)), state.undone(), checkpoint)
                    .await?.filter(|frame| frame.opening.header.idle_witness().zip(home.meta.witnessed_lo())
                        .is_some_and(|(sealed, folded)| sealed <= folded))
            } else {
                None
            };
            let (cut, frame) = match idle {
                Some(frame) => (Version(frame.open().map_err(certificate::Invalid::anomaly)?.version), frame),
                None => {
                    let (cut, _) = plan_owner_page(after, limit, None, partial).ok_or_else(missing)?;
                    let frame = CertificateFrames::certificate_frame(self, database, owner, cut, cut, None).await?.ok_or_else(missing)?;
                    (cut, frame)
                }
            };
            home.check_not_undone(cut.0)?;
            let witness = if frame.opening.header.system_time().is_some() {
                Some(certificate::SingleLogTimeWitness::Judge)
            } else {
                let checkpoint = self.idle_time_checkpoint(database).await?;
                let header = &frame.opening.header;
                let marker = home.meta.index().last_restore_marker().filter(|marker| *marker <= cut.0).unwrap_or(0);
                let covered = checkpoint.zip(header.coordinates().lsn(cut)).is_some_and(|(checkpoint, at)| at <= checkpoint);
                let folded = header.idle_witness().zip(home.meta.witnessed_lo()).is_some_and(|(sealed, folded)| sealed <= folded);
                if folded && cut.0 > marker && covered {
                    Some(certificate::SingleLogTimeWitness::Judge)
                } else {
                    self.latest_owner_certificate_frame(database, owner, cut, Some(Version(marker)), state.undone(), checkpoint).await?
                        .map(|frame| certificate::SingleLogTimeWitness::OwnerFrame(Box::new(frame)))
                }
            };
            let kind = ReadKind::OwnerPage { after: after.0, owner: owner.0, witness: witness.clone(), tenancy };
            let mut client = ClientState::default();
            let log = self.own.database_log(database).await?.ok_or_else(missing)?;
            let verified = certificate::verify_single_log_owner_cut(&frame, None, database.into_bytes(), cut.0, selection, &kind,
                &mut client, Some(log.verifier.as_ref()))
                .map_err(certificate::Invalid::anomaly)?;
            let owner = verified.owner_page.ok_or_else(missing)?;
            let certificate = ArchiveOwnerCertificate::SingleLog { version: cut.0, frame: Box::new(frame), witness };
            return Ok(ArchiveOwnerCut::Page { certificate, owner });
        }
        let judge = state.judge().ok_or_else(missing)?;
        let top = Version(judge.fold.w);
        if after.0.checked_add(1) == Some(placed_from) {
            single_log_scope_owner(window, owner_hint)?;
            if tenancy.is_some() { return Err(certificate::Invalid::Tenancy.anomaly()); }
            let at = Version(placed_from);
            if through.min(top) < at { return Err(missing()); }
            home.check_not_undone(after.0)?;
            let kind = ReadKind::FeedBoundary { after: after.0 };
            let proof = build(self, database, placement, Some(home), at, selection, &kind,
                judge.fold.incarnation.marker_position()).await?;
            return Ok(ArchiveOwnerCut::Boundary(proof));
        }
        let next = next_owner_boundary(state.trail().range(..judge.fold.trail.size()).map(|(_, leaf)| leaf), after, window);
        let limit = through.min(top);
        let (limit, boundary) = if after == top && limit == top {
            (top, false)
        } else {
            plan_owner_page(after, limit, next.map(|leaf| Version(leaf.version)), partial).ok_or_else(missing)?
        };
        let (opening, _) = trail_at(state, judge, after, None).ok_or_else(missing)?;
        if !opening.tables.iter().any(|table| table.oid == *oid) { return Err(missing()); }
        let owner = archive_scope_owner(&opening.placement, window, owner_hint)?;
        if let Some(expected) = tenancy {
            let table = home.catalog().table_catalog().table_of(*oid).ok_or_else(missing)?;
            let basis = rtdb_value::coord::Cut::new(database.into_bytes(), after.0);
            if home.meta.index().tenancy_namespace(table, basis).is_none() {
                return Err(certificate::Invalid::Tenancy.anomaly());
            }
            let marker = judge.fold.incarnation.marker_version;
            if !home.meta.tenancy_leaves_at(after)?.iter().any(|leaf| {
                leaf.family == expected.family && leaf.cells.covers(window)
                    && leaf.participant == expected.participant && leaf.tenure == expected.tenure
                    && leaf.seated_database == database.into_bytes() && leaf.seated_marker == marker
            }) {
                return Err(certificate::Invalid::Tenancy.anomaly());
            }
        }
        let incarnation = judge.fold.incarnation.marker_position();
        if boundary {
            if next.is_some_and(|leaf| matches!(leaf.kind, TrailKind::Tenancy { .. })) {
                let kind = ReadKind::TenancyBoundary { after: after.0 };
                let proof = build(self, database, placement, Some(home), limit, selection, &kind, incarnation).await?;
                return Ok(ArchiveOwnerCut::TenancyBoundary(proof));
            }
            let kind = ReadKind::FeedBoundary { after: after.0 };
            let proof = build(self, database, placement, Some(home), limit, selection, &kind, incarnation).await?;
            return Ok(ArchiveOwnerCut::Boundary(proof));
        }
        let at_v = row(opening, owner.0).ok_or_else(missing)?;
        let at_j = judge_row(judge, owner.0).ok_or_else(missing)?;
        let owner_database = if owner == ShardId::HOME { database } else { Uuid::from_bytes(at_v.row.database) };
        let newest = self.latest_owner_certificate_frame(owner_database, owner, top, None, &[], None).await?.ok_or_else(missing)?;
        let sealed = rtdb_shard_proof::admit_for_decision(&newest)?.version();
        let idle = at_j.row.last_grant <= sealed.0;
        let cut = if idle { limit } else { limit.min(sealed) };
        if cut < after { return Err(missing()); }
        let no_time = ReadKind::PlacedOwnerPage { after: after.0, owner: owner.0, witness: None, tenancy };
        let proof = build(self, database, placement, Some(home), cut, selection, &no_time, incarnation).await?;
        let witness = if cut == top && idle && rtdb_shard_proof::admit_for_decision(&proof.judge.frame)?.time().is_some() {
            Some(certificate::TimeWitness::Judge)
        } else if cut == after && !partial {
            return Err(missing());
        } else {
            match self.latest_owner_certificate_frame(owner_database, owner, cut, Some(Version(judge.fold.incarnation.marker_version)), &judge.undone, None).await? {
                Some(frame) => Some(certificate::TimeWitness::OwnerFrame(Box::new(owner_opening(state, judge, at_j.row, frame).ok_or_else(missing)?))),
                None => None,
            }
        };
        let kind = ReadKind::PlacedOwnerPage { after: after.0, owner: owner.0, witness: witness.clone(), tenancy };
        let mut client = ClientState { incarnation_lsn: incarnation, ..ClientState::default() };
        let verified = certificate::verify(&proof, database.into_bytes(), cut.0, selection, &kind, &mut client)
            .map_err(certificate::Invalid::anomaly)?;
        let owner = verified.owner_page.ok_or_else(missing)?;
        let certificate = ArchiveOwnerCertificate::Placed { certificate: Box::new(proof), witness };
        Ok(ArchiveOwnerCut::Page { certificate, owner })
    }

    /// Authenticates a merged sealed feed page from the retained Home Mark and owner seals.
    pub async fn certify_archive_feed(
        &self, home: &HeadState, version: Version, selection: &Selection, kind: &ReadKind,
    ) -> Result<Certificate> {
        let database = Uuid::from_bytes(home.cut().basis.database_id());
        let placement = home.meta.shard_placement();
        let incarnation = placement.mark_fold_state().incarnation().marker_position();
        build(self, database, placement, Some(home), version, selection, kind, incarnation).await
    }

    /// Resolves the stream selected at the cursor from Home's durable placement opening.
    /// The stream must still belong to the same logical database.
    pub fn live_owner_stream(
        &self, home: &HeadState, after: Version, window: &CellRange,
    ) -> Result<(ShardId, Uuid)> {
        let missing = || required(after);
        let placement = home.meta.shard_placement();
        let state = placement.mark_fold_state();
        let placed_from = state.placed_from();
        if placed_from == 0 || after.0 < placed_from {
            return Ok((single_log_scope_owner(window, None)?, Uuid::from_bytes(home.cut().basis.database_id())));
        }
        let judge = state.judge().ok_or_else(missing)?;
        let (opening, _) = trail_at(state, judge, after, None).ok_or_else(missing)?;
        let owner = archive_scope_owner(&opening.placement, window, None)?;
        let database = Uuid::from_bytes(row(opening, owner.0).ok_or_else(missing)?.row.database);
        if owner == ShardId::HOME {
            if database != Uuid::from_bytes(home.cut().basis.database_id()) { return Err(missing()); }
        } else if !placement.stream_of(owner).is_some_and(|stream| stream.database() == database) {
            return Err(missing());
        }
        Ok((owner, database))
    }

    /// Opens the rows of the certified stream from its durable root and retained tail.
    /// After a merge, Home's listed root may carry that stream's retained history.
    pub async fn archive_owner_head(
        &self, opener: &rtdb_writer::DatabaseOpener, home: &HeadState, cut: &ArchiveOwnerCertificate, owner: ShardId,
    ) -> Result<HeadState> {
        let database = cut.owner_database(owner).ok_or_else(|| required(Version(cut.version())))?;
        if owner == ShardId::HOME {
            return Ok(home.clone());
        }
        let placement = home.meta.shard_placement();
        if placement.merged_stream(database).is_some_and(|merge| {
            cut.version() < merge.place() && (merge.ended().is_some() || home.catalog().merge_composed(Version(merge.place())))
        }) {
            return Ok(home.clone());
        }
        self.fold_feed_owner(opener, home, owner, database).await
    }

    /// Folds the authorized owner's independent stream through its durable tip.
    pub async fn fold_feed_owner(
        &self, opener: &rtdb_writer::DatabaseOpener, home: &HeadState, owner: ShardId, database: Uuid,
    ) -> Result<HeadState> {
        use crate::multi::remote::{peers::fold_participant, topology::ReadTail};

        if owner == ShardId::HOME && database == Uuid::from_bytes(home.cut().basis.database_id()) {
            return Ok(home.clone());
        }
        let needed = || required(home.cut().basis.version());
        let stream = home.meta.shard_placement().stream_of(owner)
            .filter(|stream| stream.database() == database).ok_or_else(needed)?;
        let listed = home.catalog().shard_roots().iter().find(|root| root.shard == owner).ok_or_else(needed)?;
        let home_tail = ReadTail(self.home_reader().await?);
        let owner_log = self.reader(stream.database()).await?;
        let (head, _, _) = fold_participant(
            home, &home_tail, owner_log.as_ref(), owner, listed, Version(u64::MAX), &opener.settings().memory, &opener.buffers(),
        ).await?;
        Ok(head)
    }

    /// The latest retained timed frame of the scope owner, for the server-trusted through cursor.
    pub async fn archive_owner_cursor_time(
        &self, home: &HeadState, cut: &Certificate, owner: ShardId, through: Version,
    ) -> Result<Option<rtdb_value::timestamp::Timestamp>> {
        let row = cut.owners.iter().find(|proof| proof.at_v.row.shard == owner.0)
            .ok_or_else(|| required(through))?;
        let database = if owner == ShardId::HOME {
            Uuid::from_bytes(home.cut().basis.database_id())
        } else {
            Uuid::from_bytes(row.at_v.row.database)
        };
        let marker = Version(cut.judge.fold.incarnation.marker_version);
        Ok(self.latest_owner_certificate_frame(database, owner, through, Some(marker), &cut.undone, None).await?
            .and_then(|frame| frame.opening.header.system_time()))
    }

}

// The archive shells bind the plan and the frames it requests in this source file.
mod archive_plan {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_history::{certificate, mark_fold::{PlacementLeaf, TrailLeaf}};
    use rtdb_value::{cell::CellRange, coord::Version, error::{Anomaly, Result}};

    pub(super) fn next_owner_boundary<'a>(
        trail: impl Iterator<Item = &'a TrailLeaf>, after: Version, window: &CellRange,
    ) -> Option<&'a TrailLeaf> {
        trail.filter(|leaf| leaf.version > after.0)
            .find(|leaf| certificate::affects_selection(leaf, std::slice::from_ref(window)))
    }

    pub(super) fn archive_scope_owner(placement: &[PlacementLeaf], window: &CellRange, hint: Option<ShardId>) -> Result<ShardId> {
        let moved = || Anomaly::from_code(crate::errors::SHARD_MOVED, "The archive scope does not have one matching owner");
        let mut owners = placement.iter().filter(|leaf| {
            (CellRange { start: leaf.start, end: leaf.end }).overlaps(window)
        }).map(|leaf| ShardId(leaf.shard));
        let owner = owners.next().ok_or_else(moved)?;
        if owners.any(|other| other != owner) || hint.is_some_and(|hint| hint != owner) {
            return Err(moved());
        }
        Ok(owner)
    }

    pub(super) fn single_log_scope_owner(window: &CellRange, hint: Option<ShardId>) -> Result<ShardId> {
        archive_scope_owner(&[certificate::SINGLE_LOG_TILE], window, hint)
    }

    pub(super) fn single_log_page_limit(after: Version, through: Version, durable: Version, placed_from: u64, partial: bool) -> Option<Version> {
        if placed_from == 0 {
            return Some(through.min(durable));
        }
        if after.0.saturating_add(1) < placed_from || (partial && after.0 < placed_from) {
            return Some(through.min(durable).min(Version(placed_from - 1)));
        }
        None
    }

    pub(super) fn plan_owner_page(after: Version, limit: Version, next: Option<Version>, partial: bool) -> Option<(Version, bool)> {
        // An event cursor still owes the rest of its commit before reporting any later handoff.
        if partial && after <= limit { Some((after, false)) } else { owner_page_end(after, limit, next) }
    }

    pub(super) fn owner_page_end(after: Version, limit: Version, next_leaf: Option<Version>) -> Option<(Version, bool)> {
        if limit <= after { return None; }
        match next_leaf.filter(|leaf| *leaf <= limit) {
            Some(at) if after.0.checked_add(1) == Some(at.0) => Some((at, true)),
            Some(at) => Some((Version(at.0 - 1), false)),
            None => Some((limit, false)),
        }
    }
}

#[cfg(test)]
#[test]
fn first_placement_junction_caps_single_log_owner_pages_before_the_first_place() {
    let limit = |after, through, durable, first, partial| {
        single_log_page_limit(Version(after), Version(through), Version(durable), first, partial)
    };
    assert_eq!(limit(4, 15, 13, 10, false), Some(Version(9)));
    assert_eq!(limit(4, 15, 8, 10, false), Some(Version(8)));
    assert_eq!(limit(4, 7, 13, 10, false), Some(Version(7)));
    assert_eq!(limit(9, 15, 13, 10, false), None);
    assert_eq!(limit(9, 15, 13, 10, true), Some(Version(9)));
    assert_eq!(limit(10, 15, 13, 10, false), None);
    assert_eq!(limit(9, 15, 13, 0, false), Some(Version(13)));
    let window = CellRange { start: 5, end: Some(12) };
    assert_eq!(single_log_scope_owner(&window, Some(ShardId::HOME)).unwrap(), ShardId::HOME);
    assert_eq!(single_log_scope_owner(&window, Some(ShardId(1))).unwrap_err().code, crate::errors::SHARD_MOVED);
}

#[cfg(test)]
#[test]
fn archive_owner_cut_stops_before_a_handoff_and_opens_the_boundary_on_the_next_page() {
    use self::archive_plan::owner_page_end;

    let page = |after, through, leaf| owner_page_end(Version(after), Version(through), leaf);
    assert_eq!(page(53, 65, Some(Version(60))), Some((Version(59), false)));
    assert_eq!(page(59, 65, Some(Version(60))), Some((Version(60), true)));
    assert_eq!(page(60, 65, None), Some((Version(65), false)));
    assert_eq!(page(55, 58, Some(Version(60))), Some((Version(58), false)));
    assert_eq!(page(60, 60, None), None);
}

#[cfg(test)]
#[test]
fn archive_owner_cut_ignores_only_tenancy_edits_outside_the_window() {
    let window = CellRange { start: 20, end: Some(40) };
    use rtdb_history::mark_fold::TrailLeaf;

    let root = rtdb_history::merkle::TreeRoot::empty();
    let leaf = |version, kind| TrailLeaf { version, kind, tenancy: Some(root), placement: root, tables: root, owners: root };
    let trail = [
        leaf(10, TrailKind::Place),
        leaf(30, TrailKind::Tenancy { changed: CellRange { start: 10, end: Some(20) } }),
        leaf(40, TrailKind::Tenancy { changed: CellRange { start: 39, end: Some(40) } }),
        leaf(50, TrailKind::Place),
    ];
    let next = |after| next_owner_boundary(trail.iter(), Version(after), &window).map(|leaf| leaf.version);
    assert_eq!(next(10), Some(40));
    assert_eq!(next(40), Some(50));
    assert_eq!(next(50), None);
}

#[cfg(test)]
#[test]
fn archive_scope_refuses_straddling_or_stale_owner_hints() {
    use rtdb_history::mark_fold::PlacementLeaf;

    let placement = [
        PlacementLeaf { start: 0, end: Some(50), shard: 1 },
        PlacementLeaf { start: 50, end: None, shard: 2 },
    ];
    let giver = CellRange { start: 25, end: Some(50) };
    assert_eq!(archive_scope_owner(&placement, &giver, Some(ShardId(1))).unwrap(), ShardId(1));
    assert_eq!(archive_scope_owner(&placement, &giver, Some(ShardId(2))).unwrap_err().code, crate::errors::SHARD_MOVED);
    assert_eq!(archive_scope_owner(&placement, &CellRange::ALL, None).unwrap_err().code, crate::errors::SHARD_MOVED);
}

/// Builds and verifies the certificate against the exact selection the caller used.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn build(
    databases: &dyn CertificateFrames, database: Uuid, placement: &ShardPlacement, home: Option<&HeadState>, version: Version,
    selection: &Selection, kind: &ReadKind, incarnation_lsn: Lsn,
) -> Result<Certificate> {
    let missing = || required(version);
    let state = placement.mark_fold_state();
    let judge = state.judge().filter(|judge| judge.fold.w >= version.0).ok_or_else(missing)?;
    let w = Version(judge.fold.w);
    // R87 X.36.1: the judge's frame keeps its Control position at or above the cut it certifies; its digest names it.
    let judge_frame = databases.certificate_frame(database, ShardId::HOME, w, Version(u64::MAX), Some(judge.fold.digest())).await?
        .ok_or_else(missing)?;
    let feed_after = match kind {
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. } => Some(Version(*after)),
        _ => None,
    };
    let (opening, at_version) = trail_at(state, judge, version, feed_after).ok_or_else(missing)?;
    let (tables, placement_proof, selected) = selection_at(opening, selection, kind).ok_or_else(missing)?;
    let tenancy = if let Some(family) = kind.tenancy_family() {
        let entry = at_version.leaves.iter().rev().find(|entry| entry.version <= version.0).ok_or_else(missing)?;
        match entry.tenancy.filter(|root| root.size != 0) {
            Some(root) => {
                let leaves = home.ok_or_else(missing)?.meta.tenancy_leaves_at(version)?;
                Some(tenancy_proof(&leaves, root, &selection.windows, family).ok_or_else(missing)?)
            }
            None => None,
        }
    } else {
        None
    };
    // The Place already contributes a fence. Until home adopts, a pre-Place grant can still land.
    // Key this by shard since a succession can move the pending merge to another database.
    let home = home.map(HeadState::catalog);
    let unadopted_givers: BTreeSet<_> = placement.merged_streams()
        .filter(|(_, merge)| merge.ended().is_none() && !home.is_some_and(|home| home.merge_composed(Version(merge.place()))))
        .map(|(_, merge)| merge.shard())
        .collect();
    let mut owners = Vec::new();
    for shard in selected {
        let at_v = row(opening, shard).ok_or_else(missing)?;
        let at_j = judge_row(judge, shard).ok_or_else(missing)?;
        let owed = Version(at_j.row.last_grant.min(version.0));
        let owner_db = if shard == 0 { database } else { Uuid::from_bytes(at_v.row.database) };
        // R87 X.36: a fence the judge's fold reached above its certified cut proves nothing (the verifier's step 4).
        let fenced = shard != 0 && at_j.row.fenced_through != 0 && at_j.row.fenced_through >= owed.0 && at_j.row.fenced_through <= w.0;
        let unadopted = unadopted_givers.contains(&ShardId(shard));
        let incomplete = || Anomaly::from_code(INCOMPLETE, "A pending merge giver has no available sealed frame at or above its owed version")
            .with_context("shard", shard.into()).with_context("version", owed.0.into());
        let exact = if matches!(kind, ReadKind::Exact) {
            databases.certificate_frame(owner_db, ShardId(shard), version, version, None).await
                .map_err(|error| if unadopted { incomplete() } else { error })?
        } else {
            None
        };
        let frame = match exact {
            Some(frame) => Ok(Some(frame)),
            None => databases.certificate_frame(owner_db, ShardId(shard), owed, w, None).await,
        };
        let evidence = match frame {
            Ok(Some(frame)) => OwnerEvidence::Sealed(Box::new(owner_opening(state, judge, at_j.row, frame).ok_or_else(missing)?)),
            Ok(None) | Err(_) if fenced && !unadopted => OwnerEvidence::Fenced,
            Ok(None) | Err(_) if unadopted => return Err(incomplete()),
            Ok(None) => return Err(missing()),
            Err(error) => return Err(error),
        };
        owners.push(OwnerProof { at_v, at_j, evidence });
    }
    let certificate = Certificate {
        version: version.0, judge: HomeProof { frame: judge_frame, fold: judge.fold.clone() },
        at_version, tables, placement: placement_proof, owners, undone: judge.undone.to_vec(), tenancy,
    };
    let mut client = ClientState { incarnation_lsn, ..ClientState::default() };
    certificate::verify(&certificate, database.into_bytes(), version.0, selection, kind, &mut client)
        .map_err(|error| missing().with_context("verification", format!("{error:?}").into()))?;
    Ok(certificate)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use logkeeper_contract::{
        BatchSeal, CellId, DbId, DbRef, DomainId, FeedKey, KeeperId, LOG_FORMAT, Lsn, Member, NodeId, PlainBatch,
        PoolId, Predecessor, SegmentGenesis, Signer, Zone, chain_base, plain_root,
    };
    use rtdb_format::log_record::shard::{AdoptedTail, LastGrant, MarkGrant, PlaceRange, ShardRecord};
    use rtdb_history::{
        certificate::SealedFrame,
        frame_header::{ContinuingHeader, ContinuingTime, ControlCommitment, ControlKind, FrameCoordinates, FrameHeader,
            FrameOpening, FrameStream, HeaderCommitment},
        mark_fold::{FoldLeaf, PlacementLeaf, SegmentEntry, TenancyLeaf, segment_genesis_digest},
    };

    use super::*;

    const HOME: Uuid = Uuid::from_u128(1);
    const GIVER: Uuid = Uuid::from_u128(2);
    const GIVER_SHARD: ShardId = ShardId(1);
    const CUT: Version = Version(15);
    const MERGE: u64 = 20;

    fn sealed(database: Uuid, at: Lsn, version: Version, stream: FrameStream, commitment: Option<HeaderCommitment>) -> SealedFrame {
        let signer = Signer::from_seed(&[1; 32]);
        let db = DbId(database.as_u128());
        let genesis = SegmentGenesis {
            domain: DomainId::new("domain").unwrap(),
            format: LOG_FORMAT,
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(), db },
            feed_key: FeedKey::for_database(db),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("zone-{n}")).unwrap() }).collect(),
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
        };
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates { stream, ..FrameCoordinates::aligned_at(at, version).unwrap() },
                digest: [0; 32], placed: true, commitment, tenancy: None,
            }),
            record_leaf: [0; 32],
        };
        let commit = opening.commitment().unwrap();
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(at.0 - 1), chain, chain, root, at);
        let path = PlainBatch { seal, commits: vec![commit] }.path(at).unwrap();
        SealedFrame { genesis, seal, opening, path }
    }

    fn mark(placement: &ShardPlacement, w: u64, last_grant: LastGrant) -> (ShardPlacement, [u8; 32]) {
        let fold = placement.compose_mark_fold(w, 30, 0, 0, &last_grant, &[], 1, w).unwrap();
        let marked = placement.fold_record(&ShardRecord::Mark {
            w, lease_v: 30, lease_t: 0, lease_r: 0, last_grant, issued: Vec::new(), home_epoch: 1,
            fold, time_floor: None, tenure_from: None,
        }, w).unwrap();
        (marked, fold)
    }

    struct Frames {
        judge: SealedFrame,
        home: SealedFrame,
        giver: Option<SealedFrame>,
    }

    #[async_trait::async_trait]
    impl CertificateFrames for Frames {
        async fn certificate_frame(
            &self, database: Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
        ) -> Result<Option<SealedFrame>> {
            let frame = match (database, shard, judge.is_some()) {
                (HOME, ShardId::HOME, true) => Some(&self.judge),
                (HOME, ShardId::HOME, false) => Some(&self.home),
                (GIVER, GIVER_SHARD, false) => self.giver.as_ref(),
                _ => panic!("Unexpected certificate frame request"),
            };
            Ok(frame.filter(|frame| (from.0..=through.0).contains(&frame.open().unwrap().version)).cloned())
        }
    }

    #[test]
    fn scoped_scan_opens_only_the_placement_leaves_its_page_meets() {
        let spans = (1_u64..=40).map(|index| PlaceRange::of_cells(index * 20, u128::from(index * 20 + 10))).collect();
        let placement = ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: spans, shard: GIVER_SHARD, epoch: 1, seat: None,
        }, 10).unwrap().with_placed_tables(BTreeSet::from([7]), 11);
        let state = placement.mark_fold_state();
        let (&index, leaf) = state.trail().last_key_value().unwrap();
        let opening = state.trail_opening(index).unwrap();
        let window = CellRange { start: 406, end: Some(409) };
        let scoped = Selection { tables: vec![7], windows: vec![window] };
        let (_, proof, owners) = selection_at(opening, &scoped, &ReadKind::ScanPage { covered_from: 406 }).unwrap();
        let proof = proof.unwrap();
        assert_eq!(proof.leaves.len(), 1);
        assert_eq!(owners, BTreeSet::from([0, GIVER_SHARD.0]));
        assert!(leaf.placement.size > 40);
        assert!(proof.proof.verifies(&[proof.leaves[0].leaf()], &leaf.placement));
    }

    #[test]
    fn tenancy_certificate_opens_vacant_neighbours_and_rejects_another_edition() {
        use rtdb_history::mark_fold::tree_of;

        let cell = |start, end| CellRange { start, end: Some(end) };
        let family = rtdb_value::place::FamilyId([1; 32]);
        let leaf = |start, end, tenure| TenancyLeaf {
            family,
            cells: cell(start, end), participant: [1; 32], tenure, decision: [2; 32],
            seated_database: [3; 16], seated_marker: 0, claims_required: true,
        };
        let leaves = [leaf(0, 10, 4), leaf(20, 40, 4), leaf(50, 60, 4), leaf(70, 90, 4)];
        let root = tree_of(&leaves);
        let vacant = tenancy_proof(&leaves, root, &[cell(43, 45)], family).unwrap();
        assert_eq!(vacant.proof.first, 1);
        assert_eq!(vacant.leaves, leaves[1..3]);
        let clipped = tenancy_proof(&leaves, root, &[cell(54, 57)], family).unwrap();
        assert!(clipped.leaves.contains(&leaves[2]));
        let mut changed = leaves;
        changed[2].tenure = 5;
        assert!(tenancy_proof(&changed, root, &[cell(54, 57)], family).is_none());
    }

    #[tokio::test]
    async fn a_retained_cut_requires_the_givers_sealed_frame_between_place_and_adopted() {
        let place = |shard, epoch, seat| ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [5, 0, 0, 0], end: Some([6, 0, 0, 0]) }], shard, epoch, seat,
        };
        let placement = ShardPlacement::default().with_home_database(HOME.into_bytes())
            .fold_record(&ShardRecord::Stream { shard: GIVER_SHARD, database: GIVER }, 5).unwrap();
        let (placement, _) = mark(&placement, 8, LastGrant::Full(Vec::new()));
        let giver = sealed(GIVER, Lsn(3), CUT, FrameStream::Shard { shard: NonZeroU32::MIN, epoch: 1, home_epoch: 1 }, None);
        let placement = placement.fold_record(&place(GIVER_SHARD, 1, Some("giver".to_owned())), 10).unwrap()
            .with_segment(SegmentEntry {
                shard: GIVER_SHARD.0, epoch: 1, base_lsn: giver.genesis.base.0,
                segment: giver.genesis.id().0.to_be_bytes(), genesis_digest: segment_genesis_digest(&giver.genesis.bytes()),
            })
            .fold_record(&place(ShardId::HOME, 1, None), MERGE).unwrap();
        let (placement, fold) = mark(&placement, 21, LastGrant::Full(vec![
            MarkGrant { shard: ShardId::HOME, version: 12, owed: None },
            MarkGrant { shard: GIVER_SHARD, version: CUT.0, owed: None },
        ]));
        let mut frames = Frames {
            judge: sealed(HOME, Lsn(21), Version(21), FrameStream::Home, Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold }))),
            home: sealed(HOME, Lsn(12), Version(12), FrameStream::Home, None),
            giver: None,
        };
        let refused = authenticate_retained_cut(&frames, HOME, &placement, CUT).await.unwrap_err();
        assert_eq!(refused.code, INCOMPLETE);

        frames.giver = Some(giver);
        let proof = authenticate_retained_cut(&frames, HOME, &placement, CUT).await.unwrap().unwrap();
        let owner = proof.owners.iter().find(|owner| owner.at_v.row.shard == GIVER_SHARD.0).unwrap();
        let OwnerEvidence::Sealed(sealed) = &owner.evidence else { panic!("The giver must supply its sealed frame") };
        assert_eq!(sealed.frame.open().unwrap().version, CUT.0);

        let placement = placement.fold_record(&ShardRecord::Adopted {
            place: MERGE, from: GIVER_SHARD, root: Some([1; 32]), giver_cover: None, tail: AdoptedTail::Copied(Vec::new()),
        }, 22).unwrap().fold_record(&ShardRecord::Stream { shard: GIVER_SHARD, database: Uuid::nil() }, 23).unwrap();
        frames.giver = None;
        let proof = authenticate_retained_cut(&frames, HOME, &placement, CUT).await.unwrap().unwrap();
        let owner = proof.owners.iter().find(|owner| owner.at_v.row.shard == GIVER_SHARD.0).unwrap();
        assert_eq!(owner.evidence, OwnerEvidence::Fenced);

        // Unrun fixture shares the sealed Mark over the giver's cut and the later merge.
        let cell = rtdb_value::cell::Cell::At(u64::from_be_bytes([5, 0, 0, 0, 0, 0, 0, 4]));
        let window = CellRange { start: 5 << 56, end: Some((5 << 56) + 32) };
        let historical = super::super::keyed::proven_trail(&placement, &proof, &[window], Version(MERGE)).unwrap();
        let owner = super::super::keyed::owner_at;
        assert_eq!(owner(&historical, cell, CUT), Some(GIVER_SHARD));
        assert_eq!(owner(&historical, cell, Version(MERGE)), Some(ShardId::HOME));
        assert_eq!(owner(&historical, rtdb_value::cell::Cell::At(window.start - 1), CUT), None);
    }

    #[tokio::test]
    async fn a_family_member_page_keeps_its_old_owners_and_checks_each_delegation() {
        use std::sync::Mutex;

        use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
        use rtdb_typed::{erase::binding::SubjectScan, filter::Keyset, model::Value};
        use rtdb_value::{coord::{Cut, SpaceId}, error::{ForbiddenKind, Kind}, labels::ProtectedRowUnreadable};

        use crate::{ArchiveOwnerCertificate, FamilyMemberOwnerPage, FamilyMemberOwnerRead, FamilyMemberPage, read_placed_family_member};

        // The stub stands in for CU0 MR's receiving checks and returns the certified route it would read.
        type Route = (ShardId, Uuid, CellRange);
        struct MemberRead {
            denied: Option<ShardId>,
            admitted: Mutex<Vec<ShardId>>,
        }

        #[async_trait::async_trait]
        impl FamilyMemberOwnerRead for MemberRead {
            type Delegation = Cut;
            type Admission = ShardId;
            type Page = Route;

            async fn admit_owner(&self, delegated: &Cut, page: &FamilyMemberOwnerPage<'_>) -> Result<ShardId> {
                self.admitted.lock().unwrap().push(page.owner);
                if self.denied == Some(page.owner) || delegated != &page.ceiling {
                    return Err(ProtectedRowUnreadable.into());
                }
                Ok(page.owner)
            }

            async fn read_owner(&self, admitted: ShardId, page: &FamilyMemberOwnerPage<'_>) -> Result<Route> {
                assert_eq!(admitted, page.owner);
                assert_eq!(page.ceiling.version(), CUT);
                let rtdb_typed::query::Shape::Rows { after: Some(after), .. } = &page.query.shape else {
                    panic!("The logical keyset must reach every owner")
                };
                assert_eq!(after.0[0], Value::Int64(8));
                let ArchiveOwnerCertificate::Placed { certificate: proof, .. } = page.certificate else { panic!("Expected a placed proof") };
                let selection = Selection { tables: vec![page.table], windows: vec![page.window] };
                let kind = ReadKind::PlacedOwnerPage { after: CUT.0, owner: page.owner.0, witness: None, tenancy: None };
                let mut client = ClientState::default();
                let verified = certificate::verify(proof, HOME.into_bytes(), CUT.0, &selection, &kind, &mut client).unwrap();
                assert_eq!(verified.owner_page.unwrap().owner, page.owner.0);
                Ok((page.owner, page.owner_database, page.window))
            }
        }

        let place = |shard, seat| ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [5, 0, 0, 0], end: Some([6, 0, 0, 0]) }], shard, epoch: 1, seat,
        };
        let placement = ShardPlacement::default().with_home_database(HOME.into_bytes())
            .fold_record(&ShardRecord::Stream { shard: GIVER_SHARD, database: GIVER }, 5).unwrap();
        let (placement, _) = mark(&placement, 8, LastGrant::Full(Vec::new()));
        let giver = sealed(GIVER, Lsn(3), CUT, FrameStream::Shard { shard: NonZeroU32::MIN, epoch: 1, home_epoch: 1 }, None);
        let placement = placement.fold_record(&place(GIVER_SHARD, Some("giver".to_owned())), 10).unwrap()
            .with_segment(SegmentEntry {
                shard: GIVER_SHARD.0, epoch: 1, base_lsn: giver.genesis.base.0,
                segment: giver.genesis.id().0.to_be_bytes(), genesis_digest: segment_genesis_digest(&giver.genesis.bytes()),
            })
            .with_placed_tables(BTreeSet::from([7]), 11)
            .fold_record(&place(ShardId::HOME, None), MERGE).unwrap();
        let (placement, fold) = mark(&placement, 21, LastGrant::Full(vec![
            MarkGrant { shard: ShardId::HOME, version: 12, owed: None },
            MarkGrant { shard: GIVER_SHARD, version: CUT.0, owed: None },
        ]));
        let mut frames = Frames {
            judge: sealed(HOME, Lsn(21), Version(21), FrameStream::Home, Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold }))),
            home: sealed(HOME, Lsn(12), Version(12), FrameStream::Home, None),
            giver: Some(giver),
        };
        let home = HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis(HOME.into_bytes()).with_shard_placement(placement),
            &rtdb_unit_store::memory::writer(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let boundary = 5 << 56;
        let window = |start, end| CellRange { start, end: Some(end) };
        let selection = Selection { tables: vec![7], windows: vec![window(boundary - 4, boundary + 20)] };
        let query = SubjectScan::new(BTreeSet::from([vec![5]]), BTreeSet::new(), [4; 32], CUT).unwrap()
            .page(10, Some(Keyset(vec![Value::Int64(8), Value::Binary(vec![1]), Value::Id(vec![4])])));
        let ceiling = Cut::new(HOME.into_bytes(), CUT.0);
        let request = |part| FamilyMemberPage { ceiling, selection: &selection, query: &query, delegation: &ceiling, part };
        let allowed = MemberRead { denied: None, admitted: Mutex::default() };
        assert_eq!(read_placed_family_member(&frames, &home, request(0), &allowed).await.unwrap(),
            ((ShardId::HOME, HOME, window(boundary - 4, boundary)), true));
        assert_eq!(read_placed_family_member(&frames, &home, request(1), &allowed).await.unwrap(),
            ((GIVER_SHARD, GIVER, window(boundary, boundary + 20)), false));
        assert_eq!(*allowed.admitted.lock().unwrap(), [ShardId::HOME, GIVER_SHARD]);

        let denied = MemberRead { denied: Some(GIVER_SHARD), admitted: Mutex::default() };
        let error = read_placed_family_member(&frames, &home, request(1), &denied).await.unwrap_err();
        assert!(error.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable)));
        assert_eq!(*denied.admitted.lock().unwrap(), [GIVER_SHARD]);

        frames.giver = None;
        let missing = MemberRead { denied: None, admitted: Mutex::default() };
        let error = read_placed_family_member(&frames, &home, request(1), &missing).await.unwrap_err();
        assert_eq!(error.code, INCOMPLETE);
        assert!(missing.admitted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn family_member_points_follow_the_two_owners_of_one_split_place() {
        use std::sync::Mutex;

        use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
        use rtdb_value::{coord::{Cut, SpaceId}, error::{ForbiddenKind, Kind}, labels::ProtectedRowUnreadable};

        use crate::{FamilyMemberOwnerPoint, FamilyMemberOwnerPointRead, FamilyMemberPoint,
            FamilyMemberPoints, read_placed_family_member_points};

        type Route = (ShardId, Uuid, Vec<u8>);
        struct Receiver {
            reads: Mutex<Vec<ShardId>>,
        }

        #[async_trait::async_trait]
        impl FamilyMemberOwnerPointRead for Receiver {
            type Delegation = Option<ShardId>;
            type Admission = ShardId;
            type Value = Route;

            async fn admit_point(&self, denied: &Option<ShardId>, point: &FamilyMemberOwnerPoint<'_>) -> Result<ShardId> {
                if *denied == Some(point.owner) {
                    return Err(ProtectedRowUnreadable.into());
                }
                Ok(point.owner)
            }

            async fn read_point(&self, admitted: ShardId, point: &FamilyMemberOwnerPoint<'_>) -> Result<Route> {
                assert_eq!(admitted, point.owner);
                assert_eq!(point.ceiling, Cut::new(HOME.into_bytes(), CUT.0));
                assert_eq!(point.certificate.owner_database(admitted), Some(point.owner_database));
                let ArchiveOwnerCertificate::Placed { certificate: proof, .. } = point.certificate else { panic!("Expected placed proof") };
                let selected = Selection { tables: vec![point.table], windows: vec![point.point.window()] };
                let kind = ReadKind::PlacedOwnerPage { after: CUT.0, owner: admitted.0, witness: None, tenancy: None };
                let verified = certificate::verify(proof, HOME.into_bytes(), CUT.0, &selected, &kind, &mut ClientState::default()).unwrap();
                assert_eq!(verified.owner_windows, [PlacementLeaf {
                    start: point.point.cell, end: point.point.cell.checked_add(1), shard: admitted.0,
                }]);
                self.reads.lock().unwrap().push(admitted);
                Ok((admitted, point.owner_database, point.point.key.clone()))
            }
        }

        let first = 5_u64 << 56;
        let middle = first + (1 << 31);
        let placement = ShardPlacement::default().with_home_database(HOME.into_bytes())
            .fold_record(&ShardRecord::Stream { shard: GIVER_SHARD, database: GIVER }, 5).unwrap();
        let (placement, _) = mark(&placement, 8, LastGrant::Full(Vec::new()));
        let giver = sealed(GIVER, Lsn(3), CUT, FrameStream::Shard { shard: NonZeroU32::MIN, epoch: 1, home_epoch: 1 }, None);
        let placement = placement.fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::of_cells(middle, u128::from(first + (1 << 32)))],
            shard: GIVER_SHARD, epoch: 1, seat: Some("giver".to_owned()),
        }, 10).unwrap().with_segment(SegmentEntry {
            shard: GIVER_SHARD.0, epoch: 1, base_lsn: giver.genesis.base.0,
            segment: giver.genesis.id().0.to_be_bytes(), genesis_digest: segment_genesis_digest(&giver.genesis.bytes()),
        }).with_placed_tables(BTreeSet::from([7]), 11);
        let (placement, fold) = mark(&placement, 21, LastGrant::Full(vec![
            MarkGrant { shard: ShardId::HOME, version: 12, owed: None },
            MarkGrant { shard: GIVER_SHARD, version: CUT.0, owed: None },
        ]));
        let mut frames = Frames {
            judge: sealed(HOME, Lsn(21), Version(21), FrameStream::Home, Some(HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: fold }))),
            home: sealed(HOME, Lsn(12), Version(12), FrameStream::Home, None),
            giver: Some(giver),
        };
        let home = HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis(HOME.into_bytes()).with_shard_placement(placement),
            &rtdb_unit_store::memory::writer(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let points = [
            FamilyMemberPoint { cell: middle, key: b"upper".to_vec() },
            FamilyMemberPoint { cell: middle - 1, key: b"lower".to_vec() },
            FamilyMemberPoint { cell: middle, key: b"same cell".to_vec() },
        ];
        let request = |delegation| FamilyMemberPoints { ceiling: Cut::new(HOME.into_bytes(), CUT.0), table: 7, points: &points, delegation };
        let receiver = Receiver { reads: Mutex::default() };
        assert_eq!(read_placed_family_member_points(&frames, &home, request(&None), &receiver).await.unwrap(), [
            (GIVER_SHARD, GIVER, b"upper".to_vec()), (ShardId::HOME, HOME, b"lower".to_vec()),
            (GIVER_SHARD, GIVER, b"same cell".to_vec()),
        ]);

        receiver.reads.lock().unwrap().clear();
        let denied = Some(GIVER_SHARD);
        let error = read_placed_family_member_points(&frames, &home, request(&denied), &receiver).await.unwrap_err();
        assert!(error.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable)));
        assert!(receiver.reads.lock().unwrap().is_empty());

        frames.giver = None;
        let error = read_placed_family_member_points(&frames, &home, request(&None), &receiver).await.unwrap_err();
        assert_eq!(error.code, crate::CERTIFICATE_REQUIRED);
        assert!(receiver.reads.lock().unwrap().is_empty());
    }

}
