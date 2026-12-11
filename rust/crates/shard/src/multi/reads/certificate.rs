//! Opens a durable home Mark and the owner frames it judges (R79 §3.3).

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::{MarkFoldState, MarkOpening, ShardPlacement, TrailOpening};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{
    certificate::{self, Certificate, ClientState, HomeProof, OwnerEvidence, OwnerProof, PlacementProof, ProvenRow, ReadKind, RowAtU,
        SealedOwner, SegmentProof, Selection, TableClass, TenureProof, TrailProof},
    frame_header::FrameStream,
    mark_fold::{FoldLeaf, OwnerRow, TableLeaf},
    merkle::RangeProof,
};
use rtdb_value::{cell::CellRange, coord::Version, error::{Anomaly, Result}};
use uuid::Uuid;

use crate::{CertificateFrames, ShardDatabases, errors::CERTIFICATE_REQUIRED};

pub(crate) struct LogCertificateFrames(pub std::sync::Arc<dyn ShardDatabases>);

#[async_trait::async_trait]
impl CertificateFrames for LogCertificateFrames {
    async fn certificate_frame(
        &self, database: Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<certificate::SealedFrame>> {
        self.0.certificate_frame(database, shard, from, through, judge).await
    }
}

fn required(version: Version) -> Anomaly {
    Anomaly::from_code(CERTIFICATE_REQUIRED, "A verifying certificate is required for this placed cut")
        .with_context("cut", version.0.into())
}

fn proof<L: FoldLeaf>(rows: &[L], first: usize, n: usize) -> Option<RangeProof> {
    RangeProof::prove(&rows.iter().map(FoldLeaf::leaf).collect::<Vec<_>>(), first as u64, n as u64)
}

fn row(rows: &[OwnerRow], shard: u32) -> Option<ProvenRow> {
    let index = rows.binary_search_by_key(&shard, |row| row.shard).ok()?;
    Some(ProvenRow { row: rows[index], proof: proof(rows, index, 1)? })
}

fn trail_at<'a>(
    state: &'a MarkFoldState, judge: &MarkOpening, version: u64, feed_after: Option<u64>,
) -> Option<(&'a TrailOpening, TrailProof)> {
    let size = usize::try_from(judge.fold.trail.size()).ok()?;
    let (&index, _) = state.trail().range(..size as u64).rev().find(|(_, leaf)| leaf.version <= version)?;
    let first = match feed_after {
        Some(after) => state.trail().range(..=index).rev().find(|(_, leaf)| leaf.version <= after)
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

fn selection_at(opening: &TrailOpening, selection: &Selection, kind: &ReadKind) -> Option<(Vec<TableClass>, Option<PlacementProof>, BTreeSet<u32>)> {
    let tables = selection.tables.iter().copied().collect::<BTreeSet<_>>();
    let classes = tables.iter().map(|&oid| table(&opening.tables, oid)).collect::<Option<_>>()?;
    let placed = matches!(kind, ReadKind::Coverage) || opening.tables.iter().any(|table| tables.contains(&table.oid));
    let mut owners = BTreeSet::from([0]);
    if !placed {
        return Some((classes, None, owners));
    }
    let mut covered = opening.placement.iter().enumerate().filter(|(_, leaf)| {
        let span = CellRange { start: leaf.start, end: leaf.end };
        selection.windows.iter().any(|window| span.intersect(window).is_some())
    });
    let (first, first_leaf) = covered.next()?;
    owners.insert(first_leaf.shard);
    let mut last = first;
    for (index, leaf) in covered {
        owners.insert(leaf.shard);
        last = index;
    }
    let run = opening.placement[first..=last].to_vec();
    let placement = PlacementProof { proof: proof(&opening.placement, first, run.len())?, leaves: run };
    Some((classes, Some(placement), owners))
}

fn owner_opening(
    state: &MarkFoldState, judge: &MarkOpening, current: OwnerRow, frame: certificate::SealedFrame,
) -> Option<SealedOwner> {
    let opened = frame.open().ok()?;
    if current.shard == 0 {
        return Some(SealedOwner { frame, row_at_u: None, segment: None, tenure: None });
    }
    let FrameStream::Shard { shard, epoch, home_epoch } = opened.header.coordinates().stream else { return None };
    if shard.get() != current.shard { return None; }
    let row_at_u = if opened.version < current.epoch_from {
        let (at, trail) = trail_at(state, judge, opened.version, None)?;
        Some(RowAtU { trail, row: row(&at.owners, shard.get())? })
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

impl crate::ShardReads {
    /// Certifies an admitted cut with the same verifier the wire reader uses.
    pub async fn authenticated_cut(
        &self, database: Uuid, version: Version, selection: &Selection, kind: &ReadKind, incarnation_lsn: u64,
    ) -> Result<Certificate> {
        let logs = self.certificate_logs.as_deref().ok_or_else(|| required(version))?;
        // A newly durable Mark can already be visible in the home writer's published state.
        let placement = self.readers.get(&ShardId::HOME).and_then(|reader| reader.head())
            .map(|head| head.meta.shard_placement().clone())
            .filter(|placement| placement.mark_w() > self.placement.mark_w());
        build(logs, database, placement.as_ref().unwrap_or(&self.placement), version, selection, kind, incarnation_lsn).await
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
        let historical = (first..size as u64).map(|index| state.trail_opening(index).map(|step| step.owners.clone()))
            .collect::<Option<Vec<_>>>().ok_or_else(missing)?;
        let proof = RangeProof::prove(state.trail_hashes().get(..size).ok_or_else(missing)?, first, leaves.len() as u64)
            .ok_or_else(missing)?;
        Ok(certificate::AckRoster {
            owners: judge.owners.clone(), segments: judge.segments.clone(), tenures: judge.tenures.clone(),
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
        let rows = &state.trail_opening(index).ok_or_else(unavailable)?.owners;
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
    build(logs, database, placement, version, &selection, &ReadKind::Coverage, state.incarnation().marker_lsn)
        .await.map(Box::new).map(Some)
}

/// Builds and verifies the certificate against the exact selection the caller used.
pub(crate) async fn build(
    databases: &dyn CertificateFrames, database: Uuid, placement: &ShardPlacement, version: Version,
    selection: &Selection, kind: &ReadKind, incarnation_lsn: u64,
) -> Result<Certificate> {
    let missing = || required(version);
    let state = placement.mark_fold_state();
    let judge = state.judge().filter(|judge| judge.fold.w >= version.0).ok_or_else(missing)?;
    let w = Version(judge.fold.w);
    let judge_frame = databases.certificate_frame(database, ShardId::HOME, w, w, Some(judge.fold.digest())).await?.ok_or_else(missing)?;
    let feed_after = match kind {
        ReadKind::Feed { after } => Some(*after),
        _ => None,
    };
    let (opening, at_version) = trail_at(state, judge, version.0, feed_after).ok_or_else(missing)?;
    let (tables, placement, selected) = selection_at(opening, selection, kind).ok_or_else(missing)?;
    let mut owners = Vec::new();
    for shard in selected {
        let at_v = row(&opening.owners, shard).ok_or_else(missing)?;
        let at_j = row(&judge.owners, shard).ok_or_else(missing)?;
        let owed = Version(at_j.row.last_grant.min(version.0));
        let owner_db = if shard == 0 { database } else { Uuid::from_bytes(at_v.row.database) };
        let fenced = shard != 0 && at_j.row.fenced_through != 0 && at_j.row.fenced_through >= owed.0;
        let exact = if matches!(kind, ReadKind::Exact) {
            databases.certificate_frame(owner_db, ShardId(shard), version, version, None).await?
        } else {
            None
        };
        let frame = match exact {
            Some(frame) => Ok(Some(frame)),
            None => databases.certificate_frame(owner_db, ShardId(shard), owed, w, None).await,
        };
        let evidence = match frame {
            Ok(Some(frame)) => OwnerEvidence::Sealed(Box::new(owner_opening(state, judge, at_j.row, frame).ok_or_else(missing)?)),
            Ok(None) | Err(_) if fenced => OwnerEvidence::Fenced,
            Ok(None) => return Err(missing()),
            Err(error) => return Err(error),
        };
        owners.push(OwnerProof { at_v, at_j, evidence });
    }
    let certificate = Certificate {
        version: version.0, judge: HomeProof { frame: judge_frame, fold: judge.fold.clone() },
        at_version, tables, placement, owners, undone: judge.undone.clone(), tenancy: None,
    };
    let mut client = ClientState { incarnation_lsn, ..ClientState::default() };
    certificate::verify(&certificate, database.into_bytes(), version.0, selection, kind, &mut client)
        .map_err(|error| missing().with_context("verification", format!("{error:?}").into()))?;
    Ok(certificate)
}
