//! Certified owner routing for authorized family member pages and binding points.

use crate::HeadPlacement as _;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::{head::HeadState, history::Registration};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::certificate::{self, ClientState, ReadKind, Selection, SingleLogTimeWitness};
use rtdb_typed::query::Query;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{cell::{Cell, CellRange}, coord::{Cut, Version}, error::{Anomaly, Result}};
use uuid::Uuid;

use crate::{ArchiveOwnerCertificate, CertificateFrames};
use super::certificate::build;

/// Whether the caller fixed the ceiling or is opening the latest cut of a dormant member.
pub enum MemberCeiling {
    Exact(Version),
    Dormant(Version),
}

/// Read decisions that depend on the placement and composed catalog of a captured family member.
pub struct MemberHistory<'a> {
    home: &'a HeadState,
}

impl<'a> MemberHistory<'a> {
    pub fn new(home: &'a HeadState) -> Self { Self { home } }

    pub fn uses_owner_pages(&self) -> bool {
        self.home.meta.shard_placement().registers_units()
    }

    pub fn storage_database(&self, home_database: Uuid, owner_database: Uuid, at: Version) -> Uuid {
        let composed = self.home.meta.shard_placement().merged_stream(owner_database).is_some_and(|merge| {
            at.0 < merge.place() && (merge.ended().is_some() || self.home.catalog().merge_composed(Version(merge.place())))
        });
        if composed { home_database } else { owner_database }
    }

    /// The final Mark covers a dormant binding lookup only if no later batch or Place makes it stale.
    pub async fn dormant_binding_ceiling(&self, files: &Arc<BufferPool>) -> Result<Version> {
        let placement = self.home.meta.shard_placement();
        let mark = placement.mark_w().ok_or_else(incomplete)?;
        let at = self.home.cut().basis.version();
        if at.0 > mark {
            let last = rtdb_fold_persisted::persisted::recorded_batch(self.home, files, at).await?;
            if !placement.held_by_home() || placement.placed_between(mark, at.0)
                || last.is_some_and(|(version, _)| version.0 > mark)
            {
                return Err(incomplete());
            }
        }
        Ok(Version(mark))
    }

    /// Catalog publications above a dormant Home's final Mark leave its latest certified page at the Mark.
    pub async fn subject_ceiling(&self, files: &Arc<BufferPool>, request: MemberCeiling) -> Result<Version> {
        let placement = self.home.meta.shard_placement();
        let ceiling = match request {
            MemberCeiling::Exact(ceiling) => ceiling,
            MemberCeiling::Dormant(ceiling) => {
                if placement.held_by_home() && let Some(mark) = placement.mark_w().filter(|mark| *mark < ceiling.0) {
                    let last = rtdb_fold_persisted::persisted::recorded_batch(self.home, files, ceiling).await?;
                    if last.is_some_and(|(version, _)| version.0 > mark) {
                        return Err(incomplete());
                    }
                    Version(mark)
                } else {
                    ceiling
                }
            }
        };
        let upper = self.home.cut().basis.position().max(placement.mark_w().unwrap_or_default());
        if ceiling.0 > upper {
            return Err(incomplete());
        }
        Ok(ceiling)
    }
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        rtdb_writer::errors::INCOMPLETE,
        "The family member has no settled coverage at its intake ceiling",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{catalog::{PageCache, database_id}, history::DbHead};
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_value::cell::CellMask;

    #[test]
    fn member_storage_uses_the_composed_home_only_below_the_merge_place() -> Result<()> {
        let home = Uuid::from_u128(1);
        let owner = Uuid::from_u128(2);
        let shard = ShardId(1);
        let places = [PlaceRange::Prefixes { start: [1, 0, 0, 0], end: Some([2, 0, 0, 0]) }];
        let on_owner = DbHead::genesis(*home.as_bytes());
        let merging = on_owner.shard_placement().with_prepared_stream(shard, owner, 3, 5)?
            .with_transfer(&places, shard, 1, None, 6)?.with_stream(shard, owner, 7)?
            .with_transfer(&places, ShardId::HOME, 1, None, 8)?;
        let closed = merging.with_stream(shard, Uuid::nil(), 9)?;
        let store = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(database_id(home), on_owner.with_shard_placement(merging), &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)), Default::default(), rtdb_keys::memory::lineage_keys());

        assert_eq!(MemberHistory::new(&head).storage_database(home, owner, Version(7)), owner);
        let catalog = head.catalog().with_pending_merge(Version(8), CellMask::all())
            .compose_merge(Version(9), Version(8), head.catalog()).unwrap();
        let composed = head.clone().with_catalog(Arc::new(catalog));
        assert_eq!(MemberHistory::new(&composed).storage_database(home, owner, Version(7)), home);
        assert_eq!(MemberHistory::new(&composed).storage_database(home, owner, Version(8)), owner);
        let ended = head.with_meta(Arc::new(on_owner.with_shard_placement(closed)));
        assert_eq!(MemberHistory::new(&ended).storage_database(home, owner, Version(7)), home);
        Ok(())
    }
}

/// A selection and its logical keyset, already resolved against the member's catalog by MR.
pub struct FamilyMemberPage<'a, D> {
    pub ceiling: Cut,
    pub selection: &'a Selection,
    pub query: &'a Query,
    pub delegation: &'a D,
    pub part: usize,
}

/// One certified window at the member's fixed ceiling, addressed to its physical owner.
pub struct FamilyMemberOwnerPage<'a> {
    pub ceiling: Cut,
    pub table: u32,
    pub window: CellRange,
    pub owner: ShardId,
    pub owner_database: Uuid,
    pub certificate: &'a ArchiveOwnerCertificate,
    pub query: &'a Query,
}

/// MR's receiving-side owner read. The admission belongs to one owner and one page.
#[async_trait::async_trait]
pub trait FamilyMemberOwnerRead: Sync {
    type Delegation: Sync;
    type Admission: Send;
    type Page: Send;

    /// The addressed owner checks the delegation's pool, signature, request digest, member and expiry.
    /// It admits the caller's grant against the logical member's audience and the addressed owner's catalog and labels.
    /// It checks that the table and window are within the delegated query's logical selection.
    async fn admit_owner(
        &self, delegation: &Self::Delegation, page: &FamilyMemberOwnerPage<'_>,
    ) -> Result<Self::Admission>;

    /// Reads the clipped window at this exact ceiling and the query's exclusive keyset under the admitted grant.
    /// The receiving read holds retention and applies its live history floor and the member's family mask before returning rows.
    async fn read_owner(&self, admission: Self::Admission, page: &FamilyMemberOwnerPage<'_>) -> Result<Self::Page>;
}

/// One exact storage key and its cell as derived by the member's binding catalog.
pub struct FamilyMemberPoint {
    pub key: Vec<u8>,
    pub cell: u64,
}

pub struct FamilyMemberPoints<'a, D> {
    pub ceiling: Cut,
    pub table: u32,
    pub points: &'a [FamilyMemberPoint],
    pub delegation: &'a D,
}

/// One exact binding point addressed to its certified physical owner.
#[non_exhaustive]
pub struct FamilyMemberOwnerPoint<'a> {
    pub ceiling: Cut,
    pub table: u32,
    pub ordinal: usize,
    pub point: &'a FamilyMemberPoint,
    pub owner: ShardId,
    pub owner_database: Uuid,
    pub certificate: &'a ArchiveOwnerCertificate,
}

/// The receiving owner admits the exact key before reading that key and its anchor at the ceiling.
#[async_trait::async_trait]
pub trait FamilyMemberOwnerPointRead: Sync {
    type Delegation: Sync;
    type Admission: Send;
    type Value: Send;

    async fn admit_point(
        &self, delegation: &Self::Delegation, point: &FamilyMemberOwnerPoint<'_>,
    ) -> Result<Self::Admission>;

    async fn read_point(
        &self, admission: Self::Admission, point: &FamilyMemberOwnerPoint<'_>,
    ) -> Result<Self::Value>;
}

fn missing(ceiling: Cut) -> Anomaly {
    Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
        "A placed family member read requires certified owner coverage at its ceiling")
        .with_context("cut", ceiling.position().into())
}

enum MemberCoverage {
    Single(ArchiveOwnerCertificate),
    Placed(certificate::Verified),
}

async fn certify_coverage(
    logs: &dyn CertificateFrames, home: &HeadState, ceiling: Cut, selection: &Selection,
) -> Result<MemberCoverage> {
    let placement = home.meta.shard_placement();
    let [table] = selection.tables.as_slice() else { return Err(missing(ceiling)) };
    if ceiling.database_id() != home.cut().basis.database_id()
        || placement.unit_scopes().registration() == Registration::Never
        || selection.windows.is_empty()
        || selection.windows.iter().any(|window| u128::from(window.start) >= window.end_wide())
    {
        return Err(missing(ceiling));
    }
    let at = ceiling.version();
    home.meta.check_retained_version(at)?;
    home.check_not_undone(at.0)?;
    let database = Uuid::from_bytes(ceiling.database_id());
    let state = placement.mark_fold_state();
    let incarnation = state.incarnation().marker_position();
    if state.placed_from() == 0 || at.0 < state.placed_from() {
        // The aligned OwnerPage request: the base witness, judged under its own single-log state.
        let mut aligned = ClientState { incarnation_lsn: incarnation, ..ClientState::default() };
        let frame = logs.certificate_frame(database, ShardId::HOME, at, at, None).await?
            .ok_or_else(|| missing(ceiling))?;
        let witness = frame.opening.header.system_time()?.map(|_| SingleLogTimeWitness::Judge);
        let kind = ReadKind::OwnerPage { after: at.0, owner: ShardId::HOME.0, witness: witness.clone() };
        let whole = Selection { tables: vec![*table], windows: vec![CellRange::ALL] };
        certificate::verify_single_log_owner_cut(&frame, ceiling.database_id(), at.0, &whole, &kind, &mut aligned, None)
            .map_err(certificate::Invalid::anomaly)?;
        return Ok(MemberCoverage::Single(ArchiveOwnerCertificate::SingleLog { version: at.0, frame: Box::new(frame), witness }));
    }
    // The placed Pinned request: its own placed state, never one an aligned judgement raised.
    let mut placed = ClientState { incarnation_lsn: incarnation, ..ClientState::default() };
    let proof = build(logs, database, placement, Some(home), at, selection, &ReadKind::Pinned, incarnation).await?;
    let coverage = rtdb_shard_proof::verify(&proof, ceiling.database_id(), at.0, selection, &ReadKind::Pinned, &mut placed)
        .map_err(certificate::Invalid::anomaly)?;
    if coverage.owner_windows.is_empty() {
        return Err(missing(ceiling));
    }
    Ok(MemberCoverage::Placed(coverage))
}

fn owner_database(coverage: &certificate::Verified, owner: ShardId, ceiling: Cut) -> Result<Uuid> {
    coverage.rows.iter().find(|row| row.shard == owner.0)
        .map(|row| Uuid::from_bytes(row.database)).ok_or_else(|| missing(ceiling))
}

async fn certify_window(
    logs: &dyn CertificateFrames, home: &HeadState, ceiling: Cut, table: u32, owner: ShardId, window: CellRange,
) -> Result<ArchiveOwnerCertificate> {
    let at = ceiling.version();
    let database = Uuid::from_bytes(ceiling.database_id());
    let placement = home.meta.shard_placement();
    let incarnation = placement.mark_fold_state().incarnation().marker_position();
    let scope = Selection { tables: vec![table], windows: vec![window] };
    let kind = ReadKind::PlacedOwnerPage { after: at.0, owner: owner.0, witness: None };
    Ok(ArchiveOwnerCertificate::Placed {
        certificate: Box::new(build(logs, database, placement, Some(home), at, &scope, &kind, incarnation).await?),
        witness: None,
    })
}

/// Reads one window of the member's settled placement in certificate order.
/// The boolean records whether another certified window follows this one.
pub async fn read_placed_family_member<R: FamilyMemberOwnerRead>(
    logs: &dyn CertificateFrames, home: &HeadState, request: FamilyMemberPage<'_, R::Delegation>, reader: &R,
) -> Result<(R::Page, bool)> {
    let FamilyMemberPage { ceiling, selection, query, delegation, part } = request;
    let coverage = certify_coverage(logs, home, ceiling, selection).await?;
    let table = selection.tables[0];
    match coverage {
        MemberCoverage::Single(certificate) => {
            let owner = ShardId::HOME;
            let owner_database = Uuid::from_bytes(ceiling.database_id());
            let windows = CellRange::coalesce(selection.windows.clone());
            let window = windows.get(part).cloned().ok_or_else(|| missing(ceiling))?;
            let page = FamilyMemberOwnerPage { ceiling, table, window, owner, owner_database, certificate: &certificate, query };
            Ok((read_page(reader, delegation, &page).await?, part + 1 < windows.len()))
        }
        MemberCoverage::Placed(coverage) => {
            let tile = coverage.owner_windows.get(part).ok_or_else(|| missing(ceiling))?;
            let owner = ShardId(tile.shard);
            let owner_database = owner_database(&coverage, owner, ceiling)?;
            let window = CellRange { start: tile.start, end: tile.end };
            let certificate = certify_window(logs, home, ceiling, table, owner, window).await?;
            let page = FamilyMemberOwnerPage { ceiling, table, window, owner, owner_database, certificate: &certificate, query };
            Ok((read_page(reader, delegation, &page).await?, part + 1 < coverage.owner_windows.len()))
        }
    }
}

async fn read_page<R: FamilyMemberOwnerRead>(
    reader: &R, delegation: &R::Delegation, page: &FamilyMemberOwnerPage<'_>,
) -> Result<R::Page> {
    let admission = reader.admit_owner(delegation, page).await?;
    reader.read_owner(admission, page).await
}

impl FamilyMemberPoint {
    pub fn window(&self) -> CellRange {
        singleton(self.cell)
    }
}

fn singleton(cell: u64) -> CellRange {
    CellRange { start: cell, end: cell.checked_add(1) }
}

/// Certifies every exact cell at one ceiling, then returns one reply per authorized key in request order.
pub async fn read_placed_family_member_points<R: FamilyMemberOwnerPointRead>(
    logs: &dyn CertificateFrames, home: &HeadState, request: FamilyMemberPoints<'_, R::Delegation>, reader: &R,
) -> Result<Vec<R::Value>> {
    let FamilyMemberPoints { ceiling, table, points, delegation } = request;
    let cells: BTreeSet<_> = points.iter().map(|point| point.cell).collect();
    let selection = Selection { tables: vec![table], windows: cells.iter().copied().map(singleton).collect() };
    let coverage = certify_coverage(logs, home, ceiling, &selection).await?;
    let mut placements = BTreeMap::new();
    if let MemberCoverage::Placed(coverage) = &coverage {
        for window in &selection.windows {
            let mut owners = coverage.owner_windows.iter().filter(|tile| {
                (CellRange { start: tile.start, end: tile.end }).overlaps(window)
            });
            let tile = owners.next().filter(|tile| {
                (CellRange { start: tile.start, end: tile.end }).covers(window)
            }).ok_or_else(|| missing(ceiling))?;
            if owners.next().is_some() {
                return Err(missing(ceiling));
            }
            let owner = ShardId(tile.shard);
            let owner_database = owner_database(coverage, owner, ceiling)?;
            let certificate = certify_window(logs, home, ceiling, table, owner, *window).await?;
            placements.insert(window.start, (owner, owner_database, certificate));
        }
    }
    let mut replies = Vec::with_capacity(points.len());
    for (ordinal, point) in points.iter().enumerate() {
        let (owner, owner_database, certificate) = match &coverage {
            MemberCoverage::Single(certificate) => (ShardId::HOME, Uuid::from_bytes(ceiling.database_id()), certificate),
            MemberCoverage::Placed(_) => {
                let (owner, owner_database, certificate) = placements.get(&point.cell).ok_or_else(|| missing(ceiling))?;
                (*owner, *owner_database, certificate)
            }
        };
        let point = FamilyMemberOwnerPoint { ceiling, table, ordinal, point, owner, owner_database, certificate };
        let admission = reader.admit_point(delegation, &point).await?;
        replies.push(reader.read_point(admission, &point).await?);
    }
    Ok(replies)
}

impl FamilyMemberOwnerPoint<'_> {
    pub fn require_custody(&self, home: &HeadState) -> Result<()> {
        let at = self.ceiling.version();
        let placement = home.meta.shard_placement();
        let custody = placement.custody_at(Cell::At(self.point.cell), at.0, home.catalog().shard_roots())?;
        if custody.owner.shard != self.owner || self.certificate.owner_database(self.owner) != Some(self.owner_database) {
            return Err(missing(self.ceiling));
        }
        if !custody.adopted {
            return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The binding cell still awaits adoption at the member cut"));
        }

        Ok(())
    }
}

impl crate::LogShardDatabases {
    /// Opens the certified owner's state with no anchor edits above the member ceiling.
    /// A sparse stream may have no physical frame at the ceiling.
    pub async fn archive_family_member_point_head(
        &self, opener: &rtdb_writer::DatabaseOpener, home: &HeadState, point: &FamilyMemberOwnerPoint<'_>,
        log: rtdb_log::DatabaseLog,
    ) -> Result<HeadState> {
        use crate::multi::{remote::topology::ReadTail, topology::global_records};

        let at = point.ceiling.version();
        let placement = home.meta.shard_placement();
        point.require_custody(home)?;
        if log.database() != point.owner_database {
            return Err(missing(point.ceiling));
        }

        let no_root = || Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
            "The exact binding point has no retained owner fold at its ceiling")
            .with_context("cut", at.0.into()).with_context("shard", point.owner.0.into());
        let database = point.owner_database;
        let (base, frontier, root_lsn) = if point.owner == ShardId::HOME {
            if home.cut().basis.version() <= at && home.catalog().frontier() <= at {
                return Ok(home.clone());
            }
            let root = home.flushed_image(&crate::PlacedHead)?.filter(|root| root.catalog().frontier() <= at).ok_or_else(no_root)?;
            let frontier = root.catalog().frontier();
            let through = root.catalog().at().0;
            (root, frontier, through)
        } else {
            if placement.database_at(point.owner, at.0) != Some(database)
                || placement.stream_of(point.owner).is_some_and(|stream| stream.database() != database)
            {
                return Err(missing(point.ceiling));
            }
            let root = home.catalog().shard_roots().iter()
                .find(|root| root.shard == point.owner && root.serves_exact_read(at)).ok_or_else(no_root)?;
            (home.shard_root_head(root, &crate::PlacedHead).await?, root.frontier, root.through.0)
        };
        let frames = self.family_point_suffix(log, point.owner, logkeeper_contract::Lsn(root_lsn)).await?;
        let globals = if point.owner == ShardId::HOME {
            Vec::new()
        } else {
            global_records(&ReadTail(self.home_reader().await?), frontier, at).await?
        };
        let mut state = crate::write::receipt::placed_state(base, opener.settings().memory.clone());
        crate::fold_exact(&mut state, &opener.buffers(), &frames, &globals, at, point.owner).await?;
        let head = state.head();
        if head.cut().basis.version() > at {
            return Err(no_root());
        }
        Ok(head.clone())
    }
}
