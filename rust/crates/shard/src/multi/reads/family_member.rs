//! CU0-S owner routing for an authorized family member read.

use rtdb_fold_persisted::{head::HeadState, history::Registration};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::certificate::{self, ClientState, ReadKind, Selection, TimeWitness};
use rtdb_typed::query::Query;
use rtdb_value::{cell::CellRange, coord::Cut, error::{Anomaly, Result}};
use uuid::Uuid;

use crate::{ArchiveOwnerCertificate, CertificateFrames};
use super::certificate::build;

/// A selection and its logical keyset, already resolved against the member's catalog by MR.
pub struct FamilyMemberPage<'a, D> {
    pub ceiling: Cut,
    pub selection: &'a Selection,
    pub query: &'a Query,
    pub delegation: &'a D,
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

/// Enumerates the owners from the member's settled placement and reads every selected window, or refuses the entire step.
/// The caller supplies the member's settled Home head and merges the resulting owner pages by the logical query's keyset.
pub async fn read_placed_family_member<R: FamilyMemberOwnerRead>(
    logs: &dyn CertificateFrames, home: &HeadState, request: FamilyMemberPage<'_, R::Delegation>, reader: &R,
) -> Result<Vec<R::Page>> {
    let FamilyMemberPage { ceiling, selection, query, delegation } = request;
    let missing = || Anomaly::from_code(crate::CERTIFICATE_REQUIRED,
        "A placed family member page requires certified owner coverage at its ceiling")
        .with_context("cut", ceiling.position().into());
    let placement = home.meta.shard_placement();
    let [table] = selection.tables.as_slice() else { return Err(missing()) };
    if ceiling.database_id() != home.cut().basis.database_id()
        || placement.unit_scopes().registration() == Registration::Never
        || selection.windows.is_empty()
        || selection.windows.iter().any(|window| u128::from(window.start) >= window.end_wide())
    {
        return Err(missing());
    }
    let at = ceiling.version();
    home.meta.check_retained_version(at)?;
    home.check_not_undone(at.0)?;
    let database = Uuid::from_bytes(ceiling.database_id());
    let state = placement.mark_fold_state();
    let incarnation = state.incarnation().marker_position();
    let mut pages = Vec::new();
    if state.placed_from() == 0 || at.0 < state.placed_from() {
        // A pre-Place ceiling uses the Home stream's exact frame and still checks the delegated grant.
        let frame = logs.certificate_frame(database, ShardId::HOME, at, at, None).await?.ok_or_else(missing)?;
        let witness = frame.opening.header.system_time().map(|_| TimeWitness::Judge);
        let kind = ReadKind::OwnerPage { after: at.0, owner: ShardId::HOME.0, witness, tenancy: None };
        let whole = Selection { tables: vec![*table], windows: vec![CellRange::ALL] };
        let mut client = ClientState { incarnation_lsn: incarnation, ..ClientState::default() };
        certificate::verify_single_log_owner_cut(&frame, None, ceiling.database_id(), at.0, &whole, &kind, &mut client)
            .map_err(certificate::Invalid::anomaly)?;
        let certificate = ArchiveOwnerCertificate::SingleLog { version: at.0, frame: Box::new(frame) };
        for window in CellRange::coalesce(selection.windows.clone()) {
            let page = FamilyMemberOwnerPage {
                ceiling, table: *table, window, owner: ShardId::HOME, owner_database: database, certificate: &certificate, query,
            };
            pages.push(read_page(reader, delegation, &page).await?);
        }
        return Ok(pages);
    }

    // R79 authenticates the complete tiling before any owner is asked for data.
    let proof = build(logs, database, placement, Some(home), at, selection, &ReadKind::Pinned, incarnation).await?;
    let mut client = ClientState { incarnation_lsn: incarnation, ..ClientState::default() };
    let coverage = certificate::verify(&proof, ceiling.database_id(), at.0, selection, &ReadKind::Pinned, &mut client)
        .map_err(certificate::Invalid::anomaly)?;
    if coverage.owner_windows.is_empty() {
        return Err(missing());
    }
    for tile in coverage.owner_windows {
        let owner = ShardId(tile.shard);
        let owner_database = coverage.rows.iter().find(|row| row.shard == tile.shard)
            .map(|row| Uuid::from_bytes(row.database)).ok_or_else(missing)?;
        let window = CellRange { start: tile.start, end: tile.end };
        let scope = Selection { tables: vec![*table], windows: vec![window] };
        let kind = ReadKind::OwnerPage { after: at.0, owner: tile.shard, witness: None, tenancy: None };
        let certificate = ArchiveOwnerCertificate::Placed(Box::new(
            build(logs, database, placement, Some(home), at, &scope, &kind, incarnation).await?,
        ));
        let page = FamilyMemberOwnerPage { ceiling, table: *table, window, owner, owner_database, certificate: &certificate, query };
        pages.push(read_page(reader, delegation, &page).await?);
    }
    Ok(pages)
}

async fn read_page<R: FamilyMemberOwnerRead>(
    reader: &R, delegation: &R::Delegation, page: &FamilyMemberOwnerPage<'_>,
) -> Result<R::Page> {
    let admission = reader.admit_owner(delegation, page).await?;
    reader.read_owner(admission, page).await
}
