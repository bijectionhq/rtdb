use rtdb_value::error::public;
use rtdb_domain::scope::ScopeFilter;
use rtdb_cell::head_access::{ArchiveOwnerCertificate, ArchiveOwnerCut, OwnerArchive, SealedChangesError, SealedDatabase};
use rtdb_adapter_feeds::feeds::{AdapterChanges, AdapterChangesRequest, FeedDefinition, LineClock, applied_position, end_below_floor, read_adapter_changes_from_floor, read_adapter_owner_changes,
    read_feed_definition, read_sealed_registry_window};
use rtdb_adapter_feeds::read_capture::CapturedHead;
use rtdb_frame_evidence::certificate::Selection;
use rtdb_domain::cell::CellRange;
use rtdb_query::interest::{IndexedChangeWindow, RegistryPin};
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::{Cut, TimedCut, Version};
use rtdb_value::timestamp::Timestamp;

use crate::protocol::decode::data::SealedChangeRange;
use crate::protocol::pages::{OpenedEnd, TypedChangeSource, TypedChangesRead, cursor_expired, project_typed_changes};
use crate::protocol::{RowChangeResponse, SealedChangeResponse, database::to_wire, interests::InterestIndex};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_step;

use super::{page_step::beyond_terminal, told_step::{ArchiveTold, Unopened, archive_told}, *};

impl BoundHeads {
    pub(super) async fn sealed_read_scope(&self, id: uuid::Uuid) -> Reply<(AdmittedDatabase, String, ScopeFilter)> {
        if !stands_without_epoch(self.writer_epoch) {
            return Err(Reason::Forbidden(Empty {}));
        }
        if let Some(capability) = self.principal.role_session() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            let confirmed = watch.confirm_database(&self.heads, &self.principal, id).await;
            let (admitted, _) = self.heads.confirmed_or_end(watch, &self.principal, id, confirmed).await?;
            // The interval check binds the capability to this database; configured name rules never apply to a chain.
            Ok((admitted, watch.serving_pool().to_owned(), capability.reader_scope()))
        } else {
            let (admitted, pool, name) = self.configured_sealed_binding(id).await?;
            Ok((admitted, pool, self.principal.reader_scope(&name)))
        }
    }

    /// Reopen the original question after a read, before minting the release or reporting a stale cursor.
    pub(super) async fn confirm_reader(
        &self, id: uuid::Uuid, admitted: AdmittedDatabase, pool: &str, scope: &ScopeFilter,
    ) -> Reply<()> {
        let (current, current_pool, current_scope) = self.sealed_read_scope(id).await?;
        if !page_step::same_reader(current == admitted, in_pool(&current_pool, pool), &current_scope == scope) {
            return Err(Reason::Unavailable(Empty {}));
        }
        Ok(())
    }

    /// Mints the release of one sealed page of `id` under the caller's current authority, once the page's own post-read
    /// checks hold: a capability's Read permit at the current root observation, or a configured account's current
    /// grant on the database's published name.
    pub(super) async fn sealed_read_release(&self, id: uuid::Uuid) -> Reply<()> {
        if self.principal.role_session().is_some() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            return watch.release_sealed_page(&self.heads, &self.principal, id, Duration::ZERO).await.map_err(|error| refusal(&error));
        }
        let (_, _, name) = self.configured_sealed_binding(id).await?;
        self.renewed().await?.principal().configured_read(&name).map(drop).map_err(|error| refusal(&error))
    }

    /// The proof of the audience, the pool and the published name of the sealed database `id` that the configured caller may read.
    async fn configured_sealed_binding(&self, id: uuid::Uuid) -> Reply<(AdmittedDatabase, String, String)> {
        let binding = self.heads.access.sealed_binding(id, self.principal.tenant_member(), |name| {
            granted(name, |name| self.principal.authorize_scoped(name, Right::Read))
        }).await.map_err(|error| refusal(&error))?.map_err(crate::cell::heads::unbound)?;
        let name = binding.name.ok_or_else(|| Reason::Unauthorized(Default::default()))?;
        Ok((binding.database, binding.pool, name))
    }

    pub(super) async fn sealed_changes_read(
        &self, decoded: DecodedSealedChanges,
    ) -> Reply<(Cleared<SealedChangeResponse>, InterestIndex)> {
        let request = decoded.range;
        let database = request.database;
        let id = uuid::Uuid::from_bytes(database.0);
        let (admitted, pool, scope) = self.sealed_read_scope(id).await?;
        crate::protocol::change_feed::require_every_row(&scope)?;
        let (mut interests, indexed) = decoded.interests.admit(scope.clone());
        let reader = self.heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        if let Some(owner) = decoded.owner_scope {
            let page = self.sealed_owner_changes(reader, request, (admitted, &pool), &scope, &interests, owner).await?;
            return Ok((page, interests));
        }
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, admitted).await.map_err(sealed_error())?;
        let (rows, registry) = sealed_window(&sealed, request, &indexed, &scope, decoded.expected_registry_digest, &mut interests).await?;
        let response = sealed_response(&sealed, database, rows, registry.as_ref().map(|(window, _)| window)).await?;
        let response = sealed.clear_family(response).await.map_err(|error| refusal(&error))?;
        self.heads.access.confirm_sealed_hold(reader, &pool, admitted).await.map_err(sealed_error())?;
        self.confirm_reader(id, admitted, &pool, &scope).await?;
        self.sealed_read_release(id).await?;
        Ok((response, interests))
    }

    async fn sealed_owner_changes(
        &self, reader: &SealedChangesReader, request: crate::protocol::decode::data::SealedChangeRange, (admitted, pool): (AdmittedDatabase, &str),
        scope: &ScopeFilter, interests: &InterestIndex, owner: crate::protocol::decode::data::DecodedOwnerScope,
    ) -> Reply<Cleared<SealedChangeResponse>> {
        if !range_step::reads_owner(stands_without_epoch(self.writer_epoch), interests.tables().eq(std::iter::once(&owner.table))) {
            return Err(Reason::InvalidRequest(Default::default()));
        }
        let id = uuid::Uuid::from_bytes(request.database.0);
        let (archive, certificate) = self.certified_archive(reader, pool, admitted, &owner, request).await?;
        let response = render_owner_page(&archive, certificate, request.database, &owner, TypedChangesRead {
            interests, after: request.after, through: request.through, limit_groups: request.limit_groups,
            after_event: None, event_pages: None,
        }, None).await?;
        let response = archive.clear_family(SealedChangeResponse::Rows(response)).await.map_err(|error| refusal(&error))?;
        if archive.terminal() {
            self.heads.access.confirm_sealed_hold(reader, pool, admitted).await.map_err(sealed_error())?;
        }
        self.confirm_reader(id, admitted, pool, scope).await?;
        self.sealed_read_release(id).await?;
        Ok(response)
    }

    async fn certified_archive(
        &self, reader: &SealedChangesReader, pool: &str, admitted: AdmittedDatabase,
        owner: &crate::protocol::decode::data::DecodedOwnerScope, request: SealedChangeRange,
    ) -> Reply<(OwnerArchive, ArchiveOwnerCut)> {
        let mut archive = self.heads.access.open_owner_archive(reader, pool, admitted).await.map_err(sealed_error())?;
        let selection = owner_selection(&archive, owner, request)?;
        let after = Version(request.after);
        let target = Version(range_step::target(request.through, u64::MAX));
        if page_step::may_advance_home(owner.hint, rtdb_storage_encoding::coord::HOME_OWNER)
            && self.heads.access.advance_idle_owner_time(pool, &archive, after, target).await.map_err(archive_refusal)?
        {
            archive = self.heads.access.open_owner_archive(reader, pool, admitted).await.map_err(sealed_error())?;
        }
        let certificate = archive.certify(after, target, &selection, owner.hint, false).await.map_err(archive_refusal)?;
        Ok((archive, certificate))
    }
}

fn owner_selection(
    archive: &OwnerArchive, owner: &crate::protocol::decode::data::DecodedOwnerScope, request: SealedChangeRange,
) -> Reply<Selection> {
    let home = archive.home();
    let floor = archive.floor();
    if range_step::is_below_floor(request.after, floor.position) {
        return Err(below_archive_floor(home, request.database, request.after, (floor.position, floor.time_micros)));
    }
    home.check_not_undone(request.after).map_err(|error| refusal(&error))?;
    let table = owner.table.table_ref();
    let oid = home.state().snapshot().table_entry(&table).ok_or(Reason::Unindexed(Empty {}))?.oid;
    Ok(Selection { tables: vec![oid], windows: vec![owner.cells] })
}

type Selections = std::collections::BTreeMap<u64, rtdb_changes::interest::IndexedSelection>;
type ReservedWindow = (IndexedChangeWindow, rtdb_adapter_feeds::read_files::ReadBudget);

async fn sealed_window(
    sealed: &SealedDatabase, request: SealedChangeRange, indexed: &Selections, scope: &ScopeFilter,
    expected: Option<[u8; 32]>, interests: &mut InterestIndex,
) -> Reply<(RowChangeResponse, Option<ReservedWindow>)> {
    let target = sealed_target(sealed, request)?;
    let source = SealedChanges { sealed };
    let registry = match range_step::registry_selections(indexed.is_empty(), indexed) {
        None => None,
        Some(selections) => Some(read_sealed_registry_window(sealed.head(), &sealed.files(), request.after, target,
            sealed.pinned_floor().position, selections, scope, expected).await.map_err(|error| refusal(&error))?),
    };
    window_rows(&source, request, indexed, interests, target, registry).await
}

async fn window_rows(
    source: &SealedChanges<'_>, request: SealedChangeRange, indexed: &Selections, interests: &mut InterestIndex,
    target: u64, registry: Option<std::result::Result<ReservedWindow, AdapterChanges>>,
) -> Reply<(RowChangeResponse, Option<ReservedWindow>)> {
    match registry {
        Some(Ok((window, memory))) => {
            let rows = indexed_rows(source, request, &window, indexed.keys().copied(), interests).await?;
            Ok((rows, Some((window, memory))))
        }
        Some(Err(changes)) => Ok((registry_interruption(request.database, changes)?, None)),
        None => {
            let read = TypedChangesRead {
                interests, after: request.after, through: Some(target), limit_groups: request.limit_groups,
                after_event: None, event_pages: None,
            };
            Ok((project_typed_changes(source, request.database, read).await?, None))
        }
    }
}

/// The head that a page of `owner` is read from: the live one, if the caller holds the owner's own seat, or that of the archive.
async fn page_head(
    archive: &OwnerArchive, certificate: &ArchiveOwnerCertificate, owner: u32,
    live: Option<(&rtdb_cell::head_access::LiveOwner, &CapturedHead)>,
) -> Reply<CapturedHead> {
    let Some((seat, head)) = live else {
        return archive.owner_head(certificate, owner).await.map_err(archive_refusal);
    };
    if !range_step::is_certified_seat(seat.ordinal, owner, Some(seat.database) == certificate.owner_database(owner)) {
        return Err(Reason::IncompleteHistory(Empty {}));
    }
    Ok(head.clone())
}

pub(super) async fn render_owner_page<A: Sync>(
    archive: &OwnerArchive, certificate: ArchiveOwnerCut, database: DatabaseId,
    owner: &crate::protocol::decode::data::DecodedOwnerScope, read: TypedChangesRead<'_, A>,
    live: Option<(&rtdb_cell::head_access::LiveOwner, &CapturedHead)>,
) -> Reply<RowChangeResponse> {
    let ArchiveOwnerCut { certificate, owner: verified } = certificate;
    let owner_id = verified.owner;
    let version = certificate.version();
    let head = page_head(archive, &certificate, owner_id, live).await?;
    let catalog = range_step::owner_catalog(live.is_some(), &head, archive.home());
    let cells = range_step::owner_cells(owner.cells == CellRange::ALL, owner.cells);
    let source = OwnerChanges { archive, head: &head, catalog, cells, certificate: &certificate };
    let response = project_typed_changes(&source, database, TypedChangesRead {
        through: Some(version), ..read
    }).await?;
    Ok(match response {
        RowChangeResponse::Page(mut page) => {
            let through = page.through.as_mut().ok_or(Reason::IncompleteHistory(Empty {}))?;
            through.time_micros = archive.cursor_time(Version(through.position.ok_or(Reason::IncompleteHistory(Empty {}))?))
                .await.map_err(archive_refusal)?.map(|time| time.0);
            // Cell completeness is carried by the owner proof, not by an interest's lexical row ranges.
            page.range_completeness.clear();
            use rtdb_adapter_api::evidence::certificate as wire;
            let opening_proof = certificate.proof();
            let proof = wire::encode_single_log(version, opening_proof.frame);
            let time_witness = opening_proof.witness.map(wire::encode_single_log_time_witness).transpose();
            page.owner_complete_through = Some(proto::OwnerCompleteThrough {
                owner: Some(verified.owner), epoch: verified.epoch, version,
                time_micros: verified.time.map(|time| time.0),
                certificate: Some(proof.map_err(archive_refusal)?),
                time_witness: time_witness.map_err(archive_refusal)?,
            });
            RowChangeResponse::Page(page)
        }
        restored => restored,
    })
}

/// The refusal of a cursor below the floor of an archive. Only a reader of every row is admitted to one (`require_every_row`).
pub(super) fn below_archive_floor(
    home: &CapturedHead, database: DatabaseId, after: u64, (floor, floor_time): (u64, Option<i64>),
) -> Reason {
    let (end, restores) = end_below_floor(home, after, floor);
    cursor_expired(to_wire(database), end, floor_time.map(Timestamp), restores)
}

fn wire_cut(cut: TimedCut) -> proto::Cut {
    proto::Cut { database_id: Bytes::copy_from_slice(&cut.basis.database_id()), position: Some(cut.basis.position()),
        time_micros: range_step::cut_time(cut.basis.position(), cut.system_time.0) }
}

fn sealed_target(sealed: &SealedDatabase, request: SealedChangeRange) -> Reply<u64> {
    let terminal = sealed.terminal();
    if let Some(beyond) = beyond_terminal(request.after, request.through, terminal) {
        return Err(unsealable(request.database, beyond));
    }
    sealed.head().check_not_undone(request.after).map_err(|error| refusal(&error))?;
    if let Some(requested) = request.through {
        sealed.head().check_not_undone(requested).map_err(|error| refusal(&error))?;
    }
    Ok(range_step::target(request.through, terminal))
}

fn registry_interruption(database: DatabaseId, changes: AdapterChanges) -> Reply<RowChangeResponse> {
    match changes {
        AdapterChanges::Expired { end, time, restores } => Err(cursor_expired(to_wire(database), end, time, restores)),
        AdapterChanges::Restored { past, cap_time } => Ok(RowChangeResponse::Restored {
            cap: past.cap(), at: past.at(), cap_time_micros: cap_time.map(|time| time.0),
        }),
        AdapterChanges::Touches { .. } => Err(Reason::IncompleteHistory(Empty {})),
    }
}

fn register_window(ids: impl Iterator<Item = u64>, window: &IndexedChangeWindow, interests: &mut InterestIndex) -> Reply<()> {
    for id in ids {
        if let Some(rows) = window.opening.rows(id) {
            interests.register(id, rows.clone(), 0, None)
                .map_err(|_| Reason::Internal(Empty {}))?;
        }
    }
    Ok(())
}

async fn indexed_rows(
    source: &SealedChanges<'_>, request: SealedChangeRange, window: &IndexedChangeWindow,
    ids: impl Iterator<Item = u64>, interests: &mut InterestIndex,
) -> Reply<RowChangeResponse> {
    register_window(ids, window, interests)?;
    let rows = if interests.is_empty() {
        RowChangeResponse::Page(proto::RowChangePage {
            after: request.after, through: Some(wire_cut(window.through)),
            left_out: Some(rtdb_adapter_api::typed::changes::left_out_to_wire(rtdb_changes::changes::LeftOut::Nothing)),
            ..Default::default()
        })
    } else {
        let read = TypedChangesRead {
            interests, after: request.after, through: Some(window.through.basis.position()),
            limit_groups: request.limit_groups, after_event: None, event_pages: None,
        };
        project_typed_changes(source, request.database, read).await?
    };
    Ok(rows)
}

async fn attach_opening(sealed: &SealedDatabase, database: DatabaseId, page: &mut proto::RowChangePage) -> Reply<TimedCut> {
    let cut = page.through.clone().ok_or(Reason::IncompleteHistory(Empty {}))?;
    let at = cut.told().ok().filter(|at| at.database == database.0).ok_or(Reason::IncompleteHistory(Empty {}))?;
    if at.position > 0 {
        opened_at(sealed, &cut).await?.attach(page);
    }
    Ok(TimedCut { basis: Cut::new(at.database, at.position),
        system_time: Timestamp(range_step::told_time(at.time_micros)) })
}

async fn comparison_birth(sealed: &SealedDatabase, cursor: Option<TimedCut>) -> Reply<Option<proto::ReadCutEvidence>> {
    let Some(cursor) = cursor else { return Ok(None); };
    match opened_at(sealed, &wire_cut(cursor)).await? {
        OpenedEnd::Inherited(birth) => Ok(Some(birth)),
        OpenedEnd::Frame { .. } => Err(Reason::IncompleteHistory(Empty {})),
    }
}

async fn sealed_response(
    sealed: &SealedDatabase, database: DatabaseId, rows: RowChangeResponse, registry: Option<&IndexedChangeWindow>,
) -> Reply<SealedChangeResponse> {
    let mut page = match rows {
        RowChangeResponse::Page(page) => page,
        restored @ RowChangeResponse::Restored { .. } => return Ok(SealedChangeResponse::Rows(restored)),
    };
    let through = attach_opening(sealed, database, &mut page).await?;
    let Some(window) = registry else {
        return Ok(SealedChangeResponse::Rows(RowChangeResponse::Page(page)));
    };
    let (frontier, changed) = window.frontier(through).ok_or(Reason::IncompleteHistory(Empty {}))?;
    let comparison_birth = comparison_birth(sealed, window.comparison_birth).await?;
    let prefix = proto::IndexedSealedChangesPage {
        page: Some(page), registry_frontier: Some(wire_pin(frontier)), comparison_birth,
    };
    registry_response(sealed, prefix, changed).await
}

async fn registry_response(
    sealed: &SealedDatabase, prefix: proto::IndexedSealedChangesPage, changed: Option<RegistryPin>,
) -> Reply<SealedChangeResponse> {
    let response = if let Some(changed) = changed {
        let mut terminal = proto::SealedChangesRegistryChanged {
            prefix: Some(prefix), registry_pin: Some(wire_pin(changed)), ..Default::default()
        };
        match opened_at(sealed, &wire_cut(changed.cut)).await? {
            OpenedEnd::Frame { sealed, frame } => (terminal.sealed, terminal.frame) = (Some(sealed), Some(frame)),
            OpenedEnd::Inherited(birth) => terminal.inherited = Some(birth),
        }
        SealedChangeResponse::RegistryChanged(terminal)
    } else {
        SealedChangeResponse::Indexed(prefix)
    };
    Ok(response)
}

fn wire_pin(pin: RegistryPin) -> proto::SealedChangesRegistryPin {
    proto::SealedChangesRegistryPin { cut: Some(wire_cut(pin.cut)), digest: Bytes::copy_from_slice(&pin.digest) }
}

async fn opened_at(sealed: &SealedDatabase, cut: &proto::Cut) -> Reply<OpenedEnd> {
    let at = cut.told().map_err(|_| Reason::Internal(Empty {}))?;
    let opening = sealed.cut_opening(at.position).await.map_err(|error| cut_refusal(&error, cut))?;
    OpenedEnd::of(opening, cut)
}

/// The refusal of a sealed cut that did not open.
pub(super) fn cut_refusal(error: &Anomaly, cut: &proto::Cut) -> Reason {
    if error.has_detail(public::CUT_UNSEALABLE) {
        return Reason::CutUnsealable(proto::CutUnsealable { cut: Some(cut.clone()), inherited_through: None });
    }
    refusal(error)
}

/// A terminally sealed history's head, read from its pinned restorable floor.
struct SealedChanges<'a> {
    sealed: &'a SealedDatabase,
}

#[async_trait::async_trait]
impl TypedChangeSource for SealedChanges<'_> {
    async fn definition(&self, table: &TableName, after: u64, inside: bool) -> crate::protocol::Outcome<FeedDefinition> {
        let head = self.sealed.head();
        read_feed_definition(head, &self.sealed.files(), table, (after, inside), applied_position(head))
            .await.map_err(|error| refusal(&error))
    }

    async fn touches(&self, request: AdapterChangesRequest) -> crate::protocol::Outcome<AdapterChanges> {
        read_adapter_changes_from_floor(self.sealed.head(), &self.sealed.files(), &request, self.sealed.pinned_floor().position)
            .await.map_err(|error| refusal(&error))
    }

    /// The page gets the opening of its cut from [`opened_at`], and none is paged by event.
    async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> crate::protocol::Outcome<()> { Ok(()) }
}

struct OwnerChanges<'a> {
    archive: &'a OwnerArchive,
    head: &'a CapturedHead,
    catalog: &'a CapturedHead,
    cells: Option<CellRange>,
    certificate: &'a ArchiveOwnerCertificate,
}

#[async_trait::async_trait]
impl LineClock for OwnerChanges<'_> {
    async fn time_at(&self, version: u64) -> rtdb_value::error::Result<Option<Timestamp>> {
        let files = self.archive.files();
        if let Some(time) = files.recorded_time(self.head, version).await? {
            return Ok(Some(time));
        }
        self.archive.cursor_time(Version(version)).await
    }
}

#[async_trait::async_trait]
impl TypedChangeSource for OwnerChanges<'_> {
    async fn definition(&self, table: &TableName, after: u64, inside: bool) -> crate::protocol::Outcome<FeedDefinition> {
        read_feed_definition(self.catalog, &self.archive.files(), table, (after, inside), self.certificate.version())
            .await.map_err(|error| refusal(&error))
    }

    async fn touches(&self, request: AdapterChangesRequest) -> crate::protocol::Outcome<AdapterChanges> {
        read_adapter_owner_changes(self.archive.home(), self.head,
            self.cells, &self.archive.files(), &request, self.certificate.version(), self.archive.floor().position, self)
            .await.map_err(archive_refusal)
    }

    /// The page carries the certificate of the archive, and none is paged by event.
    async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> crate::protocol::Outcome<()> { Ok(()) }
}

pub(super) fn archive_refusal(error: rtdb_value::error::Anomaly) -> Reason {
    if rtdb_database::errors::needs_cut_certificate(&error) {
        Reason::Unavailable(Empty {})
    } else {
        refusal(&error)
    }
}

fn unsealable(database: DatabaseId, position: u64) -> Reason {
    Reason::CutUnsealable(proto::CutUnsealable {
        cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(&database.0), position: Some(position), time_micros: None }),
        inherited_through: None,
    })
}

/// The refusal of a sealed read's error. A lost database's successor certificate is encoded by the installed verifier.
pub(super) fn sealed_error() -> impl Fn(SealedChangesError) -> Reason {
    move |error| sealed_refusal(error)
}

fn sealed_refusal(error: SealedChangesError) -> Reason {
    use proto::refusal::{BasisRetired, RetiredCause};
    let retired = |cause: RetiredCause| Reason::BasisRetired(BasisRetired { cause: cause.into(), floor: None, guard_index: None });
    match archive_told(unopened(&error)) {
        ArchiveTold::HoldExpired => retired(RetiredCause::HoldExpired),
        ArchiveTold::Disposed => retired(RetiredCause::Disposed),
        ArchiveTold::NoDecision => Reason::NoDecision(Empty {}),
        verdict @ (ArchiveTold::Gone | ArchiveTold::Error) => archive_failure(verdict, error),
    }
}

fn archive_failure(verdict: ArchiveTold, error: SealedChangesError) -> Reason {
    match (verdict, error) {
        (ArchiveTold::Gone, SealedChangesError::Gone(gone)) => crate::cell::heads::name_gone(gone),
        (ArchiveTold::Error, SealedChangesError::Read(error)) => refusal(&error),
        _ => Reason::Unavailable(Empty {}),
    }
}

pub(super) fn unopened(error: &SealedChangesError) -> Unopened {
    match error {
        SealedChangesError::HoldExpired => Unopened::HoldExpired,
        SealedChangesError::Disposed => Unopened::Disposed,
        SealedChangesError::NotSealed => Unopened::NotSealed,
        SealedChangesError::Gone(_) => Unopened::Gone,
        SealedChangesError::Read(_) => Unopened::Unread,
    }
}
