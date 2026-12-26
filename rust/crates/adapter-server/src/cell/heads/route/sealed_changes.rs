use rtdb_adapter_api::evidence::edep;
use rtdb_auth::{AnswerRelease, ConfiguredRead};
use rtdb_value::labels::ReaderScope;
use rtdb_cell::head_access::{ArchiveOwnerCertificate, ArchiveOwnerCut, OwnerArchive, SealedChangesError, SealedDatabase};
use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, FeedDefinition, LineClock, applied_position, end_below_floor, read_adapter_changes_from_floor, read_adapter_owner_changes,
    read_feed_definition, read_sealed_registry_window};
use rtdb_database::read_capture::CapturedHead;
use rtdb_history::certificate::Selection;
use rtdb_index_witness::witness::PlaceCensusHold;
use rtdb_domain::cell::CellRange;
use rtdb_typed::interest::RegistryPin;
use rtdb_typed::model::TableName;
use rtdb_value::coord::{Cut, TimedCut, Version};
use rtdb_value::timestamp::Timestamp;

use crate::protocol::principal::principal_pin_name;
use crate::protocol::decode::data::SealedChangeRange;
use crate::protocol::pages::{OpenedEnd, TypedChangeSource, TypedChangesRead, cursor_expired, live_hold, project_typed_changes};
use crate::protocol::{RowChangeResponse, SealedChangeResponse, database::to_wire, interests::InterestIndex};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_step;

use super::{page_step::beyond_terminal, told_step::{ArchiveTold, Unopened, archive_told}, *};

impl BoundHeads {
    pub(super) async fn sealed_read_scope(&self, id: uuid::Uuid) -> Reply<(AdmittedDatabase, String, ReaderScope)> {
        if !stands_without_epoch(self.writer_epoch) {
            return Err(Reason::Forbidden(Empty {}));
        }
        if let Some(capability) = self.principal.capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            let confirmed = watch.confirm_database(&self.heads, &self.principal, id, capability.label_coverage()).await;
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
        &self, id: uuid::Uuid, admitted: AdmittedDatabase, pool: &str, scope: &ReaderScope,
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
    pub(super) async fn sealed_read_release(&self, id: uuid::Uuid) -> Reply<AnswerRelease> {
        if self.principal.capability().is_some() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            return watch.release_sealed_page(&self.heads, &self.principal, id, Duration::ZERO).await.map_err(|error| refusal(&error));
        }
        let (_, _, name) = self.configured_sealed_binding(id).await?;
        self.renewed().await?.principal().configured_read(&name).map(ConfiguredRead::into_answer_release).map_err(|error| refusal(&error))
    }

    /// The proof of the audience, the pool and the published name of the sealed database `id` that the configured caller may read.
    async fn configured_sealed_binding(&self, id: uuid::Uuid) -> Reply<(AdmittedDatabase, String, String)> {
        let binding = self.heads.access.sealed_binding(id, self.principal.tenant_member(), |name| {
            granted(name, |name| self.principal.authorize_scoped(name, Right::Read))
        }).await.map_err(|error| refusal(&error))?.map_err(crate::cell::heads::unbound)?;
        let name = binding.name.ok_or_else(|| Reason::Unauthorized(Default::default()))?;
        Ok((binding.database, binding.pool, name))
    }

    async fn archive_pin(
        &self, request: SealedChangeRange, pool: &str, home: &CapturedHead, bound: Option<&PlaceCensusHold>,
    ) -> Reply<Option<PlaceCensusHold>> {
        let Some(id) = request.pin_id else { return Ok(None) };
        let name = principal_pin_name(&self.principal, id);
        let database = uuid::Uuid::from_bytes(request.database.0);
        let time = self.heads.access.feed_pin_witness(pool, database).await.map_err(|error| refusal(&error))?;
        live_hold(request.database, home.named_feed_hold(&name, request.after, time, bound)).map(Some)
    }

    pub(super) async fn sealed_changes_read(
        &self, decoded: DecodedSealedChanges,
    ) -> Reply<(Cleared<SealedChangeResponse>, InterestIndex, AnswerRelease)> {
        let request = decoded.range;
        let database = request.database;
        let id = uuid::Uuid::from_bytes(database.0);
        let (admitted, pool, scope) = self.sealed_read_scope(id).await?;
        crate::protocol::change_feed::require_feed_visibility(&scope)?;
        let (mut interests, indexed) = decoded.interests.admit(scope.clone());
        let reader = self.heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        if let Some(owner) = decoded.owner_scope {
            let (page, release) = self.sealed_owner_changes(reader, request, (admitted, &pool), &scope, &interests, owner, &decoded.work).await?;
            return Ok((page, interests, release));
        }
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, admitted).await.map_err(sealed_error())?;
        let pin = self.archive_pin(request, &pool, sealed.head(), None).await?;
        let terminal = sealed.terminal();
        if let Some(beyond) = beyond_terminal(request.after, request.through, terminal) {
            return Err(unsealable(database, beyond));
        }
        sealed.head().check_not_undone(request.after).map_err(|error| refusal(&error))?;
        if let Some(requested) = request.through {
            sealed.head().check_not_undone(requested).map_err(|error| refusal(&error))?;
        }
        let target = range_step::target(request.through, terminal);
        let source = SealedChanges { sealed: &sealed };
        let registry = if indexed.is_empty() {
            None
        } else {
            Some(read_sealed_registry_window(sealed.head(), &sealed.files(), request.after, target,
                sealed.pinned_floor().position, &indexed, &scope, decoded.expected_registry_digest).await.map_err(|error| refusal(&error))?)
        };
        let (rows, registry) = match registry {
            Some(Ok((window, memory))) => {
                for &id in indexed.keys() {
                    if let Some(rows) = window.opening.rows(id) {
                        interests.register(id, rows.clone(), 0, None)
                            .map_err(|_| Reason::Internal(Empty {}))?;
                    }
                }
                let rows = if interests.is_empty() {
                    RowChangeResponse::Page(proto::RowChangePage {
                        after: request.after, through: Some(wire_cut(window.through)),
                        edep_evidence: edep::encode(
                            sealed.head().owner_read_evidence().edep_at(window.through.basis.version()).map_err(|error| refusal(&error))?,
                            edep::Opening::from_placed(sealed.head().state().meta.placed()), window.through.basis.position(),
                        ).map_err(|error| refusal(&error))?,
                        left_out: Some(rtdb_adapter_api::typed::changes::left_out_to_wire(rtdb_typed::changes::LeftOut::Nothing)),
                        ..Default::default()
                    })
                } else {
                    let read = TypedChangesRead {
                        interests: &interests, after: request.after, through: Some(window.through.basis.position()),
                        limit_groups: request.limit_groups, after_event: None, event_pages: None, holds_nothing_at: None,
                    };
                    project_typed_changes(&source, database, read).await?
                };
                (rows, Some((window, memory)))
            }
            Some(Err(AdapterChanges::Expired { end, time, restores })) => return Err(cursor_expired(to_wire(database), end, time, restores)),
            Some(Err(AdapterChanges::Restored { past, cap_time })) => {
                (RowChangeResponse::Restored { cap: past.cap(), at: past.at(), cap_time_micros: cap_time.map(|time| time.0) }, None)
            }
            Some(Err(AdapterChanges::Touches { .. })) => return Err(Reason::IncompleteHistory(Empty {})),
            None => {
                let read = TypedChangesRead {
                    interests: &interests, after: request.after, through: Some(target), limit_groups: request.limit_groups,
                    after_event: None, event_pages: None, holds_nothing_at: None,
                };
                (project_typed_changes(&source, database, read).await?, None)
            }
        };
        let response = match rows {
            RowChangeResponse::Page(mut page) => {
                let cut = page.through.clone().ok_or(Reason::IncompleteHistory(Empty {}))?;
                let at = cut.told().ok().filter(|at| at.database == database.0).ok_or(Reason::IncompleteHistory(Empty {}))?;
                if at.position > 0 {
                    opened_at(&sealed, &cut).await?.attach(&mut page);
                }
                if let Some((window, _memory)) = &registry {
                    let through = TimedCut { basis: Cut::new(at.database, at.position),
                        system_time: Timestamp(range_step::told_time(at.time_micros)) };
                    let (frontier, changed) = window.frontier(through).ok_or(Reason::IncompleteHistory(Empty {}))?;
                    let comparison_birth = match window.comparison_birth {
                        None => None,
                        Some(cursor) => match opened_at(&sealed, &wire_cut(cursor)).await? {
                            OpenedEnd::Inherited(birth) => Some(birth),
                            OpenedEnd::Frame { .. } => return Err(Reason::IncompleteHistory(Empty {})),
                        },
                    };
                    let prefix = proto::IndexedSealedChangesPage {
                        page: Some(page), registry_frontier: Some(wire_pin(frontier)), comparison_birth,
                    };
                    if let Some(changed) = changed {
                        let mut terminal = proto::SealedChangesRegistryChanged {
                            prefix: Some(prefix), registry_pin: Some(wire_pin(changed)), ..Default::default()
                        };
                        match opened_at(&sealed, &wire_cut(changed.cut)).await? {
                            OpenedEnd::Frame { sealed, frame } => (terminal.sealed, terminal.frame) = (Some(sealed), Some(frame)),
                            OpenedEnd::Inherited(birth) => terminal.inherited = Some(birth),
                        }
                        SealedChangeResponse::RegistryChanged(terminal)
                    } else {
                        SealedChangeResponse::Indexed(prefix)
                    }
                } else {
                    SealedChangeResponse::Rows(RowChangeResponse::Page(page))
                }
            }
            restored @ RowChangeResponse::Restored { .. } => SealedChangeResponse::Rows(restored),
        };
        let response = sealed.clear_family(&decoded.work, response).await.map_err(|error| refusal(&error))?;
        self.heads.access.confirm_sealed_hold(reader, &pool, admitted).await.map_err(sealed_error())?;
        self.confirm_reader(id, admitted, &pool, &scope).await?;
        if pin.is_some() { self.archive_pin(request, &pool, sealed.head(), pin.as_ref()).await?; }
        let release = self.sealed_read_release(id).await?;
        Ok((response, interests, release))
    }

    async fn sealed_owner_changes(
        &self, reader: &SealedChangesReader, request: crate::protocol::decode::data::SealedChangeRange, (admitted, pool): (AdmittedDatabase, &str),
        scope: &ReaderScope, interests: &InterestIndex, owner: crate::protocol::decode::data::DecodedOwnerScope,
        report: &rtdb_typed::read::ReadReport,
    ) -> Reply<(Cleared<SealedChangeResponse>, AnswerRelease)> {
        if !range_step::reads_owner(stands_without_epoch(self.writer_epoch), interests.tables().eq(std::iter::once(&owner.table))) {
            return Err(Reason::InvalidRequest(Default::default()));
        }
        let id = uuid::Uuid::from_bytes(request.database.0);
        let mut archive = self.heads.access.open_owner_archive(reader, pool, admitted).await.map_err(sealed_error())?;
        let home = archive.home();
        let pin = self.archive_pin(request, pool, home, None).await?;
        let floor = archive.floor();
        if range_step::is_below_floor(request.after, floor.position) {
            return Err(below_archive_floor(home, request.database, request.after, floor));
        }
        home.check_not_undone(request.after).map_err(|error| refusal(&error))?;
        let table = owner.table.table_ref();
        let oid = home.state().snapshot().table_entry(&table).ok_or(Reason::Unindexed(Empty {}))?.oid;
        let selection = Selection { tables: vec![oid], windows: vec![owner.cells] };
        let after = Version(request.after);
        let target = Version(range_step::target(request.through, u64::MAX));
        if page_step::may_advance_home(owner.hint, rtdb_value::coord::HOME_OWNER)
            && self.heads.access.advance_idle_owner_time(pool, &archive, after, target).await.map_err(archive_refusal)?
        {
            archive = self.heads.access.open_owner_archive(reader, pool, admitted).await.map_err(sealed_error())?;
        }
        let certificate = archive.certify(after, target, &selection, owner.hint, false).await.map_err(archive_refusal)?;
        let response = render_owner_page(&archive, certificate, request.database, &owner, TypedChangesRead {
            interests, after: after.0, through: request.through, limit_groups: request.limit_groups,
            after_event: None, event_pages: None, holds_nothing_at: None,
        }, None).await?;
        let response = archive.clear_family(report, SealedChangeResponse::Rows(response)).await.map_err(|error| refusal(&error))?;
        if archive.terminal() {
            self.heads.access.confirm_sealed_hold(reader, pool, admitted).await.map_err(sealed_error())?;
        }
        self.confirm_reader(id, admitted, pool, scope).await?;
        if pin.is_some() {
            let current = self.heads.access.open_owner_archive(reader, pool, admitted).await.map_err(sealed_error())?;
            self.archive_pin(request, pool, current.home(), pin.as_ref()).await?;
        }
        let release = self.sealed_read_release(id).await?;
        Ok((response, release))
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
            let dependency = head.owner_read_evidence().edep_at(Version(version)).map_err(archive_refusal)?;
            let catalog = if live.is_some() { &head } else { archive.home() };
            let cells = (owner.cells != CellRange::ALL).then_some(owner.cells);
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
                        edep_evidence: edep::encode(dependency, edep::Opening::SingleLog, version).map_err(archive_refusal)?,
                    });
                    RowChangeResponse::Page(page)
                }
                restored => restored,
            })
}

/// The refusal of a cursor below the floor of an archive. Only a reader of every row is admitted to one (`require_feed_visibility`).
pub(super) fn below_archive_floor(
    home: &CapturedHead, database: DatabaseId, after: u64, floor: rtdb_log::restorable_floor::RestorableFloor,
) -> Reason {
    let (end, restores) = end_below_floor(home, after, floor.position);
    cursor_expired(to_wire(database), end, floor.time_micros.map(Timestamp), restores)
}

fn wire_cut(cut: TimedCut) -> proto::Cut {
    proto::Cut { database_id: Bytes::copy_from_slice(&cut.basis.database_id()), position: Some(cut.basis.position()),
        time_micros: range_step::cut_time(cut.basis.position(), cut.system_time.0) }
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
    if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutUnsealable)) {
        return Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut.clone()), inherited_through: None });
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
    Reason::CutUnsealable(proto::refusal::CutUnsealable {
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
    match (archive_told(unopened(&error)), error) {
        (ArchiveTold::HoldExpired, _) => retired(RetiredCause::HoldExpired),
        (ArchiveTold::Disposed, _) => retired(RetiredCause::Disposed),
        (ArchiveTold::NoDecision, _) => Reason::NoDecision(Empty {}),
        (ArchiveTold::Gone, SealedChangesError::Gone(gone)) => crate::cell::heads::name_gone(gone),
        (ArchiveTold::Error, SealedChangesError::Read(error)) => refusal(&error),
        (ArchiveTold::Gone | ArchiveTold::Error, _) => Reason::Unavailable(Empty {}),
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
