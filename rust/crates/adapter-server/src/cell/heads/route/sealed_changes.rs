use rtdb_adapter_api::evidence::{certificate::CutVerifier, edep};
use rtdb_value::labels::ReaderScope;
use rtdb_cell::head_access::{ArchiveOwnerCertificate, ArchiveOwnerCut, ArchiveOwnerProof, OwnerArchive, SealedChangesError, SealedChangesReader, SealedDatabase};
use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, LineClock, OwnerFeed, read_adapter_changes_from_floor, read_adapter_owner_changes,
    read_definition, read_sealed_registry_window};
use rtdb_database::read_capture::CapturedHead;
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::certificate::{ReadKind, Selection};
use rtdb_value::cell::CellRange;
use rtdb_typed::interest::RegistryPin;
use rtdb_typed::model::{Defined, TableName};
use rtdb_value::coord::{Cut, TimedCut, Version};
use rtdb_value::timestamp::Timestamp;

use crate::data::{adapter::{feed_certificate_selection, next_feed_boundary, principal_pin_name}, decode::SealedChangeRange};
use crate::protocol::pages::{TypedChangeSource, TypedChangesRead, cursor_expired, feed_pin_refusal, feed_pin_replaced,
    frame_sealed_exactly, project_typed_changes, sealed_exactly};
use crate::protocol::{RowChangeResponse, SealedChangeResponse, interests::InterestIndex};

use super::*;

impl NodeHeads {
    pub fn attach_sealed_changes_reader(&self, reader: SealedChangesReader) {
        let _ = self.sealed_changes_reader.set(reader);
    }
}

impl BoundHeads {
    pub(super) async fn sealed_changes_pool(&self, id: uuid::Uuid) -> Reply<String> {
        self.sealed_read_scope(id).await.map(|(pool, _)| pool)
    }

    pub(super) async fn sealed_read_scope(&self, id: uuid::Uuid) -> Reply<(String, ReaderScope)> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        if let Some(capability) = self.principal.capability() {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_database(&self.heads, &self.principal, id, capability.label_coverage()).await.map_err(|error| refusal(&error))?;
            // The interval check binds the capability to this database; configured name rules never apply to a chain.
            Ok((watch.serving_pool().to_owned(), capability.reader_scope()))
        } else {
            let binding = self.heads.access.sealed_binding(id, self.principal.user_id(), |name| {
                name.is_some_and(|name| self.principal.authorize_right(name, Right::Read).is_ok())
            }).await.map_err(|error| refusal(&error))?.map_err(|failure| match failure {
                BindingRefusal::Gone(gone) => crate::cell::heads::name_gone(gone, self.cut_verifier()),
                BindingRefusal::Unauthorized => Reason::Unauthorized(Default::default()),
            })?;
            let name = binding.name.ok_or_else(|| Reason::Unauthorized(Default::default()))?;
            Ok((binding.pool, self.principal.reader_scope(&name)))
        }
    }

    async fn archive_pin(
        &self, request: SealedChangeRange, pool: &str, home: &CapturedHead,
    ) -> Reply<Option<rtdb_index::witness::PlaceCensusHold>> {
        let Some(id) = request.pin_id else { return Ok(None) };
        let name = principal_pin_name(&self.principal, id);
        let database = uuid::Uuid::from_bytes(request.database.0);
        let time = self.heads.access.feed_pin_witness(pool, database).await.map_err(|error| refusal(&error))?;
        home.named_feed_hold(&name, request.after, time).map(Some).map_err(|error| feed_pin_refusal(request.database, &error))
    }

    pub(super) async fn sealed_changes_read(&self, decoded: DecodedSealedChanges) -> Reply<(SealedChangeResponse, InterestIndex)> {
        let request = decoded.range;
        let database = request.database;
        let id = uuid::Uuid::from_bytes(database.0);
        let (pool, scope) = self.sealed_read_scope(id).await?;
        let (mut interests, indexed) = decoded.interests.admit(scope.clone());
        if scope != ReaderScope::Unrestricted && interests.any_every_place() {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let reader = self.heads.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        if let Some(owner) = decoded.owner_scope {
            let page = self.sealed_owner_changes(reader, request, &pool, &scope, &interests, owner).await?;
            return Ok((SealedChangeResponse::Rows(page), interests));
        }
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
        let pin = self.archive_pin(request, &pool, sealed.head()).await?;
        let terminal = sealed.terminal();
        if request.after > terminal {
            return Err(unsealable(database, request.after));
        }
        if let Some(requested) = request.through.filter(|&through| through > terminal) {
            return Err(unsealable(database, requested));
        }
        sealed.head().check_not_undone(request.after).map_err(|error| refusal(&error))?;
        if let Some(requested) = request.through {
            sealed.head().check_not_undone(requested).map_err(|error| refusal(&error))?;
        }
        let state = sealed.head().shard_placement().mark_fold_state();
        let placed_from = state.placed_from();
        let mut target = request.through.unwrap_or(terminal);
        let boundary = if placed_from != 0 {
            next_feed_boundary(state.trail().values(), request.after, placed_from)
        } else {
            None
        };
        if placed_from != 0 && request.after.saturating_add(1) < placed_from {
            target = target.min(placed_from - 1);
        }
        if let Some(at) = boundary {
            let cap = if request.after.checked_add(1) == Some(at) { at } else { at - 1 };
            target = target.min(cap);
        }
        let source = SealedChanges { sealed: &sealed, verifier: self.cut_verifier() };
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
                            .expect("decoded sealed interest ids are distinct");
                    }
                }
                let rows = if interests.is_empty() {
                    RowChangeResponse::Page(proto::RowChangePage {
                        after: request.after, through: Some(wire_cut(window.through)),
                        edep_evidence: edep::encode(
                            sealed.head().shard_placement().is_absent()
                                .then(|| sealed.head().owner_read_evidence().edep_at(window.through.basis.version()))
                                .transpose().map_err(|error| refusal(&error))?.flatten(),
                            source.edep_opening(window.through.basis.position()), source.cut_verifier(),
                        ).map_err(|error| refusal(&error))?,
                        ..Default::default()
                    })
                } else {
                    let read = TypedChangesRead {
                        interests: &interests, after: request.after, through: Some(window.through.basis.position()),
                        limit_groups: request.limit_groups, after_event: None, event_pages: None,
                    };
                    project_typed_changes(&source, database, read).await?
                };
                (rows, Some((window, memory)))
            }
            Some(Err(AdapterChanges::Expired { floor, floor_time, last_restore })) => {
                let cut = proto::Cut { database_id: Bytes::copy_from_slice(&database.0), position: floor,
                    time_micros: floor_time.map(|time| time.0) };
                return Err(cursor_expired(cut, last_restore));
            }
            Some(Err(AdapterChanges::Restored { cap, at, cap_time })) => {
                (RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) }, None)
            }
            Some(Err(AdapterChanges::Touches { .. })) => return Err(Reason::IncompleteHistory(Empty {})),
            None => {
                let read = TypedChangesRead {
                    interests: &interests, after: request.after, through: Some(target), limit_groups: request.limit_groups,
                    after_event: None, event_pages: None,
                };
                (project_typed_changes(&source, database, read).await?, None)
            }
        };
        let response = match rows {
            RowChangeResponse::Page(mut page) => {
                let cut = page.through.clone().ok_or(Reason::IncompleteHistory(Empty {}))?;
                if placed_from != 0 && cut.position >= placed_from {
                    let archive = self.heads.access.open_owner_archive(reader, &pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
                    let selection = feed_certificate_selection(sealed.head(), &interests)?;
                    page.placement_boundary = boundary == Some(cut.position) && request.after.checked_add(1) == Some(cut.position);
                    let kind = if page.placement_boundary {
                        ReadKind::FeedBoundary { after: request.after }
                    } else {
                        ReadKind::Feed { after: request.after }
                    };
                    let certificate = archive.certify_feed(Version(cut.position), &selection, &kind).await.map_err(archive_refusal)?;
                    page.certificate = Some(rtdb_adapter_api::evidence::certificate::encode_evidence(&certificate, self.cut_verifier()).map_err(archive_refusal)?);
                } else if placed_from != 0 && cut.position > 0 {
                    let exact = sealed.exact_cut_frame(cut.position).await.map_err(archive_refusal)?;
                    let (seal, frame) = frame_sealed_exactly(exact, &cut)?;
                    page.sealed = Some(seal);
                    page.frame = Some(frame);
                } else if cut.position > 0 {
                    page.sealed = Some(exact_at(&sealed, &cut).await?);
                }
                if let Some((window, _memory)) = &registry {
                    let through = TimedCut { basis: Cut::new(database.0, cut.position),
                        system_time: cut.time_micros.map(Timestamp).unwrap_or(Timestamp::MIN) };
                    let (frontier, changed) = window.frontier(through).ok_or(Reason::IncompleteHistory(Empty {}))?;
                    let prefix = proto::IndexedSealedChangesPage { page: Some(page), registry_frontier: Some(wire_pin(frontier)) };
                    if let Some(changed) = changed {
                        let seal = exact_at(&sealed, &wire_cut(changed.cut)).await?;
                        SealedChangeResponse::RegistryChanged(proto::SealedChangesRegistryChanged {
                            prefix: Some(prefix), registry_pin: Some(wire_pin(changed)), sealed: Some(seal),
                        })
                    } else {
                        SealedChangeResponse::Indexed(prefix)
                    }
                } else {
                    SealedChangeResponse::Rows(RowChangeResponse::Page(page))
                }
            }
            restored @ RowChangeResponse::Restored { .. } => SealedChangeResponse::Rows(restored),
        };
        sealed.check_family_closure(None).await.map_err(|error| refusal(&error))?;
        self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
        let (current_pool, current_scope) = self.sealed_read_scope(id).await?;
        if current_pool != pool || current_scope != scope {
            return Err(Reason::Unavailable(Empty {}));
        }
        if let Some(expected) = pin
            && self.archive_pin(request, &pool, sealed.head()).await?.as_ref() != Some(&expected)
        {
            return Err(feed_pin_replaced(database, expected.from.0));
        }
        Ok((response, interests))
    }

    async fn sealed_owner_changes(
        &self, reader: &SealedChangesReader, request: crate::data::decode::SealedChangeRange, pool: &str,
        scope: &ReaderScope, interests: &InterestIndex, owner: crate::data::decode::DecodedOwnerScope,
    ) -> Reply<RowChangeResponse> {
        if self.writer_epoch.is_some() || !interests.tables().eq(std::iter::once(&owner.table)) {
            return Err(Reason::InvalidRequest(Empty {}));
        }
        let id = uuid::Uuid::from_bytes(request.database.0);
        let mut archive = self.heads.access.open_owner_archive(reader, pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
        let home = archive.home();
        let pin = self.archive_pin(request, pool, home).await?;
        let floor = archive.floor();
        if request.after < floor.position {
            return Err(cursor_expired(proto::Cut {
                database_id: Bytes::copy_from_slice(&request.database.0), position: floor.position, time_micros: floor.time_micros,
            }, None));
        }
        home.check_not_undone(request.after).map_err(|error| refusal(&error))?;
        let table = owner.table.table_ref();
        let oid = home.state().snapshot().table_entry(&table).ok_or(Reason::Unindexed(Empty {}))?.oid;
        let selection = Selection { tables: vec![oid], windows: vec![owner.cells] };
        let after = Version(request.after);
        let target = Version(request.through.unwrap_or(u64::MAX));
        if owner.hint.is_none_or(|hint| hint == ShardId::HOME)
            && self.heads.access.advance_idle_owner_time(pool, &archive, after, target).await.map_err(archive_refusal)?
        {
            archive = self.heads.access.open_owner_archive(reader, pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
        }
        let certificate = archive.certify(after, target, &selection, owner.hint, false).await.map_err(archive_refusal)?;
        let response = render_owner_page(&archive, certificate, request.database, &owner, TypedChangesRead {
            interests, after: after.0, through: request.through, limit_groups: request.limit_groups,
            after_event: None, event_pages: None,
        }, None, self.cut_verifier()).await?;
        archive.check_family_closure().await.map_err(|error| refusal(&error))?;
        if archive.terminal() {
            self.heads.access.confirm_sealed_hold(reader, pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
        }
        if self.sealed_read_scope(id).await? != (pool.to_owned(), scope.clone()) {
            return Err(Reason::Unavailable(Empty {}));
        }
        if let Some(expected) = pin {
            let current = self.heads.access.open_owner_archive(reader, pool, id).await.map_err(sealed_error(self.cut_verifier()))?;
            if self.archive_pin(request, pool, current.home()).await?.as_ref() != Some(&expected) {
                return Err(feed_pin_replaced(request.database, expected.from.0));
            }
        }
        Ok(response)
    }

}

pub(super) async fn render_owner_page<A: Sync>(
    archive: &OwnerArchive, certificate: ArchiveOwnerCut, database: DatabaseId,
    owner: &crate::data::decode::DecodedOwnerScope, read: TypedChangesRead<'_, A>,
    live: Option<(&rtdb_cell::head_access::LiveOwner, &CapturedHead)>, verifier: Option<&'static dyn CutVerifier>,
) -> Reply<RowChangeResponse> {
    let boundary_page = |evidence: rtdb_history::evidence::PlacedEvidence| -> Reply<RowChangeResponse> {
        // The boundary's cut is rendered from the certificate's own version, which the installed verifier encodes.
        let certificate = rtdb_adapter_api::evidence::certificate::encode_evidence(&evidence, verifier).map_err(archive_refusal)?;
        Ok(RowChangeResponse::Page(proto::RowChangePage {
            after: read.after,
            through: Some(proto::Cut { database_id: Bytes::copy_from_slice(&database.0), position: certificate.version, time_micros: None }),
            placement_boundary: true,
            edep_evidence: None,
            certificate: Some(certificate),
            ..Default::default()
        }))
    };
    Ok(match certificate {
        ArchiveOwnerCut::Boundary(certificate) => boundary_page(certificate)?,
        ArchiveOwnerCut::Page { certificate, owner: verified } => {
            let owner_id = ShardId(verified.owner);
            let version = certificate.version();
            let head = if let Some((seat, head)) = live {
                if seat.shard != owner_id || Some(seat.database) != certificate.owner_database(owner_id) {
                    return Err(Reason::IncompleteHistory(Empty {}));
                }
                head.clone()
            } else {
                archive.owner_head(&certificate, owner_id).await.map_err(archive_refusal)?
            };
            let dependency = head.owner_read_evidence().edep_at(Version(version)).map_err(archive_refusal)?;
            let catalog = if live.is_some() { &head } else { archive.home() };
            let (cells, opening) = match certificate.proof().map_err(archive_refusal)? {
                ArchiveOwnerProof::SingleLog { .. } => ((owner.cells != CellRange::ALL).then_some(owner.cells), edep::Opening::SingleLog),
                ArchiveOwnerProof::Placed { .. } => (Some(owner.cells), edep::Opening::CriticalPlaced),
            };
            let source = OwnerChanges { archive, head: &head, catalog, owner: owner_id, cells, certificate: &certificate, opening, verifier };
            let response = project_typed_changes(&source, database, TypedChangesRead {
                through: Some(version), ..read
            }).await?;
            match response {
                RowChangeResponse::Page(mut page) => {
                    let through = page.through.as_mut().ok_or(Reason::IncompleteHistory(Empty {}))?;
                    through.time_micros = archive.cursor_time(&certificate, owner_id, Version(through.position))
                        .await.map_err(archive_refusal)?.map(|time| time.0);
                    // Cell completeness is carried by the owner proof, not by an interest's lexical row ranges.
                    page.range_completeness.clear();
                    use rtdb_adapter_api::evidence::certificate as wire;
                    let (proof, time_witness) = match certificate.proof().map_err(archive_refusal)? {
                        ArchiveOwnerProof::SingleLog { frame, witness } => (
                            wire::encode_single_log(version, frame),
                            witness.map(wire::encode_single_log_time_witness).transpose(),
                        ),
                        ArchiveOwnerProof::Placed { certificate, witness } => (
                            wire::encode_evidence(&certificate, verifier),
                            witness.as_ref().map(|witness| wire::encode_time_witness(witness, verifier)).transpose(),
                        ),
                    };
                    page.owner_complete_through = Some(proto::OwnerCompleteThrough {
                        owner: verified.owner, epoch: verified.epoch, version,
                        time_micros: verified.time.map(|time| time.0),
                        certificate: Some(proof.map_err(archive_refusal)?),
                        time_witness: time_witness.map_err(archive_refusal)?,
                        edep_evidence: edep::encode(dependency, opening, verifier).map_err(archive_refusal)?,
                    });
                    RowChangeResponse::Page(page)
                }
                restored => restored,
            }
        }
    })
}

fn wire_cut(cut: TimedCut) -> proto::Cut {
    proto::Cut { database_id: Bytes::copy_from_slice(&cut.basis.database_id()), position: cut.basis.position(),
        time_micros: (cut.basis.position() > 0).then_some(cut.system_time.0) }
}

fn wire_pin(pin: RegistryPin) -> proto::SealedChangesRegistryPin {
    proto::SealedChangesRegistryPin { cut: Some(wire_cut(pin.cut)), digest: Bytes::copy_from_slice(&pin.digest) }
}

async fn exact_at(sealed: &SealedDatabase, cut: &proto::Cut) -> Reply<proto::SealEvidence> {
    let exact = sealed.exact_seal(cut.position).await.map_err(|error| {
        if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutUnsealable)) {
            Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut.clone()) })
        } else {
            refusal(&error)
        }
    })?;
    sealed_exactly(exact, cut)
}

/// A terminally sealed history's head, read from its pinned restorable floor.
struct SealedChanges<'a> {
    sealed: &'a SealedDatabase,
    verifier: Option<&'static dyn CutVerifier>,
}

#[async_trait::async_trait]
impl TypedChangeSource for SealedChanges<'_> {
    fn edep_opening(&self, version: u64) -> edep::Opening {
        let first = self.sealed.head().shard_placement().mark_fold_state().placed_from();
        edep::Opening::from_placed(first > 0 && version >= first)
    }
    fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> { self.verifier }

    async fn definition(&self, table: &TableName) -> crate::protocol::Outcome<Defined> {
        read_definition(self.sealed.head(), &self.sealed.files(), table).await.map_err(|error| refusal(&error))
    }

    async fn touches(&self, request: AdapterChangesRequest) -> crate::protocol::Outcome<AdapterChanges> {
        read_adapter_changes_from_floor(self.sealed.head(), &self.sealed.files(), &request, self.sealed.pinned_floor().position)
            .await.map_err(|error| refusal(&error))
    }
}

struct OwnerChanges<'a> {
    archive: &'a OwnerArchive,
    head: &'a CapturedHead,
    catalog: &'a CapturedHead,
    owner: ShardId,
    cells: Option<CellRange>,
    certificate: &'a ArchiveOwnerCertificate,
    opening: edep::Opening,
    verifier: Option<&'static dyn CutVerifier>,
}

#[async_trait::async_trait]
impl LineClock for OwnerChanges<'_> {
    async fn time_at(&self, version: u64) -> rtdb_value::error::Result<Option<Timestamp>> {
        let files = self.archive.files();
        if let Some(time) = files.recorded_time(self.head, version).await? {
            return Ok(Some(time));
        }
        self.archive.cursor_time(self.certificate, self.owner, Version(version)).await
    }
}

#[async_trait::async_trait]
impl TypedChangeSource for OwnerChanges<'_> {
    fn edep_opening(&self, _: u64) -> edep::Opening { self.opening }
    fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> { self.verifier }

    async fn definition(&self, table: &TableName) -> crate::protocol::Outcome<Defined> {
        read_definition(self.catalog, &self.archive.files(), table).await.map_err(|error| refusal(&error))
    }

    async fn touches(&self, request: AdapterChangesRequest) -> crate::protocol::Outcome<AdapterChanges> {
        read_adapter_owner_changes(self.archive.home(), OwnerFeed { shard: self.owner, head: self.head },
            self.cells, &self.archive.files(), &request, self.certificate.version(), self.archive.floor().position, self)
            .await.map_err(archive_refusal)
    }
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
        cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(&database.0), position, time_micros: None }),
    })
}

/// The refusal of a sealed read's error. A lost database's successor certificate is encoded by the installed verifier.
pub(super) fn sealed_error(verifier: Option<&'static dyn CutVerifier>) -> impl Fn(SealedChangesError) -> Reason {
    move |error| sealed_refusal(error, verifier)
}

fn sealed_refusal(error: SealedChangesError, verifier: Option<&'static dyn CutVerifier>) -> Reason {
    use proto::refusal::{BasisRetired, RetiredCause};
    match error {
        SealedChangesError::HoldExpired => Reason::BasisRetired(BasisRetired {
            cause: RetiredCause::HoldExpired.into(),
            floor: None,
            guard_index: None,
        }),
        SealedChangesError::Disposed => Reason::BasisRetired(BasisRetired {
            cause: RetiredCause::Disposed.into(),
            floor: None,
            guard_index: None,
        }),
        SealedChangesError::NotSealed => Reason::NoDecision(Empty {}),
        SealedChangesError::Gone(gone) => crate::cell::heads::name_gone(gone, verifier),
        SealedChangesError::Read(error) => refusal(&error),
    }
}
