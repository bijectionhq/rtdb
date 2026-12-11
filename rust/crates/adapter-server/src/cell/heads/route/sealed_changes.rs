use rtdb_value::labels::ReaderScope;
use rtdb_cell::head_access::{SealedChangesError, SealedChangesReader, SealedDatabase};
use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, read_adapter_changes_from_floor, read_definition, read_sealed_registry_window};
use rtdb_typed::interest::RegistryPin;
use rtdb_typed::model::{Defined, TableName};
use rtdb_value::coord::{Cut, TimedCut};
use rtdb_value::timestamp::Timestamp;

use crate::protocol::pages::{TypedChangeSource, TypedChangesRead, cursor_expired, project_typed_changes, sealed_exactly};
use crate::protocol::{RowChangeResponse, SealedChangeResponse, interests::{Admission, InterestIndex}};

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
                BindingRefusal::Gone(gone) => crate::cell::heads::name_gone(gone),
                BindingRefusal::Unauthorized => Reason::Unauthorized(Default::default()),
            })?;
            let name = binding.name.ok_or_else(|| Reason::Unauthorized(Default::default()))?;
            Ok((binding.pool, self.principal.reader_scope(&name)))
        }
    }

    pub(super) async fn sealed_changes_read(&self, decoded: DecodedSealedChanges) -> Reply<(SealedChangeResponse, InterestIndex)> {
        let request = decoded.range;
        let database = request.database;
        let id = uuid::Uuid::from_bytes(database.0);
        let (pool, scope) = self.sealed_read_scope(id).await?;
        let (mut interests, indexed) = decoded.interests.admit(scope.clone());
        // A selection of every place is granted only to the database's writer epoch, which a sealed read never binds.
        if interests.any_every_place() {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let reader = self.heads.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, id).await.map_err(sealed_error)?;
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
        let target = request.through.unwrap_or(terminal);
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
                        interests.register(id, rows.clone(), Admission::request(scope.clone()), None)
                            .expect("decoded sealed interest ids are distinct");
                    }
                }
                let rows = if interests.is_empty() {
                    RowChangeResponse::Page(proto::RowChangePage {
                        after: request.after, through: Some(wire_cut(window.through)), ..Default::default()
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
                if cut.position > 0 {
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
        sealed.check_family_closure().await.map_err(|error| refusal(&error))?;
        self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error)?;
        if self.sealed_read_scope(id).await? != (pool, scope) {
            return Err(Reason::Unavailable(Empty {}));
        }
        Ok((response, interests))
    }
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
}

#[async_trait::async_trait]
impl TypedChangeSource for SealedChanges<'_> {
    async fn definition(&self, table: &TableName) -> crate::protocol::Outcome<Defined> {
        read_definition(self.sealed.head(), &self.sealed.files(), table).await.map_err(|error| refusal(&error))
    }

    async fn touches(&self, request: AdapterChangesRequest) -> crate::protocol::Outcome<AdapterChanges> {
        read_adapter_changes_from_floor(self.sealed.head(), &self.sealed.files(), &request, self.sealed.pinned_floor().position)
            .await.map_err(|error| refusal(&error))
    }
}

fn unsealable(database: DatabaseId, position: u64) -> Reason {
    Reason::CutUnsealable(proto::refusal::CutUnsealable {
        cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(&database.0), position, time_micros: None }),
    })
}

pub(super) fn sealed_error(error: SealedChangesError) -> Reason {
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
        SealedChangesError::Gone(gone) => crate::cell::heads::name_gone(gone),
        SealedChangesError::Read(error) => refusal(&error),
    }
}
