use rtdb_value::coord::DatabaseId;
use rtdb_value::labels::ReaderScope;
use rtdb_cell::head_access::{SealedChangesError, SealedChangesReader, SealedDatabase};
use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, read_adapter_changes_from_floor, read_definition};
use rtdb_typed::model::{Defined, TableName};

use crate::protocol::pages::{TypedChangeSource, TypedChangesRead, project_typed_changes, sealed_exactly};
use crate::protocol::{RowChangeResponse, interests::InterestIndex};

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

    pub(super) async fn sealed_changes_read(&self, request: proto::SealedChangesRequest) -> Reply<RowChangeResponse> {
        let id = uuid::Uuid::from_slice(&request.database_id)
            .map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let (pool, scope) = self.sealed_read_scope(id).await?;
        let interests = &InterestIndex::of(&request.interests, scope.clone()).map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let database = DatabaseId(*id.as_bytes());
        // A selection of every place is granted only to the database's writer epoch, which a sealed read never binds.
        if interests.any_every_place() {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let reader = self.heads.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let sealed = self.heads.access.open_sealed_changes(reader, &pool, id).await.map_err(sealed_error)?;
        let terminal = sealed.terminal();
        if request.after > terminal {
            return Err(unsealable(&request.database_id, request.after));
        }
        if let Some(requested) = request.through.filter(|&through| through > terminal) {
            return Err(unsealable(&request.database_id, requested));
        }
        sealed.head().check_not_undone(request.after).map_err(|error| refusal(&error))?;
        if let Some(requested) = request.through {
            sealed.head().check_not_undone(requested).map_err(|error| refusal(&error))?;
        }
        let target = request.through.unwrap_or(terminal);
        let read = TypedChangesRead {
            interests, after: request.after, through: Some(target), limit_groups: request.limit_groups,
            after_event: None, event_pages: None,
        };
        let source = SealedChanges { sealed: &sealed };
        let response = match project_typed_changes(&source, database, read).await? {
            RowChangeResponse::Page(mut page) => {
                let cut = page.through.clone().ok_or(Reason::IncompleteHistory(Empty {}))?;
                if cut.position > 0 {
                    let exact = sealed.exact_seal(cut.position).await.map_err(|error| {
                        if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutUnsealable)) {
                            Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut.clone()) })
                        } else {
                            refusal(&error)
                        }
                    })?;
                    page.sealed = Some(sealed_exactly(exact, &cut)?);
                }
                RowChangeResponse::Page(page)
            }
            restored @ RowChangeResponse::Restored { .. } => restored,
        };
        sealed.check_family_closure().await.map_err(|error| refusal(&error))?;
        self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error)?;
        if self.sealed_read_scope(id).await? != (pool, scope) {
            return Err(Reason::Unavailable(Empty {}));
        }
        Ok(response)
    }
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

fn unsealable(database_id: &Bytes, position: u64) -> Reason {
    Reason::CutUnsealable(proto::refusal::CutUnsealable {
        cut: Some(proto::Cut { database_id: database_id.clone(), position, time_micros: None }),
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
