use rtdb_cell::head_access::{SealedChangesError, SealedChangesReader, SealedDatabase};
use rtdb_session::feeds::{AdapterChanges, AdapterChangesRequest, UNKNOWN_TABLE, read_adapter_changes_from_floor, read_definition, retained_changes::feed::{Poll, Wait}};
use rtdb_tx::typed::model::{Defined, TableName};

use crate::adapter::{TypedChangeSource, TypedChangesRead, project_typed_changes, sealed_exactly};
use crate::protocol::{DatabaseId, RowChangeResponse};

use super::*;

impl NodeHeads {
    pub fn attach_sealed_changes_reader(&self, reader: SealedChangesReader) {
        let _ = self.sealed_changes_reader.set(reader);
    }
}

impl BoundHeads {
    pub(super) async fn sealed_changes_pool(&self, id: uuid::Uuid) -> Reply<String> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        if self.principal.is_capability() {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
            Ok(watch.serving_pool().to_owned())
        } else {
            self.heads.access.sealed_binding(id, self.principal.user_id(), |name| {
                self.principal.authorize_right(name, Right::Read).is_ok()
            }).await.map_err(|error| refusal(&error))?.map(|binding| binding.pool).map_err(|failure| match failure {
                BindingRefusal::Gone(gone) => crate::heads::name_gone(gone),
                BindingRefusal::Unauthorized => Reason::Unauthorized(Empty {}),
            })
        }
    }

    pub(super) async fn sealed_changes_read(&self, request: proto::SealedChangesRequest) -> Reply<RowChangeResponse> {
        let id = uuid::Uuid::from_slice(&request.database_id)
            .map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let database = DatabaseId(*id.as_bytes());
        let pool = self.sealed_changes_pool(id).await?;
        // A selection of every place is granted only to the database's writer epoch, which a sealed read never binds.
        if request.selections.iter().any(crate::protocol::typed_wire::selects_every_place) {
            return Err(Reason::Unauthorized(Empty {}));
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
        let scope = self.principal.labels_on("").scope().cloned();
        let read = TypedChangesRead {
            selections: &request.selections, after: request.after, through: Some(target), limit_groups: request.limit_groups,
        };
        let source = SealedChanges { sealed: &sealed };
        let response = match project_typed_changes(&source, database, scope, read, Wait::Immediate).await? {
            Poll::Ready(RowChangeResponse::Page(mut page)) => {
                let cut = page.through.clone().ok_or(Reason::IncompleteHistory(Empty {}))?;
                if cut.position > 0 {
                    let exact = sealed.exact_seal(cut.position).await.map_err(|error| {
                        if error.code == rtdb_value::error::CUT_UNSEALABLE {
                            Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut.clone()) })
                        } else {
                            refusal(&error)
                        }
                    })?;
                    page.sealed = Some(sealed_exactly(exact, &cut)?);
                }
                RowChangeResponse::Page(page)
            }
            Poll::Ready(restored @ RowChangeResponse::Restored { .. }) => restored,
            Poll::Pending { .. } => return Err(Reason::IncompleteHistory(Empty {})),
        };
        self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error)?;
        if self.sealed_changes_pool(id).await? != pool {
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
        read_definition(self.sealed.head(), &self.sealed.files(), table).await.map_err(|error| {
            if error.code == UNKNOWN_TABLE { Reason::UnknownTable(Empty {}) } else { refusal(&error) }
        })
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
        SealedChangesError::Gone(gone) => crate::heads::name_gone(gone),
        SealedChangesError::Read(error) => refusal(&error),
    }
}
