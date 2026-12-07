use rtdb_cell::head_access::{SealedChangesError, SealedChangesReader};
use rtdb_session::feeds::{AdapterChanges, AdapterChangesRequest, read_adapter_changes_from_floor, retained_changes::feed::{Poll, Wait}};

use crate::adapter::{cursor_expired, project_adapter_changes, sealed_exactly};
use crate::protocol::{ChangeResponse, DatabaseId};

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
        match self.principal.workload_grant() {
            Some(grant) if matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct) => {
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
                Ok(watch.serving_pool().to_owned())
            }
            Some(_) => Err(Reason::Forbidden(Empty {})),
            None => self.heads.access.sealed_binding(id, self.principal.user_id(), |name| {
                self.principal.authorize_database(name, DatabaseAccess::Read).is_ok()
            }).await.map_err(|error| refusal(&error))?.map(|binding| binding.pool).map_err(|failure| match failure {
                BindingRefusal::Gone(gone) => crate::heads::name_gone(gone),
                BindingRefusal::Unauthorized => Reason::Unauthorized(Empty {}),
            }),
        }
    }

    pub(super) async fn sealed_changes_read(&self, request: proto::SealedChangesRequest) -> Reply<ChangeResponse> {
        let id = uuid::Uuid::from_slice(&request.database_id)
            .map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let database = DatabaseId(*id.as_bytes());
        let table = request.table.as_ref().ok_or(Reason::UnknownTable(Empty {}))?;
        let pool = self.sealed_changes_pool(id).await?;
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
        let ranges = request.ranges.iter().map(|range| (range.start.to_vec(), range.end.as_ref().map(|end| end.to_vec()))).collect();
        let scope = self.principal.label_scope().map(|scope| scope.labels().clone());
        let read = AdapterChangesRequest {
            table: rtdb_value::id::TableRef::new(&table.schema, &table.name),
            ranges,
            after: request.after,
            through: Some(target),
            scope,
        };
        let changes = read_adapter_changes_from_floor(
            sealed.head(), &sealed.files(), &read, sealed.pinned_floor().position,
        ).await.map_err(|error| refusal(&error))?;
        let response = match changes {
            AdapterChanges::Restored { cap, at, cap_time } => {
                ChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) }
            }
            AdapterChanges::Expired { floor, floor_time, last_restore } => {
                let floor = proto::Cut {
                    database_id: database.to_wire(),
                    position: floor,
                    time_micros: floor_time.map(|time| time.0),
                };
                return Err(cursor_expired(floor, last_restore));
            }
            AdapterChanges::Touches { seen, through, touches, times } => {
                let bounded = proto::ChangesRequest {
                    database_id: request.database_id.clone(),
                    after: request.after,
                    through: Some(target),
                    ranges: request.ranges.clone(),
                    projection: request.projection,
                    wait_millis: 0,
                    limit_groups: request.limit_groups,
                    table: request.table.clone(),
                    require_seal_evidence: true,
                    seal_evidence: proto::SealKind::Exact.into(),
                };
                let Poll::Ready((mut page, rows)) = project_adapter_changes(
                    database, table, &bounded, seen, through, &touches, &times, Wait::Immediate,
                )? else {
                    return Err(Reason::IncompleteHistory(Empty {}));
                };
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
                } else {
                    page.sealed = None;
                }
                ChangeResponse::Page(page, rows)
            }
        };
        self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error)?;
        if self.sealed_changes_pool(id).await? != pool {
            return Err(Reason::Unavailable(Empty {}));
        }
        Ok(response)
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
