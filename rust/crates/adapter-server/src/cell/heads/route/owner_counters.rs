//! Wake projection from committed keeper feed advances and the durable counter ranges.

use prost::Message;
use rtdb_cell::head_access::{OwnerArchive, ServingEpoch};
use rtdb_typed::owner_counter::Tenure;
use rtdb_value::labels::ReaderScope;

use super::*;
use super::owner_counters_step::{
    counter_installed, counter_projection, counter_reach, counter_reader, counter_resume, counter_writer,
    visits_home, wake_budget, wake_fields,
};

const VISITS: usize = 32;

impl NodeHeads {
    pub fn supports_owner_counters(&self) -> bool {
        counter_installed(self.pool_watch.is_some(), self.sealed_changes_reader.is_some())
    }

    async fn counter_archive(&self, pool: &str, database: AdmittedDatabase) -> Reply<OwnerArchive> {
        let reader = self
            .sealed_changes_reader
            .as_ref()
            .ok_or(Reason::Unavailable(Empty {}))?;
        self.access
            .open_owner_archive(reader, pool, database)
            .await
            .map_err(sealed_changes::sealed_error())
    }
}

impl BoundHeads {
    pub async fn pending_owner_counter_wakes(
        &self,
        request: proto::PendingOwnerCounterWakesRequest,
    ) -> Reply<(proto::PendingOwnerCounterWakesPage, AnswerRelease)> {
        let database = DatabaseId(
            request
                .database_id
                .as_ref()
                .try_into()
                .map_err(|_| Reason::InvalidRequest(Default::default()))?,
        );
        let id = uuid::Uuid::from_bytes(database.0);
        let (admitted, pool, scope) = self.sealed_read_scope(id).await?;
        if !counter_reach(
            self.principal.capability().is_some(), scope == ReaderScope::Unrestricted, in_pool(&pool, &request.pool),
        ) {
            return Err(Reason::Forbidden(Empty {}));
        }
        let serving = self.serving_scope(database).await?;
        let epoch = serving
            .r#ref
            .as_ref()
            .ok_or(Reason::Unavailable(Empty {}))?
            .writer_epoch;
        if !counter_writer(Some(epoch), request.writer_epoch) {
            return Err(Reason::WriterEpochStale(proto::refusal::WriterEpochStale {
                current_scope: Some(serving),
            }));
        }
        let archive = self.heads.counter_archive(&pool, admitted).await?;
        let meta = &archive.home().state().meta;
        let incarnation = meta.fence_incarnation().bytes();
        let tokens = archive.read_tokens();
        let after = if request.continuation.is_empty() {
            None
        } else {
            let opened = tokens
                .open_owner_counter_cursor(&request.continuation)
                .await
                .map_err(|_| incomplete())?;
            let cursor = proto::OwnerCounterWakeCursor::decode(opened.as_slice())
                .map_err(|_| incomplete())?;
            let Some(after) = counter_resume(
                cursor.incarnation.as_ref().try_into().ok(), incarnation, cursor.writer_epoch, epoch, cursor.after_owner,
            ) else {
                let position = archive.home().cut().basis.position();
                return Err(crate::protocol::pages::cursor_expired(
                    request.database_id, rtdb_typed::changes::FeedEnd::Anew { at: position }, None,
                    rtdb_database::feeds::MissedRestores::of(archive.home(), position),
                ));
            };
            Some(after)
        };
        let (wakes, next) = wake_page(&archive, serving.clone(), after, VISITS).await?;
        let continuation = if let Some(after) = next {
            let cursor = proto::OwnerCounterWakeCursor {
                after_owner: after,
                incarnation: incarnation.to_vec().into(),
                writer_epoch: epoch,
            };
            tokens
                .seal_owner_counter_cursor(&cursor.encode_to_vec())
                .await
                .map_err(|error| refusal(&error))?
                .into()
        } else {
            Bytes::new()
        };
        let current = self.serving_scope(database).await?;
        if current != serving {
            return Err(Reason::WriterEpochStale(proto::refusal::WriterEpochStale {
                current_scope: Some(current),
            }));
        }
        if self.sealed_read_scope(id).await? != (admitted, pool, scope) {
            return Err(Reason::Unavailable(Empty {}));
        }
        let release = self.sealed_read_release(id).await?;
        Ok((proto::PendingOwnerCounterWakesPage { wakes, continuation }, release))
    }
}

/// The stream path and the gap recovery path use the same bounded projection.
/// A failed or clipped projection leaves the database on the receiver's recovery queue.
pub(super) async fn watch_wakes<'a>(
    heads: &NodeHeads,
    principal: &Principal,
    pool: &str,
    scopes: impl Iterator<Item = &'a proto::ServingScope>,
) -> proto::OwnerCounterWakes {
    let mut page = proto::OwnerCounterWakes::default();
    let capability = principal.capability();
    if !counter_reader(capability.is_some(), capability.is_some_and(|cap| cap.reader_scope() == ReaderScope::Unrestricted)) {
        return page.counted();
    }
    for (index, scope) in scopes.filter(|scope| in_pool(&scope.pool, pool)).enumerate() {
        let Some(binding) = &scope.r#ref else {
            continue;
        };
        let Ok(bytes) = <[u8; 16]>::try_from(binding.database_id.as_ref()) else {
            continue;
        };
        let Some(limit) = wake_budget(index, page.wakes.len(), VISITS) else {
            page.clipped_databases.push(binding.database_id.clone());
            continue;
        };
        let database = uuid::Uuid::from_bytes(bytes);
        let read = async {
            let (admitted, _) = heads
                .access
                .admitted_birth_feed_key(database, principal.tenant_member())
                .await
                .map_err(|error| refusal(&error))?
                .ok_or(Reason::Unauthorized(Default::default()))?;
            let epoch = heads
                .access
                .serving_epoch(pool, admitted)
                .await
                .map_err(|error| refusal(&error))?;
            let current = match epoch {
                ServingEpoch::Current(epoch) => Some(epoch),
                ServingEpoch::Gone(_) | ServingEpoch::Moved { .. } => None,
            };
            if !counter_writer(current, binding.writer_epoch) {
                return Ok((Vec::new(), None));
            }
            let archive = heads.counter_archive(pool, admitted).await?;
            wake_page(&archive, scope.clone(), None, limit).await
        };
        let (wakes, clipped) = counter_projection(read.await);
        page.wakes.extend(wakes);
        if clipped {
            page.clipped_databases.push(binding.database_id.clone());
        }
    }
    page.counted()
}

async fn wake_page(
    archive: &OwnerArchive,
    scope: proto::ServingScope,
    after: Option<u32>,
    limit: usize,
) -> Reply<(Vec<proto::OwnerCounterWake>, Option<u32>)> {
    let binding = scope.r#ref.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
    let database = DatabaseId(binding.database_id.as_ref().try_into().map_err(|_| incomplete())?);
    let mut wakes = Vec::new();
    if visits_home(after, limit) {
        let owner = rtdb_value::coord::HOME_OWNER;
        let tenure = Tenure { database, owner, epoch: binding.writer_epoch };
        let due = archive.home().state().meta.owner_counter_due(tenure);
        if let Some((scope, owner, due_at_micros)) = wake_fields(scope, owner, due) {
            wakes.push(proto::OwnerCounterWake { scope, owner, due_at_micros });
        }
    }
    Ok((wakes, None))
}

fn incomplete() -> Reason {
    Reason::IncompleteHistory(Empty {})
}
