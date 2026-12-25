//! Wake projection from committed keeper feed advances and the durable counter ranges.

use prost::Message;
use rtdb_cell::head_access::{OwnerArchive, ServingEpoch};
use rtdb_typed::owner_counter::Tenure;
use rtdb_value::labels::ReaderScope;

use super::*;

const VISITS: usize = 32;
const FEED_DATABASES: usize = 8;

impl NodeHeads {
    pub fn supports_owner_counters(&self) -> bool {
        self.pool_watch.as_ref().is_some() && self.sealed_changes_reader.as_ref().is_some()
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
        if self.principal.capability().is_none()
            || scope != ReaderScope::Unrestricted
            || !in_pool(&pool, &request.pool)
        {
            return Err(Reason::Forbidden(Empty {}));
        }
        let serving = self.serving_scope(database).await?;
        let epoch = serving
            .r#ref
            .as_ref()
            .ok_or(Reason::Unavailable(Empty {}))?
            .writer_epoch;
        if request.writer_epoch != epoch {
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
            if cursor.incarnation.as_ref() != incarnation
                || cursor.writer_epoch != epoch
            {
                let position = archive.home().cut().basis.position();
                return Err(crate::protocol::pages::cursor_expired(
                    request.database_id, rtdb_typed::changes::FeedEnd::Anew { at: position }, None,
                    rtdb_database::feeds::MissedRestores::of(archive.home(), position),
                ));
            }
            Some(cursor.after_owner)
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
    if principal
        .capability()
        .is_none_or(|capability| capability.reader_scope() != ReaderScope::Unrestricted)
    {
        return page.counted();
    }
    for (index, scope) in scopes.filter(|scope| scope.pool == pool).enumerate() {
        let Some(binding) = &scope.r#ref else {
            continue;
        };
        let Ok(bytes) = <[u8; 16]>::try_from(binding.database_id.as_ref()) else {
            continue;
        };
        if index >= FEED_DATABASES || page.wakes.len() >= 128 {
            page.clipped_databases.push(binding.database_id.clone());
            continue;
        }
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
            if !matches!(epoch, ServingEpoch::Current(epoch) if epoch == binding.writer_epoch) {
                return Ok((Vec::new(), None));
            }
            let archive = heads.counter_archive(pool, admitted).await?;
            wake_page(
                &archive,
                scope.clone(),
                None,
                VISITS.min(128 - page.wakes.len()),
            )
            .await
        };
        match read.await {
            Ok((wakes, next)) => {
                page.wakes.extend(wakes);
                if next.is_some() {
                    page.clipped_databases.push(binding.database_id.clone());
                }
            }
            Err(_) => page.clipped_databases.push(binding.database_id.clone()),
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
    if after.is_none() && limit > 0 {
        let owner = rtdb_value::coord::HOME_OWNER;
        let tenure = Tenure { database, owner, epoch: binding.writer_epoch };
        if let Some(due) = archive.home().state().meta.owner_counter_due(tenure) {
            wakes.push(proto::OwnerCounterWake { scope: Some(scope), owner: Some(owner), due_at_micros: due });
        }
    }
    Ok((wakes, None))
}

fn incomplete() -> Reason {
    Reason::IncompleteHistory(Empty {})
}
