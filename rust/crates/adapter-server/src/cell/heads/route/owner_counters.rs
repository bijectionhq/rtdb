//! Wake projection from committed keeper feed advances and the durable counter ranges.

use prost::Message;
use rtdb_cell::head_access::{OwnerArchive, ServingEpoch};
use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::owner_counter::Tenure;
use rtdb_value::labels::ReaderScope;

use super::*;

const VISITS: usize = 32;
const FEED_DATABASES: usize = 8;

impl NodeHeads {
    pub fn supports_owner_counters(&self) -> bool {
        self.pool_watch.get().is_some() && self.sealed_changes_reader.get().is_some()
    }

    async fn counter_archive(&self, pool: &str, database: uuid::Uuid) -> Reply<OwnerArchive> {
        let reader = self
            .sealed_changes_reader
            .get()
            .ok_or(Reason::Unavailable(Empty {}))?;
        self.access
            .open_owner_archive(reader, pool, database)
            .await
            .map_err(sealed_changes::sealed_error(self.cut_verifier))
    }
}

impl BoundHeads {
    pub(crate) async fn pending_owner_counter_wakes(
        &self,
        request: proto::PendingOwnerCounterWakesRequest,
    ) -> Reply<proto::PendingOwnerCounterWakesPage> {
        let database = DatabaseId(
            request
                .database_id
                .as_ref()
                .try_into()
                .map_err(|_| Reason::InvalidRequest(Empty {}))?,
        );
        let id = uuid::Uuid::from_bytes(database.0);
        let (pool, scope) = self.sealed_read_scope(id).await?;
        if self.principal.capability().is_none()
            || scope != ReaderScope::Unrestricted
            || pool != request.pool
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
        let archive = self.heads.counter_archive(&pool, id).await?;
        let meta = &archive.home().state().meta;
        let incarnation = meta.fence_incarnation().bytes();
        let placement_version = meta.routing_generation().unwrap_or_default();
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
                || cursor.placement_version != placement_version
                || cursor.writer_epoch != epoch
            {
                return Err(crate::protocol::pages::cursor_expired(
                    proto::Cut {
                        database_id: request.database_id,
                        position: archive.home().cut().basis.position(),
                        time_micros: None,
                    },
                    None,
                ));
            }
            Some(ShardId(cursor.after_owner))
        };
        let (wakes, next) = wake_page(&archive, serving.clone(), after, VISITS).await?;
        let continuation = if let Some(after) = next {
            let cursor = proto::OwnerCounterWakeCursor {
                after_owner: after.0,
                incarnation: incarnation.to_vec().into(),
                writer_epoch: epoch,
                placement_version,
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
        Ok(proto::PendingOwnerCounterWakesPage {
            wakes,
            continuation,
        })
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
        return page;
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
            let epoch = heads
                .access
                .serving_epoch(pool, database)
                .await
                .map_err(|error| refusal(&error))?;
            if !matches!(epoch, ServingEpoch::Current(epoch) if epoch == binding.writer_epoch) {
                return Ok((Vec::new(), None));
            }
            let archive = heads.counter_archive(pool, database).await?;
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
    page
}

async fn wake_page(
    archive: &OwnerArchive,
    scope: proto::ServingScope,
    after: Option<ShardId>,
    limit: usize,
) -> Reply<(Vec<proto::OwnerCounterWake>, Option<ShardId>)> {
    let binding = scope.r#ref.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
    let database = DatabaseId(
        binding
            .database_id
            .as_ref()
            .try_into()
            .map_err(|_| incomplete())?,
    );
    let home = archive.home();
    let placement = home.placed_from().map(|_| home.placement_view());
    let mut owners = after
        .is_none()
        .then_some((ShardId::HOME, uuid::Uuid::from_bytes(database.0)))
        .into_iter()
        .chain(placement.into_iter().flat_map(|placed| placed.counter_owners_after(after)));
    let mut wakes = Vec::new();
    let mut last = None;
    // Even when every visited owner is empty, the page has a bounded visit budget.
    for (owner, storage) in owners.by_ref().take(limit) {
        let (head, epoch) = if owner == ShardId::HOME {
            (home.clone(), binding.writer_epoch)
        } else {
            let epoch = placement.and_then(|placed| placed.epoch(owner)).ok_or_else(incomplete)?;
            (
                archive
                    .current_counter_owner(owner, storage)
                    .await
                    .map_err(|error| refusal(&error))?,
                epoch,
            )
        };
        let tenure = Tenure {
            database,
            owner: owner.0,
            epoch,
        };
        if let Some(due) = head.state().meta.owner_counter_due(tenure) {
            wakes.push(proto::OwnerCounterWake {
                scope: Some(scope.clone()),
                owner: owner.0,
                due_at_micros: due,
            });
        }
        last = Some(owner);
    }
    let next = if owners.next().is_some() { last } else { None };
    Ok((wakes, next))
}

fn incomplete() -> Reason {
    Reason::IncompleteHistory(Empty {})
}
