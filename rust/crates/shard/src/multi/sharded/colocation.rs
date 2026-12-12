//! The Home writer's existing flush turn also services the derived tenancy co-location pass.

use std::{sync::Arc, time::Duration};

use rtdb_format::log_record::shard::{FlushedGiver, PlaceRange, ShardId};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::publication::StagingGround;
use tokio_util::task::AbortOnDropHandle;

use super::Sharded;
use crate::multi::home::colocation::{ColocationMove, RETRY_BACKOFF, TENANCY_COLOCATE_ROUNDS};

const DRAIN_PATIENCE: Duration = Duration::from_secs(2);

impl Sharded {
    pub(super) fn colocation_due(&self) -> bool {
        self.home.placement().flushed_places().next().is_some()
            || self.home.tenancy_colocation().is_ok_and(|(moves, waiting)| !moves.is_empty() || waiting)
    }

    pub(super) async fn run_colocation(&mut self, staging: Option<StagingGround>) {
        drop(self.colocation_retry.take());
        if let Err(error) = self.colocate_tenancy(staging.as_ref()).await {
            tracing::debug!(code = %error.code, "Home will retry tenancy co-location");
        }
        if self.colocation_due() {
            let due = Arc::clone(&self.due);
            self.colocation_retry = Some(AbortOnDropHandle::new(tokio::spawn(async move {
                tokio::time::sleep(RETRY_BACKOFF).await;
                due.notify_one();
            })));
        }
    }

    async fn colocate_tenancy(&mut self, staging: Option<&StagingGround>) -> Result<()> {
        for _ in 0..TENANCY_COLOCATE_ROUNDS {
            if !self.finish_pending_colocation(staging).await? || self.home.placement_requested() {
                return Ok(());
            }
            let (moves, _) = self.home.tenancy_colocation()?;
            if moves.is_empty() {
                return Ok(());
            }
            for movement in moves {
                self.close_tenancy_straddle(movement).await?;
                if !self.finish_pending_colocation(staging).await? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn finish_pending_colocation(&mut self, staging: Option<&StagingGround>) -> Result<bool> {
        let placement = self.home.placement();
        let Some((place, receiver, givers)) = placement.flushed_places().next() else { return Ok(true) };
        if !self.writers.contains_key(&receiver) && !self.lanes.contains_key(&receiver) {
            // The live seated receiver pulls the Place and appends on its own stream.
            return Ok(false);
        }
        self.finish_local_colocation(place, receiver, givers, staging).await?;
        Ok(true)
    }

    async fn close_tenancy_straddle(&mut self, movement: ColocationMove) -> Result<()> {
        let home = Arc::clone(&self.home);
        let request = home.request_placement(movement.receiver, movement.places.clone());
        let arm = tokio::time::timeout(DRAIN_PATIENCE, request.admit()).await
            .map_err(|_| Anomaly::from_code(crate::errors::PLACE_DRAINING, "The closing Place is waiting for its turn"))??;
        let through = tokio::time::timeout(DRAIN_PATIENCE, arm.drain_for_colocation(&movement)).await
            .map_err(|_| Anomaly::from_code(crate::errors::PLACE_DRAINING, "The closing Place is waiting for its holders"))??;
        self.rest().await?;
        let placement = home.placement();
        let receiver = placement.stream_of(movement.receiver).map(|stream| stream.database());
        let mut remotely = Vec::new();
        for &giver in movement.givers.keys() {
            crate::multi::own::own_log::refer_to_giver(&home, self.own.as_ref(), giver, receiver).await?;
            if let Some(writer) = self.writers.get_mut(&giver) {
                writer.catch_up().await?;
                if giver != ShardId::HOME {
                    self.flush_shard(giver).await?;
                }
            } else {
                home.flush_through(giver, through);
                remotely.push(giver);
            }
        }
        // A remote flush reports its durable image before Home lists it. This turn owns Home's writer and publishes the listing.
        let mut remote_ready = false;
        for _ in 0..8 {
            let available = self.roots();
            remote_ready = remotely.iter().all(|giver| available.iter().any(|root| root.shard == *giver
                && home.stream_head(*giver).is_none_or(|head| head <= root.frontier)));
            if remote_ready { break; }
            tokio::time::sleep(RETRY_BACKOFF).await;
        }
        if !remote_ready {
            return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "A drained giver's durable flush is still owed"));
        }
        let home_root = self.publish().await?;
        let own_roots = self.home_head().ok_or_else(|| Anomaly::from_code(
            crate::errors::TOPOLOGY_INVALID, "Home's writer must hold the published root listing",
        ))?.catalog().shard_roots().to_vec();
        let givers = movement.givers.iter().map(|(&shard, cells)| {
            let root = std::iter::once(&home_root).chain(&own_roots).find(|root| root.shard == shard)
                .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "A drained giver requires its published root"))?;
            Ok(FlushedGiver {
                shard, places: cells.runs().iter().map(|run| PlaceRange::of_cells(run.start, run.end_wide())).collect(),
                root: root.root, frontier: root.frontier, through: root.through,
            })
        }).collect::<Result<Vec<_>>>()?;
        arm.close_colocation(&movement, givers).await?;
        Ok(())
    }

    async fn finish_local_colocation(
        &mut self, place: Version, receiver: ShardId, givers: &[FlushedGiver], staging: Option<&StagingGround>,
    ) -> Result<()> {
        self.rest().await?;
        let writer = self.writers.get_mut(&receiver).ok_or_else(|| Anomaly::from_code(
            crate::errors::PLACE_DRAINING, "The receiver's writer changed seats during adoption",
        ))?;
        writer.catch_up().await?;
        if !writer.adopted(place) && !writer.composed(place) {
            writer.supply_staging(staging.cloned());
            let carried = writer.stage_flushed_adoption(self.own.as_ref(), self.database, place, givers).await;
            writer.supply_staging(None);
            if carried? {
                if receiver != ShardId::HOME { self.flush_shard(receiver).await?; }
                self.publish().await?;
            }
            self.writers.get_mut(&receiver).expect("receiver remains at rest")
                .append_flushed_adoption(place, givers.to_vec()).await?;
        }
        if receiver != ShardId::HOME {
            self.flush_shard(receiver).await?;
        }
        self.publish().await?;
        Ok(())
    }
}
