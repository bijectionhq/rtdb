//! Lets the placement caller wait on Home while the writer continues dispatching.

use std::num::NonZeroU32;

use rtdb_writer::{WriterCore, WriterHandle, plane::{PlaneAnswer, PlaneRequest}};

use super::{PlacementArm, PlacementRequest, Sharded, ShardedCore, finish_merge_shard, finish_split_shard};
use crate::multi::plane::{ask_placement, no_runtime};
use crate::{Handoff, merged_at};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::{coord::Version, error::Result};

enum Request {
    Split { giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, capacity: Option<NonZeroU32> },
    FinishSplit { giver: ShardId, receiver: ShardId, node: Option<String>, arm: PlacementArm },
    Merge(ShardId),
    FinishMerge { shard: ShardId, arm: PlacementArm },
}

enum Answer {
    Split(Handoff),
    SplitScanning(PlacementArm, std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>),
    PlacementWaiting(PlacementRequest),
    Merged(Version),
}

async fn ask(writer: &WriterHandle, request: Request) -> Result<Answer> {
    let answer = ask_placement(writer, Box::new(request)).await?;
    answer.downcast::<Answer>().map(|answer| *answer).map_err(|_| no_runtime())
}

impl Sharded {
    pub(crate) async fn placement_control(config: &crate::ShardPlane, core: &mut WriterCore, request: PlaneRequest) -> Result<PlaneAnswer> {
        let request = request.downcast::<Request>().map_err(|_| no_runtime())?;
        let answer = match *request {
            Request::Split { giver, receiver, places, capacity } => {
                if let Some(recorded) = core.sharded().and_then(|running| running.placement().capacity())
                    && capacity.is_some_and(|asked| asked > recorded)
                {
                    return Err(rtdb_value::error::Anomaly::from_code(crate::errors::RUNTIME_RUNNING,
                        "Home's Prepare recorded fewer shards than asked"));
                }
                if core.sharded().is_none() {
                    let capacity = capacity.unwrap_or_else(|| core.requested_shard_capacity());
                    if giver != ShardId::HOME || receiver == ShardId::HOME || receiver.0 >= capacity.get() {
                        return Err(rtdb_value::error::Anomaly::from_code(crate::errors::FIRST_SPLIT_UNSCANNED,
                            "A database's first split gives home's places to a configured receiver"));
                    }
                    super::prepare_first_split(core, config, capacity, receiver, &places).await?;
                }
                Answer::PlacementWaiting(core.sharded_or_refuse()?.request_split_arm(receiver, places))
            }
            Request::FinishSplit { giver, receiver, node, arm } => {
                if !arm.belongs_to(core.sharded_or_refuse()?.home()) {
                    return Err(crate::stale("The split arm belongs to an earlier Home"));
                }
                match core.split_scan_wait(giver, receiver, arm.places()).await? {
                    Some(scan) => Answer::SplitScanning(arm, scan),
                    None => Answer::Split(finish_split_shard(core, giver, receiver, node, arm).await?),
                }
            }
            Request::Merge(shard) => {
                let sharded = core.sharded_or_refuse()?;
                let placement = sharded.placement();
                if merged_at(&placement, shard).is_some() || sharded.needs_remote_merge(shard, &placement) {
                    Answer::Merged(finish_merge_shard(core, shard, None).await?)
                } else {
                    Answer::PlacementWaiting(sharded.request_merge_arm(shard)?)
                }
            }
            Request::FinishMerge { shard, arm } => Answer::Merged(finish_merge_shard(core, shard, Some(arm)).await?),
        };
        Ok(Box::new(answer))
    }

    pub(crate) async fn split_control(
        writer: &WriterHandle, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: Option<String>, capacity: Option<NonZeroU32>,
    ) -> Result<Handoff> {
        let Answer::PlacementWaiting(request) = ask(writer, Request::Split { giver, receiver, places, capacity }).await? else {
            return Err(no_runtime());
        };
        let mut arm = request.admit().await?;
        loop {
            let request = Request::FinishSplit { giver, receiver, node: node.clone(), arm };
            match ask(writer, request).await? {
                Answer::Split(handoff) => return Ok(handoff),
                Answer::SplitScanning(admitted, scan) => {
                    scan.await?;
                    arm = admitted;
                }
                _ => return Err(no_runtime()),
            }
        }
    }

    pub(crate) async fn merge_control(writer: &WriterHandle, shard: ShardId) -> Result<Version> {
        match ask(writer, Request::Merge(shard)).await? {
            Answer::Merged(version) => Ok(version),
            Answer::PlacementWaiting(request) => {
                let arm = request.admit().await?;
                match ask(writer, Request::FinishMerge { shard, arm }).await? {
                    Answer::Merged(version) => Ok(version),
                    _ => Err(no_runtime()),
                }
            }
            _ => Err(no_runtime()),
        }
    }
}
