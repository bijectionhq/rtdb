//! Lets the placement caller wait on Home while the writer continues dispatching.

use rtdb_writer::{WriterCore, WriterHandle, plane::{PlaneAnswer, PlaneRequest}};

use super::{PlacementArm, PlacementRequest, Sharded, ShardedCore, finish_merge_shard, finish_split_shard};
use crate::multi::plane::{ask_placement, no_runtime};
use crate::{Handoff, merged_at};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::{coord::Version, error::Result};

enum Request {
    Split { receiver: ShardId, places: Vec<PlaceRange> },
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
    pub(crate) async fn placement_control(core: &mut WriterCore, request: PlaneRequest) -> Result<PlaneAnswer> {
        let request = request.downcast::<Request>().map_err(|_| no_runtime())?;
        let answer = match *request {
            Request::Split { receiver, places } => {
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

    pub(crate) async fn split_control(writer: &WriterHandle, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: Option<String>) -> Result<Handoff> {
        let Answer::PlacementWaiting(request) = ask(writer, Request::Split { receiver, places }).await? else {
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
