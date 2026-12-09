//! Topology when a shard runs on another machine (SHARD-v2 §2, §7, R4).
//!
//! Split, merge, failover and adopt are driven from home, and a shard writer listens on nothing, so each step is either
//! home's alone or a call the shard's node makes to home, and each is idempotent: a step repeated after a lost reply
//! finds itself done and answers what the first did. A shard's database is a Logkeeper database every node reaches, so
//! the steps that touch it need no peer call.
//!
//! | step | who | how |
//! |---|---|---|
//! | `Prepare`, the receiver's database, `Stream` | home | [`prepare_own`]: each of the three is skipped once done |
//! | `Place` | home | [`split_remote`]: the giver's node applies it from the globals it pulls; a second ask answers the first `Place` |
//! | `Adopted` | the receiver's node | [`adopt_over`]: reads the giver's and home's databases, asks home only completeness; keyed by the `Place` |
//! | fence a dead writer, seat its successor | home | [`fail_over_remote`]: the head CAS ([`ShardDatabases::take_over`]) fences the seat, home's fence bumps the epoch once per failed epoch; the successor's node builds its port with [`super::OwnLogPort::over`] |
//! | the §7 registration round | home and every shard | [`complete_registration`]: shards register through [`super::HomeSide::registered`]; the stragglers are failed over |
//!
//! Nothing here reads a clock to decide anything: [`complete_registration`]'s detection interval only bounds how long
//! home waits before it fails a silent shard over, and the failover itself is decided by the head CAS.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rtdb_format::log_record::{Record, shard::{PlaceRange, ShardId, ShardRecord}};
use rtdb_fold_persisted::history::PlacedRange;
use rtdb_value::{coord::Version, error::Result};
use uuid::Uuid;

use super::home_log::HomeLog;
use super::home_side::HomeSide;
use super::own_log::{ShardDatabases, adopt_tail};
use super::port::CommittedFrame;
use super::topology::{FailedOver, Handoff, StreamTail, invalid, owns, successor_node};
use super::{Bound, Home, ShardWriter};

/// A database's log read through its read-only seat, as a [`StreamTail`]: how a node that holds neither home nor the
/// giver reads their streams (the follower read path).
pub struct ReadTail(pub Arc<dyn HomeLog>);

#[async_trait::async_trait]
impl StreamTail for ReadTail {
    async fn tail(&self, shard: ShardId, after: Version, through: Version) -> Result<Vec<CommittedFrame>> {
        Ok(self.0.stream_end(shard, after).await?.into_iter().filter(|frame| frame.version <= through).collect())
    }
}

/// Home's side of the birth of `shard`'s database, for a shard whose writer is on another machine (SHARD-v1 §9 split
/// step 1): `Prepare`, the database created born empty, a version lease (V7), and `Stream`. The shard's node seats its
/// writer on the database itself ([`ShardDatabases::take_over`], then [`super::OwnLogPort::over`]). Each step is skipped
/// once done, so a repeat after a lost reply, or after home crashed between the steps, finishes what is left.
pub async fn prepare_own(home: &Arc<Home>, shard: ShardId, databases: &dyn ShardDatabases, database: Uuid) -> Result<()> {
    if shard == ShardId::HOME {
        return Err(invalid("Home's stream is its own database's log"));
    }
    let placement = home.placement();
    if let Some(own) = placement.stream_of(shard) {
        if own.database() == database {
            return Ok(());
        }
        return Err(invalid("The shard's stream already lives in another database"));
    }
    if !placement.prepared().any(|(prepared, own)| prepared == shard && own.database() == database) {
        home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database }))?.commit().await?;
    }
    // A database that opens for reading exists: the create is not repeated.
    if databases.reader(database).await.is_err() {
        databases.create(database).await?;
    }
    home.ensure_lease().await?;
    home.begin_global(Record::Shard(ShardRecord::Stream { shard, database }))?.commit().await?;
    Ok(())
}

/// Gives `places`, which `giver` owns, to the new shard `receiver` (SHARD-v1 §9 steps 3 and 4) when the giver's writer is
/// on another machine: home appends the `Place`, and the giver's node applies it from the globals it pulls, so it answers
/// `Moved` for the moved places from the `Place`'s version on. Asked again for the same places and receiver it answers the
/// `Place` already appended, so a lost reply costs no second `Place`.
///
/// The same `Place` records `seat`, the node that holds the receiver's writer, so the placement map and the seat change in
/// one frame (SHARD-v2 R4): a node that claims the shard is checked against it, and the node starts the shard from it.
pub async fn split_remote(home: &Arc<Home>, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, seat: &str) -> Result<Handoff> {
    let placement = home.placement();
    let named: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
    let epoch = 1;
    let appended = placement.changes(0, placement.version()).into_iter()
        .find(|change| change.to.shard == receiver && change.to.epoch == Some(epoch));
    if let Some(change) = appended {
        if change.places == named && change.from.len() == 1 && change.from.contains(&giver) {
            if placement.seat_of(receiver) != Some(seat) {
                return Err(invalid("A repeated split names the seat its Place recorded"));
            }
            return Ok(Handoff { giver, receiver, places, epoch, place: Version(change.version) });
        }
        return Err(invalid("A split gives places to a new shard"));
    }
    if receiver == ShardId::HOME || placement.epoch(receiver).is_some() {
        return Err(invalid("A split gives places to a new shard"));
    }
    if places.is_empty() || !places.iter().all(|range| owns(&placement, giver, range)) {
        return Err(invalid("A split gives only prefix ranges its giver owns"));
    }
    let Bound { through, .. } = home.place_seated(places.clone(), receiver, epoch, seat.to_owned()).await?;
    Ok(Handoff { giver, receiver, places, epoch, place: through })
}

/// The receiving side of a split, on the receiver's node (SHARD-v1 §9 steps 2 and 5, SHARD-v2 §2): [`super::adopt_own`]
/// with the giver's completeness through the `Place` asked of `home` over the wire, and the giver's and home's streams
/// read through their databases' read seats (`giver_log`, `home_log`), not through home. Idempotent, keyed by the
/// `Place`'s version.
pub async fn adopt_over(
    home: &dyn HomeSide, home_log: &dyn StreamTail, giver_log: &dyn HomeLog, handoff: &Handoff, receiver: &mut ShardWriter,
    frontier: Version, unpublished: u64,
) -> Result<Option<Bound>> {
    if receiver.shard() != handoff.receiver {
        return Err(invalid("Only the shard a Place gave places to adopts its tail"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    let complete = home.completeness(handoff.giver, handoff.place).await?;
    adopt_tail(complete, home_log, giver_log, handoff, receiver, frontier, unpublished).await
}

/// Fails over `shard`, whose writer on `failed` died at epoch `failed_epoch` (SHARD-v1 §9, SHARD-v2 §7): the head CAS
/// that seats a new writer on its database fences the dead seat, home's fence bumps the epoch, and home counts the
/// shard registered (the CAS completed). The successor runs on the node the ring ranks first (`FailedOver::node`); it
/// builds its port with [`super::OwnLogPort::over`], which registers it with home before it asks for a grant, and
/// reopens. Keyed by `failed_epoch`: once the shard's epoch is past it the failover is done, and asked again this
/// answers the epoch it holds without a second fence.
pub async fn fail_over_remote(
    home: &Arc<Home>, databases: &dyn ShardDatabases, database: Uuid, shard: ShardId, failed_epoch: u64, nodes: &[String],
    failed: &str,
) -> Result<FailedOver> {
    let placement = home.placement();
    if placement.stream_of(shard).map(|own| own.database()) != Some(database) {
        return Err(invalid("The shard's stream does not live in that database"));
    }
    let node = successor_node(database, shard, nodes, failed).cloned();
    match placement.epoch(shard) {
        Some(epoch) if epoch > failed_epoch => return Ok(FailedOver { shard, epoch, node }),
        Some(epoch) if epoch == failed_epoch => {}
        _ => return Err(invalid("The shard has no writer of that epoch to fail over")),
    }
    let log = databases.take_over(database).await?;
    let floor = home.lost_floor(shard);
    home.read_own_log(shard, Arc::clone(&log));
    // The successor's node is the shard's seat from the epoch the fence installs, in the fence's own record.
    let epoch = home.fence(shard, node.clone()).await?;
    home.successor_registered(shard)?;
    // The dead writer never reopens: what it lost is resolved by the takeover and the fence (V9), read back from the
    // log whose end they fixed.
    if let Some(floor) = floor {
        let read = log.stream_end(shard, floor).await?;
        home.resolve_lost_own(shard, &read, None);
    }
    Ok(FailedOver { shard, epoch, node })
}

/// The shard's database and the node its dead writer ran on, for [`complete_registration`].
#[derive(Clone, Debug)]
pub struct Seat {
    pub database: Uuid,
    pub node: String,
}

/// §7 step 4 over the wire: home waits up to `detection` for every shard to register the new home's epoch (each shard's
/// port calls [`HomeSide::registered`] as it turns to this home), then fails over each that did not, from `seats` where
/// it ran. Answers the shards failed over. A shard that registered is not failed over, and one failed over counts as
/// registered, so a repeated round fails nobody twice.
pub async fn complete_registration(
    home: &Arc<Home>, databases: &dyn ShardDatabases, detection: Duration, nodes: &[String], seats: &BTreeMap<ShardId, Seat>,
) -> Result<Vec<FailedOver>> {
    let mut failed = Vec::new();
    for shard in home.await_registration(detection).await? {
        let Some(seat) = seats.get(&shard) else {
            return Err(invalid("A shard that did not register has no seat to fail over"));
        };
        let Some(epoch) = home.placement().epoch(shard) else {
            return Err(invalid("A shard that did not register holds no epoch"));
        };
        failed.push(fail_over_remote(home, databases, seat.database, shard, epoch, nodes, &seat.node).await?);
    }
    Ok(failed)
}
