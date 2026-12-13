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
//! | `Place` back, the receiver's adoption, re-admission, `Stream -> nil`, disposal | home | [`merge_remote`]: each step rests on durable state and is skipped once done |
//! | fence a dead writer, seat its successor | home | [`fail_over_remote`]: the head CAS ([`ShardDatabases::take_over`]) fences the seat, home's fence bumps the epoch once per failed epoch; the successor's node builds its port with [`crate::OwnLogPort::over`] |
//! | the §7 registration round | home and every shard | [`complete_registration`]: shards register through [`crate::HomeSide::registered`]; the stragglers are failed over |
//!
//! A repeat is recognised from durable records, never from what one process happened to fold: the placement map the
//! database persists (ranges, epochs, streams), and the `Place` records of home's own stream, which hold each `Place`'s
//! version until a root of home trims them. The placement trail ([`ShardPlacement::changes`]) is a cache of those, empty
//! in a process that restored its map from a root, so it is consulted first and never alone.
//!
//! Nothing here reads a clock to decide anything: [`complete_registration`]'s detection interval only bounds how long
//! home waits before it fails a silent shard over, and the failover itself is decided by the head CAS.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
use rtdb_fold_persisted::{head::HeadState, history::{PlacedRange, ShardPlacement}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use uuid::Uuid;

use crate::owner::writer::MergeRoot;

use crate::owner::home::log::HomeLog;
use super::home_side::HomeSide;
use crate::multi::own::own_log::{ShardDatabases, adopt_lost_tail, adopt_tail, copied_within, own_tail};
use crate::CommittedFrame;
use super::seat_intents::Seating;
use crate::multi::remote::peers::ParticipantHeads;
use crate::multi::topology::{FailedOver, Handoff, StreamTail, drop_shard_root, invalid, owns, place_range, successor_node};
use crate::{Bound, Home, ShardWriter};

/// A database's log read through its read-only seat, as a [`StreamTail`]: how a node that holds neither home nor the
/// giver reads their streams (the follower read path).
pub struct ReadTail(pub Arc<dyn HomeLog>);

#[async_trait::async_trait]
impl StreamTail for ReadTail {
    async fn tail(&self, shard: ShardId, after: Version, through: Version) -> Result<Vec<CommittedFrame>> {
        Ok(self.0.stream_end(shard, after).await?.into_iter().filter(|frame| frame.version <= through).collect())
    }
}

/// The database the incarnation of `receiver` that home prepared at `prepared_at` lives in (SHARD-v2 §2): named by home's
/// database, the receiver's number and the version of its `Prepare`, which is durable in home's stream and unique per
/// `Prepare`. A receiver disposed of and prepared again takes a new `Prepare`, so it takes a new database: no id is used by
/// two incarnations, and a disposal receipt or a settled segment names exactly one of them.
pub fn database_of(home: Uuid, receiver: ShardId, prepared_at: Version) -> Uuid {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(b"rtdb/shard-database/v2\0");
    h.update(home.as_bytes());
    h.update(receiver.0.to_be_bytes());
    h.update(prepared_at.0.to_be_bytes());
    let digest = h.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

/// Refuses a database id a database disposed of already holds (SHARD-v2 §2): home's placement lists it among the retired,
/// or its head shows the tombstone. A database id is created once, and never again after its disposal.
pub(crate) async fn refuse_disposed(home: &Home, databases: &dyn ShardDatabases, database: Uuid) -> Result<()> {
    let tombstoned = match databases.storage(database).await {
        Ok(crate::multi::own::own_log::OwnStorage::Gone) => true,
        Err(error) => error.code == rtdb_log::errors::DATABASE_ENDED,
        Ok(_) => false,
    };
    let retired = home.placement().retired().any(|(_, retired)| retired == database);
    debug_assert!(!retired, "a database id belongs to one incarnation");
    if tombstoned || retired {
        return Err(Anomaly::from_code(crate::errors::DATABASE_DISPOSED, "A shard database id that was disposed of is never created again"));
    }
    Ok(())
}

/// Home's side of the birth of `shard`'s database, for a shard whose writer is on another machine (SHARD-v1 §9 split
/// step 1): `Prepare`, the database created born empty, a version lease (V7), and `Stream`. The shard's node seats its
/// writer on the database itself ([`ShardDatabases::take_over`], then [`crate::OwnLogPort::over`]). Each step is skipped
/// once done, so a repeat after a lost reply, or after home crashed between the steps, finishes what is left.
///
/// Every incarnation of the receiver gets a database of its own (SHARD-v2 §2): the id is [`database_of`] home's database
/// (`home_database`), the shard and the version the `Prepare` takes. A repeat finds the `Prepare` (or the `Stream`) in
/// the placement and answers its database, as long as that database still exists; one disposed of, or never created, is
/// left to its disposal and a new `Prepare` names a new database. Answers the receiver's database.
pub async fn prepare_own(home: &Arc<Home>, shard: ShardId, databases: &dyn ShardDatabases, home_database: Uuid, capacity: u32) -> Result<Uuid> {
    prepare_own_stream(home, shard, databases, home_database, capacity, None).await
}

pub(crate) async fn prepare_own_stream(
    home: &Arc<Home>, shard: ShardId, databases: &dyn ShardDatabases, home_database: Uuid,
    capacity: u32, arm: Option<&crate::multi::home::PlacementArm>,
) -> Result<Uuid> {
    if shard == ShardId::HOME {
        return Err(invalid("Home's stream is its own database's log"));
    }
    let placement = home.placement();
    if let Some(own) = placement.stream_of(shard) {
        return Ok(own.database());
    }
    let prepared = placement.prepared().find(|(prepared, _)| *prepared == shard).map(|(_, own)| own.database());
    let database = match prepared {
        Some(database) if databases.reader(database).await.is_ok() => database,
        _ => {
            let (pending, database) = home.begin_prepare(shard, home_database, capacity)?;
            refuse_disposed(home, databases, database).await?;
            pending.commit().await?;
            database
        }
    };
    // A database that opens for reading exists: the create is not repeated.
    if databases.reader(database).await.is_err() {
        databases.create(database).await?;
    }
    home.ensure_lease().await?;
    crate::multi::own::own_log::change_stream(home, shard, database, arm).await?;
    Ok(database)
}

/// A `Place` as durable records name it.
struct Placed {
    version: Version,
    places: Vec<PlacedRange>,
    /// The shards that owned the places just below it, where the placement trail still holds them.
    from: Option<BTreeSet<ShardId>>,
}

/// Every `Place` above `after` that gave places to `to` (under `epoch`, for a shard other than home), in version order,
/// from the placement trail where this process folded it and from home's own stream, which holds the record until a root
/// of home trims it. A `Place` both name is listed once.
async fn places_to(
    placement: &ShardPlacement, home_log: &dyn StreamTail, to: ShardId, epoch: u64, after: Version,
) -> Result<Vec<Placed>> {
    let mut found: BTreeMap<Version, Placed> = BTreeMap::new();
    for change in placement.changes(after.0, placement.version()) {
        if change.to.shard == to && (to == ShardId::HOME || change.to.epoch == Some(epoch)) {
            found.insert(Version(change.version), Placed { version: Version(change.version), places: change.places, from: Some(change.from) });
        }
    }
    for frame in home_log.tail(ShardId::HOME, after, Version(u64::MAX)).await? {
        if let Record::Shard(ShardRecord::Place { places, shard, epoch: placed, .. }) = &frame.record {
            if *shard == to && (to == ShardId::HOME || *placed == epoch) {
                found.entry(frame.version).or_insert_with(|| Placed {
                    version: frame.version, places: places.iter().map(PlacedRange::from).collect(), from: None,
                });
            }
        }
    }
    Ok(found.into_values().collect())
}

fn place_trimmed(message: &str) -> Anomaly { Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_TRIMMED, message.to_owned()) }

/// Whether a split of `named` from `giver` to `receiver` was already made, from durable state (SHARD-v2 §2, R4): the
/// receiver's `Place`, found in the placement trail or in home's stream, answers its version. A receiver the persisted map
/// holds with no record naming its `Place` (a root trimmed it) is [`PLACEMENT_TRIMMED`](rtdb_fold_persisted::errors::PLACEMENT_TRIMMED),
/// never a new split. `None`: the receiver is new. A record does not name its giver, so a repeat found in the stream is
/// judged by the places and the epoch, and by the giver only where the trail still holds it.
async fn repeated_split(
    placement: &ShardPlacement, home_log: &dyn StreamTail, giver: ShardId, receiver: ShardId, named: &[PlacedRange], epoch: u64,
) -> Result<Option<Version>> {
    if receiver == ShardId::HOME {
        return Err(invalid("A split gives places to a new shard"));
    }
    if let Some(placed) = places_to(placement, home_log, receiver, epoch, Version(0)).await?.into_iter().next() {
        let same_giver = placed.from.as_ref().is_none_or(|from| from.len() == 1 && from.contains(&giver));
        if placed.places == named && same_giver {
            return Ok(Some(placed.version));
        }
        return Err(invalid("A split gives places to a new shard"));
    }
    if placement.epoch(receiver).is_some() {
        return Err(place_trimmed("The receiver was placed by a Place no record holds any more, so its version is not known"));
    }
    Ok(None)
}

/// [`repeated_split`] over a placement map and a home stream a test supplies, at the split's first epoch.
#[cfg(test)]
pub(crate) async fn repeated_split_for_tests(
    placement: &ShardPlacement, home_log: &dyn StreamTail, giver: ShardId, receiver: ShardId, named: &[PlacedRange],
) -> Result<Option<Version>> {
    repeated_split(placement, home_log, giver, receiver, named, 1).await
}

/// Gives `places`, which `giver` owns, to the new shard `receiver` (SHARD-v1 §9 steps 3 and 4) when the receiver's writer runs
/// on another machine: home appends the `Place`, and the giver applies it from the globals it pulls, so it answers
/// `Moved` for the moved places from the `Place`'s version on. Asked again for the same places and receiver it answers the
/// `Place` already appended, from durable state ([`repeated_split`]), so a lost reply costs no second `Place`, and neither
/// does a home that restarted in between.
///
/// The same `Place` records `seat`, the node that holds the receiver's writer, so the placement map and the seat change in
/// one frame (SHARD-v2 R4): a node that claims the shard is checked against it, and the node starts the shard from it. A
/// repeat answers only when the persisted map holds the seat the `Place` recorded.
///
/// The seat's intent is made durable first (`seating`, SHARD-v2 R4): the exact database, shard, places, node and epoch the
/// `Place` records, so the seat's node finds it after a restart. A failed append stops the split before any `Place`, and a
/// retry appends the same intent, which is idempotent. `None` where the process has no pool journal.
pub async fn split_remote(
    home: &Arc<Home>, home_log: &dyn StreamTail, giving: &mut ShardWriter, receiver: ShardId, places: Vec<PlaceRange>, seat: &str,
    seating: Option<Seating<'_>>,
) -> Result<Handoff> {
    let arm = home.request_placement(receiver, places).admit().await?;
    split_remote_armed(home, home_log, giving, receiver, seat, seating, &arm).await
}

pub(crate) async fn split_remote_armed(
    home: &Arc<Home>, home_log: &dyn StreamTail, giving: &mut ShardWriter, receiver: ShardId, seat: &str,
    seating: Option<Seating<'_>>, arm: &crate::multi::home::PlacementArm,
) -> Result<Handoff> {
    let places = arm.places().to_vec();
    let giver = giving.shard();
    let placement = home.placement();
    let named: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
    let epoch = 1;
    if let Some(place) = repeated_split(&placement, home_log, giver, receiver, &named, epoch).await? {
        if placement.seat_of(receiver) != Some(seat) {
            return Err(invalid("A repeated split names the seat its Place recorded"));
        }
        return Ok(Handoff { giver, receiver, places, epoch, place });
    }
    // The home's newest `Place` version is the latest version this driver knows: a lower bound of now, so the gate is conservative.
    crate::multi::topology::require_split_interval(&placement, &places, Version(placement.version()))?;
    if places.is_empty() || !places.iter().all(|range| owns(&placement, giver, range)) {
        return Err(invalid("A split gives only cell ranges its giver owns"));
    }
    giving.catch_up().await?;
    giving.require_escrow_place(&places).await?;
    giving.fold_own_headroom().await?;
    if let Some(seating) = seating {
        seating.record(receiver, named, seat, epoch).await?;
    }
    let Bound { through, .. } = arm.place(epoch, Some(seat.to_owned())).await?;
    Ok(Handoff { giver, receiver, places, epoch, place: through })
}

/// Gives every place `giver` owns back to home (SHARD-v1 §8 step 1, SHARD-v2 §2) when the giver's writer is on another
/// machine: home appends `Place{R_B -> H}` under its own epoch, and the giver's node applies it from the globals it pulls.
/// While the giver owns places the `Place` is not made yet; once it owns none it was, and the answer is the `Place` already
/// appended: found in the placement trail, or, with the trail empty, the one `Place` to home in home's stream above the
/// giver's `Stream` ([`PLACEMENT_TRIMMED`](rtdb_fold_persisted::errors::PLACEMENT_TRIMMED) where it is ambiguous or trimmed).
pub async fn give_back_remote(home: &Arc<Home>, home_log: &dyn StreamTail, giver: ShardId) -> Result<Handoff> {
    if giver == ShardId::HOME {
        return Err(invalid("Home never merges into another shard, and no shard merges into itself"));
    }
    let placement = home.placement();
    let epoch = home.home_epoch().0;
    let ranges = placement.ranges_of(giver);
    if !ranges.is_empty() {
        let places: Vec<PlaceRange> = ranges.iter().map(place_range).collect();
        let Bound { through, .. } = home.place(places.clone(), ShardId::HOME, epoch).await?;
        return Ok(Handoff { giver, receiver: ShardId::HOME, places, epoch, place: through });
    }
    // The giver owns nothing: it was given back, or it never owned anything and has nothing to merge.
    if placement.stream_of(giver).is_none() && placement.epoch(giver).is_none() {
        return Err(invalid("A merging shard owns some place"));
    }
    let after = placement.stream_of(giver).map_or(Version(0), |own| Version(own.since));
    let given: Vec<Placed> = places_to(&placement, home_log, ShardId::HOME, epoch, after).await?.into_iter()
        .filter(|placed| placed.from.as_ref().is_none_or(|from| from.len() == 1 && from.contains(&giver))).collect();
    let [placed] = given.as_slice() else {
        return Err(place_trimmed("No single Place gave the giver's places back to home, so its version is not known"));
    };
    Ok(Handoff { giver, receiver: ShardId::HOME, places: placed.places.iter().map(place_range).collect(), epoch, place: placed.version })
}

/// A shard merged into home from another machine.
#[derive(Debug)]
pub struct RemoteMerged {
    pub handoff: Handoff,
    /// Where home's `Adopted` landed by this call; `None` where an earlier call adopted already.
    pub adopted: Option<Bound>,
}

/// Merges `giver`, whose writer is on another machine and whose stream lives in `database`, into home (SHARD-v1 §8, SHARD-v2
/// §2), driven from home through the pulled-mail model: nothing here calls the giver.
///
/// 1. [`give_back_remote`]: home appends `Place{R_B -> H}`; the giver's node applies it from the globals it pulls and
///    answers `Moved` from it on.
/// 2. Home waits for the giver to be complete through the `Place` ([`GIVER_INCOMPLETE`](crate::GIVER_INCOMPLETE) until it
///    is; the caller asks again), and **fences** the giver by taking its database over, so its seat appends nothing more.
///    A giver that flushed lists a root home reads its tail above: a tail over `U` is refused [`SHARD_TAIL_OVER_U`], and the
///    giver's node, which flushes on its own gate, flushes and the merge is asked again.
/// 3. Home's writer adopts the tail, at most `U` bytes of it, copied, and re-admits the giver's files by `Place` without
///    copy from the giver's head, read as a follower reads it (`heads`).
/// 4. The giver's root leaves the root of roots and home appends `Stream{giver -> nil}`. The giver's database is retired, kept
///    undisposed and seatable until P2′ holds, and the retired-database pass disposes of it then (SHARD-v2 R60 P1 §4).
///
/// Every step is skipped once done, from durable state: the giver owns no place (1), home's writer holds the `Adopted`
/// keyed by the `Place` (3), and the placement map names no stream for the giver (4). A call repeated after a lost reply, or after home restarted between the steps, finishes what is left and
/// answers the same `Place`.
pub async fn merge_remote(
    home: &Arc<Home>, home_log: &dyn StreamTail, home_writer: &mut ShardWriter, databases: &dyn ShardDatabases,
    heads: &dyn ParticipantHeads, giver: ShardId, database: Uuid, unpublished: u64, flush: Option<&dyn crate::ShardFlush>,
) -> Result<RemoteMerged> {
    if home_writer.shard() != ShardId::HOME {
        return Err(invalid("A merge moves a shard's own stream into home's"));
    }
    if let Some(own) = home.placement().stream_of(giver) {
        if own.database() != database {
            return Err(invalid("The shard's stream does not live in that database"));
        }
    }
    // Nothing durable before the giver's root is listed at or above its last adopted `Place` (R60 P1 §3, M0): the giver's node
    // flushes on its own gate, and a merge asked before home lists that root is refused with no `Place` appended.
    let placement = home.placement();
    if placement.stream_of(giver).is_some() && placement.merged_stream(database).is_none() {
        let listed = home_writer.head().catalog().shard_roots().iter().find(|root| root.shard == giver).cloned();
        crate::multi::own::own_log::merge_root(home, giver, listed.as_ref())?;
        // Home's catalog composes the giver's files at the `Adopted`: its reference to the giver's database stands first (R60 P1 §6).
        crate::multi::own::own_log::refer_to_giver(home, databases, giver, None).await?;
    }
    let handoff = give_back_remote(home, home_log, giver).await?;
    let mut adopted = None;
    if home.placement().stream_of(giver).is_some() {
        if !home.complete_through(giver, handoff.place) {
            return Err(Anomaly::from_code(crate::errors::GIVER_INCOMPLETE,
                "The giver holds a version below the Place it has not written; merge once it is complete"));
        }
        if !home_writer.adopted(handoff.place) {
            let log = databases.take_over(database).await?;
            // The root the `Adopted` names and composes from (R60 P1 §3): the one home lists now, at or above the giver's last
            // adopted `Place`, and the tail is the giver's frames above it.
            let listed = home_writer.head().catalog().shard_roots().iter().find(|root| root.shard == giver).cloned();
            let listed = crate::multi::own::own_log::merge_root(home, giver, listed.as_ref())?.clone();
            let frames = own_tail(log.as_ref(), giver, listed.frontier, handoff.place).await?;
            let tail = copied_within(&frames, unpublished)?;
            home_writer.note_census_before(handoff.place);
            home_writer.apply_tail(&frames, Vec::new(), handoff.place, &handoff.places).await?;
            // The giver's deadline slots come back with its places, before home adopts them (SHARD-v2 R12, V8).
            home_writer.carry_slots(log.as_ref(), handoff.place, &handoff.places).await?;
            // Replay every frame over the named root at the end the takeover installed.
            let followed = home_writer.fold_merge_giver_end(home_log, log.as_ref(), giver, &listed).await?;
            let carried = home_writer.carry_kept_totals(&followed, handoff.place, &handoff.places)?;
            let carried = home_writer.carry_staged_parts(&followed, handoff.place, &handoff.places).await? || carried;
            // The carries reach home's root, published, before the `Adopted` that a replay would otherwise find without them.
            home_writer.publish_carries(flush, carried).await?;
            // The `Adopted` composes the listed root into home's catalog as it folds (R60 P1 §3).
            adopted = home_writer.append_merge_adopted(handoff.place, giver, &MergeRoot { root: &listed, census: &followed }, tail).await?;
        } else if !home_writer.composed(handoff.place) {
            // A composition refused after the `Adopted` was durable is owed, and folds from the root the record names.
            let listed = home_writer.head().catalog().shard_roots().iter().find(|root| root.shard == giver).cloned()
                .ok_or_else(|| invalid("A merge's Adopted names a root home's root of roots no longer lists"))?;
            let followed = heads.durable_head(giver).await?.head;
            home_writer.compose_owed(handoff.place, &MergeRoot { root: &listed, census: &followed }).await?;
        }
        if !home_writer.composed(handoff.place) {
            return Err(invalid("The giver's root leaves the root of roots only once home's catalog composed the merge"));
        }
        home_writer.fold_merged_blocks(handoff.place, giver).await?;
        drop_shard_root(home_writer, giver)?;
        home.forget_published_root(giver);
        home.change_stream(giver, Uuid::nil()).await?;
    }
    Ok(RemoteMerged { handoff, adopted })
}

/// The receiving side of a split, on the receiver's node (SHARD-v1 §9 steps 2 and 5, SHARD-v2 §2): [`crate::adopt_own`]
/// with the giver's completeness through the `Place` asked of `home` over the wire, and the giver's and home's streams
/// read through their databases' read seats (`giver_log`, `home_log`), not through home. Idempotent, keyed by the
/// `Place`'s version.
pub async fn adopt_over(
    home: &dyn HomeSide, home_log: &dyn StreamTail, giver_log: &dyn HomeLog, giver_head: &HeadState, handoff: &Handoff,
    receiver: &mut ShardWriter, frontier: Version, unpublished: u64, flush: Option<&dyn crate::ShardFlush>,
) -> Result<Option<Bound>> {
    if receiver.shard() != handoff.receiver {
        return Err(invalid("Only the shard a Place gave places to adopts its tail"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    let complete = home.completeness(handoff.giver, handoff.place).await?;
    // The receiver keeps every named history hold of the database before its `Adopted` (R76), pulled from home's floor mail as its seat
    // pulls it.
    let floors = home.floor_work(receiver.shard(), receiver.epoch()).await?;
    adopt_tail(complete, home_log, giver_log, giver_head, handoff, receiver, frontier, unpublished, flush, &floors).await
}

/// [`adopt_over`] for a `Place` whose giver was declared lost after it and before this receiver adopted it (SHARD-v2 R60 L8): the
/// receiver's base is the giver's durable root, `giver_head` the giver's durable head, and the `Adopted` carries no tail
/// ([`AdoptedTail::Lost`](rtdb_shard_proof::record::AdoptedTail::Lost)). No completeness is asked of home: the loss's cut
/// undid every version of the giver above its durable root. Idempotent, keyed by the `Place`'s version.
pub async fn adopt_over_lost(
    home: &dyn HomeSide, home_log: &dyn StreamTail, giver_head: &HeadState, handoff: &Handoff, receiver: &mut ShardWriter,
    frontier: Version, flush: Option<&dyn crate::ShardFlush>,
) -> Result<Option<Bound>> {
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    let floors = home.floor_work(receiver.shard(), receiver.epoch()).await?;
    adopt_lost_tail(home_log, giver_head, handoff, receiver, frontier, flush, &floors).await
}

/// The `Place` that gave `receiver` its places, as a seated node reads it from durable records when it starts the shard
/// (SHARD-v2 §2, R4): the handoff [`adopt_over`] runs for, `None` where no `Place` of the shard's first epoch is found. A
/// split gives places to a new shard only, at epoch 1, so there is one. The giver is named by the placement trail where this
/// process folded the `Place`; where a root restored the map and the trail is empty, it is the only other shard there can
/// have been, and a database of more than two shards is refused [`PLACEMENT_TRIMMED`](rtdb_fold_persisted::errors::PLACEMENT_TRIMMED).
pub(crate) async fn received_handoff(placement: &ShardPlacement, home_log: &dyn StreamTail, receiver: ShardId) -> Result<Option<Handoff>> {
    if receiver == ShardId::HOME {
        return Ok(None);
    }
    let epoch = 1;
    let Some(placed) = places_to(placement, home_log, receiver, epoch, Version(0)).await?.into_iter().next() else {
        return Ok(None);
    };
    let named: Option<Vec<ShardId>> = placed.from.as_ref().map(|from| from.iter().copied().collect());
    let giver = match named.as_deref() {
        Some([giver]) => *giver,
        Some(_) => return Err(invalid("A Place that split a shard off has one giver")),
        None => {
            let others: BTreeSet<ShardId> = std::iter::once(ShardId::HOME).chain(placement.shards()).filter(|shard| *shard != receiver).collect();
            let mut others = others.into_iter();
            match (others.next(), others.next()) {
                (Some(only), None) => only,
                _ => return Err(place_trimmed("No record names the giver of the Place that placed the receiver")),
            }
        }
    };
    Ok(Some(Handoff { giver, receiver, places: placed.places.iter().map(place_range).collect(), epoch, place: placed.version }))
}

/// Fails over `shard`, whose writer on `failed` died at epoch `failed_epoch` (SHARD-v1 §9, SHARD-v2 §7): the head CAS
/// that seats a new writer on its database fences the dead seat, home's fence bumps the epoch, and home counts the
/// shard registered (the CAS completed). The successor runs on the live candidate rendezvous ranks first for the database, the shard and the seat epoch
/// (`FailedOver::node`, [`successor_node`]; `nodes` is [`crate::SeatCandidates::live`]); it
/// builds its port with [`crate::OwnLogPort::over`], which registers it with home before it asks for a grant, and
/// reopens. Keyed by `failed_epoch`: once the shard's epoch is past it the failover is done, and asked again this
/// answers the epoch it holds without a second fence.
///
/// The successor's seat is recorded as an intent first (`seating`, SHARD-v2 R4): the shard's places, the successor's node and
/// the epoch the fence installs. A failed append stops the failover before the takeover and the fence.
pub async fn fail_over_remote(
    home: &Arc<Home>, databases: &dyn ShardDatabases, database: Uuid, shard: ShardId, failed_epoch: u64, nodes: &[String],
    failed: &str, seating: Option<Seating<'_>>,
) -> Result<FailedOver> {
    let placement = home.placement();
    if placement.stream_of(shard).map(|own| own.database()) != Some(database) {
        return Err(invalid("The shard's stream does not live in that database"));
    }
    let next = failed_epoch.checked_add(1)
        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard's epoch is exhausted"))?;
    let node = successor_node(database, shard, next, nodes, failed).cloned();
    match placement.epoch(shard) {
        Some(epoch) if epoch > failed_epoch => return Ok(FailedOver { shard, epoch, node }),
        Some(epoch) if epoch == failed_epoch => {}
        _ => return Err(invalid("The shard has no writer of that epoch to fail over")),
    }
    // No live candidate but the failed node: nothing is failed over, and the next round asks again (SHARD-v2 §7).
    let Some(successor) = node.as_deref() else {
        return Err(Anomaly::from_code(crate::errors::SEAT_NO_CANDIDATE, "No live node can seat the shard's successor"));
    };
    if let Some(seating) = seating {
        seating.record(shard, placement.ranges_of(shard), successor, next).await?;
    }
    let barred = home.bar_owner_epoch(shard, failed_epoch).await?;
    if barred != database {
        return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "The fenced shard has moved to another database"));
    }
    let log = databases.take_over(database).await?;
    let floor = home.lost_floor(shard);
    home.read_own_log(shard, Arc::clone(&log));
    // The successor's node is the shard's seat from the epoch the fence installs, in the fence's own record.
    let epoch = home.fence(shard, failed_epoch, node.clone()).await?;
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
    seating: Option<Seating<'_>>,
) -> Result<Vec<FailedOver>> {
    let mut failed = Vec::new();
    for shard in home.await_registration(detection).await? {
        let Some(seat) = seats.get(&shard) else {
            return Err(invalid("A shard that did not register has no seat to fail over"));
        };
        let Some(epoch) = home.placement().epoch(shard) else {
            return Err(invalid("A shard that did not register holds no epoch"));
        };
        failed.push(fail_over_remote(home, databases, seat.database, shard, epoch, nodes, &seat.node, seating).await?);
    }
    Ok(failed)
}

/// Fails over every shard an open cross-shard transaction has waited on for a whole `detection` interval (SHARD-v2 §4 X9,
/// §7): a participant whose hold or copy does not land, or a coordinator whose `Xact` does not. This is what keeps the X9
/// trim floor (SHARD-v2 §4 X9) from stalling for good when a participant's node is gone: the failover seats a
/// successor ([`fail_over_remote`]), whose first grant waits on what home owes it, so it applies X6 (reads the
/// coordinator's stream through its installed end, which home's fence reads, and writes its copy, or a `Void` copy)
/// before it serves, and the floor advances. The bound: one detection interval plus one failover, once the seat is lost.
/// A shard that has no seat in `seats` is refused; a repeated round fails nobody twice ([`fail_over_remote`] is keyed by epoch).
pub async fn fail_over_stalled(
    home: &Arc<Home>, databases: &dyn ShardDatabases, detection: Duration, nodes: &[String], seats: &BTreeMap<ShardId, Seat>,
    seating: Option<Seating<'_>>,
) -> Result<Vec<FailedOver>> {
    let mut failed = Vec::new();
    for shard in home.await_stalled(detection).await {
        // SHARD-v2 R60 M2: waited on past X8, the owner is unreachable until a successor seat or its declaration answers for it.
        home.mark_unreachable(shard);
        let Some(seat) = seats.get(&shard) else {
            return Err(invalid("A stalled shard has no seat to fail over"));
        };
        let Some(epoch) = home.placement().epoch(shard) else {
            return Err(invalid("A stalled shard holds no epoch"));
        };
        failed.push(fail_over_remote(home, databases, seat.database, shard, epoch, nodes, &seat.node, seating).await?);
    }
    Ok(failed)
}
