//! The legal-hold capture's certified owner readers (§2.10-H.3): a placed family member's owners at its settled cut (H.13.2),
//! the historical owners and merged-away givers of its retained window (H.2.4, H.14, H.19 U11), and the owners of an
//! incarnation a restore undid (H.19 G10). Every read goes through [`certified_owner_heads`]; no hand-made coverage test
//! stands beside it.

use crate::HeadPlacement as _;
use crate::shard_placement::{ShardPlacement, Tenure};
use std::{collections::{BTreeMap, BTreeSet}, future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::{SLOT_WINDOW_MAX, ShardId};
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
use rtdb_log::{DatabaseLog, segment_log::SegmentLog};
use rtdb_tx::transact::TransactState;
use rtdb_unit_store::crypt::lineage::hold_fence::{FenceInstance, fenced};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::erasure::{FamilyCapture, SettledStream, StreamTakeover, capture_blocked, settle_stream};
use uuid::Uuid;

use crate::{
    CommittedFrame, HomeResume, LogShardDatabases,
    multi::{failover::driver::DETECTION_INTERVAL, remote::topology::ReadTail, topology::global_records, xacts::held::UnsettledHold},
    stream_shard,
};

/// A stream can have only one unlanded terminal at its fixed cut.
/// Poll for that terminal even if a newer Held is already durable when it lands.
async fn await_capture_terminal<F: Future<Output = Result<Vec<CommittedFrame>>>>(
    holder: ShardId, prefix: &[CommittedFrame], wait_until: Instant, mut reread: impl FnMut() -> F,
) -> Result<Option<CommittedFrame>> {
    let Some(owed) = UnsettledHold::recover(holder, prefix, &[])? else { return Ok(None) };
    let wait = async {
        let mut pause = Duration::from_millis(1);
        loop {
            if let Some(terminal) = reread().await?.into_iter().find(|frame| {
                matches!(&frame.record, Record::Shard(ShardRecord::Copy { v, .. }) if *v == owed.v.0)
            }) {
                if terminal.version < owed.slots.terminal_at {
                    return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                        "The held transaction's terminal precedes its reserved version"));
                }
                return Ok(Some(terminal));
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(50));
        }
    };
    tokio::time::timeout_at(wait_until, wait).await.map_err(|_| fenced())?
}

/// One owner a certified read found at its cut: its shard, the database its stream lies in, and its head folded there.
struct OwnerRead {
    shard: ShardId,
    database: Uuid,
    head: HeadState,
}

/// Folds the certified owners' retained roots and physical suffixes at the same placed cut.
pub(crate) async fn certified_owner_heads(dbs: &LogShardDatabases, home: &HeadState, at: Version) -> Result<Vec<HeadState>> {
    Ok(certified_owner_reads(dbs, home, at, None).await?.into_iter().map(|read| read.head).collect())
}

/// [`certified_owner_heads`] over the owners `only` names, every certified owner where it is `None` (§2.10-H.14: one giver at
/// the end of its tenure). An owner `only` names that the certificate does not is a cut the reader cannot certify.
async fn certified_owner_reads(
    dbs: &LogShardDatabases, home: &HeadState, at: Version, only: Option<&BTreeSet<ShardId>>,
) -> Result<Vec<OwnerRead>> {
    let database = Uuid::from_bytes(home.cut().basis.database_id());
    let missing = || Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED, "The family hold cut has no certified owner coverage")
        .with_context("cut", at.0.into());
    let certificate = crate::authenticate_retained_cut(dbs, database, home.meta.shard_placement(), at)
        .await?.ok_or_else(missing)?;
    let (buffers, memory) = dbs.hold_fold()?;
    let wait_until = Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL;
    let mut reads = Vec::new();
    for owner in certificate.owners {
        let row = owner.at_v.row;
        let shard = ShardId(row.shard);
        if only.is_some_and(|only| !only.contains(&shard)) {
            continue;
        }
        let physical = if shard == ShardId::HOME { database } else { Uuid::from_bytes(row.database) };
        let log = dbs.log_of(physical).await?;
        let (root, root_lsn, frontier) = dbs.hold_root_at(home, physical, at).await?;
        let mut frames = dbs.family_point_suffix(log.clone(), shard, root_lsn).await?;
        let split = frames.partition_point(|frame| frame.version <= at);
        if let Some(terminal) = await_capture_terminal(shard, &frames[..split], wait_until, || async {
            dbs.family_point_suffix(log.clone(), shard, root_lsn).await
        }).await? && !frames.iter().any(|frame| frame.lsn == terminal.lsn) {
            frames.push(terminal);
        }
        let globals = if shard == ShardId::HOME {
            Vec::new()
        } else {
            global_records(&ReadTail(dbs.home_reader().await?), frontier, at).await?
        };
        let mut state = crate::write::receipt::placed_state(root, Arc::clone(memory));
        crate::fold_exact(&mut state, buffers, &frames, &globals, at, shard).await?;
        reads.push(OwnerRead { shard, database: physical, head: state.head().clone() });
    }
    if only.is_some_and(|only| reads.len() != only.len()) {
        return Err(missing());
    }
    Ok(reads)
}

/// The shard databases of the placed member whose Home log is `log`, read as the capture's reader. They are built per capture
/// under the member's own record protection, which `log` carries, and dropped after (§2.10-H.15.9).
fn member_databases(capture: &FamilyCapture, log: &SegmentLog) -> Result<LogShardDatabases> {
    let store = capture.store();
    let home_log = &log.seat().ok_or_else(fenced)?.log;
    let protection = log.protection().ok_or_else(fenced)?;
    let owners = capture
        .owner_pool_resolver()
        .cloned()
        .unwrap_or_else(|| Arc::new(home_log.pool()));
    let monotonic = capture.monotonic();
    let archives = capture.archive_source();
    let databases = LogShardDatabases::new(
        home_log.clone(),
        owners,
        Arc::clone(store),
        protection,
        Arc::new(move || monotonic.now().into_std()),
        capture.unpublished_bytes(),
        archives,
        capture.erase_ledger_bytes(),
    ).with_hold_fold(capture.buffers(), Arc::clone(capture.memory()));
    Ok(databases)
}

/// One owner stream of a placed member, settled for a fence instance (H.15.2).
struct SettledOwner {
    shard: ShardId,
    database: Uuid,
    log: DatabaseLog,
    settled: SettledStream,
}

/// Settles every owner stream of the placed member `home` heads for `instance` (§2.10-H.15.2, H.16).
async fn settle_owners(
    capture: &FamilyCapture, databases: &LogShardDatabases, home: &HeadState, instance: &FenceInstance,
) -> Result<Vec<SettledOwner>> {
    let family = Uuid::from_bytes(capture.units().lineage().0);
    let placement = home.meta.shard_placement();
    let mut owners = Vec::new();
    for shard in placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()) {
        let stream = placement.stream_of(shard).ok_or_else(fenced)?;
        let physical = databases.log_of(stream.database()).await?;
        let settled = settle_stream(capture.store(), family, instance, &physical, capture.hold_lease(), StreamTakeover::OwnerFailover).await?;
        owners.push(SettledOwner { shard, database: stream.database(), log: physical, settled });
    }
    Ok(owners)
}

/// Settles every owner stream of the placed member whose Home log is `log` for `instance` (§2.10-H.15.2, H.16).
pub(crate) async fn settle_owner_streams(capture: &FamilyCapture, log: &SegmentLog, home: &HeadState, instance: &FenceInstance) -> Result<()> {
    let databases = member_databases(capture, log)?;
    settle_owners(capture, &databases, home, instance).await.map(drop)
}

/// H.3 caller (a): the owners of the placed member whose Home log is `log`, `home` being its head at its settled Home position
/// `end`, captured for `instance`. Every owner stream is settled first (H.15.2); the cut is H.13.2's, read after the last
/// settle; the owners are read certified there with the completeness wait; and every owner of the member's retained window
/// that left the placement is read too (H.2.4, H.14, H.19 U11).
pub(crate) async fn placed_capture_heads(
    capture: &FamilyCapture, log: &SegmentLog, home: &HeadState, end: Lsn, instance: &FenceInstance,
) -> Result<Vec<HeadState>> {
    let dbs = member_databases(capture, log)?;
    let settled = settle_owners(capture, &dbs, home, instance).await?;
    let at = capture_cut(&dbs, home, &settled).await?;
    let (judged, live) = complete_owner_reads(&dbs, home, end, at).await?;
    let floor = Version(judged.meta.raised_floor().map_or(0, |floor| floor.position));
    // HT for the member (H.2.4, U11): a trail above its history floor cannot name its givers.
    judged.meta.shard_placement().require_hold_trail(floor.0)?;
    let live_databases: BTreeMap<ShardId, Uuid> = live.iter().map(|read| (read.shard, read.database)).collect();
    let givers = historical_heads(&dbs, &judged, &live_databases, floor, at).await?;
    Ok(live.into_iter().map(|read| read.head).chain(givers).collect())
}

/// H.2.4, H.14, H.15.0: the placed issuer's immutable givers at `home`, its own head: every owner of its retained window
/// `[floor, at]` whose tenure ended below `at`, read certified at `Place.version − 1` or through the receiver of the merge that
/// retired it, HT checked first. The issuer's own streams are never settled for its own instance (H.19 G2): a giver's history below
/// its `Place` is immutable, and a receiver that holds it is a live owner, read at the grant at `v − 1 ≥ at`. A tenure that ends
/// after `at` is read at the grant or refuses it there ([`crate::ShardWriter`]'s `capture_hold_at_grant`).
pub(crate) async fn issuer_giver_heads(capture: &FamilyCapture, log: &SegmentLog, home: &HeadState) -> Result<Vec<HeadState>> {
    let dbs = member_databases(capture, log)?;
    let at = home.cut().basis.version();
    let floor = Version(home.meta.raised_floor().map_or(0, |floor| floor.position));
    let placement = home.meta.shard_placement();
    placement.require_hold_trail(floor.0)?;
    let live: BTreeMap<ShardId, Uuid> = placement.shards()
        .filter_map(|shard| placement.stream_of(shard).map(|stream| (shard, stream.database())))
        .collect();
    historical_heads(&dbs, home, &live, floor, at).await
}

/// H.13.2's capture cut, taken once every stream of the member is settled: at or above every version a settled stream landed at
/// or below its settled position, and at or above home's own settled cut.
///
/// Every gated append that can carry a held unit was sent at or below its stream's `sent_through`, which the settle bounds by
/// the stream's fresh keeper position (HG3′ (c)), or it was sent by a tenure the settle fenced ((d)); so it has landed at or
/// below `through`, and was granted at a version at or below `at`. A grant made before the settle but sent after it excludes
/// the held units or is refused by the gate. Home's issued bound is not this cut: it is raised to the version lease
/// (`LEASE_VERSIONS` ahead), and the certified read needs a durable Mark at or above its cut, which an idle member never writes.
async fn capture_cut(dbs: &LogShardDatabases, home: &HeadState, settled: &[SettledOwner]) -> Result<Version> {
    let mut at = home.cut().basis.version();
    for owner in settled {
        // A placed owner's private rewind runs awake under its member's runtime: no capture reads its base (H.2.6).
        let SettledStream::Head { through, .. } = &owner.settled else {
            return Err(capture_blocked("SourceUnavailable").with_context("shard", owner.shard.0.into()));
        };
        at = at.max(landed_through(dbs, home, owner, *through).await?);
    }
    Ok(at)
}

/// The newest version `owner`'s stream landed at or below its settled position `through`.
async fn landed_through(dbs: &LogShardDatabases, home: &HeadState, owner: &SettledOwner, through: Lsn) -> Result<Version> {
    if through.0 == 0 {
        return Ok(Version(0));
    }
    let reader = dbs.cutover_prefix(owner.log.clone(), through).await?;
    let (floor, frames) = reader.read_retained(through, |at, bytes| crate::write::records::decode_placed(&reader, at, bytes)).await?;
    let mut reached = Version(0);
    for frame in &frames {
        if stream_shard(frame.entry.coordinates.stream) == Some(owner.shard) {
            reached = reached.max(frame.entry.coordinates.version(frame.at)?);
        }
    }
    if reached == Version(0) && floor > Lsn(1) {
        // Everything at or below `through` folded into a root: its frontier bounds what landed.
        let (_, _, frontier) = dbs.hold_root_at(home, owner.database, Version(u64::MAX)).await?;
        reached = frontier;
    }
    Ok(reached)
}

/// Home's head above its settled position `after`, read again from its log: its newest Marks, placement and floor (H.13.2).
async fn home_above(dbs: &LogShardDatabases, home: &HeadState, after: Lsn) -> Result<HeadState> {
    let frames = dbs.retained_home_after(after).await?;
    let (_, meta) = HomeResume::of_frames(&frames, home.meta.as_ref().clone())?;
    let mut judged = home.clone();
    judged.meta = Arc::new(meta);
    Ok(judged)
}

/// Whether a certified read failed only because home's completeness does not reach its cut yet.
fn awaits_completeness(error: &Anomaly) -> bool {
    error.code == crate::errors::CERTIFICATE_REQUIRED || error.code == rtdb_writer::errors::INCOMPLETE
}

/// H.13.2's completeness wait: the owners certified at `at` once a durable Mark at or above `at` judges every grant at or below
/// it landed or a hole, home's log re-read for that Mark. Bounded by H.1.4; past it the capture cannot complete (H.2.6).
async fn complete_owner_reads(
    dbs: &LogShardDatabases, home: &HeadState, after: Lsn, at: Version,
) -> Result<(HeadState, Vec<OwnerRead>)> {
    let complete_by = Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL;
    let mut pause = Duration::from_millis(1);
    loop {
        let judged = home_above(dbs, home, after).await?;
        match certified_owner_reads(dbs, &judged, at, None).await {
            Ok(reads) => return Ok((judged, reads)),
            Err(error) if awaits_completeness(&error) => {
                if Instant::now() >= complete_by {
                    return Err(capture_blocked("CompletenessPending").with_context("cut", at.0.into()));
                }
            }
            Err(error) => return Err(error),
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_millis(50));
    }
}

/// H.2.4, H.14, H.19 U11: every owner of the member's retained window `[floor, at]` whose tenure ended below `at`, read certified
/// at the last version of that tenure, `Place.version − 1`: its history below the `Place` is immutable. One that cannot be read
/// there is captured through the receiver of the merge that retired it, or the capture cannot complete (H.2.6).
async fn historical_heads(
    dbs: &LogShardDatabases, judged: &HeadState, live: &BTreeMap<ShardId, Uuid>, floor: Version, at: Version,
) -> Result<Vec<HeadState>> {
    let placement = judged.meta.shard_placement();
    let tenures = placement.historical_owners_everywhere(floor, at);
    let mut heads = Vec::new();
    let mut readable = BTreeSet::new();
    let mut unread = Vec::new();
    for &(shard, tenure) in &tenures {
        // Home never leaves the placement; an owner at `at` was read there.
        if shard == ShardId::HOME || tenure.to >= at {
            continue;
        }
        match certified_owner_reads(dbs, judged, tenure.to, Some(&BTreeSet::from([shard]))).await {
            Ok(reads) => {
                heads.extend(reads.into_iter().map(|read| read.head));
                readable.insert((shard, tenure));
            }
            Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED => return Err(error),
            Err(_) => unread.push((shard, tenure)),
        }
    }
    for (shard, tenure) in unread {
        if !held_by_receiver(placement, &tenures, live, &readable, (shard, tenure), at, tenures.len()) {
            return Err(capture_blocked("SourceUnavailable").with_context("shard", shard.0.into())
                .with_context("tenure-end", tenure.to.0.into()));
        }
    }
    Ok(heads)
}

/// H.14: whether a giver whose own database cannot be read still has its rows below its `Place` in a source the capture read.
/// The database the owner holds at `at` holds its own earlier tenure. Otherwise the merge that retired the giver must have
/// finished: its `Adopted` composed the giver's rows, those below the `Place` included, into the receiver at `ended`. The
/// receiver then holds them in a read taken at or above `ended`: its read at `at`, or, where it left in turn, its own read at
/// the end of its tenure or, recursively, its receiver's.
fn held_by_receiver(
    placement: &ShardPlacement, tenures: &BTreeSet<(ShardId, Tenure)>, live: &BTreeMap<ShardId, Uuid>,
    readable: &BTreeSet<(ShardId, Tenure)>, (shard, tenure): (ShardId, Tenure), at: Version, depth: usize,
) -> bool {
    let Some(depth) = depth.checked_sub(1) else { return false };
    if live.get(&shard).is_some_and(|database| placement.database_at(shard, tenure.to.0) == Some(*database)) {
        return true;
    }
    let place = tenure.to.0 + 1;
    let Some(ended) = placement.merged_streams()
        .find(|(_, merged)| merged.shard() == shard && merged.place() == place)
        .and_then(|(_, merged)| merged.ended())
    else {
        return false;
    };
    let Some(receiver) = placement.changes(tenure.to.0, place).into_iter()
        .find(|change| change.version == place && change.from.contains(&shard))
        .map(|change| change.to.shard)
    else {
        return false;
    };
    if live.contains_key(&receiver) && ended <= at.0 {
        return true;
    }
    tenures.iter()
        .filter(|(owner, held)| *owner == receiver && held.from.0 <= place && place <= held.to.0 && held.to < at && ended <= held.to.0)
        .any(|&(owner, held)| readable.contains(&(owner, held)) || held_by_receiver(placement, tenures, live, readable, (owner, held), at, depth))
}

/// H.19 G10: the owners of the placed incarnation of a member that its restore at `restore_at` undid, certified at the cut below
/// that restore. `before` is the member's root at `through`, the newest below the restore; home's frames above it and below the
/// restore give the incarnation's last Marks. The incarnation is frozen, so no wait can complete a cut it does not certify.
pub(crate) async fn undone_owner_heads(
    capture: &FamilyCapture, log: &SegmentLog, before: &HeadState, through: Lsn, restore_at: Version,
) -> Result<Vec<HeadState>> {
    let dbs = member_databases(capture, log)?;
    let cut = Version(restore_at.0.checked_sub(1).ok_or_else(fenced)?);
    let mut prefix = Vec::new();
    for (lsn, frame) in dbs.retained_home_after(through).await? {
        if frame.version(lsn)? >= restore_at {
            break;
        }
        prefix.push((lsn, frame));
    }
    let (_, meta) = HomeResume::of_frames(&prefix, before.meta.as_ref().clone())?;
    let mut undone = before.clone();
    undone.meta = Arc::new(meta);
    certified_owner_heads(&dbs, &undone, cut).await.map_err(|error| {
        if error.code == rtdb_log::errors::LOG_CORRUPTED {
            error
        } else {
            capture_blocked("SourceUnavailable").with_context("cut", cut.0.into())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_shard_proof::record::CopyKind;
    use rtdb_value::timestamp::Timestamp;

    fn held(at: u64, v: u64, terminal_at: u64) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(at), Record::Shard(ShardRecord::Held { hold: None,
            v, terminal_at, coordinator: ShardId(1), coordinator_epoch: 7,
            transaction: [4; 32], terminal_time: Timestamp(207),
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn capture_waits_for_the_terminal_at_its_original_cut() {
        let terminal = CommittedFrame::record(Version(15), Lsn(15), Record::Shard(ShardRecord::Copy {
            v: 10, kind: CopyKind::Refuse,
        }));
        let mut rereads = 0;
        let captured = await_capture_terminal(ShardId(2), &[held(8, 10, 15)], Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL, || {
            rereads += 1;
            let tail = match rereads {
                1 => Vec::new(),
                _ => vec![terminal.clone(), held(16, 20, 25)],
            };
            std::future::ready(Ok(tail))
        }).await.unwrap();
        assert_eq!(rereads, 2);
        assert_eq!(captured, Some(terminal));
    }

    #[tokio::test(start_paused = true)]
    async fn capture_wait_has_a_deadline_when_its_terminal_never_lands() {
        let started = tokio::time::Instant::now();
        let error = await_capture_terminal(ShardId(2), &[held(8, 10, 15)], Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL, || {
            std::future::ready(Ok(Vec::new()))
        }).await.unwrap_err();
        assert_eq!(error.code, fenced().code);
        assert_eq!(started.elapsed(), SLOT_WINDOW_MAX + DETECTION_INTERVAL);
    }

    #[test]
    fn only_an_uncertified_or_incomplete_cut_waits_for_completeness() {
        assert!(awaits_completeness(&Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED, "no Mark at the cut yet")));
        assert!(awaits_completeness(&Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "a pending merge giver")));
        assert!(!awaits_completeness(&Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "a broken trail")));
        assert!(!awaits_completeness(&fenced()));
    }

    /// H.14: a giver no source read and whose merge never finished is held by no receiver, so the capture is H.2.6.
    #[test]
    fn an_unread_giver_without_a_finished_merge_is_held_by_no_receiver() {
        let placement = ShardPlacement::default();
        let giver = (ShardId(2), Tenure { from: Version(10), to: Version(19) });
        let tenures = BTreeSet::from([giver, (ShardId::HOME, Tenure { from: Version(10), to: Version(40) })]);
        let live = BTreeMap::from([(ShardId::HOME, Uuid::from_u128(1))]);
        assert!(!held_by_receiver(&placement, &tenures, &live, &BTreeSet::new(), giver, Version(40), tenures.len()));
        assert!(!held_by_receiver(&placement, &tenures, &live, &BTreeSet::new(), giver, Version(40), 0), "the chain is bounded");
    }
}

pub(crate) struct PlacedFamilyHold;

#[async_trait::async_trait]
impl rtdb_writer::runtime::FamilyHold for PlacedFamilyHold {
    async fn family_hold_owner_heads(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState, end: Lsn,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<Vec<HeadState>> {
        crate::multi::family_hold::placed_capture_heads(capture, log, home, end, instance).await
    }

    async fn family_hold_undone_owner_heads(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, before: &HeadState,
        through: Lsn, restore_at: Version,
    ) -> Result<Vec<HeadState>> {
        crate::multi::family_hold::undone_owner_heads(capture, log, before, through, restore_at).await
    }

    async fn family_hold_giver_heads(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState,
    ) -> Result<Vec<HeadState>> {
        crate::multi::family_hold::issuer_giver_heads(capture, log, home).await
    }

    async fn family_hold_settle_owners(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<()> {
        crate::multi::family_hold::settle_owner_streams(capture, log, home, instance).await
    }
}
