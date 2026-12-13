//! Resumes Home replay once the authenticated catalog selects the placed stream.

use crate::HeadPlacement as _;
use crate::shard_placement::{OwnStream, VersionLease};
use crate::write::placement::HeadFold;
use std::{sync::Arc, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::ContinuingRecord;
use crate::placement::apply::fold_place;
use rtdb_fold_persisted::catalog::{publish::RootPublish, root_name, roots::Catalogs};

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, AdoptedTail, ShardRecord};
use rtdb_history::frame_header::FrameStream;
use rtdb_log::segment_log::{Entry, ExtensionKind, SegmentLog, log_record_regressed};
use rtdb_tx::transact::{Receipt, TransactionRecord};
use rtdb_value::{coord::Version, error::{Anomaly, Result as TxResult}, object::ObjectRef};
use rtdb_tx::replay::{Committed, PlacedReplay, ReplayError};

pub(super) async fn resume_home(
    log: &SegmentLog, catalogs: &Catalogs, retention: Duration, at: Lsn, through: Lsn, kind: rtdb_log::segment_log::ExtensionKind, prefix: Committed,
) -> Result<Committed, ReplayError> {
    if !prefix.transactions.head().meta.placed() {
        return Err(ReplayError::Extension { at, through, kind, resume: Box::new(prefix) });
    }
    // The failed frame is the next unread position, or the applied position being reverified.
    if at > through || at != prefix.head && prefix.head.0.checked_add(1) != Some(at.0) {
        return Err(ReplayError::Regressed(log_record_regressed(at)));
    }
    Committed::read_through(log, catalogs, retention, through, Some(prefix), Some(Arc::new(HomeReplay))).await
}

pub(crate) struct ShardRuntimeCodecs;

#[async_trait::async_trait]
impl rtdb_writer::runtime::RuntimeCodecs for ShardRuntimeCodecs {
    fn agreement(&self) -> &'static dyn rtdb_writer::record_protection::FrameAgreement {
        &crate::write::agreement::PlacedAgreement
    }

    fn appender(&self, head: &rtdb_fold_persisted::history::DbHead) -> Option<&'static dyn rtdb_writer::runtime::ContinuingAppender> {
        crate::placed_from(head).is_some().then_some(&crate::write::appender::PlacedAppender)
    }

    fn placed_from(&self, head: &rtdb_fold_persisted::history::DbHead) -> Option<Version> { crate::placed_from(head) }

    fn replay(&self) -> &'static dyn rtdb_tx::replay::PlacedReplay { &HomeReplay }

    fn certified_cut(&self, evidence: &rtdb_history::evidence::PlacedEvidence) -> TxResult<(Version, rtdb_value::coord::Lsn)> {
        crate::certified_cut(evidence)
    }

    async fn resume(
        &self, log: &SegmentLog, catalogs: &Catalogs, retention: Duration, at: Lsn, through: Lsn, kind: ExtensionKind,
        prefix: Committed,
    ) -> std::result::Result<Committed, ReplayError> {
        resume_home(log, catalogs, retention, at, through, kind, prefix).await
    }
}

pub(crate) struct HomeReplay;

impl rtdb_tx::replay::SelectPlacedReplay for HomeReplay {
    fn placed_replay(&self, head: &rtdb_fold_persisted::history::DbHead) -> Option<&'static dyn PlacedReplay> {
        head.placed().then_some(&HomeReplay)
    }
}

#[async_trait::async_trait]
impl PlacedReplay for HomeReplay {
    fn receipt_replay(&self) -> &'static dyn rtdb_tx::transact::ReceiptReplay {
        &crate::write::receipt::PlacedReceiptReplay
    }

    fn only_placed(&self, entry: &Entry<ContinuingRecord>) -> bool {
        only_shards_hold(entry)
    }

    fn begin(&self, prefix: &mut Committed, entry: &Entry<ContinuingRecord>) -> TxResult<()> {
        // A frame only home's log of a database of shards holds turns an aligned home replay so before anything of it is
        // read ahead or applied ([`Committed::begin_sharded`]).
        let control = entry.coordinates.stream == FrameStream::Control;
        if !prefix.sharded() && only_shards_hold(entry) && (!control || home_prepared(prefix)) {
            prefix.begin_sharded()?;
        }
        Ok(())
    }

    fn admit(&self, prefix: &Committed, lsn: Lsn, entry: &Entry<ContinuingRecord>) -> TxResult<()> {
        let control = entry.coordinates.stream == FrameStream::Control;
        if control && !home_prepared(prefix) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Control frame precedes the first durable Prepare"));
        }
        let record = Record::open_opaque(&entry.record)?;
        match &record {
            Record::Shard(record) if control && record.is_control_entry() => {},
            _ if control => return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "Control requires a placement-control record")),
            Record::Shard(ShardRecord::Lease { .. } | ShardRecord::Mark { tenure_from: Some(_), .. } | ShardRecord::FenceIntent { .. }
                | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. }) => {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Lease, explicit Mark tenure, fence intent or loss batch record requires Control"));
            }
            _ => {},
        }
        if let Record::Shard(ShardRecord::Held { v, .. }) = &record
            && (!home_prepared(prefix) || entry.coordinates.version(lsn)?.0 >= *v)
        {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Held follows Prepare and precedes its Xact version"));
        }
        // Refused before its header's witness folds, so a refused record leaves the replay as it was. A `Place` folds
        // into the placement map and an `Adopted` carries a copied tail, neither of which a database of one shard ever
        // writes before a topology change (SHARD-v1 §8, §9). A reservation belongs to the ordering authority in either
        // topology. The cross-shard protocol's records (§6) are read only from home's log of a database of shards.
        if let Record::Shard(record) = &record
            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })
            && !(prefix.sharded() && (cross_shard(record) || stage_2(record) || (control && record.is_control_entry())))
        {
            return Err(record.unsupported());
        }
        Ok(())
    }

    async fn install_root_listing(&self, prefix: &mut Committed, publish: &RootPublish) -> TxResult<()> {
        let head = prefix.transactions.head();
        let published = ObjectRef { name: root_name(head.catalog().database_id(), publish.through), digest: publish.root };
        let listed = head.catalog().install_listed(published).await?;
        if listed.shard_roots() != head.catalog().shard_roots() {
            let catalog = head.catalog().with_shard_roots(listed.shard_roots().to_vec())?;
            let head = head.clone().with_catalog(Arc::new(catalog));
            prefix.transactions.rebase(head)?;
        }
        Ok(())
    }

    async fn compose_adopted(&self, prefix: &mut Committed, lsn: Lsn, entry: &Entry<ContinuingRecord>) -> TxResult<()> {
        // A merge's composition (SHARD-v2 R60 P1 §3), read ahead of the synchronous apply: the giver's root as the root of
        // roots lists it, composed into home's catalog at the `Adopted`'s version by the one fold the writer applies. A merge
        // a root's image composed already folds nothing.
        let record = Record::open_opaque(&entry.record)?;
        if prefix.sharded()
            && let Record::Shard(ShardRecord::Adopted { place, from, root: Some(digest), .. }) = &record
        {
            let version = prefix.version_of(lsn, entry)?;
            if !prefix.rooted(version) && !prefix.transactions.head().catalog().merge_composed(Version(*place)) {
                let head = prefix.transactions.head().clone();
                let listed = head.catalog().shard_roots().iter().find(|root| root.shard == *from && root.root.digest == *digest).cloned()
                    .ok_or_else(|| invalid("An Adopted names a merged shard's root the root of roots does not list"))?;
                let giver = head.shard_root_head(&listed, &crate::PlacedHead).await?;
                let composed = head.composed(Version(*place), version, &giver).await?;
                prefix.transactions.rebase(composed)?;
            }
        }
        Ok(())
    }

    async fn prepare_share(&self, prefix: &mut Committed, lsn: Lsn, entry: &Entry<ContinuingRecord>) -> TxResult<()> {
        let record = Record::open_opaque(&entry.record)?;
        if let Record::Shard(shard_record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. })) = &record
            && let Some((_, share)) = shard_record.share_of()
            && !prefix.rooted(prefix.version_of(lsn, entry)?)
        {
            let record = crate::write::records::share_for(share, prefix.transactions.head(), ShardId::HOME, prefix.transactions.record_facts())?;
            let TransactionRecord::Tx(tx) = &record;
            rtdb_tx::typed::bound_places::check_replay_bounds(prefix.transactions.head(), tx)?;
            prefix.prepare_index_reads(&record).await?;
        }
        Ok(())
    }

    fn fold_control(&self, prefix: &mut Committed, record: &ContinuingRecord, version: Version) -> TxResult<()> {
        let record = Record::open_opaque(record)?;
        let Record::Shard(record) = &record else {
            return Err(invalid("Control requires a placement-control record"));
        };
        prefix.transactions.fold_control(|meta| meta.fold_shard_control(record, version.0))
    }

    async fn fold(&self, prefix: &mut Committed, record: &ContinuingRecord, frame_version: Version) -> TxResult<Option<Receipt>> {
        let mut receipt = None;
        let record = Record::open_opaque(record)?;
        match &record {
            Record::Shard(place @ ShardRecord::Place { .. }) => {
                if !prefix.rooted(frame_version) {
                    fold_place(&mut prefix.transactions, place, frame_version.0, ShardId::HOME)?;
                }
            }
            // Where a shard's stream lives, and the version lease (SHARD-v1 §9, V7). Only home's log of a database of shards
            // holds one, which the guard above checks.
            Record::Shard(record @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. })) => {
                if !prefix.rooted(frame_version) {
                    prefix.transactions.fold_control(|meta| meta.fold_shard_record(record, frame_version.0))?;
                }
            }
            // The scoped erase's control record (SHARD-v2 §5.1): home's write-ahead `ScopedGrant`, whose entry a successor home
            // owes. Only home's log of a database of shards holds one.
            Record::Shard(record @ ShardRecord::ScopedGrant { .. }) => {
                if !prefix.rooted(frame_version) {
                    prefix.transactions.fold_control(|meta| meta.fold_shard_record(record, frame_version.0))?;
                }
            }
            // A declared loss of an owner and its succession (SHARD-v2 R60 L1, L2): home's records of who writes the lost
            // owner's stream from which cut. Only home's log of a database of shards holds one.
            Record::Shard(record @ (ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. } | ShardRecord::OwnerSegment { .. }
                | ShardRecord::ScanCovered { .. } | ShardRecord::CutoverChecked { .. })) => {
                if !prefix.rooted(frame_version) {
                    prefix.transactions.fold_control(|meta| meta.fold_shard_record(record, frame_version.0))?;
                }
            }
            Record::Shard(record @ (ShardRecord::Lease { .. } | ShardRecord::FenceIntent { .. }
                | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. })) => return Err(record.unsupported()),
            // The adopted frames are copied into the record (SHARD-v1 §9 step 2). A database of one stream never writes
            // one.
            Record::Shard(ShardRecord::Adopted { place, from, root, tail, giver_edep }) => {
                if prefix.sharded() && !prefix.rooted(frame_version) {
                    fold_adopted(prefix, Version(*place), *from, root.is_some(), tail).await?;
                    prefix.transactions.fold_control(|head| head.with_merge_custody_edep(frame_version, *giver_edep))?;
                }
            }
            // The cross-shard protocol (SHARD-v2 §4): the coordinator's `Xact` is the commit point and carries every
            // participant's share; a participant's copy carries its own. Only a committed share folds, at the
            // decision's version `v`, the transaction's one serialization point on every participant; a refused or
            // voided decision folds nothing. Its frame's own version says whether a root already holds it.
            Record::Shard(shard_record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. })) => {
                if let Some((v, share)) = shard_record.share_of()
                    && !prefix.rooted(frame_version)
                {
                    let record = crate::write::records::share_for(share, prefix.transactions.head(), ShardId::HOME, prefix.transactions.record_facts())?;
                    receipt = prefix.transactions.apply(v, record)?;
                }
            }
            Record::Shard(ShardRecord::Held { .. }) => {}
            Record::Beacon | Record::Reservation(_) => {}
        }
        Ok(receipt)
    }
}

    /// Folds an `Adopted` of home's own stream (SHARD-v1 §8 step 2, §9 step 5, V8, SHARD-v2 §2): the giver `from`'s
    /// frames, copied into the record because the giver's own database is not this log
    /// ([`rtdb_tx::log_entry::copied_frame`]), each at a version at or below the `Place` at `place` and above what this state
    /// holds, restricted to the places home owns once the `Place` applied, in version order. The `Place` precedes the
    /// `Adopted` on the version line, so home already folded it. A merge (`merged`: the record names the giver's
    /// root) re-admitted the giver's files ahead of this in [`Committed::make_resident`], and the giver's entry then
    /// leaves the root of roots. Each frame applies at the head the frame before it left, so its index reads are
    /// prefetched there ([`TransactState::apply_prefetched`]) as [`Committed::make_resident`] does for a record of its
    /// own, and a typed write to a table with an ordered index derives its entries.
    async fn fold_adopted(prefix: &mut Committed, place: Version, from: ShardId, merged: bool, tail: &AdoptedTail) -> TxResult<()> {
        let mut frames = Vec::new();
        match tail {
            AdoptedTail::Reference { .. } => {
                return Err(invalid("An Adopted names a range of home's log, which no shard other than home writes"));
            }
            // SHARD-v2 R60 L8, P1 §3 L-a: only a split receiver adopts a lost giver's Place with no tail; home's merge from a lost
            // giver completes through its successor, whose tail is copied.
            AdoptedTail::Lost => {
                return Err(invalid("Home adopts no lost tail: a lost giver's merge completes through its successor"));
            }
            AdoptedTail::Copied(copied) => {
                for bytes in copied {
                    let (held, record, sections) = crate::write::records::decode_copied(bytes)?;
                    if held <= place {
                        frames.extend(adopted_frame(held, &record, &sections)?);
                    }
                }
            }
        }
        for (held, at, record) in frames {
            if prefix.rooted(held) || at.0 <= prefix.transactions.head().cut().basis.position() {
                continue;
            }
            let TransactionRecord::Tx(tx) = record;
            let head = prefix.transactions.head().clone();
            rtdb_tx::typed::bound_places::check_replay_bounds(&head, &tx)?;
            let tx = tx.without_copied_custody_edep();
            let placement = head.meta.shard_placement().clone();
            let retained = tx.retaining_places_and_routers(&head, &rtdb_tx::transact::OwnedBy { placement: &placement, shard: ShardId::HOME }, rtdb_tx::typed::placer::declared_place)?;
            prefix.apply_copied(at, TransactionRecord::Tx(retained)).await?;
        }
        if merged {
            let head = prefix.transactions.head().clone();
            if head.catalog().shard_roots().iter().any(|root| root.shard == from) {
                let roots = head.catalog().shard_roots().iter().filter(|root| root.shard != from).cloned().collect();
                let catalog = head.catalog().with_shard_roots(roots)?;
                prefix.transactions.rebase(head.with_catalog(Arc::new(catalog)))?;
            }
        }
        Ok(())
    }


fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::MULTI_REPLAY, message)
}

fn home_prepared(prefix: &Committed) -> bool {
    !prefix.transactions.head().meta.shard_placement().is_absent()
}

/// Whether `record` is one of the cross-shard protocol's (SHARD-v2 §4), which only a multi-stream database holds.
fn cross_shard(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. })
}

/// Whether `entry` is a frame only home's log of a database of shards holds: another shard's (refused when read), a
/// split's `Place` or `Adopted`, which no database of one shard writes (§8), a cross-shard record (§6), or one of the
/// global records of a shard's database (§9, V7).
fn only_shards_hold(entry: &Entry<ContinuingRecord>) -> bool {
    entry.coordinates.stream != FrameStream::Home
        || matches!(Record::open_opaque(&entry.record), Ok(Record::Shard(record))
            if matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. }) || cross_shard(&record) || stage_2(&record))
}

/// Whether `record` is one of the global records of a shard's own database (SHARD-v1 §9, V7), which only home's log of a
/// database of shards holds.
fn stage_2(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. })
        || scope_control(record)
}

/// Whether `record` is the scoped erase's control record (SHARD-v2 §5.1), which only home's log of a database of shards
/// holds.
fn scope_control(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::ScopedGrant { .. } | ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. }
        | ShardRecord::OwnerSegment { .. } | ShardRecord::ScanCovered { .. } | ShardRecord::CutoverChecked { .. })
}

/// What an adopted giver frame at `held` folds, and at which version: a transaction at its own, a cross-shard share at
/// the decision's `v`, whose frame's version says whether a root holds it; nothing for any other record.
fn adopted_frame(
    held: Version, record: &Record, sections: &rtdb_history::Entry,
) -> TxResult<Option<(Version, Version, TransactionRecord)>> {
    if let Some(transaction) = TransactionRecord::from_entry(sections, &rtdb_shard_proof::PlacedRecordFacts)? {
        return Ok(Some((held, held, transaction)));
    }
    Ok(match record {
        Record::Shard(record) => match record.share_of() {
            Some((v, share)) => Some((held, Version(v), rtdb_tx::log_entry::share_transaction(share, &rtdb_shard_proof::PlacedRecordFacts)?)),
            None => None,
        },
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use crate::write::placement::{grant_bounds, grant_listing, issued_bounds};

    use super::*;
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_value::coord::WriterEpoch;
    use uuid::Uuid;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::{
        catalog::{NoSuccessors, PageCache, Successors, roots::{FollowedSuccessors, ForkBatchTime}},
        head::HeadState, meta::HeadLimits,
    };
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::timestamp::Timestamp;

    struct NoneFollowed;
    impl FollowedSuccessors for NoneFollowed {
        fn of(&self, _: &DbHead) -> Arc<dyn Successors> { Arc::new(NoSuccessors) }
    }

    struct BatchTimes;
    #[async_trait::async_trait]
    impl ForkBatchTime for BatchTimes {
        async fn version_at(&self, head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> TxResult<Version> {
            rtdb_fold_persisted::persisted::batch_at(head, storage, time).await
        }
    }

    fn test_catalogs() -> Catalogs {
        let memory = MemoryBudget::new(1 << 24);
        Catalogs {
            head_extension: &crate::PlacedHead,
            batch_times: Arc::new(BatchTimes),
            monotonic: rtdb_effects::system::monotonic(),
            store: rtdb_unit_store::memory::writer(),
            cache: PageCache::new(memory.scope_with_limit(1 << 20)),
            memory,
            fold_meta_limits: HeadLimits::default(),
            lineage_keys: rtdb_keys::memory::lineage_keys(),
            successors: Arc::new(NoneFollowed),
        }
    }

    fn placed_head(database: Uuid, catalogs: &Catalogs) -> HeadState {
        let head = rtdb_fold_persisted::catalog::roots::empty(database, catalogs);
        let meta = crate::PlacedHead::admit_birth(&head.meta).unwrap();
        head.with_meta(Arc::new(meta))
    }

    #[tokio::test]
    async fn root_listing_replay_keeps_the_home_image_and_adopts_only_the_published_owner() -> TxResult<()> {
        use rtdb_fold_persisted::catalog::{ShardRoot, catalog_id, roots::write_root};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_value::coord::Lsn as RootLsn;

        let database = Uuid::from_u128(42);
        let catalogs = test_catalogs();
        let head = placed_head(database, &catalogs);
        let shard = ShardId(1);
        let places = vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: Some([2, 0, 0, 0]) }];
        let owner_catalog = head.catalog().with_catalog_id(catalog_id(database, shard)).with_places(Some(places.clone()))?;
        let (root, _) = write_root(&owner_catalog, &owner_catalog, RootLsn(3), &catalogs.store).await?;
        let listing = ShardRoot { shard, places, root, frontier: Version(3), through: RootLsn(3) };
        let mut published_fold = head.catalog().fold().clone();
        published_fold.history_floor = 11;
        let published = head.catalog().with_shard_roots(vec![listing.clone()])?.with_fold(published_fold);
        let (published, _) = write_root(&published, head.catalog(), RootLsn(4), &catalogs.store).await?;
        let publish = RootPublish {
            frontier: Version(4), through: RootLsn(4), root: published.digest, codec: 0, chain: [0; 32], fold: [0; 32],
            t_through: Timestamp::MIN, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let mut state = Committed::over(head, &catalogs, Duration::from_secs(60), Lsn(1), None).await?
            .with_placed_replay(Some(Arc::new(HomeReplay)));
        state.read_sharded();

        HomeReplay.install_root_listing(&mut state, &publish).await?;
        let result = state.transactions.head().catalog();
        assert_eq!(result.shard_roots(), &[listing]);
        assert_eq!(result.fold().history_floor, 0);
        Ok(())
    }

    #[tokio::test]
    async fn control_reads_after_prepare_before_place_and_leaves_home_versions_ordered() {
        use rtdb_shard_proof::record::CopyKind;

        let database = Uuid::from_u128(42);
        let catalogs = test_catalogs();
        let head = placed_head(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap().with_placed_replay(Some(Arc::new(HomeReplay)));
        let frame = |at: u64, version: u64, ordinal, stream, record| Entry {
            record: Record::Shard(record).encode_opaque().unwrap(), epoch: WriterEpoch(1), fork: None, sections: Default::default(), witnessed: Vec::new(),
            coordinates: FrameCoordinates { stream, offset: version as i64 - at as i64, ordinal },
        };
        let lease = |at, ordinal| frame(at, 10, ordinal, FrameStream::Control, ShardRecord::Lease {
            lease_v: 30, lease_t: 90, lease_r: 10, issued: vec![], home_epoch: 7, tenure_from: (ordinal == 0).then_some(11),
        });
        let prefix_error = state.apply(Lsn(1), lease(1, 0), 0).await.err().unwrap();
        assert_eq!(prefix_error.code, rtdb_log::errors::LOG_CORRUPTED);
        assert_eq!(state.head, Lsn(0));
        assert!(!state.sharded());

        let prepare = frame(1, 2, 0, FrameStream::Home, ShardRecord::Prepare { shard: ShardId(1), database: Uuid::from_u128(2), capacity: 16 });
        state.make_resident(Lsn(1), &prepare).await.unwrap();
        state.apply(Lsn(1), prepare, 0).await.unwrap();
        state.apply(Lsn(2), lease(2, 0), 0).await.unwrap();
        state.apply(Lsn(3), lease(3, 1), 0).await.unwrap();
        let copy = frame(4, 8, 0, FrameStream::Home, ShardRecord::Copy { v: 8, kind: CopyKind::Void });
        state.apply(Lsn(4), copy, 0).await.unwrap();
        assert_eq!(state.home.last(), Some((Lsn(4), Version(8))));
        assert_eq!(state.floor_lsn(Version(10)).unwrap(), Lsn(4));
        assert_eq!(state.version_at(Lsn(3)).unwrap(), Version(10));
        assert_eq!(state.stream_top(), Some(Version(10)));
        assert_eq!(state.stream.version(Lsn(4)).unwrap(), Version(10));
        assert_eq!(state.transactions.head().meta.shard_placement().lease().unwrap().through_version, 30);

        let repeated = state.apply(Lsn(5), lease(5, 1), 0).await.err().unwrap();
        assert_eq!(repeated.code, rtdb_tx::errors::STREAM_REGRESSED);
    }

    #[tokio::test]
    async fn replay_installs_placed_receipt_interpretation_only_after_catalog_admission() {
        let database = Uuid::from_u128(42);
        let catalogs = test_catalogs();
        let base = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(base, &catalogs, Duration::from_secs(60), Lsn(1), None)
            .await.unwrap().with_placed_replay(Some(Arc::new(HomeReplay)));
        let refusal = state.transactions.record_facts().require_extension().unwrap_err();
        assert_eq!(refusal.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);

        let admitted = placed_head(database, &catalogs);
        let section = admitted.meta.admitted_schemas().section().unwrap();
        state.apply(Lsn(1), Entry {
            record: ContinuingRecord::Beacon, epoch: WriterEpoch(1), fork: None, witnessed: Vec::new(),
            coordinates: FrameCoordinates::default(), sections: rtdb_history::Entry::new(vec![section]).unwrap(),
        }, 0).await.unwrap();
        assert!(state.transactions.record_facts().require_extension().is_ok());
    }

    #[tokio::test]
    async fn catalog_selection_alone_cannot_fold_control_before_prepare() {
        let database = Uuid::from_u128(42);
        let catalogs = test_catalogs();
        let head = placed_head(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(3), None)
            .await.unwrap().with_placed_replay(Some(Arc::new(HomeReplay)));
        let lease = Entry {
            record: Record::Shard(ShardRecord::Lease {
                lease_v: 12, lease_t: 90, lease_r: 10, issued: vec![], home_epoch: 7, tenure_from: Some(3),
            }).encode_opaque().unwrap(),
            epoch: WriterEpoch(7), fork: None, sections: Default::default(), witnessed: Vec::new(),
            coordinates: FrameCoordinates { stream: FrameStream::Control, offset: 2, ordinal: 0 },
        };
        state.make_resident(Lsn(3), &lease).await.unwrap();
        assert_eq!(state.apply(Lsn(3), lease, 0).await.unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        assert_eq!(state.head, Lsn(2));
        assert!(!state.sharded());
        assert!(state.control_tail().is_none());
    }

    #[tokio::test]
    async fn home_replay_skips_held_when_only_home_is_open() {
        let database = Uuid::from_u128(42);
        let catalogs = test_catalogs();
        let head = placed_head(database, &catalogs);
        let prepare = ShardRecord::Prepare { shard: ShardId(1), database: Uuid::from_u128(2), capacity: 16 };
        let prepared = head.meta.fold_shard_record(&prepare, 2).unwrap();
        let placement = prepared.shard_placement().clone();
        let head = head.with_meta(Arc::new(prepared));
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(3), None).await.unwrap().with_placed_replay(Some(Arc::new(HomeReplay)));
        assert!(!state.sharded());
        let held = |v| Entry {
            record: Record::Shard(ShardRecord::Held { hold: None,
                v, coordinator: ShardId(1), coordinator_epoch: 4, transaction: [4; 32], terminal_at: v + 2, terminal_time: rtdb_value::timestamp::Timestamp(25),
            }).encode_opaque().unwrap(),
            epoch: WriterEpoch(7), fork: None, sections: Default::default(), witnessed: Vec::new(),
            coordinates: FrameCoordinates { stream: FrameStream::Home, offset: 2, ordinal: 0 },
        };
        state.make_resident(Lsn(3), &held(8)).await.unwrap();
        let error = state.apply(Lsn(3), held(5), 0).await.err().unwrap();
        assert_eq!(error.code, rtdb_log::errors::LOG_CORRUPTED);
        assert!(state.apply(Lsn(3), held(8), 0).await.unwrap().is_none());
        assert_eq!(state.home.last(), Some((Lsn(3), Version(5))));
        assert_eq!(state.transactions.head().meta.shard_placement(), &placement);
    }

    #[tokio::test]
    async fn control_reads_from_the_opening_placement_fold_without_a_prepare_frame() {
        let database = Uuid::from_u128(42);
        let catalogs = test_catalogs();
        let head = placed_head(database, &catalogs);
        let prepare = ShardRecord::Prepare { shard: ShardId(1), database: Uuid::from_u128(2), capacity: 16 };
        let prepared = head.meta.fold_shard_record(&prepare, 2).unwrap();
        let head = head.with_meta(Arc::new(prepared));
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(3), None).await.unwrap().with_placed_replay(Some(Arc::new(HomeReplay)));
        let lease = Entry {
            record: Record::Shard(ShardRecord::Lease {
                lease_v: 12, lease_t: 90, lease_r: 10, issued: vec![], home_epoch: 7, tenure_from: Some(3),
            }).encode_opaque().unwrap(),
            epoch: WriterEpoch(7),
            fork: None,
            sections: Default::default(),
            witnessed: Vec::new(),
            coordinates: FrameCoordinates { stream: FrameStream::Control, offset: -1, ordinal: 0 },
        };
        state.make_resident(Lsn(3), &lease).await.unwrap();
        state.apply(Lsn(3), lease, 0).await.unwrap();
        assert_eq!(state.stream_top(), Some(Version(2)));
        assert_eq!(state.transactions.head().meta.shard_placement().lease().unwrap().through_version, 12);
    }

    #[test]
    fn stage_2_s_records_fold_into_the_placement_map() {

        let database = Uuid::from_u128(5);
        let records = [
            ShardRecord::Prepare { shard: ShardId(1), database, capacity: 16 },
            ShardRecord::Stream { shard: ShardId(1), database },
            ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 90, lease_v: 90, lease_t: 7, lease_r: 0, last_grant: rtdb_shard_proof::record::LastGrant::Delta(Vec::new()), home_epoch: 0, fold: [0; 32] },
        ];
        let mut meta = DbHead::genesis([1; 16]);
        for (offset, record) in records.iter().enumerate() {
            assert!(stage_2(record));
            let at = 4 + offset as u64;
            // R79 §3.1: a Mark carries the fold the replay computes for it, as home writes one.
            let record = match record {
                ShardRecord::Mark { w, lease_v, lease_t, lease_r, last_grant, issued, home_epoch, time_floor, .. } => ShardRecord::Mark {
                    time_floor: *time_floor, tenure_from: None, w: *w, lease_v: *lease_v, lease_t: *lease_t, lease_r: *lease_r, last_grant: last_grant.clone(), issued: issued.clone(),
                    home_epoch: *home_epoch,
                    fold: meta.shard_placement().compose_mark_fold(*w, *lease_v, *lease_t, *lease_r, grant_listing(last_grant, &grant_bounds(last_grant)), &issued_bounds(issued), *home_epoch, at).unwrap(),
                },
                other => other.clone(),
            };
            meta = meta.fold_shard_record(&record, at).unwrap();
        }
        let placement = meta.shard_placement();
        assert_eq!(placement.stream_of(ShardId(1)), Some(OwnStream { database: database.into_bytes(), since: 5 }));
        assert_eq!(placement.prepared().count(), 0);
        assert_eq!(placement.lease(), Some(VersionLease { through_version: 90, through_micros: 7, through_reservation: 0 }));
        let void = ShardRecord::Copy { v: 1, kind: rtdb_shard_proof::record::CopyKind::Void };
        assert!(!stage_2(&void));
        assert_eq!(meta.fold_shard_record(&void, 8).unwrap().shard_placement(), placement,
            "a record that moves no placement folds nothing");
    }
}
