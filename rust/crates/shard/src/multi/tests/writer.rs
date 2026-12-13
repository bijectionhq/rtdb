//! The writer-level tests of a database of shards: a seated writer that runs the shard runtime.

use rtdb_unit_store::unit_store::UnitStore;
use futures::TryStreamExt;
use rtdb_store::ObjectRead;
use std::{collections::BTreeSet, sync::{Arc, atomic::Ordering}, time::Duration};
use logkeeper_contract::Lsn;

use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Effects, Receipt, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::{coord::WriterEpoch, error::AnomalyCategory, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_shard_proof::record::PlacedRecord as Record;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_writer::*;
use rtdb_erasure::{Audit, Collected, Collector, DisposalProgress, LossReleaseRefusal, Reclamation};
use rtdb_fold_persisted::durable_roots::ForkCut;
use crate::{HeadPlacement as _, RuntimeCore, ShardPlane, Sharded, ShardedCore, WriterShards, multi::own::own_db::OwnDbCore, multi::remote::stream_merge::MergeCore};
use rtdb_writer::plane::Plane as _;
use crate::test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING, collect_all, open_leaf};

crate::test_support::cases::writer_case_helpers!();

mod seated;
mod floor_raise;
mod adapter;
mod misc;
mod staged;

pub(crate) async fn exercise_unsized_birth(cell: &Cell, database: Uuid) {
    use std::num::NonZeroU32;
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let core = cell.writer(database, 1).await;
    assert!(core.head().meta.placed());
    assert_eq!(core.placed_shards(), None);
    let writer = Arc::new(WriterHandle::fixture(core));
    let runtime = cell.storage.runtime(writer.clone()).await.unwrap();
    assert!(!writer.is_sharded());
    assert!(runtime.read.owner_feed().is_none());

    cell.at(10_000_000);
    let labels = LabelScope { read: BTreeSet::new(), write: BTreeSet::new() };
    let kept = runtime.write.submit(runtime::AdmittedWrite::Scoped {
        write: put(91, 91, "retained"), labels: labels.clone(), namespace: [7; 32],
        visibility: ReaderScope::scoped(labels).for_decision(),
    }).await.unwrap().receipt;
    assert_eq!(kept.outcome, Outcome::Then);
    cell.at(11_000_000);
    runtime.write.submit(runtime::AdmittedWrite::Local(put(92, 92, "erased"))).await.unwrap();
    cell.at(12_000_000);
    let erased = runtime.write.submit(runtime::AdmittedWrite::Local(erase(93, 92))).await.unwrap().receipt;
    assert_eq!(erased.outcome, Outcome::Then);
    assert!(erased.erasure.is_some());
    let restored = runtime.lifecycle.restore(kept.system_time, None).await.unwrap();
    assert_eq!(restored.cap, kept.system_time);
    assert!(!writer.is_sharded());

    let capacity = NonZeroU32::new(4).unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    writer.split_shard_to(ShardId::HOME, ShardId(1), places, None, capacity).await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    assert_eq!(reads.placement.capacity(), Some(capacity));
    let first = rtdb_value::coord::Version(reads.placement.mark_fold_state().placed_from());
    let head = runtime.read.applied_head().await.unwrap();
    assert_eq!(head.meta.shard_placement().mark_fold_state().placed_from(), first.0);
    let feed = runtime.read.owner_feed().unwrap();
    let _hold = feed.register().await.unwrap();
    assert!(feed.request_mark(first, None).await.unwrap() >= first);
    let grow = NonZeroU32::new(capacity.get() + 1).unwrap();
    assert_eq!(writer.start_shards_with(grow).await.unwrap_err().code, crate::errors::RUNTIME_RUNNING);
}

#[tokio::test]
async fn selected_lifecycle_forks_one_certified_cut_live_and_from_retained_roots() {
    use std::num::NonZeroU32;
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_history::evidence::CarriedVersionCut;
    use rtdb_store::{fork_upload::staging::ForkStaging, register::{Db, RegisterStore}};
    use rtdb_writer::runtime::{CertifiedFork, CertifiedForkParent, ForkComposition, ForkRequest, LiveForkCertificate};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = Arc::new(WriterHandle::fixture(cell.writer(DATABASE, 1).await));
    let capacity = NonZeroU32::new(2).unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    writer.split_shard_to(ShardId::HOME, ShardId(1), places, None, capacity).await.unwrap();
    let runtime = cell.storage.runtime(writer.clone()).await.unwrap();
    cell.at(20_000_000);
    let receipt = runtime.write.submit(runtime::AdmittedWrite::Local(put(91, 91, "after-place"))).await.unwrap().receipt;
    let cut = receipt.basis.version();
    let LiveForkCertificate::Checked(Some(evidence)) = runtime.lifecycle.live_fork_certificate(cut).await.unwrap() else {
        panic!("the placed parent supplies a live certificate");
    };
    let proof = CarriedVersionCut::carried(receipt.basis, evidence);
    let stage = RegisterStore::in_memory();
    let window = Duration::from_secs(60);

    for (child, parent) in [(CHILD, CertifiedForkParent::Live),
        (SIBLING, CertifiedForkParent::Retained { birth_time: Timestamp(21_000_000) })]
    {
        let runtime = match parent {
            CertifiedForkParent::Live => runtime.clone(),
            CertifiedForkParent::Retained { .. } => {
                let reader = Arc::new(cell.storage.reader_database(DATABASE).await.unwrap());
                reader.load_newest_root().await.unwrap();
                cell.storage.runtime(reader).await.unwrap()
            }
        };
        let stages = ForkStaging::new(&stage, cell.storage.domain_name(), Db(child)).unwrap();
        let staging = stages.start(stages.prepare(Uuid::new_v4(), 60_000).await.unwrap()).await.unwrap();
        let request = |time| ForkRequest::Certified(CertifiedFork {
            storage: &cell.storage, log: cell.logs.observer(DATABASE), parent, child, proof: &proof, time,
            window, filter: None, staging: staging.clone(),
        });
        let wrong_time = runtime.lifecycle.fork(request(Timestamp(receipt.system_time.0 + 1))).await.err().unwrap();
        assert_eq!(wrong_time.code, rtdb_fold_persisted::errors::FORK_POSITION);
        let ForkComposition::Image(image) = runtime.lifecycle.fork(request(receipt.system_time)).await.unwrap() else {
            panic!("a certified fork returns its staged image");
        };
        let rtdb_fold_persisted::durable_roots::ColdRoot::Fork(fork) = image.decode().unwrap() else { panic!("a fork root") };
        assert_eq!(fork.parent, DATABASE);
        assert!(matches!(fork.cut, ForkCut::Exact { position, time, .. } if position == cut.0 && time == receipt.system_time));
        staging.finish().await.unwrap();
    }
}
