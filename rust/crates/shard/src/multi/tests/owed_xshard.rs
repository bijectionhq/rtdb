//! Cross-shard coordinator tests SHARD-v1 §6 left owed: a write miss retried naming the shard the decision wrote, and a
//! transaction at four shards sharing its append with the single-shard writes queued beside it. Written unrun; the
//! fixtures follow `executor.rs` and are marked where guessed.

use crate::HeadPlacement as _;
use rtdb_shard_proof::record::XactOutcome;
use rtdb_tx::transact::Row;
use rtdb_value::id::PlacementClass;

use super::{executor::{cross_frames, first_xact, id_on, placed, plain, put, streams_of}, *};

/// A table no `place_by` places: its rows lie at home.
fn ledger() -> TableRef { TableRef::new("public", "ledger") }

fn orders_table() -> TableRef { TableRef::new("public", "orders") }

/// The place `writer`'s placement map gives the `orders` row `id`, as the anchor of a request writing it.
fn anchor_of(writer: &ShardWriter, id: i64) -> Place {
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    match writer.head().snapshot().lineage_keys().place_of(&class, &EntityId::Integer(id)) {
        Place::At(prefix) => Place::At(prefix),
        Place::Home => panic!("a placed row lies at a place"),
    }
}

/// `count` `orders` ids whose places `shard` owns, by `writer`'s placement map.
fn ids_on(writer: &ShardWriter, shard: ShardId, count: usize) -> Vec<i64> {
    let head = writer.head();
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    (0..).filter(|id| head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(*id)).anchor_cell()).shard == shard)
        .take(count).collect()
}

/// Whether `writer` holds a put of the row `id` of `table`.
async fn holds(writer: &ShardWriter, table: &TableRef, id: i64) -> bool {
    let memory = MemoryBudget::new(1 << 20);
    let events = writer.read_point(table, &EntityId::Integer(id), None, &memory).await.unwrap();
    events.iter().any(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_)))
}

/// The versions and outcomes of the `Xact`s `stream` holds, in the order they were appended.
fn outcomes_on(database: &Database, stream: u32) -> Vec<(u64, XactOutcome)> {
    cross_frames(database).into_iter().filter_map(|(at, _, record)| match record {
        ShardRecord::Xact { v, outcome, .. } if at == stream => Some((v, outcome)),
        _ => None,
    }).collect()
}

/// SHARD-v1 §6.3 step 4 (GUESSED: a put of an unplaced table lies at home, and `row_cells` does not count it, so the
/// preliminary participants are the two shards owning the `orders` rows): a decision whose write lands on a shard the grant
/// named no participant is a miss. The first `Xact` is a `Refuse`, nothing of the transaction lands from it, and the retry
/// names the shard the decision wrote and commits, home copying its share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_miss_is_refused_and_retried_naming_the_shard_the_decision_wrote() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (database, mut writers) = placed(3, plain, Arc::new(NoClaims)).await;
        let coordinator = 1;
        let ids = [id_on(&writers[coordinator], ShardId(1)), id_on(&writers[coordinator], ShardId(2))];
        let anchor = anchor_of(&writers[coordinator], ids[0]);
        let mut write = put(b"missing-home", anchor, &ids);
        write.then.rows.push(RowEffect::Put {
            table: ledger(), if_absent: false,
            rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: Default::default() }],
        });

        let receipt = writers[coordinator].transact(&[write]).await.remove(0).expect("the retry commits");
        let slot = receipt.basis.position();

        let outcomes = outcomes_on(&database, 1);
        assert_eq!(outcomes.iter().map(|(_, outcome)| *outcome).collect::<Vec<_>>(), vec![XactOutcome::Refuse, XactOutcome::Commit],
            "the miss is a Refuse, the retry the commit: {outcomes:?}");
        assert_eq!(outcomes[1].0, slot, "the receipt is the committing transaction's version");
        assert!(outcomes[0].0 < slot, "the miss held an earlier version");
        let (xacts, copies, voids) = streams_of(&database, slot);
        assert_eq!(xacts, vec![1], "the coordinator's stream holds the one committing Xact");
        assert_eq!(copies, vec![0, 2], "home, which the decision wrote, and the other participant copy their shares");
        assert!(voids.is_empty());

        for writer in &mut writers {
            writer.catch_up().await.unwrap();
        }
        assert!(holds(&writers[0], &ledger(), 1).await, "home folded the row the decision wrote at home");
        assert!(holds(&writers[1], &orders_table(), ids[0]).await, "the coordinator folded its own row");
        assert!(holds(&writers[2], &orders_table(), ids[1]).await, "the other participant folded its row");
        assert!(!holds(&writers[1], &ledger(), 1).await, "no shard but the one owning it holds the home row");
    }).await.expect("the miss retries in time");
}

/// SHARD-v2 §4 X4, R56 at N = 4 (GUESSED: a request writing only its coordinator's places, queued on either side of a
/// transaction over every shard, is a neighbour the transaction shares its append with, or runs as the batch it was): all
/// three commit, the write ahead of the transaction at a version below its slot and the write after it above, the
/// transaction's `Xact` is on the coordinator's stream alone and every other shard copies its share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_at_four_shards_commits_beside_the_single_shard_writes_queued_around_it() {
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let (database, mut writers) = placed(4, plain, Arc::new(NoClaims)).await;
        let coordinator = 2;
        let own = ids_on(&writers[coordinator], ShardId(2), 3);
        let every: Vec<i64> = (0..4).map(|shard| if shard == 2 { own[0] } else { id_on(&writers[coordinator], ShardId(shard)) }).collect();
        let anchor = anchor_of(&writers[coordinator], own[0]);

        let replies = writers[coordinator].transact(&[
            put(b"before", anchor, &own[1..2]),
            put(b"across-four", anchor, &every),
            put(b"after", anchor, &own[2..3]),
        ]).await;
        assert_eq!(replies.len(), 3);
        let receipts: Vec<_> = replies.into_iter().enumerate()
            .map(|(index, reply)| reply.unwrap_or_else(|error| panic!("write {index} commits: {error:?}"))).collect();
        let [before, across, after] = [0, 1, 2].map(|index| receipts[index].basis.position());
        let slot = first_xact(&database);
        assert_eq!(across, slot, "the transaction's receipt is its slot");
        assert!(before < slot, "the write ahead of it took a version below its slot");
        assert!(after > slot + 1, "the write behind it took a version above its Xact");

        let (xacts, copies, voids) = streams_of(&database, slot);
        assert_eq!(xacts, vec![2], "the coordinator's stream holds the one Xact");
        assert_eq!(copies, vec![0, 1, 3], "every other shard copies its share");
        assert!(voids.is_empty());
        for (shard, writer) in writers.iter_mut().enumerate() {
            writer.catch_up().await.unwrap();
            assert!(holds(writer, &orders_table(), every[shard]).await, "shard {shard} folded its row of the transaction");
        }
        assert!(holds(&writers[coordinator], &orders_table(), own[1]).await, "the write ahead of the transaction landed");
        assert!(holds(&writers[coordinator], &orders_table(), own[2]).await, "the write behind it landed");
    }).await.expect("the transaction commits in time");
}
