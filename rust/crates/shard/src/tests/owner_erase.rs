//! R51 (121a2bfac4): a cross-shard erase authors each owner's text-erase corrections at that owner's own head, carries them in
//! that owner's share and its `Copy`, and each owner settles them once per (decision, owner). UNRUN, with guessed fixtures: the
//! owners' text epochs and the admitted `TextEraseCorrections` schema are installed on each head by hand, with one source
//! version of the owner's row.

use std::collections::BTreeMap;

use rtdb_fold_persisted::{live::sql_place_key, sections::TextEraseCorrections};
use rtdb_history::admission::SchemaAdmitted;
use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{CorpusDelta, PartitionDelta, PlaceEpochs}};
use rtdb_value::{id::PlacementClass, schema::Schema};

use super::{executor::{id_on, orders, placed, plain, put}, *};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_erase_settles_each_owners_text_corrections_once_per_decision_and_owner() {
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    writers[0].transact(&[put(b"row-home", Place::Home, &ids[..1])]).await.remove(0).unwrap();
    writers[1].transact(&[put(b"row-one", ONE, &ids[1..])]).await.remove(0).unwrap();

    // Each owner holds the text sources of its own row, and admits the corrections schema.
    let table = orders();
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
    let mut held = Vec::new();
    for (writer, id) in writers.iter_mut().zip(ids) {
        let head = writer.head().clone();
        let entity = EntityId::Integer(id);
        let iid = head.snapshot().row_iid(&table, &entity, None).unwrap();
        let place = sql_place_key(&table, &class, &entity, None).unwrap();
        let table_id = rtdb_fold_persisted::census::table_id(head.snapshot().lineage_keys(), &table);
        let (from, version, ordinal) = head.meta.census_fold().visible_version(table_id, iid).expect("the owner folded its row");
        let source = VersionId { iid: iid.0, system_from: from.0, version, ordinal };
        let delta = PartitionDelta { corpus: CorpusDelta { documents: 1, length: 3, frequencies: BTreeMap::new() }, expiries: BTreeMap::new() };
        let mut meta = head.meta.admit_schemas(
            SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID),
            &rtdb_fold_persisted::catalog::roots::host_inventory(),
        ).unwrap();
        meta.install_text_epochs(key.clone(), place.clone(), PlaceEpochs::from_sources(head.cut(), None, BTreeMap::from([(source, (None, delta))])).unwrap());
        writer.rebase(head.with_meta(Arc::new(meta))).unwrap();
        held.push((place, source));
    }

    // One erase of both rows, coordinated by shard 1: a cross-shard decision over two owners.
    let erase = GuardedWrite {
        then: vec![RowEffect::Erase { table: table.clone(), ids: ids.iter().map(|id| EntityId::Integer(*id)).collect(), permit_digest: None }].into(),
        ..delete(b"owner-erase", ONE)
    };
    let slot = writers[1].transact(&[erase]).await.remove(0).unwrap().basis.position();
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }

    for (owner, (writer, (place, source))) in writers.iter().zip(&held).enumerate() {
        let owner = u32::try_from(owner).unwrap();
        let meta = &writer.head().meta;
        assert!(meta.owner_corrections_settled(slot, owner), "owner {owner} settled its corrections of the decision");
        assert!(!meta.owner_corrections_settled(slot, 1 - owner), "and only its own: the other owner's are that owner's");
        let epochs = meta.text_epochs(&key, place).unwrap();
        assert!(!epochs.contains_source_version(*source), "owner {owner}'s erased source version is retired");
        assert_eq!(epochs.statistics(writer.head().cut().basis.version(), &[]).unwrap().1.documents, 0, "counted out exactly once");
    }
}
