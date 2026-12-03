//! RTDB Multi on Logkeeper end to end: one cell of Logkeeper's in-process keepers, two nodes, every database act
//! through the node's lifecycle, every write through `rtdb.v1.Transact`'s serving call and every read through pgwire.

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_directory::Db;
use rtdb_e2e::{Cell, MEMBER_TTL, Node, Q, cut, segment_members};
use rtdb_logkeeper::log::{DbId, Head};
use rtdb_multi::cell::lifecycle::{LossEvidence, Outcome};
use rtdb_multi::cell::seam::ChildWindow;
use rtdb_multi::peer::Verdict;
use rtdb_storage::ObjectStore;

fn docs(rows: &[(i64, &str)]) -> BTreeMap<i64, String> {
    rows.iter().map(|(id, v)| (*id, (*v).to_owned())).collect()
}

async fn head(node: &Node, db: Db) -> Head {
    node.lifecycle().log().head(DbId(db.0)).await.expect("the database has a head").head
}

const CHILD_WINDOW: ChildWindow = ChildWindow { asked: None, cap: rtdb_db::MAX_HISTORY_WINDOW };

#[tokio::test(flavor = "multi_thread")]
async fn a_created_database_reads_back_its_acknowledged_write_on_a_fresh_session() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = node.create("orders").await.unwrap();
    assert!(matches!(head(&node, db).await, Head::Cold { .. }), "a database is born parked");

    node.put(db, &[(1, "one"), (2, "two")]).await.unwrap();
    assert!(matches!(head(&node, db).await, Head::Hot { .. }), "the first session woke it");

    let reader = node.session(db).await.unwrap();
    assert_eq!(reader.docs(None).await.unwrap(), docs(&[(1, "one"), (2, "two")]));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = first.create("orders").await.unwrap();
    first.put(db, &[(1, "acknowledged")]).await.unwrap();
    let Head::Hot { writer: killed, .. } = head(&first, db).await else { panic!("the write woke it") };

    first.kill().await;
    assert!(
        !matches!(second.activate(db).await.unwrap(), Verdict::Accept { .. }),
        "while the writer's member record is live, the other node does not take the database",
    );
    tokio::time::sleep(MEMBER_TTL + Q * 2).await;

    let session = second.session(db).await.unwrap();
    let Head::Hot { writer, .. } = head(&second, db).await else { panic!("the failover sealed a Hot head") };
    assert_ne!(writer, killed, "the head names the second node");
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "acknowledged")]));
    second.put(db, &[(2, "after failover")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "acknowledged"), (2, "after failover")]));
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits on WP5 (multi cell plane): rtdb_multi::agent NodeWriter::park_cold calls MultiServing::shutdown_writer, which withdraws the writer, before MultiDatabase::park_cold, so every park of a served database refuses rtdb/no-writer"]
async fn a_parked_database_wakes_on_another_node_with_every_write() {
    let cell = Cell::new();
    let first = cell.start_node().await.unwrap();
    let second = cell.start_node().await.unwrap();
    let db = first.create("orders").await.unwrap();
    first.put(db, &[(1, "parked")]).await.unwrap();

    first.park(db).await.unwrap();
    assert!(matches!(head(&first, db).await, Head::Cold { .. }), "the park sealed a Cold head");
    assert!(first.agent().held().is_empty(), "the parking node no longer writes it");

    let session = second.session(db).await.unwrap();
    assert!(matches!(head(&second, db).await, Head::Hot { .. }));
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked")]));
    second.put(db, &[(2, "woken")]).await.unwrap();
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "parked"), (2, "woken")]));
    first.kill().await;
    second.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits on the writer's policy flush (WP3/db): a served database cuts no root after acknowledged writes (the domain store holds only its birth root however long it waits, with flush_max_age zero), so no retained root at or before a past cut exists and the act refuses rtdb/basis-retired"]
async fn a_fork_at_a_past_cut_equals_its_parent_there_and_never_sees_its_later_writes() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = node.create("parent").await.unwrap();
    node.put(parent, &[(1, "before")]).await.unwrap();
    let at = cut().await;
    node.put(parent, &[(2, "after the cut")]).await.unwrap();

    let child = match node.lifecycle().fork("parent", "child", Some(at), CHILD_WINDOW).await.unwrap() {
        Outcome::Created { db } => db,
        other => panic!("the fork answered {other:?}"),
    };
    node.put(parent, &[(3, "after the fork")]).await.unwrap();

    let session = node.session(parent).await.unwrap();
    let forked = node.session(child).await.unwrap();
    let at_the_cut = session.docs(Some(at)).await.unwrap();
    assert_eq!(at_the_cut, docs(&[(1, "before")]));
    assert_eq!(forked.docs(None).await.unwrap(), at_the_cut, "the child is its parent at the cut");
    assert_eq!(session.docs(None).await.unwrap(), docs(&[(1, "before"), (2, "after the cut"), (3, "after the fork")]));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits on the writer's policy flush (WP3/db): a served database cuts no root after acknowledged writes (the domain store holds only its birth root however long it waits, with flush_max_age zero), so no retained root at or before a past cut exists and the act refuses rtdb/basis-retired"]
async fn a_restore_in_place_returns_the_database_to_a_past_cut_under_the_same_name() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = node.create("orders").await.unwrap();
    node.put(db, &[(1, "kept")]).await.unwrap();
    let at = cut().await;
    node.put(db, &[(1, "undone"), (2, "undone")]).await.unwrap();

    let (outcome, kept, mark) = node.lifecycle().restore("orders", at, None).await.unwrap();
    assert_eq!((outcome, kept), (Outcome::Done, None));
    assert!(mark.is_some(), "the restore changed the database");

    let restored = node.session(db).await.unwrap();
    assert_eq!(restored.docs(None).await.unwrap(), docs(&[(1, "kept")]));
    node.put(db, &[(3, "after the restore")]).await.unwrap();
    assert_eq!(restored.docs(None).await.unwrap(), docs(&[(1, "kept"), (3, "after the restore")]));
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits on the writer's flush cut (WP3/db): no flush ever publishes a root for a served database, so a declaration's successor refuses rtdb/fork-unrooted (A database forks once it has a root of its own)"]
async fn a_declared_loss_names_a_successor_at_the_newest_durable_root_and_reports_the_writes_above_it_lost() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let db = node.create("orders").await.unwrap();
    node.put(db, &[(1, "acknowledged, then lost")]).await.unwrap();
    let durable = node.storage().newest_root(db.0).await.unwrap().expect("a database has its birth root").through;

    let lost: Vec<_> = segment_members(node.lifecycle().log(), db).await.unwrap().into_iter().take(2).collect();
    for keeper in &lost {
        cell.keepers().stop(*keeper);
    }

    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let successor = match node.lifecycle().declare_lost("orders", &evidence).await.unwrap() {
        Outcome::Created { db } => db,
        other => panic!("the declaration answered {other:?}"),
    };
    let Head::End { end, successor: named, lost: true, .. } = head(&node, db).await else { panic!("the lost database ended") };
    assert_eq!(named.map(|(_, successor)| successor.0), Some(successor.0), "the lost End names its successor");
    assert!(end > durable, "the End reports the history above the durable root ({durable:?}) as lost through {end:?}");

    let served = node.session(successor).await.unwrap();
    assert_eq!(served.docs(None).await.unwrap(), docs(&[]), "the successor starts at the durable root, its birth root");
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits on the writer's flush cut (WP3/db): even the fork's own flush (retained_root at the head) publishes no root for a served database, so the fork child refuses rtdb/basis-retired and the erase job has no files to puncture"]
async fn an_erased_entity_reads_absent_at_every_cut_in_the_issuer_and_a_fork_child_and_its_key_bytes_are_gone() {
    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let parent = node.create("parent").await.unwrap();
    node.put(parent, &[(1, "personal"), (2, "kept")]).await.unwrap();
    let written = cut().await;
    let child = match node.lifecycle().fork("parent", "child", None, CHILD_WINDOW).await.unwrap() {
        Outcome::Created { db } => db,
        other => panic!("the fork answered {other:?}"),
    };

    let raw: Arc<dyn ObjectStore> = cell.objects().clone();
    let backup: Arc<dyn ObjectStore> = Arc::new(rtdb_storage::MemoryStore::default());
    let mut units = Vec::new();
    for object in raw.list(None).await.unwrap() {
        if rtdb_storage::sealing::unit_store::is_unit(&object.key) {
            backup.put(&object.key, raw.get(&object.key).await.unwrap()).await.unwrap();
            units.push(object.key);
        }
    }

    node.erase(parent, &[1]).await.unwrap();
    let erased = cut().await;

    let outcomes = node.storage().run_erasures(parent.0).await.unwrap();
    let outcome = outcomes.values().next().expect("the erase has a ledger entry");
    assert!(outcome.reached.contains(&parent.0) && outcome.reached.contains(&child.0), "{outcome:?}");
    assert!(outcome.punctured > 0, "{outcome:?}");
    assert!(outcome.audit.as_ref().is_some_and(|audit| audit.passed()), "the audit finds no erased version: {outcome:?}");

    let issuer = node.session(parent).await.unwrap();
    let forked = node.session(child).await.unwrap();
    for at in [Some(written), Some(erased), None] {
        assert_eq!(issuer.docs(at).await.unwrap(), docs(&[(2, "kept")]), "the issuer as of {at:?}");
        assert_eq!(forked.docs(at).await.unwrap(), docs(&[(2, "kept")]), "the fork child as of {at:?}");
    }

    let copies = rtdb_storage::sealing::unit_store::UnitStore::new(backup, Arc::clone(node.keyrings()));
    let mut unreadable = 0;
    for key in &units {
        if let Err(error) = copies.get(key).await {
            assert_eq!(rtdb_types::Anomaly::from(error).code, "rtdb/unit-erased");
            unreadable += 1;
        }
    }
    assert!(unreadable > 0, "a copy taken before the erase no longer opens once its leaf is punctured");
    node.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits on IDEAL §0.1 (logkeeper-04): no per-segment key `keys/<domain>/seg/<segment>` exists to forget or drop yet"]
async fn a_dropped_segments_key_leaves_its_keeper_bytes_unreadable() {
    // Once §0.1 lands: write, roll the segment by a self-seal, drop the old segment under a checkpoint whose `through`
    // covers it, then assert the key home no longer holds `keys/<domain>/seg/<segment>`, a reader of the dropped
    // segment's records is refused, and a drop whose checkpoint is below the segment's end is refused.
    unimplemented!("the segment-key surface of IDEAL §0.1")
}
