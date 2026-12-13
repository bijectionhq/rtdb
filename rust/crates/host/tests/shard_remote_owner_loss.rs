#![cfg(feature = "shard")]
#![recursion_limit = "256"]

//! SHARD-v2 R60 §2 L4, L5, S4, an owner seated on another node, end to end over two nodes of one cell (UNRUN; the fixtures follow
//! `shard_birth_deadlines.rs` and are guesses where marked): the declared loss of an owner whose shard writer runs on a second node
//! is run by the node that holds home, which opens the successor in a transient seat, restores the database in place, and hands
//! the successor back to the seat's node. The unit tests (`rtdb_shard::writer_tests::misc`) cover the procedure over one runtime
//! that names no peer; this one names two.

use rtdb_cell::decide::LossEvidence;
use rtdb_shard_api::admin::{PrefixRange, ShardSplit};
use rtdb_cell::peer::Verdict;
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::Db;

// The cell harness `cell.rs` drives end to end; this binary uses part of it, as `fixtures/mod.rs` is shared.
#[allow(dead_code, unused_imports)]
mod cell_support;
use cell_support::{Cell, segment_members};

/// Shard 1 is seated on a second node and lost with two of its database's keepers. GUESSED: the second node of the cell reconciles
/// the shard it is seated for as a hosted node does (a node of the harness runs the seated side of its agent), the shard's database
/// lies on keepers whose quorum two stopped keepers break, and the rows put before the split lie at or below the loss's cut, since
/// the shard issued no version of its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_seated_on_a_second_node_is_succeeded_by_home_and_handed_back_to_its_seat() {
    let cell = Cell::new();
    let home = cell.start_node().await.unwrap();
    let seat = cell.start_node().await.unwrap();
    let db = home.create("remote-owner-loss").await.unwrap();
    assert!(matches!(home.wake(db).await.unwrap(), Verdict::Accept { .. }));
    home.put(db, &[(1, "one"), (2, "two"), (3, "three")]).await.unwrap();

    let seated = seat.identity().node().to_string();
    let split = home.split_shards(db, ShardSplit {
        giver: 0, receiver: 1, places: vec![PrefixRange { start: 0x8000_0000, end: None }], node: Some(seated.clone()), shards: 2,
    }).await.unwrap();
    assert_eq!(split["split"]["receiver"], 1);

    let handle = std::sync::Arc::clone(home.seats().held(db).expect("the database is awake on its home node").handle());
    let placement = handle.shard_reads().await.unwrap().expect("a database of two shards has shard reads").placement;
    let epoch = placement.epoch(ShardId(1)).expect("shard 1 is placed");
    let owner = Db(placement.stream_of(ShardId(1)).expect("shard 1 writes a database of its own").database());
    assert_eq!(placement.seat_of(ShardId(1)), Some(seated.as_str()), "the split seated shard 1 on the second node");

    let lost: Vec<_> = segment_members(home.log(), owner).await.unwrap().into_iter().take(2).collect();
    for keeper in &lost {
        cell.keepers().stop(*keeper);
    }
    let evidence = LossEvidence {
        keepers: lost.iter().map(|keeper| keeper.0).collect(),
        terminated: vec!["i-keeper-a".into(), "i-keeper-b".into()],
        statement: "both instances terminated by the operator".into(),
        confirmed: true,
    };
    let successor = Db(uuid::Uuid::new_v4());
    #[derive(serde::Serialize)]
    struct DeclaredOwnerLoss {
        shard: u32,
        successor: Db,
        evidence: LossEvidence,
    }
    let order = std::collections::BTreeMap::from([("declare_owner_lost", DeclaredOwnerLoss { shard: 1, successor, evidence })]);
    let restored = home.placed_lifecycle_act(db, &order).await
        .expect("an owner seated on another node is declared lost, never refused unsupported");
    let receipt: rtdb_cell::records::RestoreReceipt = serde_json::from_value(restored["owner_lost"]["receipt"].clone()).unwrap();
    assert!(receipt.cut.is_some(), "the receipt names the cut");

    let placement = handle.shard_reads().await.unwrap().expect("the restore kept the shards").placement;
    assert_eq!(placement.epoch(ShardId(1)), Some(epoch + 1), "the successor's authority is the next epoch (L5)");
    assert_eq!(placement.stream_of(ShardId(1)).map(|stream| stream.database()), Some(successor.0), "and its database");
    assert_eq!(placement.seat_of(ShardId(1)), Some(seated.as_str()), "the seat that starts the successor is unchanged");
    assert_eq!(home.session(db).await.unwrap().docs(None).await.unwrap(),
        [(1, "one"), (2, "two"), (3, "three")].into_iter().map(|(id, v)| (id, v.to_owned())).collect::<std::collections::BTreeMap<i64, String>>(),
        "every row at or below the cut is read after the restore");
    home.kill().await;
    seat.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn installed_topology_commands_split_and_merge_through_the_control_desk() {
    use rtdb_cell::admin::{Reply, Request};
    use rtdb_host::database_runtime::OperatorFlags;

    let cell = Cell::new();
    let node = cell.start_node().await.unwrap();
    let name = "operator-topology";
    let Reply::Created { db, .. } = cell.admin(Request::Create { name: name.into(), pool: node.pool(), window_secs: None }).await.unwrap()
    else { panic!("Control did not create the database") };
    assert!(matches!(node.wake(db).await.unwrap(), Verdict::Accept { .. }));

    let installation = rtdb_host::database_runtime::install();
    let commands = installation.operator_commands();
    let flags = |fields: &[(&str, &str)]| -> OperatorFlags {
        fields.iter().map(|(key, value)| (key.to_string(), Some(value.to_string()))).collect()
    };
    let split = commands.iter().find(|command| command.name == "split").unwrap();
    let order = (split.decode)(&flags(&[("name", name), ("receiver", "1"), ("ranges", "0x80000000:")])).unwrap();
    let reply = cell.admin(order).await.unwrap();
    assert!(matches!(&reply, Reply::Extension(_)));
    let split = (split.render)(reply).unwrap();
    assert_eq!(split["outcome"], "split");
    assert_eq!(split["name"], name);
    assert_eq!(split["receiver"], 1);

    let merge = commands.iter().find(|command| command.name == "merge").unwrap();
    let order = (merge.decode)(&flags(&[("name", name), ("shard", "1")])).unwrap();
    let reply = cell.admin(order).await.unwrap();
    assert!(matches!(&reply, Reply::Extension(_)));
    let merged = (merge.render)(reply).unwrap();
    assert_eq!(merged["outcome"], "merged");
    assert_eq!(merged["shard"], 1);
    assert!(merged["place"].as_u64().unwrap() > split["place"].as_u64().unwrap());
    node.kill().await;
}
