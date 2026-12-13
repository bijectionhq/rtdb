use rtdb_fold_persisted::{history::ShardPlacement, read::partition_share::PartitionShare};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::id::Iid;

fn placement() -> ShardPlacement {
    use rtdb_shard::record_fixtures::place;
    let prefix = |start, end| vec![PlaceRange::Prefixes { start, end: Some(end) }];
    let first = place(&ShardPlacement::default(), 1, ShardId(1), prefix([0x40, 0, 0, 0], [0x80, 0, 0, 0]), 1, None);
    place(&first, 2, ShardId(2), prefix([0x80, 0, 0, 0], [0xc0, 0, 0, 0]), 1, None)
}

fn iid(prefix: [u8; 4], fill: u8) -> Iid {
    let mut bytes = [fill; 16];
    bytes[..4].copy_from_slice(&prefix);
    Iid(bytes)
}

#[test]
fn each_shard_s_partitions_serve_only_the_rows_it_owns() {
    let placement = placement();
    let placed = |start: [u8; 4], end: [u8; 4]| PartitionShare::Shard { placed: Some((iid(start, 0), iid(end, 0xff))), home: false };
    assert_eq!(PartitionShare::shares_at(ShardId(1), &placement, 2).unwrap(), vec![placed([0x40, 0, 0, 0], [0x7f, 0xff, 0xff, 0xff])]);
    assert_eq!(PartitionShare::shares_at(ShardId::HOME, &placement, 2).unwrap(), vec![
        placed([0, 0, 0, 0], [0x3f, 0xff, 0xff, 0xff]),
        placed([0xc0, 0, 0, 0], [0xff, 0xff, 0xff, 0xff]),
        PartitionShare::Shard { placed: None, home: true },
    ], "home owns every prefix no other shard's range covers, and every table placed at Home");
    assert_eq!(PartitionShare::shares_at(ShardId::HOME, &ShardPlacement::default(), 0).unwrap(), vec![PartitionShare::Whole],
        "home alone is read whole");
}

#[test]
fn partition_shares_follow_the_cut_across_a_placement_change() {
    let placement = placement();
    let share = PartitionShare::Shard { placed: Some((iid([0x80, 0, 0, 0], 0), iid([0xbf, 0xff, 0xff, 0xff], 0xff))), home: false };
    assert!(PartitionShare::shares_at(ShardId(2), &placement, 1).unwrap().is_empty());
    assert!(PartitionShare::shares_at(ShardId::HOME, &placement, 1).unwrap()
        .contains(&PartitionShare::Shard { placed: Some((iid([0x80, 0, 0, 0], 0), Iid::MAX)), home: false }));
    assert_eq!(PartitionShare::shares_at(ShardId(2), &placement, 2).unwrap(), [share]);
    assert!(PartitionShare::shares_at(ShardId::HOME, &placement, 2).unwrap()
        .contains(&PartitionShare::Shard { placed: Some((iid([0xc0, 0, 0, 0], 0), Iid::MAX)), home: false }));
}
