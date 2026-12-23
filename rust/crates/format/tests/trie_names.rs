use rtdb_format::table_keys::{PartGroup, TrieKey};

#[test]
fn a_naming_epoch_is_part_of_the_name_and_round_trips() {
    let before: TrieKey = "l02-rc-p1-b05".parse().unwrap();
    assert_eq!(before.epoch(), 0);
    let after = before.renewed().unwrap();
    assert_eq!(after.to_string(), "l02-rc-p1-b05-e01");
    assert_ne!(after, before, "the same position in a later epoch is a different trie");
    assert_eq!(after.to_string().parse::<TrieKey>().unwrap(), after);
    assert_eq!((after.level(), after.recency(), after.part(), after.through()), (before.level(), before.recency(), before.part(), before.through()));
}

#[test]
fn a_trie_never_gets_an_epoch_that_its_name_does_not_read_back() {
    let first: TrieKey = "l02-rc-b05".parse().unwrap();
    let last = first.clone().after_epoch(i64::MAX as u64 - 1).unwrap();
    assert_eq!(last.to_string().parse::<TrieKey>().unwrap(), last);
    assert_eq!(last.position(), first);
    for limit in [i64::MAX as u64, u64::MAX] { assert!(first.clone().after_epoch(limit).is_err()); }
    assert!(last.renewed().is_err());
}

#[test]
fn a_partition_group_carries_its_members_epoch() {
    let member = "l02-rc-p3-b05".parse::<TrieKey>().unwrap().after_epoch(1).unwrap();
    let group = member.part_group().unwrap();
    assert_eq!(group.to_string(), "g02-rc-b05-e02");
    assert_eq!(group.to_string().parse::<PartGroup>().unwrap(), group);
    assert!(group.members().iter().all(|sibling| sibling.epoch() == 2));
    assert!(group.members().contains(&member));
}

#[test]
fn an_explicit_zero_epoch_is_not_a_canonical_name() {
    assert!("l01-rc-b00-e00".parse::<TrieKey>().is_err());
    assert!("l01-rc-b00-e".parse::<TrieKey>().is_err());
}
