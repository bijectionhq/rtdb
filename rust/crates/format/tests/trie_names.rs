use rtdb_format_keys::table_keys::{ArtefactId, ArtefactOwner, PartGroup, TableSlug, TrieKey};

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
fn files_of_one_date_differ_in_an_ordinal_that_is_part_of_their_position() {
    let first: TrieKey = "l01-r20200106-b05".parse().unwrap();
    let third = first.clone().beside(&first.renewed().unwrap(), 2).unwrap();
    assert_eq!(third.to_string(), "l01-r20200106-b05-s02-e01");
    assert_eq!(third.to_string().parse::<TrieKey>().unwrap(), third);
    assert_eq!((third.ordinal(), third.epoch()), (2, 1));
    assert_ne!(third.position(), first.position());
    assert_eq!(third.renewed().unwrap().position(), third.position(), "a rewrite in place stays where its file was");
    assert!(first.scan_precedence() < third.scan_precedence() && first.at_ordinal(2).scan_precedence() == third.scan_precedence());
    for bad in ["l01-rc-b00-s00", "l01-rc-b00-s", "l01-rc-b00-e01-s01", "l01-rc-s01"] { assert!(bad.parse::<TrieKey>().is_err(), "{bad}"); }
    assert!(third.clone().beside(&third.at_ordinal(u64::MAX), 1).is_err());
}

#[test]
fn an_explicit_zero_epoch_is_not_a_canonical_name() {
    assert!("l01-rc-b00-e00".parse::<TrieKey>().is_err());
    assert!("l01-rc-b00-e".parse::<TrieKey>().is_err());
}

#[test]
fn a_pack_has_one_name_that_keeps_the_order_of_its_members() {
    let pack: ArtefactOwner = "pack~l02-rc-p0-b05~l02-rc-p1-b06-s01".parse().unwrap();
    assert_eq!(pack.to_string(), "pack~l02-rc-p0-b05~l02-rc-p1-b06-s01");
    let (slug, id) = (TableSlug::for_oid(16_384), ArtefactId::new(16_390, "f3"));
    let key = slug.owner_artefact_key(&pack, "search", &id, 2).unwrap();
    assert_eq!(key, "tables/16384/artefacts/packs/pack~l02-rc-p0-b05~l02-rc-p1-b06-s01/search/16390~f3-v2.bin");
    assert_eq!(slug.parse_artefact_key(&key), Some((pack, "search".into(), id, 2)));
    assert_eq!(slug.parse_artefact_key(&key.replace("packs/", "")), None, "a pack stands in the directory of packs");
    for bad in ["pack", "pack~", "pack~l02-rc-p0-b05", "pack~l02-rc-p1-b06~l02-rc-p0-b05", "pack~l02-rc-p0-b05~", "pack~l02-rc-b05~l02-rc-p0-b05"] {
        assert!(bad.parse::<ArtefactOwner>().is_err(), "{bad}");
    }
}
