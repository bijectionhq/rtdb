use rtdb_fold_core::erasure::EraseMark;
use rtdb_value::{id::{Iid, TableRef}, timestamp::Timestamp};

use super::*;

fn member(parent: Option<(Uuid, u64)>, head: u64, floor: u64) -> CensusMember {
    CensusMember {
        birth: parent.map(|(parent, cut)| CensusBirth { parent, cut: Version(cut) }),
        first_own: Version(parent.map_or(1, |(_, cut)| cut + 1)),
        head: Version(head),
        floor: Version(floor),
        inherited_floor: Version(0),
    }
}

fn page(issuer: Uuid, min_mint: Option<u64>) -> ClosurePage {
    ClosurePage {
        units: DigestSet { root: [1; 32], count: 1, page_bytes: 4096 * 32 },
        origin: ClosureOrigin { issuer, partition: ShardId::HOME },
        previous: None,
        through: Version(100),
        min_mint: min_mint.map(Version),
        max_cut: Version(100),
        census: [2; 32],
    }
}

#[tokio::test]
async fn page_residue_objects_are_idempotent_and_outlive_entry_selectors() {
    use crate::ledger::erase_ledger;

    let origin = Uuid::from_u128(1);
    let store = rtdb_unit_store::memory::units();
    let pages = RetirementPages::new(&store, "domain");
    let census = LineageCensus::new(origin, [(origin, member(None, 110, 0))].into()).unwrap();
    let mut page = page(origin, Some(50));
    page.census = pages.write_census(&census).await.unwrap();
    assert_eq!(pages.write_census(&census).await.unwrap(), page.census);
    assert_eq!(pages.read_census(origin, page.census).await.unwrap(), census);

    let units: Vec<_> = (0_u64..4097).map(|value| {
        let mut unit = [0; 32];
        unit[..8].copy_from_slice(&value.to_be_bytes());
        unit
    }).collect();
    page.units = pages.write_units(page.origin, page.through, &units).await.unwrap();
    let digest = pages.write_page(&page).await.unwrap();
    assert_eq!(pages.write_page(&page).await.unwrap(), digest);
    assert_eq!(pages.read_page(page.origin, digest).await.unwrap(), page);
    assert!(pages.contains(&page, &units[4096]).await.unwrap());
    assert!(!pages.contains(&page, &[255; 32]).await.unwrap());
    let selectors = erase_ledger::page_prefix("domain", origin, page.through.0).unwrap();
    assert!(store.list(Some(&selectors)).await.unwrap().is_empty());
}

#[test]
fn page_residue_requires_the_whole_subtree_to_pass_its_census_heads() {
    let [origin, holder, child] = [1, 2, 3].map(Uuid::from_u128);
    let mut members = BTreeMap::from([
        (origin, member(None, 110, 110)),
        (holder, member(Some((origin, 50)), 510, 510)),
        (child, member(Some((holder, 500)), 610, 101)),
    ]);
    let census = LineageCensus::new(origin, members.clone()).unwrap();
    assert!(!census.needs(&census, holder, &page(origin, None)).unwrap());
    assert!(!census.subtree_clear(&census, holder, &page(origin, None)).unwrap());

    members.get_mut(&child).unwrap().floor = Version(610);
    let live = LineageCensus::new(origin, members).unwrap();
    assert!(live.subtree_clear(&census, holder, &page(origin, None)).unwrap());
}

#[tokio::test]
async fn page_roster_releases_only_after_origin_and_all_holders_retire() {
    let store = rtdb_unit_store::memory::units();
    let founder = Uuid::from_u128(1);
    let roster = PageRoster::new(&store, founder, "domain").unwrap();
    let holders = [2, 3].map(|member| PageHolder { member: Uuid::from_u128(member), partition: ShardId::HOME });
    let page = [1; 32];
    let without_holders = [2; 32];

    assert!(!roster.released(page).await.unwrap());
    let (a, b) = tokio::join!(roster.record_holder(page, holders[0]), roster.record_holder(page, holders[1]));
    a.unwrap();
    b.unwrap();
    roster.record_holder(page, holders[0]).await.unwrap();
    roster.retire_holder(page, holders[0]).await.unwrap();
    roster.retire_origin(page).await.unwrap();
    assert!(!roster.released(page).await.unwrap());
    roster.retire_holder(page, holders[1]).await.unwrap();
    assert!(roster.released(page).await.unwrap());
    assert!(roster.record_holder(page, holders[1]).await.is_err());

    roster.record_holder(without_holders, holders[0]).await.unwrap();
    roster.retire_holder(without_holders, holders[0]).await.unwrap();
    assert!(!roster.released(without_holders).await.unwrap());
    roster.retire_origin(without_holders).await.unwrap();
    roster.retire_origin(without_holders).await.unwrap();
    assert!(roster.released(without_holders).await.unwrap());
}

#[test]
fn page_residue_birth_exemption_is_strict_and_clamps_every_edge() {
    let [origin, child, early, equal] = [1, 2, 3, 4].map(Uuid::from_u128);
    let members = BTreeMap::from([
        (origin, member(None, 110, 0)),
        (child, member(Some((origin, 50)), 500, 0)),
    ]);
    let census = LineageCensus::new(origin, members.clone()).unwrap();
    let late = LineageCensus::new(origin, [
        (early, member(Some((origin, 49)), 120, 0)),
        (equal, member(Some((child, 50)), 610, 0)),
    ].into_iter().chain(members).collect()).unwrap();
    assert!(!late.needs(&census, early, &page(origin, Some(50))).unwrap());
    assert!(late.needs(&census, equal, &page(origin, Some(50))).unwrap());
    assert!(late.needs(&census, early, &page(origin, None)).unwrap());
    assert!(!late.needs(&census, equal, &page(origin, Some(51))).unwrap());
}

#[test]
fn unpartitioned_hand_down_picks_uncovered_paths_and_rechecks_late_births() {
    let [origin, clear, holder, grandchild, late_equal, late_early] = [1, 2, 3, 4, 5, 6].map(Uuid::from_u128);
    let members = BTreeMap::from([
        (origin, member(None, 110, 110)),
        (clear, member(Some((origin, 60)), 120, 120)),
        (holder, member(Some((clear, 110)), 160, 0)),
        (grandchild, member(Some((holder, 140)), 180, 0)),
    ]);
    let census = LineageCensus::new(origin, members.clone()).unwrap();
    let page = page(origin, Some(50));
    let mut refs = BTreeSet::from([origin]);
    assert_eq!(census.next_unpartitioned_holder(&census, origin, &page, &refs).unwrap(), Some(holder));
    refs.insert(holder);
    assert_eq!(census.next_unpartitioned_holder(&census, origin, &page, &refs).unwrap(), None);
    assert_eq!(census.next_unpartitioned_holder(&census, holder, &page, &refs).unwrap(), Some(grandchild));

    let live = LineageCensus::new(origin, members.into_iter().chain([
        (late_equal, member(Some((origin, 50)), 115, 0)),
        (late_early, member(Some((origin, 49)), 115, 0)),
    ]).collect()).unwrap();
    assert_eq!(live.next_unpartitioned_holder(&census, origin, &page, &refs).unwrap(), Some(late_equal));
    refs.insert(late_equal);
    assert_eq!(live.next_unpartitioned_holder(&census, origin, &page, &refs).unwrap(), None);
}

#[test]
fn page_residue_mint_bound_keeps_the_origins_ancestor_window() {
    let [parent, origin, late] = [1, 2, 3].map(Uuid::from_u128);
    let members = BTreeMap::from([
        (parent, member(None, 110, 0)),
        (origin, member(Some((parent, 20)), 110, 0)),
    ]);
    let census = LineageCensus::new(parent, members.clone()).unwrap();
    let live = LineageCensus::new(parent, members.into_iter().chain([
        (late, member(Some((origin, 24)), 115, 0)),
    ]).collect()).unwrap();
    assert!(live.needs(&census, late, &page(origin, Some(25))).unwrap());
}

#[test]
fn page_residue_min_mint_requires_exact_marks_and_all_decision_and_census_floors() {
    let [origin, child] = [1, 2].map(Uuid::from_u128);
    let mut members = BTreeMap::from([
        (origin, member(None, 120, 10)),
        (child, member(Some((origin, 60)), 120, 0)),
    ]);
    let table = TableRef::new("public", "t");
    let masks = ErasedSubjects {
        t_e: Timestamp(100),
        version: 100,
        tables: BTreeMap::new(),
        versions: [(table, [(Iid([0; 16]), BTreeSet::from([
            EraseMark { time: Timestamp(31), version: 31, ordinal: 1 },
            EraseMark { time: Timestamp(40), version: 40, ordinal: 1 },
        ]))].into())].into(),
    };
    let census = LineageCensus::new(origin, members.clone()).unwrap();
    assert_eq!(census.exact_min_mint(origin, [(Some(Version(10)), &masks)]), None);

    members.get_mut(&child).unwrap().inherited_floor = Version(10);
    let census = LineageCensus::new(origin, members).unwrap();
    assert_eq!(census.exact_min_mint(origin, [(Some(Version(10)), &masks)]), Some(Version(31)));
    assert_eq!(census.exact_min_mint(origin, [(None, &masks)]), None);
    assert_eq!(census.exact_min_mint(origin, [(Some(Version(9)), &masks), (Some(Version(10)), &masks)]), None);
}
