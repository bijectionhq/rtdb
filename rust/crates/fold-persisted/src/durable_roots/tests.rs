use std::sync::Arc;

use rtdb_reclaim_ledger::collection::WriterRoots;

use super::*;
use super::root_layout::{WITNESSED_FLOOR};

fn terms() -> BirthTerms {
    BirthTerms { statement: BirthStatement::new([0x5a; 32]).unwrap(), audience: AudienceDigest::new([0x5c; 32]) }
}

#[tokio::test]
async fn an_unflushed_loss_carries_the_exact_birth_cut_below_the_checkpoint() {
    use rtdb_lineage::Birth;
    use rtdb_unit_store::lineage;

    let store = rtdb_unit_store::memory::units();
    let [parent, lost] = [1, 2].map(Uuid::from_u128);
    lineage::record_child(&store, parent, lost, Birth::Fork { at: 5, as_of: Some(11) }, None, rtdb_lineage::BornOn::default()).await.unwrap();
    assert_eq!(inherited_loss_version(&store, lost).await.unwrap(), Version(5));
}

#[test]
fn the_newest_owned_root_is_the_highest_and_a_registered_one_before_one_only_an_edge_keeps() {
    let published = BTreeSet::from([(4, [1; 32]), (9, [2; 32])]);
    let owned = |pinned: &[(u64, [u8; 32])]| owned_roots(&published, pinned.iter().copied());
    let newest = |pinned: &[(u64, [u8; 32])]| newest_owned(&owned(pinned)).map(|root| (root.through, root.digest));
    assert_eq!(newest(&[]), Some((9, [2; 32])));
    assert_eq!(newest(&[(9, [7; 32])]), Some((9, [2; 32])),
        "a superseded copy a fork still pins never outranks the published root at its position");
    assert_eq!(newest(&[(12, [0; 32])]), Some((12, [0; 32])), "a fork's root above every registered one is the point");
    assert_eq!(owned(&[(9, [2; 32])]).len(), 2, "a root both own is one candidate");
    assert_eq!(newest_owned(&[]), None);
}

fn root_publish(through: u64) -> RootPublish {
    RootPublish {
        frontier: Version(through), through: rtdb_storage_encoding::coord::Lsn(through), root: [3; 32], chain: [4; 32], fold: [5; 32],
        t_through: Timestamp(17),
        reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
        writer_history_floor: 0,
    }
}

#[test]
fn the_fixed_parts_of_a_root_have_these_bytes() {
    let word = |n: u64| n.to_be_bytes();
    let position = image(&stored::Position { through: 0x0102, last_masking: u64::MAX, depth: 0x0304_0506 });
    assert_eq!(position, [&word(0x0102)[..], &[0xff; 8], &[3, 4, 5, 6]].concat());
    assert!((0..20).all(|end| stored::Position::restore(&position[..end]).is_err()));

    let fork = ForkRoot {
        parent: Uuid::from_u128(2), at: 7, frontier: Version(8), root: [1; 32],
        cut: ForkCut::Exact { position: 4, time: Timestamp(-5), cap: Some(Timestamp(6)), valid_time: None },
        depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(),
        shared: Some(CappedFork { owner: Uuid::from_u128(3), digest: [3; 32], time: Timestamp(-5) }),
        owed: Vec::new(), witnessed_floor: None,
    };
    let head = [
        &[FORMAT, FORK][..], &word(crate::sections::FOLD_ENCODER), &2u128.to_be_bytes(), &word(7), &word(8), &[1; 32], &[0, 0, 0, 4],
        &word(window_micros(DAY).unwrap()), &word(42), &[0x5a; 32], &[0x5c; 32],
    ].concat();
    let image_of = [&[2][..], &3u128.to_be_bytes(), &[3; 32], &(-5i64).to_be_bytes()].concat();
    let exact = [&word(4)[..], &(-5i64).to_be_bytes(), &[1], &word(6)].concat();
    for (cut, tail) in [
        (fork.cut, [&[3][..], &exact, &image_of].concat()),
        (ForkCut::DeclaredLoss { lost: Uuid::from_u128(9), inherited: None }, [&[2][..], &9u128.to_be_bytes(), &[0]].concat()),
    ] {
        let shared = fork.shared.clone().filter(|_| cut == fork.cut);
        let root = ColdRoot::Fork(ForkRoot { cut, shared, ..fork.clone() });
        assert_eq!(root.encode().unwrap(), [&head[..], &tail].concat());
    }
}

#[test]
fn every_birth_root_carries_a_statement_and_a_root_without_one_is_refused() {
    let fork = ForkRoot {
        parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head,
        depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), shared: None,
        owed: Vec::new(), witnessed_floor: None,
    };
    let empty = ColdImage::empty(DAY, terms()).unwrap().decode().unwrap();
    for root in [empty, ColdRoot::Fork(fork), ColdRoot::Imported(imported())] {
        assert_eq!(root.terms(), Some(terms()));
        let mut encoded = root.encode().unwrap().to_vec();
        let start = encoded.windows(32).position(|bytes| bytes == terms().statement.bytes()).unwrap();
        encoded[start..start + 32].fill(0);
        assert_eq!(ColdRoot::decode(&encoded).unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

#[test]
fn a_fork_root_states_a_version_at_or_above_its_log_position_and_the_cut_it_reads() {
    let fork = |frontier, position| ColdRoot::Fork(ForkRoot {
        parent: Uuid::from_u128(2), at: 7, frontier: Version(frontier), root: [1; 32],
        cut: ForkCut::Exact { position, time: Timestamp(5), cap: None, valid_time: None },
        depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), shared: None,
        owed: Vec::new(), witnessed_floor: None,
    });
    for (frontier, position) in [(7, 7), (47, 8), (47, 47)] {
        let root = fork(frontier, position);
        assert_eq!(ColdRoot::decode(&root.encode().unwrap()).unwrap(), root);
    }
    for (frontier, position) in [(6, 6), (7, 8), (47, 48)] {
        assert_eq!(fork(frontier, position).encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

#[test]
fn a_cold_root_keeps_the_recorded_time_even_after_loss() {
    let asked = Timestamp(6);
    for (time, signed) in [(Timestamp::MIN, None), (Timestamp(0), Some(Timestamp(0))), (Timestamp(5), Some(Timestamp(5)))] {
        let mut fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32],
            cut: ForkCut::Exact { position: 4, time, cap: Some(asked), valid_time: Some(Timestamp(77)) },
            depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), shared: None, owed: Vec::new(), witnessed_floor: None,
        };
        fork.cut = fork.loss_cut(Uuid::from_u128(9));
        assert_eq!(fork.as_of(), Some(asked));
        let encoded = ColdRoot::Fork(fork).encode().unwrap();
        assert_eq!(cold_root_time(&encoded).unwrap(), signed.map(|time| time.0));
    }
}

#[test]
fn exact_loss_roots_require_a_complete_selection_and_the_original_parent_catalog() {
    let lost = Uuid::from_u128(9);
    let mut fork = ForkRoot {
        parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head,
        depth: 4, window: DAY, birth_time: Timestamp(42), terms: terms(), shared: None, owed: Vec::new(), witnessed_floor: None,
    };
    for (cap, valid_time) in [(None, None), (Some(Timestamp(6)), None), (None, Some(Timestamp(0))), (Some(Timestamp(6)), Some(Timestamp(-1)))] {
        fork.cut = ForkCut::Exact { position: 4, time: Timestamp(5), cap, valid_time };
        let loss = ColdRoot::Fork(ForkRoot { cut: fork.loss_cut(lost), ..fork.clone() });
        let encoded = loss.encode().unwrap();
        assert_eq!(ColdRoot::decode(&encoded).unwrap(), loss);
        assert_eq!(loss.lost(), Some(lost));
        for len in 0..encoded.len() {
            assert!(ColdRoot::decode(&encoded[..len]).is_err());
        }
    }
    let direct = ColdRoot::Fork(ForkRoot { cut: fork.loss_cut(fork.parent), ..fork });
    assert!(direct.encode().is_err());
}

#[test]
fn cold_root_time_decodes_root_time_and_propagates_decode_errors() {
    let root = ColdRoot::Root(RootRef { history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 3, owed: Vec::new() });
    assert_eq!(cold_root_time(&root.encode().unwrap()).unwrap(), Some(17));
    let empty = ColdRoot::Empty { window: DAY, terms: terms(), lost: None };
    assert_eq!(cold_root_time(&empty.encode().unwrap()).unwrap(), None);
    assert!(cold_root_time(&[0, 1, 2]).is_err());
}

#[test]
fn earlier_cold_root_formats_are_refused() {
    for format in [8, 9, 10, 12, 13] {
        assert_eq!(ColdRoot::decode(&[format, FORK]).unwrap_err().code.name, "rtdb/root-format");
    }
}

#[test]
fn cold_root_refuses_the_format_without_a_fork_birth_time() {
    assert_eq!(ColdRoot::decode(&[17, FORK]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn cold_root_refuses_the_format_without_an_exact_fork_census() {
    assert_eq!(ColdRoot::decode(&[16, FORK]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn cold_root_refuses_the_format_without_a_capped_shared_census() {
    assert_eq!(ColdRoot::decode(&[15, FORK]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn cold_root_refuses_a_format_from_before_birth_roots_named_an_encoder() {
    assert_eq!(ColdRoot::decode(&[14, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn a_root_from_before_named_catalogs_birth_digests_and_positions_from_zero_is_refused() {
    assert_eq!(FORMAT, 26);
    for kind in [EMPTY, ROOT, FORK, IMPORTED, OWING, WITNESSED_FLOOR] {
        for old in [21, 22, 23, 24, 25] {
            assert_eq!(ColdRoot::decode(&[old, kind]).unwrap_err().code, crate::errors::ROOT_FORMAT);
        }
    }
}

#[tokio::test]
async fn a_birth_object_without_a_digest_is_refused_by_its_format() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let db = Uuid::from_u128(1);
    let mut old = ColdImage::empty(DAY, terms()).unwrap().object().encode().unwrap().to_vec();
    old[0] = 1;
    birth_object_path(db).unwrap().write(store.as_ref(), old.into()).await.unwrap();
    assert_eq!(birth_object(store.as_ref(), db).await.unwrap_err().code, crate::errors::ROOT_FORMAT);
    assert_eq!(newest_object(store.as_ref(), db).await.unwrap_err().code, crate::errors::ROOT_FORMAT);
}

/// A fork that owns its files or an import can have lost its birth object. Only the old names then say it has roots.
#[tokio::test]
async fn a_listed_root_of_an_unknown_name_is_refused_and_not_passed_over() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let db = Uuid::from_u128(1);
    let name = format!("{:020}/{:020}/{}", 9, 1, "ab".repeat(32));
    Passthrough::misnamed_root(db, &name).unwrap().write(store.as_ref(), Bytes::from_static(b"old")).await.unwrap();
    let refused = |error: Anomaly| assert_eq!(error.code, crate::errors::ROOT_FORMAT);
    refused(newest_object(store.as_ref(), db).await.unwrap_err());
    refused(newest_object_through(store.as_ref(), db, Some(Lsn(3))).await.unwrap_err());
    refused(object_keys_at(store.as_ref(), db, Lsn(9)).await.unwrap_err());
    refused(object_at(store.as_ref(), db, Lsn(9), RootNamed::Object([9; 32])).await.unwrap_err());
    refused(root_images(store.as_ref(), db).await.unwrap_err());
    refused(newest_cut(store.as_ref(), db).await.unwrap_err());
    assert!(newest_object(store.as_ref(), Uuid::from_u128(2)).await.unwrap().is_none(), "another database has no such name");
}

const DAY: Duration = Duration::from_secs(86_400);

#[test]
fn a_birth_window_of_zero_or_past_the_bound_is_refused_before_any_bytes() {
    assert_eq!(rtdb_history::errors::HISTORY_WINDOW, rtdb_log::errors::HISTORY_WINDOW);
    assert_eq!(ColdImage::empty(Duration::ZERO, terms()).unwrap_err().code.name, rtdb_value::error::HISTORY_WINDOW);
    assert_eq!(ColdImage::empty(MAX_HISTORY_WINDOW + Duration::from_micros(1), terms()).unwrap_err().code.name, rtdb_value::error::HISTORY_WINDOW);
    assert_eq!(ColdImage::empty(DAY, terms()).unwrap().birth_window().unwrap(), Some(DAY));
}

#[test]
fn a_cold_root_with_the_retired_history_label_is_refused() {
    assert_eq!(ColdRoot::decode(&[18, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn a_birth_root_naming_no_fold_encoder_is_refused() {
    for kind in [EMPTY, FORK] {
        assert_eq!(ColdRoot::decode(&[19, kind]).unwrap_err().code, crate::errors::ROOT_FORMAT);
        assert_eq!(ColdRoot::decode(&[FORMAT, kind, 0, 0]).unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

/// A build with another fold encoder reads no base this one wrote, so it folds no record above one.
#[test]
fn a_root_of_another_fold_encoder_is_refused_in_every_kind() {
    use crate::sections::FOLD_ENCODER;
    use prost::Message;
    let root = ColdRoot::Root(RootRef {
        history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: Vec::new(),
    });
    let publication = crate::sections::RootPublish(root_publish(9));
    let body = root.encode().unwrap();
    let own = publication.encode().unwrap();
    assert!(body.ends_with(&own));
    let foreign = crate::proto::RootPublish { codec: Some(FOLD_ENCODER + 1), ..publication.to_proto().unwrap() }.encode_to_vec();
    let foreign_root = [&body[..body.len() - own.len()], &foreign[..]].concat();
    assert_eq!(ColdRoot::decode(&foreign_root).unwrap_err().code, rtdb_fold_contract::errors::FOLD_ENCODER);

    let empty = ColdImage::empty(DAY, terms()).unwrap();
    for (birth, prefix) in [(empty, 2)] {
        let mut bytes = birth.root.to_vec();
        assert_eq!(bytes[prefix..prefix + 8], FOLD_ENCODER.to_be_bytes());
        bytes[prefix..prefix + 8].copy_from_slice(&(FOLD_ENCODER + 1).to_be_bytes());
        assert_eq!(ColdRoot::decode(&bytes).unwrap_err().code, rtdb_fold_contract::errors::FOLD_ENCODER);
    }
    let fork = [&[FORMAT, FORK][..], &(FOLD_ENCODER + 1).to_be_bytes()[..]].concat();
    assert_eq!(ColdRoot::decode(&fork).unwrap_err().code, rtdb_fold_contract::errors::FOLD_ENCODER);
}

/// Encoder 7 kept its fork list, archive index and staged payload custody in forms that this build does not read.
#[tokio::test]
async fn a_database_whose_side_records_have_the_earlier_form_is_refused_at_its_opening() {
    let (store, db) = (rtdb_unit_store::memory::units(), Uuid::from_u128(1));
    let ColdImage { root, basis, .. } = ColdImage::empty(DAY, terms()).unwrap();
    let mut root = root.to_vec();
    root[2..10].copy_from_slice(&7_u64.to_be_bytes());
    let stored = RootObject { root: root.into(), basis }.encode_birth(db).unwrap();
    birth_object_path(db).unwrap().write(&store, stored).await.unwrap();
    let (older, refused) = newest_replay_base(&store, db, None).await.unwrap().or_older();
    assert!(older.is_none());
    let refused = refused.unwrap();
    assert_eq!(refused.code, rtdb_fold_contract::errors::FOLD_ENCODER);
    assert!(refused.message.as_deref().unwrap().contains("start a new database"), "{refused}");
}

#[test]
fn a_root_in_format_four_is_refused() {
    assert_eq!(ColdRoot::decode(&[4, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn a_root_in_format_three_is_refused() {
    assert_eq!(ColdRoot::decode(&[3, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn a_root_in_format_two_is_refused() {
    assert_eq!(ColdRoot::decode(&[2, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn a_root_in_format_one_is_refused() {
    assert_eq!(ColdRoot::decode(&[1, EMPTY]).unwrap_err().code.name, "rtdb/root-format");
}

#[test]
fn root_names_sort_as_their_positions_then_their_publishers() {
    let db = Uuid::from_u128(1);
    let (nine, ten) = (root_key(db, Lsn(9), 7, [6; 32], b"root").unwrap(), root_key(db, Lsn(10), 3, [6; 32], b"root").unwrap());
    assert!(nine.as_str() < ten.as_str());
    assert!(root_key(db, Lsn(10), 3, [6; 32], b"root").unwrap().as_str() < root_key(db, Lsn(10), 4, [6; 32], b"root").unwrap().as_str());
    assert_eq!(root_key_position(db, &ten), Some(Lsn(10)));
    let last = root_key(db, Lsn(10), u64::MAX, [6; 32], b"root").unwrap();
    assert_eq!(root_key_position(db, &last), Some(Lsn(10)));
    let overflow = ObjectKey::new(last.as_str().replace("18446744073709551615", "18446744073709551616")).unwrap();
    assert_eq!(root_key_position(db, &overflow), None);
    assert_ne!(ten, root_key(db, Lsn(10), 3, [6; 32], b"other").unwrap());
    assert_eq!(root_key_identity(db, &ten), Some((10, [6; 32])), "the register's name for the root, without a read");
    assert_eq!(root_key_identity(db, birth_object_path(db).unwrap().key()), None);
    let old = ObjectKey::new(ten.as_str().rsplit_once('/').unwrap().0).unwrap();
    assert_eq!(root_key_position(db, &old), None);
    for malformed in [ten.as_str().rsplit_once('-').unwrap().0.to_owned(), ten.as_str().replace("06", "0G"), ten.as_str().replace("06", "0A"), format!("{ten}0")] {
        assert_eq!(root_key_position(db, &ObjectKey::new(malformed).unwrap()), None);
    }
    assert_eq!(root_key_position(db, birth_object_path(db).unwrap().key()), Some(Lsn(0)));
    let birth = birth_object_path(db).unwrap();
    assert!(birth.key().as_str() < nine.as_str());
    let elsewhere = ObjectKey::new(birth.key().as_str().replacen(&format!("{:020}", 0), &format!("{:020}", 1), 1)).unwrap();
    assert_ne!(&elsewhere, birth.key());
    assert_eq!(root_key_position(db, &elsewhere), None, "a birth root lies at position zero");
    assert_eq!(root_key_position(Uuid::from_u128(2), &ten), None, "another database's root names no position here");
    assert_eq!(root_key_position(db, &roots_prefix_key(db).unwrap()), None);
}

#[tokio::test]
async fn two_publishers_roots_at_one_position_coexist_and_each_is_found_by_its_digest() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let db = Uuid::from_u128(1);
    let mut images = Vec::new();
    for last_masking in [Lsn(0), Lsn(3)] {
        let root = RootRef { history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking, depth: 0, owed: Vec::new() };
        images.push(births::certified_image(db, root));
    }
    for (publisher, image) in [5, 6].into_iter().zip(&images) {
        let bytes = image.object().encode().unwrap();
        root_object(db, image.through, publisher, image.catalog().unwrap(), &bytes).unwrap().write(store.as_ref(), bytes).await.unwrap();
    }
    for image in &images {
        let found = object_at(store.as_ref(), db, Lsn(10), RootNamed::Object(root_digest(&image.root))).await.unwrap();
        assert_eq!(found.root, image.root);
    }
    assert_eq!(object_keys_at(store.as_ref(), db, Lsn(10)).await.unwrap(), vec![
        root_key(db, Lsn(10), 6, images[1].catalog().unwrap(), &images[1].object().encode().unwrap()).unwrap(),
        root_key(db, Lsn(10), 5, images[0].catalog().unwrap(), &images[0].object().encode().unwrap()).unwrap(),
    ]);
    assert_eq!(newest_object(store.as_ref(), db).await.unwrap().unwrap().root, images[1].root, "the newest publisher's root at the newest position");
    assert!(object_at(store.as_ref(), db, Lsn(10), RootNamed::Object([9; 32])).await.unwrap_err()
        .has_detail(public::MISSING_OBJECT));
}

#[tokio::test]
async fn the_newest_root_is_the_last_one_listed() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let db = Uuid::from_u128(1);
    for through in [9, 10, 100] {
        let root = RootRef { history: Default::default(), root_publish: root_publish(through - 1), through: Lsn(through), last_masking: Lsn(0), depth: 0, owed: Vec::new() };
        let image = births::certified_image(db, root);
        let bytes = image.object().encode().unwrap();
        root_object(db, image.through, through, image.catalog().unwrap(), &bytes).unwrap().write(store.as_ref(), bytes).await.unwrap();
    }
    assert_eq!(newest_root(store.as_ref(), db).await.unwrap().map(|root| root.through), Some(Lsn(100)));
}

pub(crate) mod births {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use rtdb_log::test_support::trimmed_root;
    use rtdb_unit_store::memory::MemoryUnits;
    use uuid::Uuid;

    use super::*;

    pub(crate) fn empty() -> ColdImage {
        ColdImage::empty(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, terms()).unwrap()
    }

    pub(crate) fn cut_of(database: Uuid, image: &ColdImage) -> RootCut {
        RootCut { database, through: image.through, digest: image.digest() }
    }

    pub(crate) fn certified_image(db: Uuid, root: RootRef) -> ColdImage { ColdImage::own(db, &root).unwrap() }

    /// The root that a log of `db` goes on from once it is trimmed to `root`.
    async fn installed(db: Uuid, root: &RootRef) -> DurableRoot {
        trimmed_root(db, root.through, certified_image(db, root.clone()).digest()).await
    }

    /// A database whose store holds a root of its own at `through`.
    pub(crate) async fn stored_root(through: u64) -> (Uuid, Arc<UnitStore>, ColdImage) {
        let (_, db, store, image) = retirable_root(through).await;
        (db, store, image)
    }

    /// [`stored_root`], with the units that can lose the object again.
    pub(crate) async fn retirable_root(through: u64) -> (MemoryUnits, Uuid, Arc<UnitStore>, ColdImage) {
        let (units, db) = (MemoryUnits::new(), Uuid::from_u128(1));
        let store = born(&units, db).await;
        let root = root_at(through, 3);
        publication::put_unstaged_root(&store, db, 1, &root).await.unwrap();
        (units, db, store, certified_image(db, root))
    }

    /// The store of a database that holds its empty birth.
    async fn born(units: &MemoryUnits, db: Uuid) -> Arc<UnitStore> {
        let store = Arc::clone(units.writer());
        put_birth_root(store.as_ref(), db, &empty(), None).await.unwrap();
        store
    }

    #[tokio::test]
    async fn offset_head_and_loss_births_record_the_checkpoint_version() {
        use rtdb_fold_contract::durable_roots::ForkCut;
        use crate::durable_roots::{ColdRoot, ForkRoot, RootBasis, RootRef, publication, put_birth_root};
        use rtdb_unit_store::lineage;
        use rtdb_reclaim_ledger::collection::CollectionRecords;
        use rtdb_storage_encoding::coord::Version;
        use rtdb_value::timestamp::Timestamp;

        let [parent, child, successor] = [1, 2, 3].map(Uuid::from_u128);
        let store = rtdb_unit_store::memory::writer();
        let window = rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW;
        let empty = ColdImage::empty(window, terms()).unwrap();
        put_birth_root(store.as_ref(), parent, &empty, None).await.unwrap();
        let physical = Lsn(7);
        let version = Version(47);
        let published = rtdb_catalog::publish::RootPublish {
            frontier: version, through: rtdb_storage_encoding::coord::Lsn(physical.0), root: [3; 32],
            chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
            reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let root = RootRef { history: Default::default(), root_publish: published, through: physical, last_masking: Lsn(0), depth: 0, owed: Vec::new() };
        let checkpoint = installed(parent, &root).await;
        publication::put_unstaged_root(store.as_ref(), parent, 1, &root).await.unwrap();
        CollectionRecords::new(store.as_ref()).wake_checkpoint(parent, WriterEpoch(1), (physical.0, [3; 32]), &checkpoint).await.unwrap().unwrap();
        let registered = crate::durable_roots::retained::RegisteredRetainedRoot::require(
            store.as_ref(), parent, physical, [3; 32],
        ).await.unwrap();
        let wrong = RootCut { digest: [4; 32], ..RootCut::installed(&checkpoint) };
        assert!(registered.open_basis(store.as_ref(), &wrong).await.unwrap_err()
            .has_detail(public::MISSING_OBJECT));
        let fork = ForkRoot {
            parent, at: physical.0, frontier: version, root: [3; 32], cut: ForkCut::Head,
            depth: 1, window, birth_time: Timestamp(120), terms: terms(), shared: None,
            owed: Vec::new(), witnessed_floor: None,
        };
        let basis = RootBasis::Fork { parent: RootCut::installed(&checkpoint) };
        for named in [physical.0, version.0 - 1, version.0 + 1] {
            let wrong = ColdImage::of(&ColdRoot::Fork(ForkRoot { frontier: Version(named), ..fork.clone() }), basis.clone()).unwrap();
            assert_eq!(put_birth_root(store.as_ref(), child, &wrong, None).await.unwrap_err().code, crate::errors::ROOT_MALFORMED,
                "the root covers version {version:?}, not {named}");
        }
        let head = ColdImage::of(&ColdRoot::Fork(fork.clone()), basis.clone()).unwrap();
        assert_eq!((head.through, head.last_masking), (Lsn(0), Lsn(0)), "the log of a child is its own");
        let first = fork.birth_address().unwrap();
        assert_eq!(first, fork.line().unwrap().address(Lsn(1)).unwrap());
        assert_eq!(first.version, Version(version.0 + 1), "the first version of the child is above every version that it inherits");
        assert_eq!(fork.catalog_at(), rtdb_storage_encoding::coord::Lsn(physical.0), "the catalog it reads is still the parent's");
        put_birth_root(store.as_ref(), child, &head, None).await.unwrap();
        assert_eq!(lineage::child_birth(store.as_ref(), parent, child).await.unwrap(),
            lineage::ChildBirth::Forked { at: version.0, as_of: None });
        let loss = ColdImage::of(&ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: parent, inherited: None }, ..fork }), basis).unwrap();
        put_birth_root(store.as_ref(), successor, &loss, None).await.unwrap();
        assert_eq!(lineage::lineage(store.as_ref(), successor).await.unwrap().born_of.unwrap().source_through, version.0);

        CollectionRecords::new(store.as_ref()).write_root_register(parent, 1, [(8, [4; 32])], None).await.unwrap();
        put_birth_root(store.as_ref(), child, &head, None).await.unwrap();
        put_birth_root(store.as_ref(), successor, &loss, None).await.unwrap();
        let fresh = Uuid::from_u128(4);
        assert_eq!(put_birth_root(store.as_ref(), fresh, &head, None).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
    }

    /// A root of `db`'s own at `through` over the catalog `digest`.
    fn root_at(through: u64, digest: u8) -> RootRef {
        RootRef {
            history: Default::default(),
            root_publish: rtdb_catalog::publish::RootPublish {
                frontier: rtdb_storage_encoding::coord::Version(through), through: rtdb_storage_encoding::coord::Lsn(through), root: [digest; 32],
                chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
                reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            },
            through: Lsn(through), last_masking: Lsn(0), depth: 0, owed: Vec::new(),
        }
    }

    /// The ledger's evidence for an object under `checkpoint`. Its bytes play no part in the register's decision.
    async fn parked_object(
        records: &rtdb_reclaim_ledger::collection::CollectionRecords<'_>, db: Uuid, epoch: u64, checkpoint: &DurableRoot,
    ) -> rtdb_reclaim_ledger::collection::ParkedObject {
        let (through, digest) = (checkpoint.cursor().through(), checkpoint.digest());
        let bytes = Bytes::from(digest.to_vec());
        let object = root_object(db, through, epoch, [0; 32], &bytes).unwrap();
        records.store_parked(db, epoch, through, digest, &object, bytes).await.unwrap()
    }

    /// A trim may rest on a register entry as soon as it lands, so the object comes first.
    #[tokio::test]
    async fn a_sealed_head_registers_after_its_object_and_only_at_its_admitted_cut() {
        use rtdb_reclaim_ledger::{collection::CollectionRecords, errors::ROOT_REGISTRY};

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let records = CollectionRecords::new(&store);
        let root = root_at(7, 3);
        let checkpoint = installed(db, &root).await;
        let registered = (7, root.root_publish.root);
        let authority = WriterEpoch(1);

        let other = installed(db, &root_at(7, 4)).await;
        let cases = [
            (1, 6, parked_object(&records, db, 1, &checkpoint).await, "admitted at another cut"),
            (2, 7, parked_object(&records, db, 1, &checkpoint).await, "admitted for the next writer"),
            (1, 7, parked_object(&records, db, 1, &other).await, "the object of another root"),
            (1, 7, parked_object(&records, db, 2, &checkpoint).await, "an object claimed for another epoch"),
            (1, 7, parked_object(&records, Uuid::from_u128(2), 1, &checkpoint).await, "an object of another database"),
        ];
        for (epoch, at, stored, why) in cases {
            let admission = records.admit_park(db, WriterEpoch(epoch), at).await.unwrap();
            let refused = records.park_checkpoint(db, authority, registered, &checkpoint, admission, stored).await.unwrap_err();
            assert_eq!(refused.code, ROOT_REGISTRY, "{why}");
            assert!(records.read_root_register(db).await.unwrap().is_none(), "{why}");
        }

        let admission = records.admit_park(db, authority, 7).await.unwrap();
        let stored = parked_object(&records, db, 1, &checkpoint).await;
        records.park_checkpoint(db, authority, registered, &checkpoint, admission, stored).await.unwrap();
        assert!(records.read_root_register(db).await.unwrap().unwrap().selects_seal(&checkpoint));
    }

    #[tokio::test]
    async fn unbound_checkpoints_leave_the_staged_root_unpublished() {
        use rtdb_reclaim_ledger::{collection::CollectionRecords, errors::ROOT_REGISTRY, root_history::RootHistory};

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let records = CollectionRecords::new(&store);
        let root = root_at(7, 3);
        let checkpoint = installed(db, &root).await;
        let registered = (7, root.root_publish.root);
        assert_eq!(records.stage_boundary(db, WriterEpoch(1), registered).await.unwrap().map(|staged| staged.root()), Some(registered));
        let staged = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(staged.pending(), &[registered]);
        assert!(staged.publication(registered).is_none());
        let mut history = RootHistory::default();
        for bad in [
            trimmed_root(db, Lsn(8), checkpoint.digest()).await,
            trimmed_root(Uuid::from_u128(2), Lsn(7), checkpoint.digest()).await,
        ] {
            assert_eq!(records.cover_boundary(db, WriterEpoch(1), registered, &bad).await.unwrap_err().code, ROOT_REGISTRY);
            assert_eq!(records.wake_checkpoint(db, WriterEpoch(2), registered, &bad).await.unwrap_err().code, ROOT_REGISTRY);
            let admission = records.admit_park(db, WriterEpoch(2), registered.0).await.unwrap();
            let stored = parked_object(&records, db, 2, &bad).await;
            assert_eq!(records.park_checkpoint(db, WriterEpoch(2), registered, &bad, admission, stored).await.unwrap_err().code, ROOT_REGISTRY);
            assert_eq!(records.read_root_register(db).await.unwrap().unwrap(), staged);
            assert_eq!(history.observe_seal(db, registered, &bad).unwrap_err().code, ROOT_REGISTRY);
            assert_eq!(history, RootHistory::default());
        }
        publication::put_unstaged_root(&store, db, 1, &root).await.unwrap();
        for _ in 0..2 {
            assert_eq!(records.cover_boundary(db, WriterEpoch(1), registered, &checkpoint).await.unwrap(), Some(registered));
            history.observe_seal(db, registered, &checkpoint).unwrap();
        }
        let landed = records.read_root_register(db).await.unwrap().unwrap();
        assert!(landed.pending().is_empty());
        assert!(landed.published_image(registered, &checkpoint.digest()).is_some());
        assert!(history.covers(registered));
    }

    #[tokio::test]
    async fn a_losing_boundary_upload_stays_protected_without_authorizing_birth() {
        use rtdb_reclaim_ledger::collection::CollectionRecords;
        use crate::durable_roots::retained::RegisteredRetainedRoot;

        let [db, child] = [1, 2].map(Uuid::from_u128);
        let store = born(&MemoryUnits::new(), db).await;
        let records = CollectionRecords::new(&store);
        for digest in [3, 4] {
            let root = root_at(7, digest);
            records.stage_boundary(db, WriterEpoch(1), (7, root.root_publish.root)).await.unwrap().unwrap();
            publication::put_unstaged_root(&store, db, 1, &root).await.unwrap();
        }
        let winner = (7, [3; 32]);
        for digest in [3, 4] {
            assert_eq!(records.cover_boundary(db, WriterEpoch(1), (7, [digest; 32]), &installed(db, &root_at(7, digest)).await).await.unwrap(), Some(winner));
        }
        let held = RegisteredRetainedRoot::require(&store, db, Lsn(7), [4; 32]).await.unwrap();
        let (image, _) = held.image(&store).await.unwrap();
        let RootBasis::Own(parent) = image.basis else { panic!("a root of its own") };
        let fork = ForkRoot {
            parent: db, at: 7, frontier: Version(7), root: [4; 32], cut: ForkCut::Head, depth: 1,
            window: rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
            shared: None, owed: Vec::new(), witnessed_floor: None,
        };
        let basis = RootBasis::Fork { parent };
        for cut in [ForkCut::Head, ForkCut::DeclaredLoss { lost: db, inherited: None }] {
            let root = ColdRoot::Fork(ForkRoot { cut, ..fork.clone() });
            let birth = ColdImage::of(&root, basis.clone()).unwrap();
            assert_eq!(put_birth_root(&store, child, &birth, None).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
            assert!(birth_object(&store, child).await.unwrap().is_none());
        }
        assert_eq!(point_of(&store, db).await, Some(winner));
        assert!(records.registered_root(db, 7, [4; 32]).await.unwrap());
    }

    #[tokio::test]
    async fn a_birth_cannot_take_debt_from_a_different_checkpoint_of_the_same_catalog() {
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let [db, child] = [1, 2].map(Uuid::from_u128);
        let store = born(&MemoryUnits::new(), db).await;
        let mut first = root_at(7, 3);
        first.owed = vec![owed(3, 1, 9)];
        let request = installed(db, &first).await;
        publication::put_unstaged_root(&store, db, 1, &first).await.unwrap();
        let later = root_at(7, 3);
        publication::put_unstaged_root(&store, db, 2, &later).await.unwrap();
        // The log published the catalog, so the register names neither of its two images.
        let published = (7, [3; 32]);
        let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
        history.publish(8, published).unwrap();
        history.cover(9, 8, published).unwrap();
        CollectionRecords::new(&store).register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&history, Some(published), None, &Default::default())).await.unwrap();
        let mut fork = ForkRoot {
            parent: db, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
            window: rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
            shared: None, owed: later.owed, witnessed_floor: None,
        };
        let basis = RootBasis::Fork { parent: RootCut::installed(&request) };
        let wrong = ColdImage::of(&ColdRoot::Fork(fork.clone()), basis.clone()).unwrap();
        assert!(put_birth_root(&store, child, &wrong, None).await.is_err());
        assert!(birth_object(&store, child).await.unwrap().is_none());
        fork.owed = first.owed.clone();
        let exact = ColdImage::of(&ColdRoot::Fork(fork), basis).unwrap();
        put_birth_root(&store, child, &exact, None).await.unwrap();
        assert_eq!(birth_object(&store, child).await.unwrap().unwrap().decode().unwrap().owed(), first.owed);
    }

    #[tokio::test]
    async fn fork_selection_survives_a_later_root_over_the_same_catalog() {
        use crate::durable_roots::retained::RegisteredRetainedRoot;
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let units = MemoryUnits::new();
        let store = born(&units, db).await;
        let root = root_at(7, 3);
        let checkpoint = installed(db, &root).await;
        publication::put_unstaged_root(&store, db, 1, &root).await.unwrap();
        let records = CollectionRecords::new(&store);
        records.stage_boundary(db, WriterEpoch(1), (7, [3; 32])).await.unwrap().unwrap();
        records.cover_boundary(db, WriterEpoch(1), (7, [3; 32]), &checkpoint).await.unwrap().unwrap();
        let cut = RootCut::installed(&checkpoint);
        let registered = RegisteredRetainedRoot::require(&store, db, Lsn(7), [3; 32]).await.unwrap();
        let selected = registered.at_cut(&cut).unwrap();
        let mut twin = root.clone();
        twin.root_publish.writer_history_floor = 2;
        publication::put_unstaged_root(&store, db, 2, &twin).await.unwrap();
        let (twin_image, retrieved) = registered.image(&store).await.unwrap();
        assert_eq!(retrieved, twin, "protection alone has no installed image constraint");
        let twin_cut = twin_image.basis.own().unwrap();
        let published = RegisteredRetainedRoot::require_published(&store, db, Lsn(7), [3; 32]).await.unwrap();
        let newest = RegisteredRetainedRoot::newest_published(&store, db).await.unwrap().unwrap();
        for winner in [&published, &newest] {
            assert_eq!(winner.image(&store).await.unwrap().1, root);
            assert_eq!(winner.bind(&twin_image).unwrap_err().code, crate::errors::BASIS_RETIRED);
            assert_eq!(winner.at_cut(twin_cut).unwrap_err().code, crate::errors::BASIS_RETIRED);
            assert_eq!(winner.at_cut(&cut).unwrap().image(&store).await.unwrap().1, root);
        }
        let child = Uuid::from_u128(42);
        let overtaken = registered.at_cut(twin_cut).unwrap();
        assert_eq!(overtaken.pin_fork(&store, child, 10).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        assert!(rtdb_unit_store::lineage::edges(&store, db).await.unwrap().is_empty());
        let borrowed = ColdRoot::Fork(ForkRoot {
            parent: db, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
            window: rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(120), terms: terms(),
            shared: None, owed: Vec::new(), witnessed_floor: None,
        });
        let parent_basis = |cut: &RootCut| RootBasis::Fork { parent: *cut };
        assert_eq!(require_birth_source(&store, child, &borrowed, &parent_basis(twin_cut)).await.unwrap_err().code,
            crate::errors::BASIS_RETIRED);
        require_birth_source(&store, child, &borrowed, &parent_basis(&cut)).await.unwrap();
        let (_, rechecked) = registered.pin_fork(&store, child, 11).await.unwrap();
        assert_eq!(rechecked.image(&store).await.unwrap().1, root);
        rtdb_unit_store::lineage::withdraw_edge(&store, db, child).await.unwrap();
        let (image, restored) = selected.image(&store).await.unwrap();
        assert_eq!(restored, root);
        assert_eq!(durable_point(&store, db).await.unwrap().unwrap(), image);
        let bytes = image.object().encode().unwrap();
        let key = root_key(db, Lsn(7), 1, [3; 32], &bytes).unwrap();
        let other = Uuid::from_u128(2);
        assert_eq!(RootObject::stored(db, &key, &bytes).unwrap(), image);
        assert!(RootObject::stored(db, &root_key(db, Lsn(7), 1, [4; 32], &bytes).unwrap(), &bytes).is_err(), "a name for another catalog");
        let truncated = &bytes[..bytes.len() - 1];
        let short_key = root_key(db, Lsn(7), 1, [3; 32], truncated).unwrap();
        assert!(RootObject::stored(db, &short_key, truncated).is_err());
        let copied = root_key(other, Lsn(7), 1, [3; 32], &bytes).unwrap();
        assert!(RootObject::stored(other, &copied, &bytes).is_err());
        let mut unbacked = image.clone();
        unbacked.basis = RootBasis::Empty;
        let raw = unbacked.object().encode().unwrap();
        let key_without_cp = root_key(db, image.through, 1, [3; 32], &raw).unwrap();
        assert!(RootObject::stored(db, &key_without_cp, &raw).is_err());
        assert!(unbacked.decode().is_err());
        assert!(registered.bind(&unbacked).is_err());
        let empty = ColdImage::empty(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
        assert!(ColdImage { root: empty.root, ..image.clone() }.decode().is_err());
        let altered = RootCut { digest: [9; 32], ..cut };
        assert!(registered.at_cut(&altered).unwrap().image(&store).await.is_err());
        assert!(object_at(&store, db, Lsn(7), RootNamed::Object(altered.digest)).await.is_err());
        assert_eq!(object_at(&store, db, Lsn(7), RootNamed::Object(cut.digest)).await.unwrap(), image);
        let mut object = image.object();
        object.basis = RootBasis::Own(altered);
        assert!(RootObject::stored(db, &key, &object.encode().unwrap()).is_err());
        assert_eq!(image.clone().masked_through(Lsn(7)).unwrap().last_masking, Lsn(7), "a head can say more than its root");
        assert!(image.clone().masked_through(Lsn(8)).is_err(), "no masking record lies above the cut");
        assert!(ColdImage::of(&ColdRoot::Root(twin), RootBasis::Own(cut)).is_err());
        units.retire(&key).await.unwrap();
        assert!(selected.image(&store).await.is_err());
        assert!(published.image(&store).await.is_err());
        assert!(newest.image(&store).await.is_err());
        assert!(durable_point(&store, db).await.is_err());
    }

    /// What `durable_point` answers for a database with a root of its own: its position and catalog.
    async fn point_of(store: &UnitStore, db: Uuid) -> Option<(u64, [u8; 32])> {
        let point = crate::durable_roots::durable_point(store, db).await.unwrap().expect("a birth root was written");
        let cut = point.basis.own()?;
        let ColdRoot::Root(root) = point.decode().unwrap() else { panic!("an own cut names a root of the database's own") };
        Some((cut.through.0, root.root_publish.root))
    }

    /// An object that no longer decodes stops a recovery only while the register supplies the root its name gives.
    #[tokio::test]
    async fn a_damaged_object_of_a_released_root_stops_no_recovery() {
        use crate::durable_roots::publication;
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let store = store.as_ref();
        let base = root_at(4, 3);
        publication::put_unstaged_root(store, db, 1, &base).await.unwrap();
        let damaged = root_key(db, Lsn(7), 1, [8; 32], b"whole").unwrap();
        store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
        let records = CollectionRecords::new(store);
        records.write_root_register(db, 1, [(4, [3; 32])], None).await.unwrap();
        let base = newest_replay_base(store, db, None).await.unwrap();
        let found = base.undamaged().expect("a released root is no damage of the database").unwrap();
        assert_eq!((found.through, found.catalog().unwrap()), (Lsn(4), [3; 32]));

        // The register holds the damaged root, first as an upload and then as the newest one that it publishes.
        records.write_root_register(db, 1, [(4, [3; 32])], Some((7, [8; 32]))).await.unwrap();
        let (image, damage) = newest_replay_base(store, db, None).await.unwrap().or_older();
        assert!(damage.is_some(), "a supplied root that cannot be read is reported");
        assert_eq!(image.unwrap().through, Lsn(4), "the root below it keeps its files");
        assert!(newest_replay_base(store, db, None).await.unwrap().undamaged().is_err(), "the older root is not the whole of what is stored");
        records.write_root_register(db, 1, [(4, [3; 32]), (7, [8; 32])], None).await.unwrap();
        assert_eq!(newest_replay_base(store, db, None).await.unwrap().or_older().0.unwrap().through, Lsn(4));

        // Once the register lets the older root go, its files can be gone. The empty birth root names no file, so it answers,
        // and the walk of the log above it finds a missing record.
        records.write_root_register(db, 1, [(7, [8; 32])], None).await.unwrap();
        let (image, damage) = newest_replay_base(store, db, None).await.unwrap().or_older();
        assert!(damage.is_some());
        assert!(matches!(image.unwrap().decode().unwrap(), ColdRoot::Empty { .. }));
        assert!(newest_replay_base(store, db, None).await.unwrap().undamaged().is_err(), "a damaged root is never read as absent");
    }

    #[tokio::test]
    async fn newest_replay_base_skips_losing_and_ambiguous_pending_rivals_at_same_cut() {
        use crate::durable_roots::publication;
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let store = store.as_ref();
        let base = root_at(4, 3);
        let winner = root_at(7, 5);
        let loser = root_at(7, 9);
        for root in [&base, &winner, &loser] {
            publication::put_unstaged_root(store, db, 1, root).await.unwrap();
        }
        let records = CollectionRecords::new(store);

        // When (7, [5; 32]) is published and a losing rival (7, [9; 32]) with a higher digest stays pending
        // for erase jobs, replay selection picks the published winner rather than the pending loser.
        records.write_root_register(db, 1, [(4, [3; 32]), (7, [5; 32])], [(7, [9; 32])]).await.unwrap();
        let selected = newest_replay_base(store, db, None).await.unwrap().undamaged().unwrap().unwrap();
        assert_eq!((selected.through, selected.catalog().unwrap()), (Lsn(7), [5; 32]));

        // While two pending uploads share cut 7 with no published winner yet, neither is unambiguous;
        // replay selection falls back to the prior covered cut at 4.
        records.write_root_register(db, 1, [(4, [3; 32])], [(7, [5; 32]), (7, [9; 32])]).await.unwrap();
        let fallback = newest_replay_base(store, db, None).await.unwrap().undamaged().unwrap().unwrap();
        assert_eq!((fallback.through, fallback.catalog().unwrap()), (Lsn(4), [3; 32]));
    }

    /// A birth root answers below a damaged root while no root is published. After that only an empty birth does.
    #[tokio::test]
    async fn an_empty_birth_root_answers_below_a_damaged_first_root() {
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = rtdb_unit_store::memory::writer();
        let store = store.as_ref();
        let birth = ColdImage::empty(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
        crate::durable_roots::put_birth_root(store, db, &birth, None).await.unwrap();
        let damaged = root_key(db, Lsn(7), 1, [8; 32], b"whole").unwrap();
        store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
        let records = CollectionRecords::new(store);
        for (published, pending) in [(None, Some((7, [8; 32]))), (Some((7, [8; 32])), None)] {
            records.write_root_register(db, 1, published, pending).await.unwrap();
            let (image, damage) = newest_replay_base(store, db, None).await.unwrap().or_older();
            assert!(damage.is_some());
            assert_eq!(image.unwrap().object(), birth.object());
        }
    }

    /// One damaged object hides no other root, and it is never taken as absent.
    #[tokio::test]
    async fn a_damaged_root_object_stops_no_search_that_another_root_answers() {
        use crate::durable_roots::{newest_cut, newest_cold, newest_readable, publication, root_objects};

        let db = Uuid::from_u128(1);
        // This store holds no birth root, which would answer below the damaged one.
        let store = rtdb_unit_store::memory::writer();
        let store = store.as_ref();
        let damaged = root_key(db, Lsn(7), 1, [8; 32], b"whole").unwrap();
        store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
        assert!(newest_readable(store, db).await.unwrap().is_some_and(|root| root.is_err()), "a damaged root is listed");
        assert!(newest_cold(store, db).await.is_err());
        assert!(newest_cut(store, db).await.is_err(), "no other root answers");
        assert!(newest_readable(store, Uuid::from_u128(2)).await.unwrap().is_none());

        let base = root_at(4, 3);
        publication::put_unstaged_root(store, db, 1, &base).await.unwrap();
        assert_eq!(newest_cut(store, db).await.unwrap().map(|cut| cut.through), Some(Lsn(4)));
        assert_eq!(newest_cold(store, db).await.unwrap(), Some(ColdRoot::Root(base.clone())));
        let (image, damage) = crate::durable_roots::newest_replay_base(store, db, None).await.unwrap().or_older();
        assert!(damage.is_some() && image.is_some(), "without a register nothing was released");
        let below = crate::durable_roots::newest_replay_base(store, db, Some(Lsn(4))).await.unwrap();
        assert!(below.undamaged().unwrap().is_some());
        let listed = root_objects(store, db).await.unwrap();
        assert_eq!(listed.len(), 2);
        assert!(matches!(&listed[0].1, Ok(ColdRoot::Root(root)) if *root == base));
        assert!(listed[1].0 == damaged && listed[1].1.is_err(), "the damaged object keeps its place");
    }

    /// An empty birth names no database, so only the digest tells one database's from another's.
    #[tokio::test]
    async fn a_birth_object_opens_only_whole_and_only_for_its_database() {
        let (db, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let image = ColdImage::empty(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
        let bytes = image.stored_bytes(db).unwrap();
        let key = birth_object_path(db).unwrap().key().clone();
        assert_eq!(RootObject::stored(db, &key, &bytes).unwrap(), image);
        assert_eq!(bytes.len(), image.object().encode().unwrap().len() + 32);
        assert!(RootObject::stored(other, birth_object_path(other).unwrap().key(), &bytes).is_err());
        assert!(RootObject::stored(db, &key, &image.object().encode().unwrap()).is_err(), "a birth without its digest");
        for at in 0..bytes.len() {
            let mut damaged = bytes.to_vec();
            damaged[at] ^= 1;
            assert!(RootObject::stored(db, &key, &damaged).is_err(), "byte {at}");
            assert!(RootObject::stored(db, &key, &bytes[..at]).is_err(), "length {at}");
        }
    }

    /// A delayed upload whose root the register released, or that a later epoch took over, writes no object.
    #[tokio::test]
    async fn a_released_root_is_not_written_late() {
        use crate::durable_roots::publication;
        use rtdb_reclaim_ledger::{collection::CollectionRecords, errors::ROOT_RELEASED};

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let store = store.as_ref();
        let root = root_at(7, 8);
        let records = CollectionRecords::new(store);
        let put = async || publication::put_unstaged_root(store, db, 1, &root).await;
        records.write_root_register(db, 1, [], None).await.unwrap();
        assert_eq!(put().await.unwrap_err().code, ROOT_RELEASED);
        records.write_root_register(db, 2, [], Some((7, [8; 32]))).await.unwrap();
        assert_eq!(put().await.unwrap_err().code, ROOT_RELEASED);
        assert!(object_keys_at(store, db, Lsn(7)).await.unwrap().is_empty());
    }

    /// 13 F13-13, C02-1, C02-2, C02-4, C02-6: an erase overtakes a root at 7 and its replacement publishes at 7. Both
    /// copies are certified and listed, so one of the two arms below has the unpublished copy sorting last; the point
    /// is the registered copy in both. With either copy only pending the point is the published root at 4, with
    /// nothing registered it is the birth, and a fork edge keeps the root it pins.
    #[tokio::test]
    async fn a_durable_point_is_an_owned_root_whichever_certified_copy_sorts_last() {
        use crate::durable_roots::publication;
        use rtdb_unit_store::lineage;
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let store = store.as_ref();
        for root in [root_at(4, 3), root_at(7, 8), root_at(7, 9)] {
            publication::put_unstaged_root(store, db, 1, &root).await.unwrap();
        }
        let records = CollectionRecords::new(store);
        let install = async |at: u64, digest: [u8; 32], pending: Option<(u64, [u8; 32])>| {
            records.write_root_register(db, 1, [], pending).await.unwrap();
            let checkpoint = installed(db, &root_at(at, digest[0])).await;
            assert_eq!(records.wake_checkpoint(db, WriterEpoch(1), (at, digest), &checkpoint).await.unwrap(), Some((at, digest)));
        };
        assert_eq!(point_of(store, db).await, None, "three certified objects and no registered root: the birth is the point");
        for (published, overtaken) in [([8; 32], [9; 32]), ([9; 32], [8; 32])] {
            install(7, published, None).await;
            assert_eq!(point_of(store, db).await, Some((7, published)));
            install(4, [3; 32], Some((7, overtaken))).await;
            assert_eq!(point_of(store, db).await, Some((4, [3; 32])), "a pending root is no point, whatever its certificate says");
        }

        install(7, [8; 32], None).await;
        let pinned = crate::durable_roots::retained::RegisteredRetainedRoot::require(store, db, Lsn(7), [8; 32]).await.unwrap();
        pinned.pin_fork(store, Uuid::from_u128(2), 10).await.unwrap();
        install(4, [3; 32], None).await;
        assert_eq!(point_of(store, db).await, Some((7, [8; 32])), "the point never falls below a live fork's root");
        install(7, [9; 32], None).await;
        assert_eq!(point_of(store, db).await, Some((7, [9; 32])), "the root published later at that position supersedes the pinned copy");
        lineage::withdraw_edge(store, db, Uuid::from_u128(2)).await.unwrap();
        assert_eq!(point_of(store, db).await, Some((7, [9; 32])));

        // 13 N13-7: a fork that died between its provisional pin and the admission.
        install(4, [3; 32], Some((7, [8; 32]))).await;
        let pin = lineage::begin_fork_root_pin(store, db, Uuid::from_u128(3), 11, (7, [8; 32])).await.unwrap();
        assert_eq!(point_of(store, db).await, Some((4, [3; 32])), "a birth refuses the pin, so the point is not it");
        assert!(pin.admit(store).await.unwrap().is_some());
        assert_eq!(point_of(store, db).await, Some((7, [8; 32])), "control: the admitted pin is owned");
    }

    /// The records are read, then a publication retires the root they named and a collection deletes its object.
    #[tokio::test]
    async fn a_durable_point_follows_a_publication_between_its_two_reads() {
        use crate::durable_roots::{newest_owned_root, owned_since, publication};
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let units = MemoryUnits::new();
        let store = born(&units, db).await;
        let store = store.as_ref();
        for root in [root_at(4, 3), root_at(7, 8)] {
            publication::put_unstaged_root(store, db, 1, &root).await.unwrap();
        }
        let records = CollectionRecords::new(store);
        let install = async |at: u64, digest: [u8; 32]| {
            records.write_root_register(db, 1, [], None).await.unwrap();
            let checkpoint = installed(db, &root_at(at, digest[0])).await;
            assert_eq!(records.wake_checkpoint(db, WriterEpoch(1), (at, digest), &checkpoint).await.unwrap(), Some((at, digest)));
        };
        install(4, [3; 32]).await;
        let before_publication = newest_owned_root(store, db).await.unwrap();
        let before_release = newest_owned_root(store, db).await.unwrap();
        for key in object_keys_at(store, db, Lsn(4)).await.unwrap() { units.retire(&key).await.unwrap(); }

        install(7, [8; 32]).await;
        let later = owned_since(store, db, before_publication).await.unwrap().expect("the later root is owned");
        assert_eq!(later.through, Lsn(7));

        records.write_root_register(db, 1, [], None).await.unwrap();
        assert!(owned_since(store, db, before_release).await.unwrap().is_none(), "no root is owned any more, so the birth is the point");
    }

    #[tokio::test]
    async fn a_later_root_cannot_move_a_catalog_to_its_own_cut() {
        use crate::durable_roots::publication::PublishedCut;
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let units = MemoryUnits::new();
        let store = born(&units, db).await;
        let exact = root_at(4, 3);
        let cut = cut_of(db, &certified_image(db, exact.clone()));
        let mut older = exact.clone();
        older.root_publish.through = rtdb_storage_encoding::coord::Lsn(3);
        let other = certified_image(db, older.clone());
        publication::put_unstaged_root(&store, db, 1, &exact).await.unwrap();
        publication::put_unstaged_root(&store, db, 2, &older).await.unwrap();
        let registered = (4, [3; 32]);
        let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
        history.publish(5, registered).unwrap();
        history.cover(6, 5, registered).unwrap();
        CollectionRecords::new(&store).register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&history, Some(registered), None, &Default::default())).await.unwrap();
        assert_eq!(PublishedCut::of(&store, db, &exact.root_publish).await.unwrap().unwrap().cut(), &cut);
        assert_eq!(PublishedCut::newest(&store, db).await.unwrap().unwrap().cut(), &cut);
        assert_eq!(durable_point(&store, db).await.unwrap().unwrap().basis.own(), Some(&cut));
        let exact_image = object_at(&store, db, Lsn(4), RootNamed::Catalog([3; 32])).await.unwrap();
        let bytes = exact_image.object().encode().unwrap();
        units.retire(&root_key(db, Lsn(4), 1, [3; 32], &bytes).unwrap()).await.unwrap();
        assert!(PublishedCut::of(&store, db, &exact.root_publish).await.unwrap().is_none());
        assert!(PublishedCut::newest(&store, db).await.unwrap().is_none());
        assert!(durable_point(&store, db).await.is_err());
        // The other image remains readable under its own exact reference.
        assert!(object_at(&store, db, Lsn(4), RootNamed::Object(other.digest())).await.is_ok());
    }

    #[tokio::test]
    async fn a_wake_cannot_publish_the_inner_catalog_at_a_different_cut() {
        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let mut root = root_at(7, 3);
        root.root_publish.through = rtdb_storage_encoding::coord::Lsn(6);
        let checkpoint = installed(db, &root).await;
        publication::put_unstaged_root(&store, db, 1, &root).await.unwrap();
        assert!(register_woken_root(&store, db, WriterEpoch(2), &checkpoint).await.is_err());
        assert!(rtdb_reclaim_ledger::collection::CollectionRecords::new(&store)
            .read_root_register(db).await.unwrap().is_none());
    }

    /// A park sealed its head and a wake continued it, and neither reached its register write: the root is pending,
    /// and the root that the log goes on from is the evidence that publishes it.
    #[tokio::test]
    async fn a_woken_root_left_pending_is_registered_from_the_root_that_its_log_goes_on_from() {
        use crate::durable_roots::{publication, register_woken_root};
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let store = store.as_ref();
        let parked = root_at(7, 8);
        let checkpoint = installed(db, &parked).await;
        publication::put_unstaged_root(store, db, 1, &parked).await.unwrap();
        CollectionRecords::new(store).write_root_register(db, 1, [], Some((7, [8; 32]))).await.unwrap();
        assert_eq!(point_of(store, db).await, None);
        for _ in 0..2 {
            register_woken_root(store, db, WriterEpoch(2), &checkpoint).await.unwrap();
            assert_eq!(point_of(store, db).await, Some((7, [8; 32])));
        }
        let absent = trimmed_root(db, Lsn(7), [1; 32]).await;
        assert!(register_woken_root(store, db, WriterEpoch(2), &absent).await.is_err(), "an installed root whose object is gone registers nothing");
        assert_eq!(point_of(store, db).await, Some((7, [8; 32])));
    }

    #[tokio::test]
    async fn a_wake_refuses_a_cut_whose_registered_winner_is_another_root() {
        use crate::durable_roots::{publication, register_woken_root};
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let store = store.as_ref();
        let parked = root_at(7, 8);
        let checkpoint = installed(db, &parked).await;
        publication::put_unstaged_root(store, db, 1, &parked).await.unwrap();
        CollectionRecords::new(store).write_root_register(db, 1, [(7, [9; 32])], None).await.unwrap();
        let refused = register_woken_root(store, db, WriterEpoch(2), &checkpoint).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::BASIS_RETIRED);
        assert!(!CollectionRecords::new(store).read_root_register(db).await.unwrap().unwrap().selects_seal(&checkpoint));
    }

    /// C10-1 (spec/reclamation.allium `DropRestsOnAPublishedRoot`): a root certified at 7 whose `RootPublish` never
    /// landed is the newest cut any object states (the negative control), but a trim's coverage is the published
    /// root's at 4. An overtaken twin of the published root, one catalog at one
    /// position under another publication, is not it, and registration as pending publishes nothing.
    #[tokio::test]
    async fn a_drop_rests_on_the_published_root_not_a_newer_unpublished_one() {
        use crate::durable_roots::{RootRef, newest_cut, publication::{self, PublishedCut}};
        use rtdb_reclaim_ledger::collection::CollectionRecords;

        let db = Uuid::from_u128(1);
        let store = born(&MemoryUnits::new(), db).await;
        let cut = |root: &RootRef| cut_of(db, &certified_image(db, root.clone()));
        let (published, overtaken) = (root_at(4, 3), root_at(7, 9));
        let mut twin = published.clone();
        twin.root_publish.writer_history_floor = 1;
        let (covering, beside) = (cut(&published), cut(&twin));
        publication::put_unstaged_root(store.as_ref(), db, 1, &published).await.unwrap();
        publication::put_unstaged_root(store.as_ref(), db, 1, &twin).await.unwrap();
        publication::put_unstaged_root(store.as_ref(), db, 1, &overtaken).await.unwrap();
        let of = async |publish: &rtdb_catalog::publish::RootPublish| PublishedCut::of(store.as_ref(), db, publish).await.unwrap();
        let newest = async || PublishedCut::newest(store.as_ref(), db).await.unwrap();

        assert_eq!(of(&published.root_publish).await, None, "a certified object publishes nothing before its registration");
        assert_eq!(newest().await, None);
        let records = CollectionRecords::new(store.as_ref());
        let mut history = rtdb_reclaim_ledger::root_history::RootHistory::default();
        let first = (4, [3; 32]);
        let later = (7, [9; 32]);
        history.publish(5, first).unwrap();
        history.cover(6, 5, first).unwrap();
        records.register_writer_roots(db, WriterEpoch(1), &WriterRoots::fixture(&history, Some(first), Some(later), &Default::default())).await.unwrap();

        assert_eq!(newest_cut(store.as_ref(), db).await.unwrap().map(|cut| cut.through), Some(Lsn(7)));
        let retained = of(&published.root_publish).await.unwrap();
        assert_eq!(retained.cut(), &covering);
        assert_eq!(of(&twin.root_publish).await.map(|published| *published.cut()), Some(beside),
            "each publication finds its own object, where the catalog digest alone would answer both with one");
        assert_eq!(of(&overtaken.root_publish).await, None, "a pending root is not published");
        assert_eq!(of(&root_at(5, 3).root_publish).await, None);
        assert_eq!(newest().await.map(|published| published.cut().through), Some(Lsn(4)));

        let stale = of(&twin.root_publish).await.unwrap();
        let admission = records.admit_park(db, WriterEpoch(2), first.0).await.unwrap();
        let sealed = installed(db, &published).await;
        let stored = parked_object(&records, db, 2, &sealed).await;
        records.park_checkpoint(db, WriterEpoch(2), first, &sealed, admission, stored).await.unwrap();
        let register = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(stale.still_published(&register), None);
        assert_eq!(retained.still_published(&register), Some(covering));
        assert_eq!(of(&twin.root_publish).await, None);
        assert_eq!(of(&published.root_publish).await.unwrap().cut(), &covering);
        assert_eq!(newest().await.unwrap().cut(), &covering);

        history.publish(8, later).unwrap();
        history.cover(9, 8, later).unwrap();
        records.register_writer_roots(db, WriterEpoch(3), &WriterRoots::fixture(&history, Some(later), None, &Default::default())).await.unwrap();
        assert_eq!(of(&overtaken.root_publish).await.map(|published| published.cut().through), Some(Lsn(7)));
        assert_eq!(newest().await.map(|published| published.cut().through), Some(Lsn(7)));
    }

    #[tokio::test]
    async fn an_unflushed_loss_successor_raises_witnessed_floor_monotonically_for_fork_and_imported_roots() {
        use rtdb_fold_contract::durable_roots::ForkCut;
        use crate::durable_roots::{ColdImage, ColdRoot, ForkRoot, ImportedRoot, RootBasis, publication, put_birth_root, put_unflushed_loss_successor};
        use rtdb_reclaim_ledger::collection::CollectionRecords;
        use rtdb_value::timestamp::Timestamp;

        let [parent, lost_fork, fork_succ, fork_high, fork_high_succ, fork_lowered] =
            [10, 11, 12, 13, 14, 15].map(Uuid::from_u128);
        let [imp_succ, imp_high, imp_high_succ, imp_lowered] =
            [20, 21, 22, 23].map(Uuid::from_u128);
        let store = born(&MemoryUnits::new(), parent).await;
        let witnessed = rtdb_domain::time::TimeWindow::from_bound(100, 1_000).unwrap();
        assert!(witnessed.lower().timestamp() > Timestamp(10));

        let root = root_at(7, 3);
        let checkpoint = installed(parent, &root).await;
        publication::put_unstaged_root(store.as_ref(), parent, 1, &root).await.unwrap();
        CollectionRecords::new(store.as_ref()).wake_checkpoint(parent, WriterEpoch(1), (7, [3; 32]), &checkpoint).await.unwrap().unwrap();
        let basis = RootBasis::Fork { parent: RootCut::installed(&checkpoint) };

        let base_fork = ForkRoot {
            parent, at: 7, frontier: Version(7), root: [3; 32], cut: ForkCut::Head, depth: 1,
            window: rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, birth_time: Timestamp(10), terms: terms(),
            shared: None, owed: Vec::new(),
            witnessed_floor: Some(Timestamp(10)),
        };
        let lost_fork_birth = ColdImage::of(&ColdRoot::Fork(base_fork.clone()), basis.clone()).unwrap();
        put_birth_root(store.as_ref(), lost_fork, &lost_fork_birth, None).await.unwrap();
        let succ_cold = put_unflushed_loss_successor(store.as_ref(), lost_fork, fork_succ, witnessed).await.unwrap();
        let ColdRoot::Fork(succ_fork) = succ_cold.decode().unwrap() else { unreachable!() };
        assert_eq!(succ_fork.witnessed_floor, Some(witnessed.lower().timestamp()));

        let mut twin = root.clone();
        twin.root_publish.writer_history_floor = 1;
        let other = installed(parent, &twin).await;
        publication::put_unstaged_root(store.as_ref(), parent, 2, &twin).await.unwrap();
        let substituted = ColdImage::of(&ColdRoot::Fork(succ_fork),
            RootBasis::Fork { parent: RootCut::installed(&other) }).unwrap();
        assert_eq!(
            put_birth_root(store.as_ref(), Uuid::from_u128(16), &substituted, Some(witnessed)).await.unwrap_err().code,
            crate::errors::BASIS_RETIRED,
        );

        let lowered_fork = ColdImage::of(&ColdRoot::Fork(ForkRoot {
            cut: base_fork.loss_cut(lost_fork), witnessed_floor: Some(Timestamp(5)), ..base_fork.clone()
        }), basis.clone()).unwrap();
        assert_eq!(
            put_birth_root(store.as_ref(), fork_lowered, &lowered_fork, Some(witnessed)).await.unwrap_err().code,
            crate::errors::BASIS_RETIRED,
        );

        let higher = Timestamp(witnessed.lower().timestamp().0.saturating_add(10_000_000));
        let high_fork_birth = ColdImage::of(&ColdRoot::Fork(ForkRoot {
            witnessed_floor: Some(higher), ..base_fork
        }), basis).unwrap();
        put_birth_root(store.as_ref(), fork_high, &high_fork_birth, None).await.unwrap();
        let high_succ_cold = put_unflushed_loss_successor(store.as_ref(), fork_high, fork_high_succ, witnessed).await.unwrap();
        let ColdRoot::Fork(high_succ_fork) = high_succ_cold.decode().unwrap() else { unreachable!() };
        assert_eq!(high_succ_fork.witnessed_floor, Some(higher));

        let low_imported = ImportedRoot { witnessed_floor: Some(Timestamp(10)), ..imported() };
        let low_imp_birth = ColdImage::of(&ColdRoot::Imported(low_imported.clone()), RootBasis::Empty).unwrap();
        inherit(store.as_ref(), REPLACEMENT).await;
        put_birth_root(store.as_ref(), REPLACEMENT, &low_imp_birth, None).await.unwrap();
        let imp_succ_cold = put_unflushed_loss_successor(store.as_ref(), REPLACEMENT, imp_succ, witnessed).await.unwrap();
        let ColdRoot::Imported(succ_imp) = imp_succ_cold.decode().unwrap() else { unreachable!() };
        assert_eq!(succ_imp.witnessed_floor, Some(witnessed.lower().timestamp()));

        let lowered_imp = ColdImage::of(&ColdRoot::Imported(ImportedRoot {
            lost: Some(REPLACEMENT), witnessed_floor: Some(Timestamp(5)), ..low_imported
        }), RootBasis::Empty).unwrap();
        assert_eq!(
            put_birth_root(store.as_ref(), imp_lowered, &lowered_imp, Some(witnessed)).await.unwrap_err().code,
            crate::errors::BASIS_RETIRED,
        );

        let high_imp = ImportedRoot { owner: imp_high, witnessed_floor: Some(higher), ..imported() };
        let high_imp_birth = ColdImage::of(&ColdRoot::Imported(high_imp), RootBasis::Empty).unwrap();
        put_birth_root(store.as_ref(), imp_high, &high_imp_birth, None).await.unwrap();
        let high_imp_succ_cold = put_unflushed_loss_successor(store.as_ref(), imp_high, imp_high_succ, witnessed).await.unwrap();
        let ColdRoot::Imported(high_succ_imp) = high_imp_succ_cold.decode().unwrap() else { unreachable!() };
        assert_eq!(high_succ_imp.witnessed_floor, Some(higher));
    }

}

const SOURCE: Uuid = Uuid::from_u128(0x51);
const FOUNDER: Uuid = Uuid::from_u128(0x52);
const REPLACEMENT: Uuid = Uuid::from_u128(0x53);

/// A regional replacement's imported birth root at the certified cut version 9, time 17.
/// The import records the region before it stores the root.
async fn inherit(store: &UnitStore, replacement: Uuid) {
    let lost = rtdb_recovery_proof::replaced::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(17), Timestamp(17)).unwrap();
    let region = rtdb_recovery_proof::replaced::ReplacedRegions::default().followed_by(lost).unwrap();
    rtdb_unit_store::birth_records::inherit_birth(store, replacement, FOUNDER, &region).await.unwrap();
}

fn imported() -> ImportedRoot {
    let cut = rtdb_storage_encoding::coord::TimedCut { basis: rtdb_storage_encoding::coord::Cut::new(*SOURCE.as_bytes(), 9), system_time: Timestamp(17) };
    let binding = ImageBinding {
        source: SOURCE, lineage: FOUNDER, certificate_digest: [6; 32], base_digest: [7; 32], position: 12, cut,
    };
    let root_publish = RootPublish { frontier: Version(9), through: rtdb_storage_encoding::coord::Lsn(0), ..root_publish(0) };
    ImportedRoot { owner: REPLACEMENT, terms: terms(), lost: None, binding, root_publish, owed: Vec::new(), witnessed_floor: None }
}

fn owed(issuer: u128, position: u64, unit: u8) -> AppliedClosure {
    AppliedClosure {
        issuer: Uuid::from_u128(issuer),
        position,
        erase: FamilyEraseEffect { t_e: Timestamp(15), erase_by: Timestamp(30), inflight_micros: 5, units: [[unit; 32]].into() },
    }
}

#[test]
fn an_imported_root_carries_the_family_erases_its_database_owes_from_birth() {
    let owing = ImportedRoot { owed: vec![owed(0x61, 3, 1), owed(0x61, 5, 2), owed(0x62, 1, 3)], ..imported() };
    let root = ColdRoot::Imported(owing.clone());
    assert_eq!(ColdRoot::decode(&root.encode().unwrap()).unwrap(), root);
    assert_ne!(root.encode().unwrap(), ColdRoot::Imported(imported()).encode().unwrap(), "the owed erases are part of the birth");
    let successor = ColdImage::of(&ColdRoot::Imported(ImportedRoot { lost: Some(REPLACEMENT), ..owing.clone() }), RootBasis::Empty).unwrap();
    let ColdRoot::Imported(inherited) = successor.decode().unwrap() else { unreachable!() };
    assert_eq!(inherited.owed, owing.owed, "an in-Cell successor owes what its predecessor owed");

    for unordered in [
        vec![owed(0x61, 5, 2), owed(0x61, 3, 1)],
        vec![owed(0x61, 3, 1), owed(0x61, 3, 2)],
        vec![owed(0, 3, 1)],
    ] {
        let refused = ImportedRoot { owed: unordered, ..imported() };
        assert_eq!(ColdRoot::Imported(refused).encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

#[test]
fn a_mark_on_a_root_that_carries_none_is_refused() {
    let root = ColdRoot::Root(RootRef {
        history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: Vec::new(),
    }).encode().unwrap();
    let owing = ColdRoot::Root(RootRef {
        history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: vec![owed(0x61, 3, 1)],
    }).encode().unwrap();
    let empty = ColdImage::empty(DAY, terms()).unwrap().root;
    let mark = |tag: u8| [&[FORMAT, tag][..], &7u64.to_be_bytes()].concat();
    for (tag, bare) in [(WITNESSED_FLOOR, &root), (WITNESSED_FLOOR, &owing), (WITNESSED_FLOOR, &empty)] {
        assert_eq!(ColdRoot::decode(&[&mark(tag)[..], bare].concat()).unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

#[test]
fn a_root_spelled_another_way_is_refused_wherever_it_is_read() {
    let root = ColdRoot::Root(RootRef {
        history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: Vec::new(),
    }).encode().unwrap();
    // A protobuf field that no reader knows. The publication decodes without it.
    let padded = [&root[..], &[0xf8, 0x7f, 0]].concat();
    assert!(ColdRoot::decode(&padded).is_err());
    assert!(ColdImage { root: padded.into(), basis: RootBasis::Empty, through: Lsn(10), last_masking: Lsn(8) }.decode().is_err());
}

#[test]
fn a_recovered_root_and_a_fork_of_it_carry_owed_family_erases_and_a_root_owing_none_keeps_its_bytes() {
    let debt = vec![owed(0x61, 3, 1), owed(0x62, 1, 3)];
    let root = RootRef { history: Default::default(), root_publish: root_publish(9), through: Lsn(10), last_masking: Lsn(8), depth: 0, owed: debt.clone() };
    let fork = ForkRoot {
        parent: Uuid::from_u128(2), at: 7, frontier: Version(7), root: [1; 32], cut: ForkCut::Head, depth: 1, window: DAY,
        birth_time: Timestamp(42), terms: terms(), shared: None, owed: debt.clone(), witnessed_floor: None,
    };
    let stamped = ForkRoot { witnessed_floor: Some(Timestamp(999)), ..fork.clone() };
    for owing in [ColdRoot::Root(root.clone()), ColdRoot::Fork(fork.clone()), ColdRoot::Fork(stamped)] {
        let encoded = owing.encode().unwrap();
        assert_eq!(ColdRoot::decode(&encoded).unwrap(), owing);
        assert_eq!(owing.owed(), debt);
        for len in 0..encoded.len() {
            assert!(ColdRoot::decode(&encoded[..len]).is_err());
        }
    }

    let bare = ColdRoot::Root(RootRef { owed: Vec::new(), ..root.clone() }).encode().unwrap();
    assert_eq!(bare[..2], [FORMAT, ROOT]);
    assert!(ColdRoot::decode(&bare).unwrap().owed().is_empty());
    let empty = [&[FORMAT, OWING, 0, 0, 0, 0][..], &bare[..]].concat();
    assert!(ColdRoot::decode(&empty).is_err(), "a root that owes nothing has one encoding");
    let owing = ColdRoot::Root(root.clone()).encode().unwrap();
    let list = owing.len() - bare.len();
    assert!(ColdRoot::decode(&[&owing[..list], &owing[..]].concat()).is_err(), "only a bare root owes");
    for unordered in [vec![owed(0x61, 5, 2), owed(0x61, 3, 1)], vec![owed(0x61, 3, 1), owed(0x61, 3, 2)]] {
        let refused = ColdRoot::Root(RootRef { owed: unordered, ..root.clone() });
        assert_eq!(refused.encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

#[test]
fn an_imported_root_round_trips_and_names_its_own_catalog_at_position_zero() {
    let root = ColdRoot::Imported(imported());
    assert_eq!(ColdRoot::decode(&root.encode().unwrap()).unwrap(), root);
    let successor = ColdRoot::Imported(ImportedRoot { lost: Some(REPLACEMENT), owner: REPLACEMENT, ..imported() });
    assert_eq!(ColdRoot::decode(&successor.encode().unwrap()).unwrap(), successor);
    let image = ColdImage::of(&root, RootBasis::Empty).unwrap();
    assert_eq!((image.through, image.last_masking), (Lsn(0), Lsn(0)));
    assert_eq!((root.object_position(), root.depth(), root.lost(), root.birth_window()), (Lsn(0), 0, None, None));
    assert_eq!(successor.lost(), Some(REPLACEMENT));
    assert_eq!(cold_root_time(&root.encode().unwrap()).unwrap(), Some(17));
    let ColdRoot::Imported(imported) = root else { unreachable!() };
    assert_eq!(imported.catalog_root(), crate::catalog::roots::root(REPLACEMENT, &imported.root_publish));
    assert_eq!((imported.birth_version(), imported.predecessor()), (Version(9), SOURCE));
    let floored = ColdRoot::Imported(ImportedRoot { witnessed_floor: Some(Timestamp(777)), ..imported });
    assert_eq!(ColdRoot::decode(&floored.encode().unwrap()).unwrap(), floored);
}

#[test]
fn an_imported_root_off_its_certified_cut_is_refused() {
    let off_version = ImportedRoot { root_publish: RootPublish { frontier: Version(10), ..imported().root_publish }, ..imported() };
    let off_time = ImportedRoot { root_publish: RootPublish { t_through: Timestamp(18), ..imported().root_publish }, ..imported() };
    let off_position = ImportedRoot { root_publish: RootPublish { through: rtdb_storage_encoding::coord::Lsn(1), ..imported().root_publish }, ..imported() };
    let own_source = ImportedRoot { owner: SOURCE, ..imported() };
    for refused in [off_version, off_time, off_position, own_source] {
        assert_eq!(ColdRoot::Imported(refused).encode().unwrap_err().code, crate::errors::ROOT_MALFORMED);
    }
}

/// Unrun. A create attempt that slept through the disposal of its id is refused and takes its birth record back. The
/// birth root is for the disposal and the timer of the attempt, which close its name.
#[tokio::test]
async fn a_create_attempt_after_the_disposal_is_refused_and_leaves_nothing() {
    use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd};

    let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
    let records = CollectionRecords::new(&store);
    let db = Uuid::from_u128(1);
    let cold = ColdImage::empty(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, terms()).unwrap();
    put_birth_root(&store, db, &cold, None).await.unwrap();
    records.write_tombstone(db, None, DisposalEnd::DeclaredLoss).await.unwrap();
    assert!(rtdb_unit_store::lineage::spend(&store, db).await.unwrap());
    let late = async || put_birth_root(&store, db, &cold, None).await.unwrap_err().code;
    assert_eq!(late().await, rtdb_unit_contract::errors::LINEAGE_UNLINKED);
    assert!(birth_object(&store, db).await.unwrap().is_some(), "the disposal still reads the birth under its tombstone");

    records.prepare_declared_loss_completion(db, 7, rtdb_reclaim_ledger::deadline::Deadline::from_micros(20)).await.unwrap();
    rtdb_unit_store::lineage::remove(&store, db).await.unwrap();
    records.forget_tombstones(records.tombstones(db).await.unwrap()).await.unwrap();
    // The birth object and the record stand for what the late attempt wrote before it stopped.
    assert_eq!(late().await, rtdb_unit_contract::errors::LINEAGE_UNLINKED);
    assert!(!rtdb_unit_store::birth_records::has_birth(&store, db).await.unwrap());
    assert!(records.finish_disposal(db, &retirement).await.unwrap().is_some());
    assert!(birth_object(&store, db).await.unwrap().is_none());
    assert_eq!(late().await, rtdb_unit_contract::errors::LINEAGE_UNLINKED);
    assert!(Passthrough::birth_root(db).unwrap().write(&store, Bytes::from_static(b"late")).await.is_err());
}

#[tokio::test]
async fn an_imported_birth_joins_the_inherited_family_and_a_repeat_is_a_retry() {
    let store = rtdb_unit_store::memory::units();
    let cold = ColdImage::of(&ColdRoot::Imported(imported()), RootBasis::Empty).unwrap();
    assert!(put_birth_root(&store, REPLACEMENT, &cold, None).await.is_err(), "the region it was taken from is recorded first");
    inherit(&store, REPLACEMENT).await;
    put_birth_root(&store, REPLACEMENT, &cold, None).await.unwrap();
    put_birth_root(&store, REPLACEMENT, &cold, None).await.unwrap();
    assert_eq!(rtdb_unit_store::birth_records::lineage_of(&store, REPLACEMENT).await.unwrap(), FOUNDER);
    assert_eq!(birth_object(&store, REPLACEMENT).await.unwrap(), Some(cold.clone()));
    // No lineage manifest names a source that was never born in this storage domain.
    assert!(rtdb_unit_store::lineage::lineage(&store, REPLACEMENT).await.unwrap().born_of.is_none());
    let other = ImportedRoot { binding: ImageBinding { base_digest: [8; 32], ..imported().binding }, ..imported() };
    let other = ColdImage::of(&ColdRoot::Imported(other), RootBasis::Empty).unwrap();
    assert!(put_birth_root(&store, REPLACEMENT, &other, None).await.is_err(), "another import's root is refused");
}
