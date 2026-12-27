use super::*;
use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelector, TenantSelectors};
use crate::family_head::recovery::{Generation, RegionalKey};

const DATABASE: Uuid = Uuid::from_u128(1);

fn bucket() -> Bucket {
    Bucket {
        domain: "test".into(),
        database: DATABASE,
        founder: Uuid::from_u128(2),
        class: "small".into(),
        epoch: NonZeroU64::MIN,
        start: Timestamp(10),
        expires_at: Timestamp(40),
        regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
            region: region.into(),
            generation: Generation { database: DATABASE, number },
        }),
        escrow: Generation { database: DATABASE, number: 3 },
    }
}

fn base() -> ImageBase {
    ImageBase {
        database: DATABASE,
        position: 4,
        cut: TimedCut { basis: Cut::new(*DATABASE.as_bytes(), 9), system_time: Timestamp(12) },
        retired_effects: vec![[1; 32], [7; 32]],
        catalog_root: [3; 32],
        units: vec![
            ImageUnit { name: "catalog/root".into(), sealed_digest: [1; 32], bytes: Zeroizing::new(b"root".to_vec()) },
            ImageUnit { name: "data/0001".into(), sealed_digest: [2; 32], bytes: Zeroizing::new(b"rows".to_vec()) },
        ],
        root_publish: b"publish".to_vec(),
        deadlines: Zeroizing::new(b"deadlines".to_vec()),
        open_erases: Zeroizing::new(b"open erases".to_vec()),
        birth: birth(),
        founder: FounderBound::Declared(30),
        replaced: ReplacedRegions::default(),
        destroyed: Vec::new(),
    }
}

fn realm(name: &str) -> CellName {
    CellName::try_from(name.to_owned()).unwrap()
}

fn birth() -> ImageBirth {
    let conductor = TenantSelector::CapabilityKey { cell: realm("source"), key_digest: [7; 32] };
    let identities = TenantSelectors::try_from(std::collections::BTreeSet::from([
        conductor.clone(),
        TenantSelector::Local { realm: realm("source"), subject: "operator".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) },
    ])).unwrap();
    let ceilings = ExplicitCeilings::declared(
        vec![ExplicitCeiling { identity: conductor, rights: ExtendedRights { erase: true, export: false } }], &identities,
    ).unwrap();
    ImageBirth { custody: rtdb_history::disposal::Custody::Managed, realm: realm("source"), lineage_policy: ImageLineage::Mutable, access: ImageAccess::Restricted { identities, ceilings },
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            audience_seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]) }
}

fn record(position: u64, version: u64, time: i64) -> ImageRecord {
    ImageRecord { position, version, system_time: Timestamp(time), batch: Zeroizing::new(vec![position as u8; 3]) }
}

fn suffix(records: Vec<ImageRecord>) -> ImageSuffix {
    ImageSuffix { database: DATABASE, records }
}

fn entry(locator: &str, first: u64, last: u64, plain: &[u8]) -> Object {
    Object {
        locator: locator.into(),
        sha256: Sha256::digest(plain).into(),
        size: NonZeroU64::new(plain.len() as u64).unwrap(),
        first,
        last,
    }
}

fn certified_cut(position: u64, time: i64) -> DatabaseCut {
    DatabaseCut {
        open_erase: None,
        held_rows: crate::family_head::recovery::HeldRows::NotKnown,
        bucket: bucket(),
        writer_epoch: NonZeroU64::MIN,
        covered_position: position,
        covered_version: position + 5,
        covered_time: Timestamp(time),
        bucket_time: Timestamp(time),
        certificate_locator: "recovery/cell/scope/certificate".into(),
        certificate_digest: [9; 32],
    }
}

#[test]
fn the_image_objects_round_trip_exactly_and_refuse_trailing_or_foreign_bytes() {
    let base = base();
    let encoded = base.encode(&ImageSalt::FIXTURE).unwrap();
    assert_eq!(ImageBase::decode(&encoded).unwrap(), base);
    let mut other = base.clone();
    other.birth.custody = rtdb_history::disposal::Custody::Standalone;
    assert_ne!(other.encode(&ImageSalt::FIXTURE).unwrap(), encoded);
    let mut trailing = encoded.to_vec();
    trailing.push(0);
    assert!(ImageBase::decode(&trailing).is_err());

    let extent = suffix(vec![record(5, 10, 13), record(6, 11, 13)]);
    let encoded = extent.encode(&ImageSalt::FIXTURE).unwrap();
    assert_eq!(ImageSuffix::decode(&encoded).unwrap(), extent);
    assert!(ImageBase::decode(&encoded).is_err(), "a suffix never decodes as a base");
    assert!(suffix(Vec::new()).encode(&ImageSalt::FIXTURE).is_err());

    let mut unordered = base.clone();
    unordered.units.reverse();
    assert!(unordered.encode(&ImageSalt::FIXTURE).is_err());
    let mut foreign = base.clone();
    foreign.cut.basis = Cut::new([8; 16], 9);
    assert!(foreign.encode(&ImageSalt::FIXTURE).is_err());
    let mut unpublished = base;
    unpublished.root_publish.clear();
    assert!(unpublished.encode(&ImageSalt::FIXTURE).is_err());
}

#[test]
fn base_coordinates_and_inventory_are_checked_on_both_paths() {
    let mut unnamed = base();
    unnamed.units[0].name.clear();
    for rejected in [
        ImageBase { position: 0, ..base() },
        ImageBase { cut: TimedCut { system_time: Timestamp::MIN, ..base().cut }, ..base() },
        ImageBase { deadlines: Zeroizing::new(Vec::new()), ..base() },
        ImageBase { open_erases: Zeroizing::new(Vec::new()), ..base() },
        unnamed,
    ] {
        assert!(rejected.encode(&ImageSalt::FIXTURE).is_err());
        let mut bytes = Writer::new();
        rejected.write(&ImageSalt::FIXTURE, &mut bytes);
        assert!(ImageBase::decode(&bytes.finish()).is_err());
    }
}

#[test]
fn the_base_carries_the_source_birth_facts_exactly_and_refuses_a_ceiling_outside_its_audience() {
    for access in [ImageAccess::Closed, ImageAccess::Hidden, ImageAccess::Open] {
        let mut plain = base();
        plain.birth.access = access;
        plain.birth.lineage_policy = ImageLineage::Immutable;
        assert_eq!(ImageBase::decode(&plain.encode(&ImageSalt::FIXTURE).unwrap()).unwrap().birth, plain.birth);
    }
    let decoded = ImageBase::decode(&base().encode(&ImageSalt::FIXTURE).unwrap()).unwrap();
    assert_eq!(decoded.birth, birth());

    let ImageAccess::Restricted { ceilings, .. } = birth().access else { unreachable!() };
    let narrower = TenantSelectors::try_from(std::collections::BTreeSet::from([
        TenantSelector::Local { realm: realm("source"), subject: "operator".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) },
    ])).unwrap();
    let slotless = ImageBase { deadlines: Zeroizing::new(Vec::new()), ..base() };
    assert!(slotless.encode(&ImageSalt::FIXTURE).is_err(), "an image without the source's deadline slots is refused");
    let silent = ImageBase { open_erases: Zeroizing::new(Vec::new()), ..base() };
    assert!(silent.encode(&ImageSalt::FIXTURE).is_err(), "an image that says nothing of the source's open erases is refused");
    let other = ImageBase { open_erases: Zeroizing::new(b"other".to_vec()), ..base() }.encode(&ImageSalt::FIXTURE).unwrap();
    assert_ne!(Sha256::digest(&other), Sha256::digest(base().encode(&ImageSalt::FIXTURE).unwrap()), "the inventoried digest covers them");
    let mut outside = base();
    outside.birth.access = ImageAccess::Restricted { identities: narrower, ceilings };
    assert!(outside.encode(&ImageSalt::FIXTURE).is_err());
}

#[test]
fn the_base_carries_the_founder_bound_exactly_and_refuses_a_bound_on_an_unregistered_founder() {
    for founder in [FounderBound::Unregistered, FounderBound::Undeclared, FounderBound::Declared(0), FounderBound::Declared(30)] {
        let carried = ImageBase { founder, ..base() };
        assert_eq!(ImageBase::decode(&carried.encode(&ImageSalt::FIXTURE).unwrap()).unwrap().founder, founder);
    }
    let mut out = Writer::new();
    write_founder(&mut out, FounderBound::Declared(7));
    let declared = out.finish();
    let unregistered_with_bound = [&declared[..1], &[FOUNDER_UNREGISTERED], &declared[2..]].concat();
    assert_eq!(read_founder(&mut Reader::new(&declared)), Some(FounderBound::Declared(7)));
    assert_eq!(read_founder(&mut Reader::new(&unregistered_with_bound)), None);
}

#[tokio::test]
async fn a_replacement_keeps_the_source_explicit_ceilings_and_its_erase_grant() {
    let base_bytes = base().encode(&ImageSalt::FIXTURE).unwrap();
    let base_entry = entry("recovery/cell/scope/base", 4, 4, &base_bytes);
    let image = CertifiedImageBuilder.build(&bucket(), &base_entry, &[], vec![base_bytes]).await.unwrap();
    let moved = image.birth().rebased(&realm("replacement")).unwrap();
    let (ImageAccess::Restricted { ceilings: source, .. }, ImageAccess::Restricted { identities, ceilings }) =
        (&image.birth().access, &moved.access) else { panic!("the replacement keeps a restricted audience") };
    assert_eq!(moved.lineage_policy, ImageLineage::Mutable);
    assert_eq!(ceilings.entries().len(), source.entries().len());
    assert_eq!(ceilings.rights_of(&realm("replacement"), [7; 32]), source.rights_of(&realm("source"), [7; 32]));
    assert!(ceilings.rights_of(&realm("replacement"), [7; 32]).erase);
    ceilings.require_within(identities).unwrap();
}

#[tokio::test]
async fn the_builder_opens_the_exact_certified_cut_from_the_base_and_contiguous_suffix() {
    let base_bytes = base().encode(&ImageSalt::FIXTURE).unwrap();
    let extent = suffix(vec![record(5, 10, 13), record(6, 11, 14)]);
    let suffix_bytes = extent.encode(&ImageSalt::FIXTURE).unwrap();
    let base_entry = entry("recovery/cell/scope/base", 4, 4, &base_bytes);
    let suffix_entry = entry("recovery/cell/scope/suffix-5", 5, 6, &suffix_bytes);

    let image = CertifiedImageBuilder
        .build(&bucket(), &base_entry, std::slice::from_ref(&suffix_entry), vec![base_bytes.clone(), suffix_bytes.clone()])
        .await
        .unwrap();
    assert_eq!(image.cut(), (Lsn(6), TimedCut { basis: Cut::new(*DATABASE.as_bytes(), 11), system_time: Timestamp(14) }));
    assert!(image.certified_basis_covers_retirement([7; 32]).unwrap());
    assert!(!image.certified_basis_covers_retirement([8; 32]).unwrap());
    assert!(image.check_certified(&certified_cut(6, 14)).is_ok());
}

#[tokio::test]
async fn an_image_that_disagrees_with_its_certificate_is_refused() {
    let base_bytes = base().encode(&ImageSalt::FIXTURE).unwrap();
    let suffix_bytes = suffix(vec![record(5, 10, 13), record(6, 11, 14)]).encode(&ImageSalt::FIXTURE).unwrap();
    let base_entry = entry("recovery/cell/scope/base", 4, 4, &base_bytes);
    let build = |base_entry: Object, suffix_entry: Object, objects: Vec<Zeroizing<Vec<u8>>>, bucket: Bucket| async move {
        CertifiedImageBuilder.build(&bucket, &base_entry, std::slice::from_ref(&suffix_entry), objects).await
    };
    let objects = || vec![base_bytes.clone(), suffix_bytes.clone()];

    let wrong_extent = entry("recovery/cell/scope/suffix-5", 5, 7, &suffix_bytes);
    assert!(build(base_entry.clone(), wrong_extent, objects(), bucket()).await.is_err());

    let shifted_base = entry("recovery/cell/scope/base", 3, 3, &base_bytes);
    let suffix_entry = entry("recovery/cell/scope/suffix-5", 5, 6, &suffix_bytes);
    assert!(build(shifted_base, suffix_entry.clone(), objects(), bucket()).await.is_err());

    let mut other = bucket();
    other.database = Uuid::from_u128(99);
    assert!(build(base_entry.clone(), suffix_entry.clone(), objects(), other).await.is_err());

    let gap = suffix(vec![record(6, 10, 13)]).encode(&ImageSalt::FIXTURE).unwrap();
    let gap_entry = entry("recovery/cell/scope/suffix-6", 6, 6, &gap);
    assert!(build(base_entry.clone(), gap_entry, vec![base_bytes.clone(), gap], bucket()).await.is_err());

    let rewound = suffix(vec![record(5, 9, 13)]).encode(&ImageSalt::FIXTURE).unwrap();
    let rewound_entry = entry("recovery/cell/scope/suffix-5", 5, 5, &rewound);
    assert!(build(base_entry.clone(), rewound_entry, vec![base_bytes.clone(), rewound], bucket()).await.is_err());

    assert!(build(base_entry.clone(), suffix_entry.clone(), vec![base_bytes.clone()], bucket()).await.is_err());

    let image = build(base_entry, suffix_entry, objects(), bucket()).await.unwrap();
    assert!(image.check_certified(&certified_cut(5, 14)).is_err(), "a different covered position");
    assert!(image.check_certified(&certified_cut(6, 13)).is_err(), "a different covered time");
    let restored = DatabaseCut { covered_version: 6, ..certified_cut(6, 14) };
    assert!(image.check_certified(&restored).is_err(), "a different logical version at the same keeper position");
    let mut foreign = certified_cut(6, 14);
    foreign.bucket.database = Uuid::from_u128(99);
    assert!(image.check_certified(&foreign).is_err(), "a different database");
}

/// Unrun. A replacement keeps these digests after the bucket has expired. The guess below is right in every byte but the salt.
#[test]
fn once_the_objects_are_gone_no_kept_digest_confirms_a_guessed_batch() {
    let salt = |byte| ImageSalt::checked([byte; 32]).unwrap();
    let digest = |plain: &[u8]| Object::describe("recovery/cell/scope/object".into(), 5, 5, plain).unwrap().sha256;
    let batch = || suffix(vec![record(5, 10, 13)]);
    let kept = [digest(&batch().encode(&salt(1)).unwrap()), digest(&base().encode(&salt(2)).unwrap())];
    for left in [3, 0x5a, 0xff] {
        assert!(!kept.contains(&digest(&batch().encode(&salt(left)).unwrap())));
        assert!(!kept.contains(&digest(&base().encode(&salt(left)).unwrap())));
    }
    assert!(kept.contains(&digest(&batch().encode(&salt(1)).unwrap())), "with the salt of the object the guess is exact");

    let missing = ImageSalt([0; 32]);
    assert!(ImageBase::decode(&base().encode(&missing).unwrap()).is_err());
    assert!(ImageSuffix::decode(&batch().encode(&missing).unwrap()).is_err());
}

#[tokio::test]
async fn the_certified_image_binds_its_certificate_inventoried_base_and_cut() {
    let base_bytes = base().encode(&ImageSalt::FIXTURE).unwrap();
    let suffix_bytes = suffix(vec![record(5, 10, 13), record(6, 11, 14)]).encode(&ImageSalt::FIXTURE).unwrap();
    let base_entry = entry("recovery/cell/scope/base", 4, 4, &base_bytes);
    let suffix_entry = entry("recovery/cell/scope/suffix-5", 5, 6, &suffix_bytes);
    let image = CertifiedImageBuilder
        .build(&bucket(), &base_entry, std::slice::from_ref(&suffix_entry), vec![base_bytes, suffix_bytes])
        .await
        .unwrap();

    let binding = image.check_certified(&certified_cut(6, 14)).unwrap();
    assert_eq!(binding, ImageBinding {
        source: DATABASE,
        lineage: bucket().founder,
        certificate_digest: [9; 32],
        base_digest: base_entry.sha256,
        position: 6,
        cut: TimedCut { basis: Cut::new(*DATABASE.as_bytes(), 11), system_time: Timestamp(14) },
    });
    assert_eq!(binding.digest().unwrap(), image.binding([9; 32]).digest().unwrap());

    let digest = binding.digest().unwrap();
    let changed = [
        ImageBinding { source: Uuid::from_u128(99), ..binding },
        ImageBinding { lineage: Uuid::from_u128(99), ..binding },
        ImageBinding { certificate_digest: [8; 32], ..binding },
        ImageBinding { base_digest: [0; 32], ..binding },
        ImageBinding { position: 7, ..binding },
        ImageBinding { cut: TimedCut { system_time: Timestamp(15), ..binding.cut }, ..binding },
    ];
    for other in changed {
        assert_ne!(other.digest().unwrap(), digest, "{other:?} binds another birth");
    }
}

#[tokio::test]
async fn closures_apply_from_each_issuers_first_and_only_in_advancing_order() {
    let base_bytes = base().encode(&ImageSalt::FIXTURE).unwrap();
    let base_entry = entry("recovery/cell/scope/base", 4, 4, &base_bytes);
    let mut image = CertifiedImageBuilder.build(&bucket(), &base_entry, &[], vec![base_bytes]).await.unwrap();
    let issuer = Uuid::from_u128(5);
    let effect = erase([4; 32]).encode().unwrap();
    image.apply_closure(issuer, 1, &effect).unwrap();
    image.apply_closure(issuer, 3, &effect).unwrap();
    assert!(image.apply_closure(issuer, 3, &effect).is_err());
    image.apply_closure(Uuid::from_u128(6), 1, &erase([6; 32]).encode().unwrap()).unwrap();
    assert!(image.apply_closure(Uuid::nil(), 1, &effect).is_err());
    assert_eq!(image.closures().iter().map(|closure| (closure.issuer, closure.position)).collect::<Vec<_>>(),
        vec![(issuer, 1), (issuer, 3), (Uuid::from_u128(6), 1)]);
    assert_eq!(image.closures()[0].erase, erase([4; 32]));
}

fn erase(unit: [u8; 32]) -> FamilyEraseEffect {
    FamilyEraseEffect { t_e: Timestamp(20), erase_by: Timestamp(30), inflight_micros: 5, units: [unit].into() }
}

#[tokio::test]
async fn a_closure_whose_effect_is_no_family_erase_is_refused_and_leaves_the_image_unchanged() {
    let base_bytes = base().encode(&ImageSalt::FIXTURE).unwrap();
    let base_entry = entry("recovery/cell/scope/base", 4, 4, &base_bytes);
    let mut image = CertifiedImageBuilder.build(&bucket(), &base_entry, &[], vec![base_bytes]).await.unwrap();
    let issuer = Uuid::from_u128(5);
    assert!(image.apply_closure(issuer, 3, b"opaque").is_err());
    let empty = FamilyEraseEffect { units: Default::default(), ..erase([4; 32]) };
    assert!(empty.encode().is_err());
    assert!(image.closures().is_empty());
    image.apply_closure(issuer, 3, &erase([4; 32]).encode().unwrap()).unwrap();
}

#[test]
fn every_shipment_attempt_has_its_own_scope_under_the_cell_prefix() {
    let attempt = Uuid::from_u128(7);
    let layout = ImageLayout::new("recovery/cell/source", DATABASE, 6, attempt).unwrap();
    let certificate = layout.certificate();
    let (scope, name) = certificate.rsplit_once('/').unwrap();
    assert_eq!(name, "certificate");
    assert!(scope.starts_with("recovery/cell/source/"));
    assert!(layout.base().starts_with(scope) && layout.suffix(5).starts_with(scope));
    let other = ImageLayout::new("recovery/cell/source", DATABASE, 6, Uuid::from_u128(8)).unwrap();
    assert_ne!(other.certificate(), certificate);
    assert!(ImageLayout::new("recovery/cell/source/", DATABASE, 6, attempt).is_err());
    assert!(ImageLayout::new("recovery/cell/source", DATABASE, 6, Uuid::nil()).is_err());
}
