use super::*;

fn family(revision: u64, byte: u8) -> proto::RecoveryFamilyHead {
    proto::RecoveryFamilyHead { revision, digest: Bytes::from(vec![byte; 32]) }
}

fn response() -> proto::RecoveryCertificateRead {
    proto::RecoveryCertificateRead {
        sealed_certificate: Bytes::from_static(b"sealed"),
        certified_head: Some(proto::RecoveryCertifiedHead {
            cut: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: Some(11), time_micros: Some(-4) }),
            writer_epoch: 2,
            storage_domain: "d".into(),
            founder_id: Bytes::from_static(&[2; 16]),
            retention_class: "r".into(),
            format_epoch: 3,
            bucket_start_micros: -5,
            bucket_end_micros: 4,
            bucket_expires_at_micros: 9,
            regional_keys: vec![
                proto::RecoveryCertificateRegionalKey { region: "a".into(), generation: 5 },
                proto::RecoveryCertificateRegionalKey { region: "b".into(), generation: 6 },
            ],
            escrow_generation: 7,
            certified_family_head: Some(family(8, 8)),
            covered_log_position: 17,
            bucket_time_micros: -4,
        }),
        checked_family_head: Some(family(9, 9)),
        witnessed_now_micros: -3,
        route_generation: 4,
        seal: Bytes::new(),
    }
}

fn context<'a>(cell: &'a CellName, pool: &'a PoolName) -> ReadContext<'a> {
    ReadContext {
        cell,
        pool,
        route_generation: NonZeroU64::new(4).unwrap(),
        challenge: [23; 32],
        database: DatabaseId([1; 16]),
        writer_epoch: NonZeroU64::new(2).unwrap(),
    }
}

#[test]
fn read_attestation_has_the_relayed_canonical_payload() {
    let cell = CellName::try_from("c".to_owned()).unwrap();
    let pool = PoolName::try_from("p".to_owned()).unwrap();
    let read = response();
    let statement = Statement::from_read(&read, context(&cell, &pool), 1).unwrap();
    let mut expected = vec![0x89, 1, 0x61, b'c', 0x61, b'p', 4, 0x58, 32];
    expected.extend([23; 32]);
    expected.extend([0x82, 9, 0x58, 32]);
    expected.extend([9; 32]);
    expected.extend([0x22, 0x8e, 0x83, 0x50]);
    expected.extend([1; 16]);
    expected.extend([11, 0x23, 2, 0x61, b'd', 0x50]);
    expected.extend([2; 16]);
    expected.extend([0x61, b'r', 3, 0x24, 4, 9, 0x82, 0x82, 0x61, b'a', 5, 0x82, 0x61, b'b', 6, 7]);
    expected.extend([0x82, 8, 0x58, 32]);
    expected.extend([8; 32]);
    expected.extend([17, 0x23, 0x58, 32]);
    expected.extend(Sha256::digest(b"sealed"));
    assert_eq!(statement.encode_cbor(), expected);
    assert_eq!(Statement::decode_cbor(&expected), Some(statement));
}

#[test]
fn live_coverage_accepts_exactly_the_two_certified_regions() {
    let cell = CellName::try_from("c".to_owned()).unwrap();
    let pool = PoolName::try_from("p".to_owned()).unwrap();
    let request = context(&cell, &pool);
    let signer = PoolSigner::new(1, &[7; 32]);
    let mut read = response();
    seal_projection(&mut read, request, &signer).unwrap();
    for region in ["a", "b"] {
        let projection = live_coverage(&read, request, &signer.slot(), region).unwrap();
        assert_eq!(projection.regional_keys().collect::<Vec<_>>(), [("a", 5), ("b", 6)]);
    }
    for region in ["", "A", "ab", "c"] {
        assert!(live_coverage(&read, request, &signer.slot(), region).is_err());
    }
}

#[test]
fn read_attestation_binds_the_route_challenge_and_both_history_coordinates() {
    let cell = CellName::try_from("c".to_owned()).unwrap();
    let pool = PoolName::try_from("p".to_owned()).unwrap();
    let request = context(&cell, &pool);
    let signer = PoolSigner::new(1, &[7; 32]);
    let mut read = response();
    seal_projection(&mut read, request, &signer).unwrap();
    verify(&read, request, &signer.slot()).unwrap();

    let elsewhere = CellName::try_from("other".to_owned()).unwrap();
    let other_pool = PoolName::try_from("other".to_owned()).unwrap();
    for changed in [
        ReadContext { cell: &elsewhere, ..request },
        ReadContext { pool: &other_pool, ..request },
        ReadContext { route_generation: NonZeroU64::new(5).unwrap(), ..request },
        ReadContext { database: DatabaseId([9; 16]), ..request },
        ReadContext { writer_epoch: NonZeroU64::new(3).unwrap(), ..request },
        ReadContext { challenge: [24; 32], ..request },
    ] {
        assert!(verify(&read, changed, &signer.slot()).is_err());
    }
    assert!(verify(&read, request, &PoolSigner::new(2, &[7; 32]).slot()).is_err());
    assert!(verify(&read, request, &PoolSigner::new(1, &[8; 32]).slot()).is_err());

    let changes: [fn(&mut proto::RecoveryCertificateRead); 9] = [
        |read| read.sealed_certificate = Bytes::from_static(b"different"),
        |read| read.witnessed_now_micros += 1,
        |read| read.certified_head.as_mut().unwrap().bucket_time_micros += 1,
        |read| read.checked_family_head = Some(family(10, 10)),
        |read| read.certified_head.as_mut().unwrap().covered_log_position += 1,
        |read| *read.certified_head.as_mut().unwrap().cut.as_mut().unwrap().position.as_mut().unwrap() += 1,
        |read| read.certified_head.as_mut().unwrap().cut.as_mut().unwrap().position = None,
        |read| read.certified_head.as_mut().unwrap().regional_keys[0].generation += 1,
        |read| read.certified_head.as_mut().unwrap().escrow_generation += 1,
    ];
    for change in changes {
        let mut changed = read.clone();
        change(&mut changed);
        assert!(verify(&changed, request, &signer.slot()).is_err());
    }
}

#[test]
fn expired_or_incoherent_projections_cannot_be_sealed() {
    let cell = CellName::try_from("c".to_owned()).unwrap();
    let pool = PoolName::try_from("p".to_owned()).unwrap();
    let request = context(&cell, &pool);
    let signer = PoolSigner::new(1, &[7; 32]);
    let changes: [fn(&mut proto::RecoveryCertificateRead); 5] = [
        |read| read.witnessed_now_micros = 9,
        |read| read.checked_family_head = Some(family(8, 9)),
        |read| read.certified_head.as_mut().unwrap().regional_keys.swap(0, 1),
        |read| read.certified_head.as_mut().unwrap().cut.as_mut().unwrap().time_micros = Some(4),
        |read| read.certified_head.as_mut().unwrap().cut.as_mut().unwrap().time_micros = None,
    ];
    for change in changes {
        let mut read = response();
        change(&mut read);
        assert!(seal_projection(&mut read, request, &signer).is_err());
    }
}

#[test]
fn attestation_requires_one_route_and_a_nonregressing_family_at_the_witness() {
    use prost::Message as _;
    let cell = CellName::try_from("c".to_owned()).unwrap();
    let pool = PoolName::try_from("p".to_owned()).unwrap();
    let request = context(&cell, &pool);
    let mut read = response();
    let mut altered = vec![8u8; 32];
    altered[31] = 9;
    for (revision, digest, valid) in [
        (7, vec![8; 32], false), (8, vec![8; 32], true), (8, altered.clone(), false), (9, altered, true),
    ] {
        read.checked_family_head = Some(proto::RecoveryFamilyHead { revision, digest: digest.into() });
        for now in [-5, -4, 8, 9] {
            read.witnessed_now_micros = now;
            let decoded = proto::RecoveryCertificateRead::decode(read.encode_to_vec().as_slice()).unwrap();
            let observation = Statement::from_read(&decoded, request, 1).map(|s| s.now);
            assert_eq!(observation, (valid && (-4..9).contains(&now)).then_some(now));
        }
    }

    let mut swapped = response();
    swapped.route_generation = request.writer_epoch.get();
    swapped.certified_head.as_mut().unwrap().writer_epoch = request.route_generation.get();
    assert!(Statement::from_read(&swapped, request, 1).is_none());
    let mut other = request;
    other.database.0[15] ^= 1;
    assert!(Statement::from_read(&response(), other, 1).is_none());
}
