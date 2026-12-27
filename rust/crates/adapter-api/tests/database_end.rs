use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_adapter_api::evidence::{
    database_end::{AskedDatabase, EndStatedByPool, SharedCut, StatedCause, birth_key_digest, sign_database_end, verify_end_stated_by_pool, verify_kept_end_statement},
    observation::Asked,
};
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use {rtdb_domain::end_order::{DropOrdered, EndOrder}, rtdb_value::timestamp::Timestamp};
use serde_json::Value;
use uuid::Uuid;

/// A published statement, the birth key that it is about, its payload and its signed bytes.
struct Published {
    stated: EndStatedByPool,
    birth_key: Vec<u8>,
    payload: Vec<u8>,
    signed: Vec<u8>,
}

fn decode(value: &Value) -> Vec<u8> { URL_SAFE_NO_PAD.decode(value.as_str().unwrap()).unwrap() }

fn id(value: &Value) -> Uuid { Uuid::from_slice(&decode(value)).unwrap() }

fn time(value: &Value) -> Option<Timestamp> { value.as_i64().map(Timestamp) }

fn ordered(value: &Value) -> Option<DropOrdered> {
    let digest = |name: &str| <[u8; 32]>::try_from(decode(&value[name])).unwrap();
    let optional = |name: &str| (!value[name].is_null()).then(|| digest(name));
    match value {
        Value::Null => None,
        Value::Bool(false) => Some(DropOrdered::ByNobody),
        _ => {
            let (restore, quarantine) = (optional("restore_base64url"), optional("quarantine_base64url"));
            let order = EndOrder::on_statement(&digest("release_base64url"), restore.as_ref(), quarantine.as_ref());
            assert_eq!(*order.bytes(), digest("order_base64url"));
            Some(DropOrdered::By(order))
        }
    }
}

fn published() -> (PoolSigner, Vec<Published>) {
    let vectors: Value = serde_json::from_str(include_str!("../testdata/database-end-v1.json")).unwrap();
    let signer = PoolSigner::new(
        vectors["signer_version"].as_u64().unwrap(), &decode(&vectors["test_signer_seed_base64url"]).try_into().unwrap(),
    );
    let database = id(&vectors["database_id_base64url"]);
    let statements = vectors["statements"].as_array().unwrap().iter().map(|vector| {
        let birth_key = decode(&vector["birth_key_base64url"]);
        let cause = match vector["cause"].as_str().unwrap() {
            "dropped" => StatedCause::Dropped {
                unreadable_by: time(&vector["unreadable_by_micros"]), dropped_at: time(&vector["dropped_at_micros"]),
                ordered: ordered(&vector["ordered"]),
            },
            "ended" => StatedCause::Ended,
            "lost" => StatedCause::Lost {
                successor: id(&vector["successor_base64url"]),
                shared: vector["shared_cut"].as_array().map(|cut| SharedCut { position: cut[0].as_u64().unwrap(), time: time(&cut[1]) }),
            },
            other => panic!("{other}"),
        };
        let stated = EndStatedByPool {
            cell: vectors["cell"].as_str().unwrap().into(), pool: vectors["pool"].as_str().unwrap().into(), database,
            birth_key_digest: birth_key_digest(database, &birth_key), cause,
            head_version: vector["head_version"].as_u64().unwrap(), position: vector["position"].as_u64().unwrap(),
            recorded_at: time(&vector["recorded_at_micros"]),
            challenge: decode(&vectors["challenge_base64url"]).try_into().unwrap(),
            observed_at: time(&vectors["observed_at_micros"]).unwrap(),
        };
        Published { stated, birth_key, payload: decode(&vector["payload_base64url"]), signed: decode(&vector["cose_sign1_base64url"]) }
    }).collect();
    (signer, statements)
}

fn asked(stated: &EndStatedByPool) -> Asked {
    Asked { challenge: stated.challenge, now: Timestamp(stated.observed_at.0 + 5), max_age_micros: 10, max_ahead_micros: 10 }
}

#[test]
fn the_statements_of_an_end_match_the_published_vectors() {
    let (signer, statements) = published();
    for Published { stated, birth_key, signed, .. } in statements {
        assert_eq!(sign_database_end(stated.clone(), &signer).unwrap(), signed, "{stated:?}");
        let about = AskedDatabase { database: stated.database, birth_key: &birth_key };
        let verified = verify_end_stated_by_pool(&signed, "cell", "pool", &signer.slot(), about, &asked(&stated)).unwrap();
        assert_eq!(verified, stated);
    }
}

#[test]
fn a_statement_counts_only_for_its_signer_its_database_and_its_request() {
    const SEED: [u8; 32] = [7; 32];
    let (signer, statements) = published();
    let Published { stated, birth_key, signed, .. } = &statements[0];
    let slot = signer.slot();
    let about = AskedDatabase { database: stated.database, birth_key };
    let judge = asked(stated);
    let from = |cell: &str, pool: &str, slot: &PoolSignerSlot| {
        let fresh = verify_end_stated_by_pool(signed, cell, pool, slot, about, &judge).is_ok();
        assert_eq!(verify_kept_end_statement(signed, cell, pool, slot, about).is_ok(), fresh);
        fresh
    };
    assert!(from("cell", "pool", &slot));
    assert!(!from("other", "pool", &slot), "another cell");
    assert!(!from("cell", "other", &slot), "another pool");
    assert!(!from("cell", "pool", &PoolSigner::new(3, &[8; 32]).slot()), "another key");
    assert!(from("cell", "pool", &PoolSigner::new(3, &SEED).slot()), "the signer of the vectors");
    assert!(!from("cell", "pool", &PoolSigner::new(4, &SEED).slot()), "another version of the key");

    let answers = |bytes: &[u8], about, judge: Asked| {
        verify_end_stated_by_pool(bytes, "cell", "pool", &slot, about, &judge).is_ok()
    };
    assert!(!answers(signed, AskedDatabase { database: Uuid::from_u128(77), ..about }, judge), "another database");
    assert!(!answers(signed, AskedDatabase { birth_key: b"another birth", ..about }, judge), "another birth of the id");
    assert!(!answers(signed, about, Asked { challenge: [6; 32], ..judge }), "another request");
    assert!(!answers(signed, about, Asked { now: Timestamp(stated.observed_at.0 + 11), ..judge }), "too old");
    assert!(!answers(signed, about, Asked { now: Timestamp(stated.observed_at.0 - 11), ..judge }), "from the future");
    for at in 0..signed.len() {
        let mut changed = signed.clone();
        changed[at] ^= 1;
        assert!(!answers(&changed, about, judge), "byte {at} is not covered");
    }
}

#[test]
fn a_statement_reads_back_with_the_very_order_that_it_was_signed_with() {
    let (signer, statements) = published();
    let Published { stated, birth_key, signed, .. } = &statements[0];
    let StatedCause::Dropped { unreadable_by, dropped_at, .. } = stated.cause else { panic!("the first vector is an ordered drop") };
    let about = AskedDatabase { database: stated.database, birth_key };
    for other in [DropOrdered::ByNobody, DropOrdered::By(EndOrder::recorded(b"another order"))] {
        let cause = StatedCause::Dropped { unreadable_by, dropped_at, ordered: Some(other) };
        let changed = EndStatedByPool { cause, ..stated.clone() };
        let statement = sign_database_end(changed.clone(), &signer).unwrap();
        assert_ne!(&statement, signed);
        assert_eq!(verify_kept_end_statement(&statement, "cell", "pool", &signer.slot(), about).unwrap().stated_then, changed);
    }
}

/// The payload of an end under the domain of another statement.
struct Foreign(Vec<u8>);

impl Signable for Foreign {
    const DOMAIN: SigningDomain = SigningDomain::RegionalHead;
    const MAX_PAYLOAD_BYTES: usize = 1024;

    fn encode_cbor(&self) -> Vec<u8> { self.0.clone() }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> { Some(Self(bytes.to_vec())) }
}

#[test]
fn no_other_seal_of_the_pool_reads_as_an_end() {
    let (signer, statements) = published();
    let Published { stated, birth_key, payload, .. } = &statements[0];
    let foreign = Signed::sign(&Foreign(payload.clone()), &signer).unwrap().into_bytes();
    let about = AskedDatabase { database: stated.database, birth_key };
    assert!(verify_end_stated_by_pool(&foreign, "cell", "pool", &signer.slot(), about, &asked(stated)).is_err());
}

#[test]
fn a_kept_statement_holds_at_any_age_for_the_birth_and_the_key_it_was_kept_with() {
    let (signer, statements) = published();
    let slot = signer.slot();
    for Published { stated, birth_key, signed, .. } in &statements {
        let about = AskedDatabase { database: stated.database, birth_key };
        let late = Asked { now: Timestamp(stated.observed_at.0 + 60 * 86_400_000_000), ..asked(stated) };
        assert!(verify_end_stated_by_pool(signed, "cell", "pool", &slot, about, &late).is_err());
        let kept = |bytes: &[u8], about: AskedDatabase<'_>| verify_kept_end_statement(bytes, "cell", "pool", &slot, about);
        assert_eq!(kept(signed, about).unwrap().stated_then, *stated);
        assert!(kept(signed, AskedDatabase { database: Uuid::from_u128(77), ..about }).is_err(), "another database");
        assert!(kept(signed, AskedDatabase { birth_key: b"another birth", ..about }).is_err(), "another birth of the id");
        for at in 0..signed.len() {
            let mut changed = signed.clone();
            changed[at] ^= 1;
            assert!(kept(&changed, about).is_err(), "byte {at} is not covered");
        }
    }
}
