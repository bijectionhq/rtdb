use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use prost::Message;
use rtdb_adapter_api::{
    data::v1::{PurgeReceipt, RaisedFloor, RestorableFloors, RetainedFloor},
    evidence::{floors, purge},
};
use rtdb_trust::capability::PoolSigner;
use serde_json::Value;

fn decode(value: &Value) -> Vec<u8> {
    URL_SAFE_NO_PAD.decode(value.as_str().unwrap()).unwrap()
}

fn receipt<T: Default + Message>(vector: &Value) -> (T, Bytes, [u8; 32]) {
    let wire = decode(&vector["unsigned_proto_base64url"]);
    let unsigned = T::decode(wire.as_slice()).unwrap();
    let seal = Bytes::from(decode(&vector["cose_sign1_base64url"]));
    let digest = decode(&vector["digest_base64url"]).try_into().unwrap();
    (unsigned, seal, digest)
}

#[test]
fn floor_and_purge_receipts_match_the_published_vectors() {
    let vectors: Value =
        serde_json::from_str(include_str!("../testdata/receipts-v1.json")).unwrap();
    let cell = vectors["cell"].as_str().unwrap();
    let pool = vectors["pool"].as_str().unwrap();
    let activation = vectors["activation"].as_u64().unwrap();
    let seed = decode(&vectors["test_signer_seed_base64url"])
        .try_into()
        .unwrap();
    let signer = PoolSigner::new(activation, &seed);
    let slot = signer.slot();
    assert_eq!(
        slot.key().spki(),
        decode(&vectors["signer_spki_base64url"]).as_slice()
    );
    let database = decode(&vectors["raise_database_id_base64url"]);
    let expected_scope = (activation, cell, pool);
    let vectors = &vectors["receipts"];

    let (mut restorable, seal, digest) = receipt::<RestorableFloors>(&vectors["restorable_floors"]);
    floors::seal(&mut restorable, cell, pool, &signer).unwrap();
    assert_eq!(restorable.seal, seal);
    let verified = floors::verify(&restorable, &slot).unwrap();
    assert_eq!(verified.floors, digest);
    assert_eq!(
        (
            verified.activation,
            verified.cell.as_str(),
            verified.pool.as_str()
        ),
        expected_scope
    );

    let (mut raised, seal, digest) = receipt::<RaisedFloor>(&vectors["raised_floor"]);
    floors::seal_raise(&mut raised, &database, cell, pool, &signer).unwrap();
    assert_eq!(raised.seal, seal);
    let verified = floors::verify_raise(&raised, &database, &slot).unwrap();
    assert_eq!(verified.raised, digest);
    assert_eq!(
        (
            verified.activation,
            verified.cell.as_str(),
            verified.pool.as_str()
        ),
        expected_scope
    );

    let (mut retained, seal, digest) = receipt::<RetainedFloor>(&vectors["retained_floor"]);
    floors::seal_retained(&mut retained, cell, pool, &signer).unwrap();
    assert_eq!(retained.seal, seal);
    let verified = floors::verify_retained(&retained, &slot).unwrap();
    assert_eq!(verified.retained, digest);
    assert_eq!(
        (
            verified.activation,
            verified.cell.as_str(),
            verified.pool.as_str()
        ),
        expected_scope
    );

    for name in ["purge_receipt", "purge_receipt_kept_total"] {
        let (mut purge_receipt, seal, digest) = receipt::<PurgeReceipt>(&vectors[name]);
        purge::seal(&mut purge_receipt, cell, pool, &signer).unwrap();
        assert_eq!(purge_receipt.seal, seal, "{name}");
        assert!(purge::verify(&purge_receipt, &slot).is_err(), "{name} states no erasure assurance");
        let verified = purge::verify_accepting(&purge_receipt, &slot, purge::AcceptedAssurance::Any).unwrap();
        assert_eq!(verified.receipt, digest, "{name}");
        assert_eq!(
            (
                verified.activation,
                verified.cell.as_str(),
                verified.pool.as_str()
            ),
            expected_scope
        );
    }
}
