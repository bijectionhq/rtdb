use super::*;

#[test]
fn a_frozen_placed_effect_is_refused_before_replay() {
    let wire = proto::TransactionRecord {
        effects: vec![proto::Effect { kind: Some(proto::effect::Kind::Anchor(Default::default())) }],
        ..Default::default()
    };
    let refused = TransactionRecord::decode(
        &wire.encode_to_vec(),
    ).err().unwrap();
    assert_eq!(refused.code, rtdb_format_keys::errors::RECORD_EXTENSION_UNSUPPORTED);
}

#[test]
fn retired_anchor_and_hold_receipt_namespaces_are_refused_without_placed_effects() {
    for namespace in [crate::anchors::anchor_namespace()] {
        let wire = proto::TransactionRecord {
            receipt_namespace: Some(namespace.to_vec()),
            ..Default::default()
        };
        let refusal = TransactionRecord::decode(
            &wire.encode_to_vec(),
        ).err().unwrap();
        assert_eq!(refusal.code, rtdb_format_keys::errors::RECORD_EXTENSION_UNSUPPORTED);
    }
}
