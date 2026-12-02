use rtdb_format::{envelope::{SourceBody, SourceMessage}, log::proto};

#[test]
fn borrowed_transaction_classification_preserves_source_oneof() {
    for (message, transaction) in [
        (SourceMessage::Protobuf(SourceBody::Tx(proto::Tx { tx_ops: Some(vec![42; 4096].into()), ..Default::default() })), true),
        (SourceMessage::Protobuf(SourceBody::FlushBlock(proto::FlushBlock { expected_block_idx: Some(0) })), false),
        (SourceMessage::Protobuf(SourceBody::TriesAdded(proto::TriesAdded::default())), false),
        (SourceMessage::Protobuf(SourceBody::AttachDatabase(proto::AttachDatabase::default())), false),
        (SourceMessage::Protobuf(SourceBody::DetachDatabase(proto::DetachDatabase::default())), false),
        (SourceMessage::Protobuf(SourceBody::ArtefactsAdded(proto::ArtefactsAdded::default())), false),
        (SourceMessage::Protobuf(SourceBody::ArtefactsRemoved(proto::ArtefactsRemoved::default())), false),
        (SourceMessage::Protobuf(SourceBody::ServingTransact(vec![9; 128].into())), true),
    ] {
        assert_eq!(SourceMessage::is_transaction_encoded(&message.encode().unwrap()).unwrap(), transaction);
    }
    assert!(!SourceMessage::is_transaction_encoded(&[3]).unwrap());
    assert!(!SourceMessage::is_transaction_encoded(&[3, 0x32, 0, 0x0a, 0]).unwrap());
    assert!(SourceMessage::is_transaction_encoded(&[3, 0x0a, 0, 0x32, 0]).unwrap());
    assert!(SourceMessage::is_transaction_encoded(&[3, 0x32, 0, 0x53, 0x08, 1, 0x54]).unwrap());
}

#[test]
fn retired_source_headers_are_rejected_before_classification_or_decode() {
    for bytes in [[2, 0, 0, 0], [0xff, 0xff, 0xff, 0xff]] {
        assert!(SourceMessage::is_transaction_encoded(&bytes).is_err());
        assert!(SourceMessage::decode_wire(&bytes).is_err());
        assert!(SourceMessage::decode_wire_bytes(bytes.to_vec().into()).is_err());
    }
}

#[test]
fn malformed_outer_envelopes_cannot_select_a_log_clock() {
    for bytes in [&[][..], &[0], &[3, 0], &[3, 0x32, 10, 0], &[3, 0x30, 0], &[3, 0x3b, 0x44], &[3, 0x3b], &[3, 0x3f], &[3, 0x80], &[3, 0x32, 0, 0x43, 0x08, 1, 0x4c], &[3, 0x32, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2]] {
        assert!(SourceMessage::is_transaction_encoded(bytes).is_err(), "{bytes:?}");
    }
}

#[test]
fn generated_source_decoding_rejects_an_incomplete_field_after_a_known_body() {
    use rtdb_format::{PROTOBUF_LOG_HEADER, RTDB_EXTENSION_LOG_HEADER};

    for (original, header) in [
        (
            SourceMessage::Protobuf(SourceBody::FlushBlock(proto::FlushBlock {
                expected_block_idx: Some(0),
            })),
            PROTOBUF_LOG_HEADER,
        ),
        (
            SourceMessage::Protobuf(SourceBody::ServingTransact(vec![9; 8].into())),
            RTDB_EXTENSION_LOG_HEADER,
        ),
    ] {
        let mut stored = original.encode().unwrap();
        assert_eq!(stored[0], header);
        stored.extend([0xa0, 0x06, 1]);
        assert_eq!(
            SourceMessage::decode_wire(&stored).unwrap(),
            Some(original.clone())
        );
        assert_eq!(
            SourceMessage::decode_wire_bytes(stored.clone().into()).unwrap(),
            Some(original)
        );
        stored.extend([0xa2, 0x06, 2, 1]);
        assert!(SourceMessage::decode_wire(&stored).is_err());
        assert!(SourceMessage::decode_wire_bytes(stored.into()).is_err());
    }
}

#[test]
fn arrow_byte_path_source_decode_keeps_owned_protobuf_bytes() {
    use prost::{Message, bytes::Bytes};

    let wire = proto::Tx { tx_ops: Some(Bytes::from_static(b"\0\xffipc")), user_metadata: Some(Bytes::from_static(b"user")), ..Default::default() };
    let mut expected = vec![3];
    proto::SourceLogMessage { message: Some(SourceBody::Tx(wire.clone())) }.encode(&mut expected).unwrap();
    let frame = Bytes::from(SourceMessage::Protobuf(SourceBody::Tx(wire)).encode().unwrap());
    assert_eq!(frame, expected);
    let Some(SourceMessage::Protobuf(SourceBody::Tx(decoded))) = SourceMessage::decode_bytes(frame.clone()).unwrap() else { panic!("expected protobuf transaction") };
    let offset = frame.windows(5).position(|window| window == b"\0\xffipc").unwrap();
    assert_eq!(decoded.tx_ops.unwrap().as_ptr(), frame[offset..].as_ptr());
}

#[test]
fn owned_ipc_fields_round_trip_existing_protobuf_bytes() {
    use prost::Message;

    let source = [3, 0x32, 7, 0x0a, 2, 0xff, 0, 0x2a, 1, 9];
    let decoded = SourceMessage::decode(&source).unwrap().unwrap();
    assert_eq!(decoded.encode().unwrap(), source);
    let SourceMessage::Protobuf(SourceBody::Tx(tx)) = decoded else { panic!("expected an ordinary transaction"); };
    assert_eq!(tx.tx_ops.unwrap().as_ref(), &[0xff, 0]);
    assert_eq!(tx.user_metadata.unwrap().as_ref(), &[9]);

    let replica = [0x2a, 14, 0x0a, 8, b'p', b'u', b'b', b'l', b'i', b'c', b'/', b't', 0x12, 2, 0xff, 0];
    let decoded = proto::ResolvedTx::decode(replica.as_slice()).unwrap();
    assert_eq!(decoded.table_data["public/t"].as_ref(), &[0xff, 0]);
    assert_eq!(decoded.encode_to_vec(), replica);
}
