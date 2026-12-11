use prost::{Message, bytes::Bytes};
use rtdb_adapter_api::{cell::v1::HeadsRequest, data::v1::HeadQuery};

#[test]
fn cell_heads_uses_the_data_contract_and_preserves_wire_bytes() {
    let request = HeadsRequest {
        databases: vec![HeadQuery {
            database_id: Bytes::from_static(&[7; 16]),
            incarnation_name: None,
        }],
        writer_epoch: Some(42),
    };
    let encoded = [
        0x0a, 18, 0x0a, 16, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 0x10, 42,
    ];

    assert_eq!(request.encode_to_vec(), encoded);
    assert_eq!(HeadsRequest::decode(encoded.as_slice()).unwrap(), request);
}
