use prost::{Message, bytes::Bytes};
use rtdb_adapter_api::{peer::observation::v1::HeadsRequest, v1::tables::HeadQuery};

#[test]
fn cell_heads_uses_the_data_contract_and_preserves_wire_bytes() {
    let request = HeadsRequest {
        databases: vec![HeadQuery {
            database_id: Bytes::from_static(&[7; 16]),
            incarnation_name: None,
        }],
        writer_epoch: Some(42),
        challenge: None,
    };
    let encoded = [
        0x0a, 18, 0x0a, 16, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 0x10, 42,
    ];

    assert_eq!(request.encode_to_vec(), encoded);
    assert_eq!(HeadsRequest::decode(encoded.as_slice()).unwrap(), request);
}

#[test]
fn query_work_plan_receipt_round_trips_over_protobuf_wire_bytes() {
    use rtdb_adapter_api::{
        v1::tables::{QueryWork, query_work},
        typed::work::{plan_receipt_from_wire, plan_receipt_to_wire},
    };
    use rtdb_typed_model::planning::{
        PhysicalStrategy, PlanDomain, PlanReceipt, RejectedCandidate, RejectionReason, SelectionBasis,
    };

    let receipt = PlanReceipt::with_rejected(
        PlanDomain::Scan,
        PhysicalStrategy::PartitionScan,
        SelectionBasis::DeterministicFallback,
        [RejectedCandidate::new(
            PhysicalStrategy::GroupIndexOnly,
            RejectionReason::MissingIndex,
        )],
    );
    let wire = QueryWork {
        access: query_work::AccessPath::PartitionSeek as i32,
        executor: query_work::Executor::TypedPages as i32,
        exact: true,
        plan: Some(plan_receipt_to_wire(&receipt)),
        ..Default::default()
    };
    let encoded = wire.encode_to_vec();
    let decoded = QueryWork::decode(encoded.as_slice()).unwrap();
    assert_eq!(decoded, wire);
    assert_eq!(plan_receipt_from_wire(decoded.plan.as_ref().unwrap()).unwrap(), receipt);
}
