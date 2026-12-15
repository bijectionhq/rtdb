
mod support;

use {rtdb_value::coord::SpaceId, rtdb_keys::names::KeyName};
use rtdb_effects::deterministic::{CallFault, CallRule, FaultPlan, Occurrence, ProcessIdentity, Seed, TraceOutcome};
use rtdb_keys::KeyService;
use rtdb_host::providers::Providers;
use rtdb_value::error::Anomaly;
use support::CellMedia;

const REFUSED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/key-service-refused", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

fn refuse_first_key_create(process: &str) -> FaultPlan {
    FaultPlan::empty().with_call_rule(CallRule {
        process: Some(ProcessIdentity::new(process)),
        domain: "key-service".to_owned(),
        operation: Some("create".to_owned()),
        detail: None,
        occurrence: Occurrence::At(0),
        fault: CallFault::Refuse(Anomaly::from_code(REFUSED, "refused by the plan")),
    })
}

#[test]
fn a_planned_key_service_fault_fires_on_the_named_process_only_and_is_traced() {
    let cell = CellMedia::new(Seed(7), refuse_first_key_create("node-1")).unwrap();
    let generation = KeyName { space: SpaceId([5; 32]), generation: 1 };
    cell.block_on(async {
        let Providers::Node(one) = cell.providers(ProcessIdentity::new("node-1"), "pool-a").await.unwrap() else { panic!("expected node") };
        let Providers::Node(two) = cell.providers(ProcessIdentity::new("node-2"), "pool-a").await.unwrap() else { panic!("expected node") };
        assert_eq!(one.domain.storage.keys.service().create(generation).await.unwrap_err().code, REFUSED);
        two.domain.storage.keys.service().create(generation).await.unwrap();
        one.domain.storage.keys.service().create(generation).await.unwrap();
    });
    let outcomes: Vec<_> = cell.trace().into_iter()
        .filter(|entry| entry.domain == "key-service" && entry.operation == "create")
        .map(|entry| (entry.process.as_str().to_owned(), entry.outcome))
        .collect();
    assert_eq!(outcomes, vec![
        ("node-1".to_owned(), TraceOutcome::Refuse(REFUSED.name.to_owned())),
        ("node-2".to_owned(), TraceOutcome::Proceed),
        ("node-1".to_owned(), TraceOutcome::Proceed),
    ]);
}

#[test]
fn a_register_call_of_a_cell_media_process_is_consulted() {
    let cell = CellMedia::new(Seed(11), FaultPlan::empty()).unwrap();
    cell.block_on(async {
        let Providers::Node(providers) = cell.providers(ProcessIdentity::new("node-1"), "pool-a").await.unwrap() else { panic!("expected node") };
        let store = rtdb_store::register::RegisterStore::new(providers.registers.clone());
        let cell = rtdb_store::register::Cell::new(providers.identity.scope().cell.as_str());
        let root = rtdb_cell_records::grant_roots::GrantRootRegisters::key(&cell).unwrap();
        assert!(store.list_all("rtdb/").await.unwrap().contains(&root));
    });
    assert!(cell.trace().iter().any(|entry| entry.domain == "blob" && entry.operation == "list_page"
        && entry.process.as_str() == "node-1" && entry.outcome == TraceOutcome::Proceed));
}
