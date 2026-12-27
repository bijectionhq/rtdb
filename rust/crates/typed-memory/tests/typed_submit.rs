use rtdb_typed_memory::memory::MemoryDatabase;
use rtdb_typed::{
    model::{TableDef, TableName},
    submit::{Evidence, Mutation, Submit},
};
use rtdb_value::{
    coord::{DatabaseId, LogId},
    scope::DecisionScope,
    timestamp::Timestamp,
};

#[test]
fn embedded_replays_a_typed_submit_receipt_at_its_original_cut() {
    let id = DatabaseId([1; 16]);
    let mut database = MemoryDatabase::create(id.0, [7; 32]);
    let request = Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(id).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(),
        guards: Vec::new(),
        alternative: None,
        within: None,
        ops: vec![Mutation::Define(TableDef {
            table: TableName::new("app", "records").unwrap(),
            columns: Vec::new(),
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
            rewind_exempt: false,
        })],
    };
    let scope = DecisionScope::unrestricted();
    let first = database.submit(&request, [9; 32], &scope, Timestamp(1)).unwrap();
    assert!(matches!(first, Evidence::Applied { .. }));
    let committed = database.cut();
    assert_eq!(committed.system_time, Timestamp(1));

    let retry = database.submit(&request, [9; 32], &scope, Timestamp(2)).unwrap();
    assert_eq!(retry, first);
    assert_eq!(database.cut(), committed);
}
