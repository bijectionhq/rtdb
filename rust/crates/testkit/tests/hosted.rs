use std::num::NonZeroU16;
use rtdb_client::{
    admin::CreateDatabase,
    api::{
        CommitProver, Database, DatabaseId, Decision, LogId, Mutation, ReadRequest, RetryIdentity, Submit, Verify,
        model::{ColumnDef, ColumnType, PrimaryKey, TableDef, TableName, Value},
        submit::{PutRow, Term},
    },
};

#[test]
fn hosted_cut_survives_a_keeper_restart_and_a_client_partition() {
    rtdb_testkit::run(59, NonZeroU16::new(2).unwrap(), async |cell| {
        let [first, second] = cell.endpoints() else { panic!("expected two endpoints") };
        let order = CreateDatabase { database: DatabaseId([7; 16]), name: "ledger".into(), statement: [9; 32] };
        let database = first.create(&order).await?;
        let table = TableName::new("app", "ledger").expect("table name");
        let write = Submit {
            database_id: LogId::of(order.database).bytes(),
            retry_key: RetryIdentity::perpetual_digest([3; 32])?,
            guards: vec![], within: None, blinding: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
                    indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
                        key: PrimaryKey { prefix: b"one".to_vec(), suffix: vec![1] }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
                        columns: [("text".into(), Term::Value(Value::Utf8("entry".into())))].into(),
                    },
                },
            ],
        };
        let Decision::Applied(_) = database.submit(&write).await.expect("initial write") else {
            panic!("initial write was not applied")
        };
        let read = ReadRequest { verify: Verify::Certified, ..Default::default() };
        let at = database.read(&read).await?.cut;
        let version = at.basis.version();
        let proof = database.commit_proof(version).await?;
        cell.stop_keeper(0)?;
        first.disconnect();
        let other = second.database(order.database, &order.name);
        assert_eq!(other.read(&read).await?.cut, at);
        cell.restart_keeper(0)?;
        assert!(first.heal());
        assert_eq!(database.verify_commit(version, &proof)?.cut(), at);
        assert_eq!(database.read(&read).await?.cut, at);
        let missing = cell.keeper_count();
        assert!(cell.stop_keeper(missing).is_err());
        assert!(cell.lose_keeper_disk(missing).is_err());
        assert!(cell.slow_keeper(missing, std::time::Duration::from_secs(1)).is_err());
        Ok(())
    }).unwrap();
}

#[test]
fn hosted_database_contract() {
    rtdb_testkit::run(94, NonZeroU16::MIN, async |cell| {
        let [endpoint] = cell.endpoints() else { panic!("expected one endpoint") };
        let database = endpoint.create(&CreateDatabase {
            database: DatabaseId([8; 16]), name: "contract".into(), statement: [9; 32],
        }).await?;
        rtdb_conformance::check_database(&database).await.unwrap();
        Ok(())
    }).unwrap();
}
