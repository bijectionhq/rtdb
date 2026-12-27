use std::num::NonZeroU16;
use rtdb_client::{
    admin::CreateDatabase,
    api::{CommitProver, Database, DatabaseId, ReadRequest, Verify},
};

#[test]
fn hosted_cut_survives_a_keeper_restart_and_a_client_partition() {
    rtdb_testkit::run(59, NonZeroU16::new(2).unwrap(), async |cell| {
        let [first, second] = cell.endpoints() else { panic!("expected two endpoints") };
        let order = CreateDatabase { database: DatabaseId([7; 16]), name: "ledger".into(), statement: [9; 32] };
        let database = first.create(&order).await?;
        let read = ReadRequest { verify: Verify::Certified, ..Default::default() };
        let at = database.read(&read).await?.cut;
        let version = at.basis.version();
        let proof = database.commit_proof(version).await?;
        assert!(cell.stop_keeper(0)?);
        first.disconnect();
        let other = second.database(order.database, &order.name);
        assert_eq!(other.read(&read).await?.cut, at);
        cell.restart_keeper(0)?;
        assert!(first.heal());
        assert_eq!(database.verify_commit(version, &proof)?.cut(), at);
        assert_eq!(database.read(&read).await?.cut, at);
        assert!(cell.stop_keeper(cell.keeper_count()).is_err());
        Ok(())
    }).unwrap();
}
