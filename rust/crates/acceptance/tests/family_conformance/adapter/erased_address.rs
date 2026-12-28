//! What a page with event positions gives of a put whose image is erased.
use super::{Adapter, Decision, Result, now, typed, wire};
use rtdb_conformance::{Change, vectors::{Fixture, HERE, row, table_unit}};
use rtdb_client_api::{changes::ChangeAction, interest::{ChangeProjection, Selection}, submit::{EraseUnits, Mutation}};

fn applied(decision: Decision) -> Result<u64> {
    rtdb_conformance::applied_position(&decision)
        .ok_or_else(|| format!("expected an applied batch, got {decision:?}").into())
}

impl Adapter {
    pub(super) async fn erased_address(&mut self) -> Result<()> {
        let fixture = Fixture { epoch: now() };
        let def = fixture.def("erased_address");
        let subject = table_unit("erased_address_subject");
        let mut erased = row(HERE, 1, "closed unit");
        erased.units.insert(subject.clone());
        let selection = Selection {
            table: def.table.clone(), partition_in: [HERE.to_vec()].into(), partition_prefixes: Default::default(), filter: None,
            projection: ChangeProjection::Full,
        };
        let defined = applied(self.submit_batch(&fixture.batch(1, vec![Mutation::Define(def.clone())])).await?)?;
        let put = applied(self.submit_batch(&fixture.batch(2, vec![Mutation::Put { table: def.table.clone(), row: erased }])).await?)?;
        let erase = Mutation::Erase(EraseUnits { units: [subject].into(), permit: [1; 32], requested_at: None });
        applied(self.submit_batch(&fixture.batch(3, vec![erase])).await?)?;

        let target = wire::interest::Target::Selection(typed::selection_to_wire(&selection));
        let observed = self.feed(defined, put, target, true).await?;
        let address = Change { matched: None, place: Vec::new(), id: Vec::new(), before: Vec::new(), action: ChangeAction::ErasedAddress };
        assert_eq!(observed.events, [(put, address)]);
        Ok(())
    }
}
