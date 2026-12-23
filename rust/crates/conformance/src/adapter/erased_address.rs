//! What a page with event positions gives of a put whose image is erased.
use super::{Adapter, Decision, Result, now, typed, wire};
use crate::{Change, vectors::{Fixture, HERE, row, table_unit}};
use rtdb_typed::{
    changes::ChangeAction,
    interest::{ChangeProjection, Selection},
    submit::{EraseUnits, Mutation},
};

fn applied(decision: Decision) -> Result<u64> {
    match decision {
        Decision::Applied(receipt) => Ok(receipt.position),
        other => Err(format!("expected an applied batch, got {other:?}").into()),
    }
}

impl Adapter {
    pub(super) async fn erased_address(&mut self) -> Result<()> {
        let fixture = Fixture { epoch: now() };
        let def = fixture.def("erased_address");
        let subject = table_unit("erased_address_subject");
        let mut erased = row(HERE, 1, "closed unit");
        erased.units.insert(subject.clone());
        let selection = Selection {
            table: def.table.clone(), places: [HERE.to_vec()].into(), families: Default::default(), filter: None,
            projection: ChangeProjection::Full,
        };
        let defined = applied(self.submit_batch(&fixture.batch(1, vec![Mutation::Define(def.clone())])).await?)?;
        let put = applied(self.submit_batch(&fixture.batch(2, vec![Mutation::Put { table: def.table.clone(), row: erased }])).await?)?;
        let erase = Mutation::Erase(EraseUnits { units: [subject].into(), permit: [1; 32], hold: None, requested_at: None });
        applied(self.submit_batch(&fixture.batch(3, vec![erase])).await?)?;

        let target = wire::interest::Target::Selection(typed::selection_to_wire(&selection));
        let observed = self.feed(defined, put, target, true, None).await?;
        let address = Change { matched: None, place: Vec::new(), id: Vec::new(), before: Vec::new(), action: ChangeAction::ErasedAddress };
        assert_eq!(observed.events, [(put, address)]);
        Ok(())
    }
}
