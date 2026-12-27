//! Admission and keeper evidence for a page of a read.

use super::*;

pub(super) struct Announced {
    witness: Option<RelayWitness>,
}

impl Announced {
    /// Puts the witness of a routed call on its response metadata.
    pub(super) fn attach(&self, metadata: &mut MetadataMap) -> Result<(), Status> {
        match &self.witness {
            Some(witness) => set_relay_witness(metadata, witness),
            None => Ok(()),
        }
    }

    /// The upper bound of the keeper round that a routed call announced.
    pub(super) fn ceiling_us(&self) -> Option<i64> {
        self.witness.as_ref().map(|witness| witness.ceiling_us)
    }

    /// The lower bound of the same round.
    pub(super) fn floor_us(&self) -> Option<i64> {
        self.witness.as_ref().map(|witness| witness.floor_us)
    }
}

impl DataService {
    pub(super) async fn announce(&self, admitted: &Admitted, call: &ReadCall) -> Result<Announced, Status> {
        let witness = if admitted.routed_delivery() {
            Some(origin_witness(call.database().serving()).await?)
        } else {
            None
        };
        Ok(Announced { witness })
    }

    /// Refuses an answer of `call` once its database is no longer served to the caller here.
    pub(super) async fn check_serving(&self, admitted: &Admitted, call: &ReadCall) -> Result<(), Status> {
        self.check_replica_delivery(admitted, call.database()).await?;
        self.check_read(admitted, call.database())
    }

    pub(super) async fn check_page(
        &self, admitted: &Admitted, call: &ReadCall, view: &dyn AdapterReadDelivery,
    ) -> Result<(), Status> {
        run(admitted, view.grant(admitted.cancellation()), RefusalEffect::NotApplied).await?.map_err(pre)?;
        self.check_replica_delivery(admitted, call.database()).await?;
        run(admitted, call.check_read_access(), RefusalEffect::NotApplied).await?
            .map_err(|reason| status_from_refusal(settled_refusal(reason), "The caller cannot read this page"))?;
        self.check_read(admitted, call.database())
    }
}
