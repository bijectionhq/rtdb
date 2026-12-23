//! The release of a read page. A page leaves only through [`DataService::release_page`], which takes its custody grant and
//! what the call [`Announced`], and mints the caller's current authority itself.

use super::*;

/// What a call announces before its first answer leaves: the cutoff of its pages and, on a routed call, the keeper witness
/// by which the next hop judges them.
/// Only [`DataService::announce_page`] and [`DataService::announce_refusal`] make one, so a routed page has a witness.
pub(super) struct Announced {
    cutoff: Option<DeliveryCutoff>,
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
}

/// `cutoff`, no later than each window that `authority` leaves.
pub(in crate::data) fn authority_cutoff(
    authority: &AnswerRelease, cutoff: Option<DeliveryCutoff>, monotonic: &Arc<dyn Monotonic>, wall: &Arc<dyn WallClock>,
) -> Result<Option<DeliveryCutoff>, Status> {
    authority.windows().iter().try_fold(cutoff, |cutoff, window| {
        if !window.applies_to(monotonic) {
            return Err(relay_read_deadline());
        }
        let authority = DeliveryCutoff::from_sample(
            window.sampled, window.clock, window.allowance, Arc::clone(monotonic), wall,
        ).ok_or_else(|| unavailable_status("The Read authority window cannot bound the answer", RefusalEffect::NotApplied))?;
        Ok(Some(cutoff.map_or_else(|| authority.clone(), |cutoff| cutoff.earlier(&authority))))
    })
}

impl DataService {
    /// Announces the pages of `call`, the first of which leaves under `grant`: no later than its custody, one answer window
    /// on a routed call, and the caller's current Read authority.
    pub(super) async fn announce_page(&self, admitted: &Admitted, call: &ReadCall, grant: &AdapterReadGrant) -> Result<Announced, Status> {
        let custody = grant.transport().transport_deadline();
        let cutoff = if admitted.routed_delivery() {
            routed_answer_cutoff(custody, true, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
        } else {
            custody
        };
        let authority = read_release(admitted, call).await?;
        self.announce(admitted, call, authority_cutoff(&authority, cutoff, &self.0.monotonic, &self.0.wall)?).await
    }

    /// Announces a refusal, which carries no answer: one answer window on a routed call.
    pub(super) async fn announce_refusal(&self, admitted: &Admitted, call: &ReadCall) -> Result<Announced, Status> {
        let cutoff = admitted.routed_delivery().then(|| DeliveryCutoff::answer_window(
            Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall),
        ));
        self.announce(admitted, call, cutoff).await
    }

    async fn announce(&self, admitted: &Admitted, call: &ReadCall, cutoff: Option<DeliveryCutoff>) -> Result<Announced, Status> {
        let witness = if admitted.routed_delivery() {
            let cutoff = cutoff.as_ref().ok_or_else(relay_read_deadline)?;
            Some(origin_witness(call.database().serving(), cutoff).await?)
        } else {
            None
        };
        Ok(Announced { cutoff, witness })
    }

    /// Refuses an answer of `call` once its database is no longer served to the caller here.
    pub(super) async fn check_serving(&self, admitted: &Admitted, call: &ReadCall) -> Result<(), Status> {
        self.check_replica_delivery(admitted, call.database()).await?;
        self.check_read(admitted, call.database())
    }

    /// Hands one page to the connection's answer egress under its custody `grant`, the caller's Read authority of this
    /// moment and the `announced` cutoff.
    pub(super) async fn release_page(
        &self, admitted: &Admitted, call: &ReadCall, egress: &StreamEgress, grant: AdapterReadGrant, announced: &Announced,
    ) -> Result<(), Status> {
        self.check_replica_delivery(admitted, call.database()).await?;
        let authority = read_release(admitted, call).await?;
        self.check_read(admitted, call.database())?;
        handoff(egress, grant.into_transport(), authority, announced.cutoff.clone())
    }
}
