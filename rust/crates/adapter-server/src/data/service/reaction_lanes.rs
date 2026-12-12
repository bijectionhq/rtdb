//! An exact pending firing and its current lane guard, read at the same deadline root.

use super::*;
use rtdb_adapter_api::typed::changes::keyed::{lane_guard_to_wire, reaction_firing};

impl DataService {
    pub(super) async fn lookup_reaction_lane(
        &self, request: Request<proto::LookupReactionLaneRequest>,
    ) -> Result<Response<proto::LookupReactionLaneReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let _charged = charge(admitted.memory(), bytes, 2)?;
        let database = crate::data::decode::database(&body.database_id)?;
        let firing = reaction_firing(&body)?;
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.lookup_reaction_lane(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Reaction lane lookup refused",
        );
        crate::protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        let guard = run(&admitted, call.reaction_lane_for_firing(firing), RefusalEffect::NotApplied).await?.map_err(pre)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(proto::LookupReactionLaneReply { guard: Some(lane_guard_to_wire(guard)) }))
    }
}
