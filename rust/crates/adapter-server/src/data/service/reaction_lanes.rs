//! Authenticated current layouts and exact pending firings at a deadline root.

use super::*;
use rtdb_adapter_api::typed::changes::keyed::{reaction_firing, reaction_lane_lookup_to_wire};

impl DataService {
    pub(super) async fn lookup_reaction_layout(
        &self, request: Request<proto::LookupReactionLayoutRequest>,
    ) -> Result<Response<proto::LookupReactionLayoutReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let _charged = charge(admitted.memory(), bytes, 2)?;
        let database = rtdb_adapter_protocol::decode::data::database(&body.database_id)?;
        let id = rtdb_typed::submit::reaction::reaction_id(&body.id)
            .ok_or_else(|| rtdb_adapter_api::status::invalid_request_status("The layout lookup requires a nonzero reaction UUID"))?;
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay_to_peer(peer).await?;
                return relayed_read_reply(run(&admitted, client.lookup_reaction_layout(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Reaction layout lookup refused",
        );
        rtdb_adapter_protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        let read = run(&admitted, call.lookup_reaction_layout(id), RefusalEffect::NotApplied).await?.map_err(pre)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(proto::LookupReactionLayoutReply {
            cut: Some(proto::Cut {
                database_id: read.cut.basis.database_id().to_vec().into(),
                position: read.cut.basis.position(),
                time_micros: (read.cut.basis.position() > 0).then_some(read.cut.system_time.0),
            }),
            layout_generation: Some(read.layout.generation.0),
            lane_count: Some(read.layout.count.get()),
            witness: read.witness.into(),
        }))
    }

    pub(super) async fn lookup_reaction_lane(
        &self, request: Request<proto::LookupReactionLaneRequest>,
    ) -> Result<Response<proto::LookupReactionLaneReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        require_read_request_budget(bytes)?;
        let _charged = charge(admitted.memory(), bytes, 2)?;
        let database = rtdb_adapter_protocol::decode::data::database(&body.database_id)?;
        let firing = reaction_firing(&body)?;
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay_to_peer(peer).await?;
                return relayed_read_reply(run(&admitted, client.lookup_reaction_lane(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Reaction lane lookup refused",
        );
        rtdb_adapter_protocol::database::admit(call.database_id(), &database.0).map_err(refused)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        let lookup = run(&admitted, call.reaction_lane_for_firing(firing), RefusalEffect::NotApplied).await?.map_err(pre)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(reaction_lane_lookup_to_wire(&lookup)))
    }
}
