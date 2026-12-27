//! Authenticated current layouts and exact pending firings at a deadline root.

use crate::protocol::ingress_step::WriterRead;
use super::*;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_adapter_api::typed::changes::keyed::{lost_history_to_wire, member_start_to_wire, member_wake, wakeup_firing, wakeup_lane_lookup_to_wire};

use rtdb_typed::changes::LostHistory;

/// The pending wake that a lookup asks about.
enum Lookup {
    Lane(rtdb_typed::submit::wakeup_lane::WakeupFiring),
    /// A wake of an interest without a key, whose host asks where it can start to read, or of a whole enrollment, whose host
    /// asks what is lost.
    Member(rtdb_typed::submit::wakeup_lane::MemberWake),
}

impl DataService {
    pub(super) async fn lookup_wakeup_layout(
        &self, request: Request<proto::LookupReactionLayoutRequest>,
    ) -> Result<Response<proto::LookupReactionLayoutReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        let id = rtdb_typed::submit::wakeup_lane::wakeup_id(&body.id)
            .ok_or_else(|| rtdb_adapter_api::status::invalid_request_status("The layout lookup requires a nonzero wakeup UUID"))?;
        self.unary_writer_read(
            WriterRead::LookupReactionLayout, request, |body| (&body.database, body.writer_epoch, &body.database_id), "Wakeup layout lookup refused",
            move |call, body, admitted| async move {
                let refused = |why| refusal(Verb::LookupReactionLayout, why, "Wakeup layout lookup refused");
                run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
                let read = run(&admitted, call.lookup_wakeup_layout(id), RefusalEffect::NotApplied).await?.map_err(pre)?;
                run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
                let release = read_release(&admitted, &call).await?;
                Ok(UnaryAnswer::cleared(Cleared::unerasable(proto::LookupReactionLayoutReply {
                    cut: Some(rtdb_adapter_api::typed::epochs::cut_to_wire(read.cut)),
                    layout_generation: Some(read.layout.generation.0),
                    lane_count: Some(read.layout.count.get()),
                    witness: read.witness.into(),
                }, NoErasable::WakeupLayout), release))
            },
            |mut client, request| async move { client.lookup_wakeup_layout(request).await },
        ).await
    }

    pub(super) async fn lookup_wakeup_lane(
        &self, request: Request<proto::LookupReactionLaneRequest>,
    ) -> Result<Response<proto::LookupReactionLaneReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Read(2))?;
        let body = &request.body;
        crate::protocol::decode::data::database(&body.database_id)?;
        let lookup = match member_wake(body)? {
            Some(wake) => Lookup::Member(wake),
            None => Lookup::Lane(wakeup_firing(body)?),
        };
        self.unary_writer_read(
            WriterRead::LookupReactionLane, request, |body| (&body.database, body.writer_epoch, &body.database_id), "Wakeup lane lookup refused",
            move |call, body, admitted| async move {
                let refused = |why| refusal(Verb::LookupReactionLane, why, "Wakeup lane lookup refused");
                run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
                let reply = match lookup {
                    Lookup::Lane(firing) => {
                        let lane = run(&admitted, call.wakeup_lane_for_firing(firing), RefusalEffect::NotApplied).await?.map_err(pre)?;
                        wakeup_lane_lookup_to_wire(&lane)
                    }
                    Lookup::Member(wake) => {
                        let start = run(&admitted, call.member_start(wake), RefusalEffect::NotApplied).await?;
                        member_start_to_wire(start.map_err(|error| match LostHistory::of_anomaly(&error) {
                            Some(lost) => refused(Reason::HistoryLost(lost_history_to_wire(lost))),
                            None => pre(error),
                        })?)
                    }
                };
                run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await?.map_err(refused)?;
                let release = read_release(&admitted, &call).await?;
                Ok(UnaryAnswer::cleared(Cleared::unerasable(reply, NoErasable::WakeupLane), release))
            },
            |mut client, request| async move { client.lookup_wakeup_lane(request).await },
        ).await
    }
}
