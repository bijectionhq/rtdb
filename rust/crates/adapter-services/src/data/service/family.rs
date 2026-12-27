//! `rtdb.peer.family.v1.Family`: what one node of a pool asks another about a member of a fork family. Only a node of the
//! same pool calls it. A cell ingress refuses it to its clients.

use super::*;
use rtdb_grpc::{admission::PublicCall, origin::RequestOrigin};
use rtdb_adapter_api::FamilyClient;
use rtdb_wire::family_paths;
use super::member_probe::{ProbeAnswer, incomplete};

/// The peer service over the state of a [`DataService`], whose listener also serves it.
#[derive(Clone)]
pub struct FamilyService(DataService);

impl NamedService for FamilyService {
    const NAME: &'static str = family_paths::SERVICE;
}

impl AdmittedRoutes for FamilyService {
    fn route(path: &str) -> Option<Route> {
        match path {
            family_paths::DESCENDANT_BINDING_PROBE => Some(Route::FamilyMember),
            _ => None,
        }
    }

    fn refusal(path: &str, status: Status) -> Status { DataService::refusal(path, status) }

    fn write_state(path: &str) -> WriteState { DataService::write_state(path) }

    fn stopped(stop: Stop, write: WriteState) -> Status { DataService::stopped(stop, write) }
}

rtdb_adapter_server::http_service!(FamilyService);

impl FamilyService {
    fn dispatch(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        if let Err(status) = rtdb_grpc::router::require_egress(request.extensions()) {
            let refused = Self::refusal(request.uri().path(), status);
            return Box::pin(async move { Ok(refused.into_http()) });
        }
        let service = self.0.clone();
        match request.uri().path() {
            family_paths::DESCENDANT_BINDING_PROBE => unary_route!(service, request, descendant_binding_probe, proto::DescendantBindingProbeRequest, proto::DescendantBindingProbeReply, crate::protocol::decode::data::checked_codec()),
            _ => Box::pin(async move {
                Ok(crate::protocol::status::unsupported_status(family_paths::SERVICE, "Unknown rtdb.peer.family.v1.Family method").into_http())
            }),
        }
    }
}

/// Opens a family client over the peer relay to another node of this pool.
pub(in crate::data::service) async fn family_peer(peer: CellChannel) -> Result<FamilyClient<Channel>, Status> {
    let channel = rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://family-relay"), peer.into_stream()).await
        .map_err(|_| incomplete())?;
    Ok(FamilyClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES))
}

impl DataService {
    /// The family exchanges of this node, for the listener that serves its data.
    pub fn family(&self) -> FamilyService { FamilyService(self.clone()) }

    pub(super) fn member_probes(&self) -> Option<&MemberProbes> {
        call_step::family_service(self.0.member_probes.as_ref().map(|probes| (probes, probes.routing().is_some())))
    }

    /// Only a node of this pool asks, under the delegation that the pool signed.
    pub(in crate::data::service) async fn descendant_binding_probe(
        &self, request: Request<proto::DescendantBindingProbeRequest>,
    ) -> Result<Response<proto::DescendantBindingProbeReply>, Status> {
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let peer = PublicCall::of(&request)?;
        let _charged = charge(peer.memory(), request.get_ref().encoded_len(), 32)?;
        let origin = RequestOrigin { relayed: true, ..Default::default() };
        let answer = peer.cancellation().run_until_cancelled(async {
            let probes = self.member_probes().ok_or_else(incomplete)?;
            probes.read_descendant_probe(request.into_inner(), origin, peer.cancellation()).await
        }).await.ok_or_else(incomplete)??;
        handoff_member(answer, &egress)
    }
}

/// Spends the release under the exact cutoff used for the outgoing witness.
fn handoff_member(answer: ProbeAnswer, egress: &StreamEgress) -> Result<Response<proto::DescendantBindingProbeReply>, Status> {
    let cutoff = answer.delivery.cutoff().ok_or_else(relay_read_deadline)?;
    let witness = answer.delivery.relay_witness(&cutoff)?;
    let mut response = Response::new(answer.reply);
    set_relay_witness(response.metadata_mut(), &witness)?;
    answer.delivery.handoff(egress, Some(cutoff))?;
    Ok(response)
}
