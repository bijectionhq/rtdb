//! The Data RPC for one authenticated tenancy page.

use bytes::Bytes;
use rtdb_adapter_api::{
    evidence::{certificate, tenancy::tenancy_entry},
    typed::tenancy::{TenancyQuery, encode_tenancy_cursor},
};
use rtdb_history::certificate::{CutEvidence, Invalid};

use super::*;

impl DataService {
    pub(super) async fn read_tenancy(
        &self, request: Request<proto::ReadTenancyRequest>,
    ) -> Result<Response<proto::TenancyPage>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let size = body.encoded_len();
        require_read_request_budget(size)?;
        let _charged = charge(admitted.memory(), size, 2)?;
        let query = TenancyQuery::try_from(&body)?;
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Tenancy read refused",
        );
        let name = match &self.0.routes {
            DataRoutes::Pool(pool) => {
                let heads = pool.heads.bind(Arc::clone(admitted.principal()), None);
                run(&admitted, heads.tenancy_database_name(DatabaseId(query.database)), RefusalEffect::NotApplied)
                    .await?.map_err(refused)?
            }
            DataRoutes::Catalog => self.0.catalog.serving_database(query.database)
                .ok_or_else(|| forbidden_status("The requested database is not available to the reader"))?.name().to_owned(),
        };
        let (call, _held) = match self.at_writer(&admitted, &name, None).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.read_tenancy(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        crate::protocol::database::admit(call.database_id(), &query.database).map_err(refused)?;
        let read = run(&admitted, call.read_tenancy(&query), RefusalEffect::NotApplied).await?.map_err(refused)?;
        let version = read.version.0;
        let certificate = match &read.evidence {
            CutEvidence::Certified(cut) => certificate::encode(cut),
            CutEvidence::SingleLog { frame, tenancy } => certificate::encode_single_log(version, frame, tenancy.as_ref()),
            CutEvidence::Embedded => Err(Invalid::SingleLog.anomaly()),
        }.map_err(pre)?;
        let reply = proto::TenancyPage {
            version, family_id: Bytes::copy_from_slice(&read.family.0),
            spans: read.spans.iter().map(tenancy_entry).collect(),
            certificate: Some(certificate), next: read.next.map(|next| encode_tenancy_cursor(version, next)),
        };
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(reply))
    }
}
