//! A partner Cell's Control end of whole-Cell recovery: it keeps the loss fence, the import and birth records, the
//! inherited founder entry, the signed birth receipt and the replacement's admission, and dials the Cell's designated
//! recovery node for the storage half (`region_recovery::partner`).

use async_trait::async_trait;
use rtdb_identity::NodeIdentity;
use rtdb_keys::family_head::recovery::{CertificateReadRefusal, replaced::SignedDestroyedRegion};
use rtdb_lineage::lineage_secrets::RegionDestruction;
use rtdb_store::register::RegisterStore;

use crate::lifecycle::region_recovery::{
    CommissionedPorts, ControlRecoveryPorts, OperatorRecovery,
    history::{FounderCommission, ImportedHistory},
    installer::{RegionImports, ReleaseOrder},
    partner::{PartnerAnswer, PartnerBirth, PartnerBirthRequest, PartnerCertificate, PartnerCertificateRequest, PartnerNode, PartnerRequest},
};

use super::*;


/// Dials the designated recovery node: the live member of the designated pool, over the authenticated peer channel
/// this Control's certificate opens (`peer::Request::PartnerRecovery`, which a node admits only from its Control).
struct PeerPartnerNode {
    plane: Arc<ControlPlane>,
    pool: Pool,
}

impl PeerPartnerNode {
    async fn ask(&self, request: PartnerRequest) -> Result<PartnerAnswer> {
        let budget = &DispatchBudget::standard(self.plane.dialer.monotonic());
        let DispatchResolution::Live(targets) = self.plane.edge.resolve_dispatch(&self.pool, "region-recovery", budget).await else {
            return Err(node_unavailable());
        };
        // The designated node is the one member of its pool.
        let [target] = targets.as_slice() else {
            return Err(Anomaly::from_code(
                rtdb_keys::errors::KEY_HOME, "The designated recovery pool does not run exactly one live node",
            ));
        };
        let request = peer::Request::PartnerRecovery(request);
        match self.plane.dialer.request_writer_peer(target, &request, budget).await? {
            Answer::PartnerRecovery(answer) => Ok(answer),
            Answer::Refused(error) => Err(error),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::UNEXPECTED_ANSWER, "The recovery node answered another request")),
        }
    }
}

#[async_trait]
impl PartnerNode for PeerPartnerNode {
    async fn read_certificate(
        &self, request: &PartnerCertificateRequest,
    ) -> std::result::Result<PartnerCertificate, CertificateReadRefusal> {
        match self.ask(PartnerRequest::ReadCertificate(request.clone())).await? {
            PartnerAnswer::Certificate(report) => Ok(report),
            PartnerAnswer::CertificateRefused { integrity: true, refusal } => Err(CertificateReadRefusal::Integrity(refusal)),
            PartnerAnswer::CertificateRefused { integrity: false, refusal } => Err(CertificateReadRefusal::Unavailable(refusal)),
            PartnerAnswer::Born(_) | PartnerAnswer::Opened(_) | PartnerAnswer::Destroyed(_) | PartnerAnswer::Spent(_)
            | PartnerAnswer::GivenUp { .. } => Err(CertificateReadRefusal::Unavailable(another_answer())),
        }
    }

    async fn open_writer(&self, replacement: uuid::Uuid, source: rtdb_value::coord::TimedCut, root: [u8; 32], terms: rtdb_history::lineage::BirthTerms) -> Result<rtdb_cell_records::records::ServingScope> {
        match self.ask(PartnerRequest::OpenWriter { replacement, source, root, terms }).await? {
            PartnerAnswer::Opened(scope) => Ok(scope),
            PartnerAnswer::Born(_) | PartnerAnswer::Certificate(_) | PartnerAnswer::CertificateRefused { .. }
            | PartnerAnswer::Destroyed(_) | PartnerAnswer::Spent(_) | PartnerAnswer::GivenUp { .. } => Err(another_answer()),
        }
    }

    async fn arm_import(&self, replacement: uuid::Uuid, attempt: uuid::Uuid, at: i64) -> Result<()> {
        let db = Db(replacement);
        let mut marker = DueMarker::of_db(self.pool.clone(), at.div_euclid(1_000), DueKind::LateBirth, db);
        marker.id = format!("{db}.{}", attempt.simple());
        self.plane.registers.timers().arm_named(&marker, "control", Some(&format!("{attempt}:{at}:import"))).await
    }

    async fn is_spent(&self, replacement: uuid::Uuid) -> Result<bool> {
        match self.ask(PartnerRequest::IsSpent { replacement }).await? {
            PartnerAnswer::Spent(spent) => Ok(spent),
            PartnerAnswer::Born(_) | PartnerAnswer::Certificate(_) | PartnerAnswer::CertificateRefused { .. }
            | PartnerAnswer::Opened(_) | PartnerAnswer::Destroyed(_) | PartnerAnswer::GivenUp { .. } => Err(another_answer()),
        }
    }

    async fn give_up(&self, order: &ReleaseOrder) -> Result<Option<uuid::Uuid>> {
        match self.ask(PartnerRequest::GiveUp(order.clone())).await? {
            PartnerAnswer::GivenUp { names } => Ok(names),
            PartnerAnswer::Born(_) | PartnerAnswer::Certificate(_) | PartnerAnswer::CertificateRefused { .. }
            | PartnerAnswer::Opened(_) | PartnerAnswer::Destroyed(_) | PartnerAnswer::Spent(_) => Err(another_answer()),
        }
    }

    async fn bear(&self, request: &PartnerBirthRequest) -> Result<PartnerBirth> {
        match self.ask(PartnerRequest::Bear(request.clone())).await.map_err(Anomaly::with_prior_use_unknown)? {
            PartnerAnswer::Born(born) => Ok(born),
            PartnerAnswer::Certificate(_) | PartnerAnswer::CertificateRefused { .. } | PartnerAnswer::Opened(_)
            | PartnerAnswer::Destroyed(_) | PartnerAnswer::Spent(_) | PartnerAnswer::GivenUp { .. } =>
                Err(another_answer().with_prior_use_unknown()),
        }
    }

    async fn record_destroyed(&self, database: uuid::Uuid, statement: SignedDestroyedRegion) -> Result<RegionDestruction> {
        match self.ask(PartnerRequest::RecordDestroyed { database, statement }).await.map_err(Anomaly::with_prior_use_unknown)? {
            PartnerAnswer::Destroyed(recorded) => Ok(recorded),
            PartnerAnswer::Born(_) | PartnerAnswer::Certificate(_) | PartnerAnswer::CertificateRefused { .. }
            | PartnerAnswer::Opened(_) | PartnerAnswer::Spent(_) | PartnerAnswer::GivenUp { .. } =>
                Err(another_answer().with_prior_use_unknown()),
        }
    }
}

impl ControlRecoveryPorts {
    /// The commissioned operator recovery of this partner Cell's Control over `plane`, its register `store` and its
    /// Control `identity`, which signs every birth receipt and every inherited founder entry. The inherited founder's
    /// receipt pool is the designated recovery node's pool.
    pub fn commission(
        self, plane: Arc<ControlPlane>, store: RegisterStore, records: ControlRecords, identity: NodeIdentity,
    ) -> Result<OperatorRecovery> {
        let Self { active, region, view, writer, pool } = self;
        let cell = plane.desk.cell().clone();
        let partner: Arc<dyn PartnerNode> = Arc::new(PeerPartnerNode { plane, pool: pool.clone() });
        let founders = FounderCommission { control: identity.clone(), pool };
        let history = ImportedHistory::new(store.clone(), cell.clone(), records, founders, Arc::clone(&partner));
        Ok(OperatorRecovery::commissioned(active, cell.as_str().to_owned(), region, CommissionedPorts {
            view,
            writer,
            partner,
            imports: RegionImports::new(store, cell.as_str().to_owned()),
            history: Arc::new(history),
            signer: identity.signer(),
        }))
    }
}

fn node_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "The designated recovery node is unreachable")
}

fn another_answer() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::UNEXPECTED_ANSWER, "The recovery node answered another request")
}
