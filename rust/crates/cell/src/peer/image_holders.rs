//! The designated recovery node's [`ImageHolders`]: it finds the node holding each barrier database's writer seat from
//! the database's route and `Hot` head ([`HomeRoute::peer_of`]) and asks that node, over the authenticated in-Cell peer
//! channel, to ship the database (`peer::Request::ShipRecoveryImage`, which a node admits only from the designated
//! pool). The holder captures, seals and publishes under its own writer tenure; this node only coordinates.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::HomeWriter};
use rtdb_keys::family_head::recovery::cell::DatabaseCut;
use rtdb_value::{
    coord::DatabaseId,
    error::{Anomaly, ConflictKind, Kind, Result},
};

use super::{Answer, Dialer, Request};
use crate::lifecycle::region_recovery::shipping::{HeldShipment, ImageHolders};
use crate::pool_reads::HomeRoute;

/// Passive Object: one shipment per call, each to the database's current holder.
pub struct PeerImageHolders {
    route: Arc<HomeRoute>,
    /// Dials holders with this node's certificate and a timeout of one shipping period, the longest a capture may take.
    dialer: Dialer,
    within: Duration,
}

impl PeerImageHolders {
    pub fn new(route: Arc<HomeRoute>, dialer: Dialer, within: Duration) -> Self {
        Self { route, dialer, within }
    }
}

#[async_trait]
impl ImageHolders for PeerImageHolders {
    async fn ship(&self, shipment: &HeldShipment) -> Result<DatabaseCut> {
        let budget = DispatchBudget::until(tokio::time::Instant::now() + self.within);
        let HomeWriter::Live(holder) = self.route.peer_of(DatabaseId::from(shipment.database), budget).await? else {
            return Err(Anomaly::from_code(
                Kind::Conflict(ConflictKind::Fenced).code(),
                "No live node holds the barrier database's writer seat; the next barrier retries it",
            ));
        };
        let request = Request::ShipRecoveryImage(shipment.clone());
        match self.dialer.request_writer_peer(&holder, &request, budget).await? {
            Answer::RecoveryImageShipped(cut) => Ok(cut),
            Answer::Refused(error) => Err(error),
            _ => Err(Anomaly::from_code(
                rtdb_cell_records::errors::UNEXPECTED_ANSWER, "The holding node answered another request",
            )),
        }
    }
}
