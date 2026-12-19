//! The designated recovery node's [`ImageHolders`]: it finds the node holding each barrier database's writer seat from
//! the database's route and checked head, and asks that node over the authenticated in-Cell peer
//! channel, to ship the database (`peer::Request::ShipRecoveryImage`, which a node admits only from the designated
//! pool). The holder captures, seals and publishes under its own writer tenure; this node only coordinates.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::Head;
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::{HomeWriter, Membership}};
use rtdb_cell_records::{records::ControlRecords, timing::wall_millis};
use logkeeper_contract::effects::WallClock;
use rtdb_keys::family_head::recovery::cell::DatabaseCut;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, BusyKind, ConflictKind, Kind, Result};

use super::{Answer, Dialer, Request};
use crate::lifecycle::region_recovery::{
    barrier::CellDatabaseLogs,
    shipping::{HeldShipment, ImageHolders},
};

/// Passive Object: one shipment per call, each to the database's current holder.
pub struct PeerImageHolders {
    cell: Cell,
    pool: Pool,
    logs: CellDatabaseLogs,
    records: ControlRecords,
    wall: Arc<dyn WallClock>,
    /// Dials holders with this node's certificate and a timeout of one shipping period, the longest a capture may take.
    dialer: Dialer,
    within: Duration,
}

impl PeerImageHolders {
    pub fn new(
        cell: Cell, pool: Pool, logs: CellDatabaseLogs, records: ControlRecords, wall: Arc<dyn WallClock>,
        dialer: Dialer, within: Duration,
    ) -> Self {
        Self { cell, pool, logs, records, wall, dialer, within }
    }

    async fn holder(&self, db: Db, budget: DispatchBudget) -> Result<HomeWriter> {
        let read = async {
            let Some((pool, log)) = self.logs.routed_pool(db).await? else { return Ok(HomeWriter::Unknown) };
            let head = log.head().await.map_err(rtdb_log::log_error)?;
            rtdb_log::checked_head(&log, &head.value)?;
            let Head::Hot { writer, .. } = head.value else { return Ok(HomeWriter::Unknown) };
            Membership::resolve_home_writer(
                &self.records, &self.cell, &self.pool, &pool, writer, self.wall.as_ref(), budget.deadline(),
            ).await
        };
        budget.run(read).await.unwrap_or(Ok(HomeWriter::Unknown))
    }
}

#[async_trait]
impl ImageHolders for PeerImageHolders {
    async fn ship(&self, shipment: &HeldShipment) -> Result<DatabaseCut> {
        let budget = DispatchBudget::until(tokio::time::Instant::now() + self.within);
        let HomeWriter::Live(holder) = self.holder(Db(shipment.database), budget).await? else {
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

    async fn refresh_park(&self, db: Db, expected_version: u64) -> Result<()> {
        let budget = DispatchBudget::until(tokio::time::Instant::now() + self.within);
        let lookup = async {
            let Some(route) = self.records.read_route(&self.cell, db).await? else { return Ok(Vec::new()) };
            let pool = route.value.pool;
            let Some(view) = Membership::published(&self.records, &pool).await? else { return Ok(Vec::new()) };
            Ok::<_, Anomaly>(view.writer_peers(&self.cell, &pool, &db.to_string(), wall_millis(self.wall.as_ref()), None))
        };
        let candidates = budget.run(lookup).await.transpose()?.unwrap_or_default();
        let request = Request::RefreshParkRecovery { db, expected_version };
        let mut refusal = Anomaly::from_code(
            Kind::Busy(BusyKind::UncertifiedCoverage).code(),
            format!("No live member can refresh the park recovery image for {db}"),
        );
        for candidate in candidates {
            match self.dialer.request_writer_peer(&candidate, &request, budget).await {
                Ok(Answer::Done) => return Ok(()),
                Ok(Answer::Refused(error)) if error.is(&Kind::Conflict(ConflictKind::HeadMoved)) => return Err(error),
                Ok(Answer::Refused(error)) | Err(error) => refusal = error,
                Ok(_) => return Err(Anomaly::from_code(
                    rtdb_cell_records::errors::UNEXPECTED_ANSWER, "The routed node answered another request",
                )),
            }
        }
        Err(refusal)
    }
}
