//! Install a source page and its position under the session's delivery guard.
use rtdb_client_api::{Database, Decision, require_log};
use rtdb_domain::scope::{DecisionScope, ScopeFilter};
use rtdb_storage_encoding::hash::Digest;
use rtdb_value::error::Anomaly;

use super::{EmbeddedDatabase, LocalSubmitError, undelivered};
use crate::{Decided, Standalone, replica::{self, InstallError, Page, Position, stored}};

fn storage(error: std::io::Error) -> InstallError { InstallError::Submit(undelivered(LocalSubmitError::Storage(error))) }

impl Standalone {
    /// How far this replica is. `None` for a database that never installed a page.
    pub async fn position(&self) -> Result<Option<Position>, InstallError> {
        let position = stored(&self.snapshot().map_err(storage)?).await;
        let _delivery = self.guard_cut().map_err(storage)?;
        position.map(replica::position_of)
    }

    /// Writes the rows of a page and the position behind it in one decision.
    ///
    /// The position moves exactly if the page is applied ([`Decided::applied`]). A page that the judge refuses moves nothing.
    pub async fn install_page(&mut self, page: Page, principal: Digest) -> Result<Decided, InstallError> {
        replica::admit_rows(&page.rows).map_err(undelivered).map_err(InstallError::Submit)?;
        let stored = stored(&self.snapshot().map_err(storage)?).await;
        let admitted = {
            let _delivery = self.guard_cut().map_err(storage)?;
            page.admit(stored?)?
        };
        let rows = admitted.into_submission();
        self.decide(&rows, principal, &DecisionScope::unrestricted()).map_err(undelivered).map_err(InstallError::Submit)
    }
}

impl EmbeddedDatabase {
    fn require_replica_owner(&self) -> Result<(), InstallError> {
        if *self.scope() != ScopeFilter::Database {
            return Err(InstallError::Read(Anomaly::from_code(
                rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "Replication requires the whole database",
            )));
        }
        Ok(())
    }

    pub fn position(&self) -> Result<Option<Position>, InstallError> {
        self.require_replica_owner()?;
        self.held(|db| crate::run_inline(db.position()).map_err(std::io::Error::other)).map_err(storage)?
    }

    pub fn install_page(&self, page: Page) -> Result<Decision, InstallError> {
        self.require_replica_owner()?;
        require_log(self.id(), &page.rows).map_err(InstallError::Submit)?;
        self.turn(|db| {
            db.resume().map_err(storage)?;
            let decided = crate::run_inline(db.install_page(page, self.principal()))
                .map_err(|why| storage(std::io::Error::other(why)))??;
            Decision::of(decided.outcome).map_err(InstallError::Submit)
        })
    }
}
