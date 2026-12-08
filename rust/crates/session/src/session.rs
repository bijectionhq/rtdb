//! Concrete, frontend-neutral, passive `Session` owned by one frontend task (Pass N §3.1, §4).
//!
//! Owns `SessionSettings`, `TxnState = Idle | Reading | Writing | Failed`, `ReadFloor`,
//! and SQL-level `PREPARE`s in logical types. `close(self)` consumes the session and reports
//! its teardown result — no closed state exists.

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_auth::Principal;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use rtdb_value::logical::LogicalType;

use crate::portable::{PortableSettings, PreparedSqlEntry, ReadFloor, SessionImage};
use crate::txn::{SessionSettings, TxnCharacteristics, TxnState};

const IMAGE_REQUIRES_IDLE: Code = Code::new(
    "rtdb.session/image-requires-idle",
    Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed),
);

/// Passive, single-owner client session holding neutral settings, transaction phase,
/// monotonic read floor, and SQL-level `PREPARE`s.
pub struct Session {
    principal: Arc<Principal>,
    database_id: [u8; 16],
    settings: SessionSettings,
    txn: TxnState,
    read_floor: ReadFloor,
    prepared: BTreeMap<String, PreparedSqlEntry>,
}

impl Session {
    pub fn open(
        principal: Arc<Principal>,
        database_id: [u8; 16],
        settings: SessionSettings,
    ) -> Self {
        Self {
            principal,
            database_id,
            settings,
            txn: TxnState::Idle,
            read_floor: ReadFloor::default(),
            prepared: BTreeMap::new(),
        }
    }

    pub fn principal(&self) -> &Arc<Principal> {
        &self.principal
    }

    pub fn database_id(&self) -> [u8; 16] {
        self.database_id
    }

    pub fn settings(&self) -> &SessionSettings {
        &self.settings
    }

    pub fn settings_mut(&mut self) -> &mut SessionSettings {
        &mut self.settings
    }

    pub fn txn(&self) -> &TxnState {
        &self.txn
    }

    pub fn read_floor(&self) -> &ReadFloor {
        &self.read_floor
    }

    pub fn read_floor_mut(&mut self) -> &mut ReadFloor {
        &mut self.read_floor
    }

    pub fn begin(&mut self, characteristics: TxnCharacteristics) -> Result<()> {
        match characteristics {
            TxnCharacteristics::ReadOnly => self.txn.begin(Some(true), None, &self.settings),
            TxnCharacteristics::ReadWrite { key } => self.txn.begin(Some(false), key, &self.settings),
        }
    }

    pub fn set_transaction(&mut self, characteristics: TxnCharacteristics) -> Result<()> {
        self.txn.set_transaction_characteristics(characteristics)
    }

    pub fn rollback(&mut self) -> Result<()> {
        let _ = self.txn.finish();
        Ok(())
    }

    pub fn fail_transaction(&mut self, reason: impl Into<String>) {
        self.txn.fail(reason);
    }

    pub fn register_sql_prepare(
        &mut self,
        name: String,
        source: String,
        parameters: Vec<LogicalType>,
    ) {
        self.prepared.insert(
            name.clone(),
            PreparedSqlEntry {
                name,
                source,
                parameters,
            },
        );
    }

    pub fn deallocate_sql_prepare(&mut self, name: &str) -> bool {
        self.prepared.remove(name).is_some()
    }

    pub fn deallocate_all_sql_prepares(&mut self) {
        self.prepared.clear();
    }

    pub fn sql_prepare(&self, name: &str) -> Option<&PreparedSqlEntry> {
        self.prepared.get(name)
    }

    /// Captures a portable [`SessionImage`] from an idle session.
    /// Refused if a transaction is open (handoffs never carry an open transaction or retry key).
    pub fn image(&self) -> Result<SessionImage> {
        if !matches!(self.txn, TxnState::Idle) {
            return Err(Anomaly::from_code(
                IMAGE_REQUIRES_IDLE,
                "A session image can only be captured when the session is idle",
            ));
        }
        Ok(SessionImage {
            settings: PortableSettings {
                database: self.settings.database.clone(),
                timezone: self.settings.timezone.clone(),
                search_path: self.settings.search_path.clone(),
                default_read_only: self.settings.default_read_only,
                statement_timeout_micros: self
                    .settings
                    .statement_timeout
                    .map(|d| d.as_micros().min(u64::MAX as u128) as u64),
                pinned_clock: self.settings.pinned_clock,
                application_name: self.settings.application_name.clone(),
                user_gucs: self.settings.user_gucs.clone(),
            },
            read_floor: self.read_floor.clone(),
            prepared: self.prepared.values().cloned().collect(),
        })
    }

    /// Restores a portable [`SessionImage`] into an idle session.
    pub fn restore(&mut self, image: SessionImage) -> Result<()> {
        if !matches!(self.txn, TxnState::Idle) {
            return Err(Anomaly::from_code(
                IMAGE_REQUIRES_IDLE,
                "A session image can only be restored into an idle session",
            ));
        }
        let statement_timeout = image.settings.statement_timeout();
        self.settings = SessionSettings {
            database: image.settings.database,
            timezone: image.settings.timezone,
            search_path: image.settings.search_path,
            default_read_only: image.settings.default_read_only,
            statement_timeout,
            pinned_clock: image.settings.pinned_clock,
            application_name: image.settings.application_name,
            user_gucs: image.settings.user_gucs,
        };
        self.read_floor.merge(&image.read_floor);
        self.prepared.clear();
        for entry in image.prepared {
            self.prepared.insert(entry.name.clone(), entry);
        }
        Ok(())
    }

    /// Consumes the session and performs teardown, reporting any teardown failure.
    /// There is no closed state: after `close(self)`, the session cannot be used again.
    pub fn close(mut self) -> Result<()> {
        if !matches!(self.txn, TxnState::Idle) {
            let _ = self.txn.finish();
        }
        self.prepared.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_auth::{AccessPolicy, AccountIdentity, UserName};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_trust::rights::RightSet;
    use rtdb_value::coord::Cut as Basis;

    fn test_principal() -> Arc<Principal> {
        let memory = MemoryBudget::new(1 << 20);
        Principal::configured(
            AccountIdentity::Local(UserName::new("alice").unwrap()),
            AccessPolicy::new(RightSet::NONE, BTreeMap::new()),
            &memory,
        )
        .unwrap()
    }

    #[test]
    fn session_image_requires_idle_restores_floor_and_close_consumes_session() {
        let db = [4u8; 16];
        let mut session = Session::open(test_principal(), db, SessionSettings::new("app", None));
        session.read_floor_mut().advance(db, Basis::new(db, 12));
        session.register_sql_prepare("p1".into(), "SELECT 1".into(), vec![]);

        let image = session.image().unwrap();
        assert_eq!(image.read_floor.basis_for(&db).unwrap().position(), 12);
        assert_eq!(image.prepared.len(), 1);

        session.begin(TxnCharacteristics::read_write(None)).unwrap();
        assert!(session.image().is_err());

        let mut restored = Session::open(test_principal(), db, SessionSettings::new("app", None));
        restored.restore(image).unwrap();
        assert_eq!(restored.read_floor().basis_for(&db).unwrap().position(), 12);
        assert!(restored.sql_prepare("p1").is_some());

        // close(self) consumes both sessions cleanly.
        session.close().unwrap();
        restored.close().unwrap();
    }
}
