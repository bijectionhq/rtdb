//! What the standing of a database admits of the calls to its writer.

use rtdb_cell_registers::standing::Standing;
use rtdb_domain::placement::DbRef;
use rtdb_register_schema::register::ScopeRef;
use rtdb_register_schema::register::Db;
use rtdb_storage_encoding::coord::{SuspensionFence, WriterEpoch};
use rtdb_tx_contract::writer_admission::WriterAdmission;
use rtdb_value::error::Result;

/// The judgements of a [`Standing`] that need the grant of a writer.
pub trait StandingAdmission {
    /// What this live standing admits of a writer epoch's calls: a suspending or suspended database admits no commit
    /// but an erase, and refuses every other call with its suspension's scope and fence. An ended standing admits
    /// nothing; its head's `End` answers first.
    fn writer_admission(&self) -> WriterAdmission;

    /// An adapter reader's scope check over this standing: the database must be unquarantined, `writer_epoch` the
    /// head's unretired `current_epoch`, and the database unsuspended.
    fn require_reader_scope(&self, db: &DbRef, current_epoch: WriterEpoch, writer_epoch: u64) -> Result<()>;
}

impl StandingAdmission for Standing {
    fn writer_admission(&self) -> WriterAdmission {
        let closing = self.closing().map(|(identity, cut)| {
            let scope = ScopeRef { database_id: Db(identity.database_id), writer_epoch: identity.writer_epoch };
            (scope, cut.fence())
        });
        step::admission(self.retired_through(), closing)
    }

    fn require_reader_scope(&self, db: &DbRef, current_epoch: WriterEpoch, writer_epoch: u64) -> Result<()> {
        self.require_unquarantined(Db(db.db))?;
        self.require_not_resuming()?;
        self.writer_admission().require_scope(db, current_epoch.0, writer_epoch)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::standing::{EvidenceDigest, ParkedCut, Quarantine, Service, StandingEvent, SuspensionId, SuspensionParty};
    use rtdb_domain::placement::{PoolId, Scope};
    use rtdb_register_schema::register::{Cell, Pool};
    use rtdb_storage_encoding::coord::{Lsn, Version};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn a_suspension_admits_reads_only_as_suspended_with_its_scope_and_fence_and_a_quarantine_refuses_readers() {
        let id = || SuspensionId {
            database_id: Uuid::from_u128(1), writer_epoch: 5, retry_key: b"suspend-1".to_vec(), began_by: SuspensionParty::caller("owner"),
        };
        let cut = || ParkedCut { head_position: 9, head_version: 5, time_micros: Some(1_000), frame_digest: Some([7; 32]) }
            .suspended_at(Version(109));
        let db = Scope {
            cell: "cell".to_owned().try_into().unwrap(),
            pool: PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        }.db(Uuid::from_u128(1));
        let suspended = Standing::default()
            .step(StandingEvent::BeginSuspend { identity: id(), cut: cut() })
            .and_then(|suspending| suspending.step(StandingEvent::CompleteSuspend {
                identity: id(), cut: cut(), fence_sealed: Some(EvidenceDigest::stored([5; 32])),
            }))
            .unwrap();
        let WriterAdmission::Suspended { scope, fence, .. } = suspended.writer_admission() else {
            panic!("a suspended standing admits only as suspended");
        };
        assert_eq!(scope.writer_epoch, id().writer_epoch);
        assert_eq!(fence.map(|fence| (fence.at, fence.version)), Some((Lsn(9), Version(109))));
        let refused = suspended.require_reader_scope(&db, WriterEpoch(7), 7).unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
        let told = id().refusal(&cut(), &Pool::new("pool"), &Cell::new("cell"));
        assert_eq!(refused.suspension_fence(), told.suspension_fence(), "the registers and the writer refuse it alike");
        assert!(Standing::default().require_reader_scope(&db, WriterEpoch(7), 7).is_ok());
        let quarantined = Standing::Live {
            service: Service::default(),
            quarantine: Some(Quarantine { evidence_digest: [1; 32], verified_through: None }),
            retired_move: None, unbound: false,
        };
        let refused = quarantined.require_reader_scope(&db, WriterEpoch(7), 7).unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    }
}
