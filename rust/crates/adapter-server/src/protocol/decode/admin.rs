//! Parse-don't-validate decoders for the lifecycle orders of `rtdb.admin.v1`.

use bytes::Bytes;
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_cell_records::{
    name::DatabaseName,
    records::{Db, RestoreBasis, RestoreStatement, ScopeRef},
};
use rtdb_value::coord::{TerminalCut, Version};
use rtdb_wire::{
    admin::v1 as admin,
    told::{cut::{Named, NamedForm, named_of}, field::{Refused, present}},
};
use tonic::Status;

use super::cell::{DecodedRestore, DecodedResume, DecodedSuspend};
use super::cell_step::scope_writer_epoch_valid;
use crate::protocol::{fields::{require, reserved_uuid, retry_key}, proto};

/// A branch of a whole database under a name, at a version that its caller chose.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDatabaseFork {
    pub parent: Db,
    pub at: Version,
    pub child: Db,
    pub name: DatabaseName,
    pub retry_key: Bytes,
}

impl TryFrom<admin::ForkDatabaseRequest> for DecodedDatabaseFork {
    type Error = Status;

    fn try_from(request: admin::ForkDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        let parent = reserved_uuid(&request.parent_database_id)?;
        let child = reserved_uuid(&request.database_id)?;
        require(parent != child, "A fork requires a distinct child")?;
        let at = present("at", request.at).map_err(field_refused)?;
        Ok(Self { parent, at: Version(at), child, name: name(&request.name)?, retry_key: request.retry_key.into() })
    }
}

impl TryFrom<admin::SuspendDatabaseRequest> for DecodedSuspend {
    type Error = Status;

    fn try_from(request: admin::SuspendDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        Ok(Self { scope: scope(request.scope.as_ref())?, retry_key: request.retry_key.into() })
    }
}

impl TryFrom<admin::ResumeDatabaseRequest> for DecodedResume {
    type Error = Status;

    fn try_from(request: admin::ResumeDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        let suspension = NamedSuspension::of(request.suspension.as_ref())?;
        let expected = cut("expected_head", request.expected_head.as_ref(), suspension.scope.database_id)?;
        Ok(Self {
            scope: suspension.scope, retry_key: request.retry_key.into(), suspension_retry_key: suspension.retry_key.into(), expected,
        })
    }
}

impl TryFrom<admin::RestoreDatabaseRequest> for DecodedRestore {
    type Error = Status;

    fn try_from(request: admin::RestoreDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        let NamedSuspension { scope, retry_key: suspended_by, fence } = NamedSuspension::of(request.suspension.as_ref())?;
        let target = cut("to", request.to.as_ref(), scope.database_id)?;
        let holds = present("holds", request.holds.as_ref()).map_err(field_refused)?;
        let restored = reserved_uuid(&holds.restored_database_id)?;
        let basis = match present("holds.decision", holds.decision.as_ref()).map_err(field_refused)? {
            admin::restore_holds::Decision::NoneStands(_) => {
                RestoreBasis::NoneStands { writer_epoch: scope.writer_epoch, retry_key: suspended_by, fence }
            }
        };
        Ok(Self {
            custody_edep: None,
            scope,
            target,
            keep_name: request.keep_undone_as.as_deref().map(name).transpose()?,
            retry_key: request.retry_key.into(),
            statement: RestoreStatement { restored, basis },
            mode: Some(proto::LifecycleMode::Order),
        })
    }
}

/// The suspension that an order stands on, as SuspendDatabase answered it.
struct NamedSuspension {
    scope: ScopeRef,
    retry_key: Vec<u8>,
    fence: TerminalCut,
}

impl NamedSuspension {
    fn of(wire: Option<&admin::Suspension>) -> Result<Self, Status> {
        let wire = present("suspension", wire).map_err(field_refused)?;
        let scope = scope(wire.scope.as_ref().and_then(|placed| placed.r#ref.as_ref()))?;
        retry_key(&wire.retry_key)?;
        let fence = cut("suspension.fence", wire.fence.as_ref(), scope.database_id)?;
        Ok(Self { scope, retry_key: wire.retry_key.clone(), fence })
    }
}

fn name(name: &str) -> Result<DatabaseName, Status> {
    DatabaseName::parse(name).map_err(|error| invalid_request_status(error.to_string()))
}

fn scope(wire: Option<&admin::ScopeRef>) -> Result<ScopeRef, Status> {
    let wire = present("scope", wire).map_err(field_refused)?;
    require(scope_writer_epoch_valid(wire.writer_epoch), "A scope requires an installed writer epoch")?;
    Ok(ScopeRef { database_id: reserved_uuid(&wire.database_id)?, writer_epoch: wire.writer_epoch })
}

/// The cut that an order names in `field`, which is one of `database`.
fn cut(field: &'static str, wire: Option<&admin::Cut>, database: Db) -> Result<TerminalCut, Status> {
    let refused = |refused: Refused| invalid_request_status(format!("{field}: {refused}"));
    let wire = present(field, wire).map_err(field_refused)?;
    let form = NamedForm { database: &wire.database_id, position: wire.position, time_micros: wire.time_micros };
    let Named { position, time_micros, .. } = named_of(form, *database.0.as_bytes()).map_err(refused)?;
    Ok(TerminalCut { position, time_micros })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DATABASE: [u8; 16] = [7; 16];

    fn at(database: [u8; 16], position: Option<u64>) -> admin::Cut {
        admin::Cut { database_id: database.to_vec(), position, time_micros: Some(9) }
    }

    fn suspension() -> admin::Suspension {
        let reference = admin::ScopeRef { database_id: DATABASE.to_vec(), writer_epoch: 3 };
        admin::Suspension {
            scope: Some(admin::ServingScope { r#ref: Some(reference), pool: "p".into(), cell: "c".into() }),
            retry_key: vec![1; 16],
            fence: Some(at(DATABASE, Some(12))),
        }
    }

    fn restore() -> admin::RestoreDatabaseRequest {
        admin::RestoreDatabaseRequest {
            retry_key: vec![2; 16],
            suspension: Some(suspension()),
            to: Some(at(DATABASE, Some(4))),
            keep_undone_as: None,
            holds: Some(admin::RestoreHolds {
                restored_database_id: DATABASE.to_vec(),
                decision: Some(admin::restore_holds::Decision::NoneStands(admin::restore_holds::NoneStands {})),
            }),
        }
    }

    #[test]
    fn a_restore_stands_on_the_whole_suspension_it_names() {
        let decoded = DecodedRestore::try_from(restore()).unwrap();
        assert_eq!(decoded.scope, ScopeRef { database_id: Db(uuid::Uuid::from_bytes(DATABASE)), writer_epoch: 3 });
        assert_eq!(decoded.target, TerminalCut { position: 4, time_micros: Some(9) });
        assert_eq!(decoded.statement.basis, RestoreBasis::NoneStands {
            writer_epoch: 3, retry_key: vec![1; 16], fence: TerminalCut { position: 12, time_micros: Some(9) },
        });
        for undecided in [
            admin::RestoreDatabaseRequest { holds: None, ..restore() },
            admin::RestoreDatabaseRequest {
                holds: Some(admin::RestoreHolds { restored_database_id: DATABASE.to_vec(), decision: None }), ..restore()
            },
            admin::RestoreDatabaseRequest { suspension: None, ..restore() },
            admin::RestoreDatabaseRequest { suspension: Some(admin::Suspension { fence: None, ..suspension() }), ..restore() },
            admin::RestoreDatabaseRequest { to: Some(at([8; 16], Some(4))), ..restore() },
            admin::RestoreDatabaseRequest { to: Some(at(DATABASE, None)), ..restore() },
            admin::RestoreDatabaseRequest { retry_key: vec![2; 15], ..restore() },
            admin::RestoreDatabaseRequest { keep_undone_as: Some(String::new()), ..restore() },
        ] {
            assert!(DecodedRestore::try_from(undecided).is_err());
        }
    }

    #[test]
    fn a_resume_names_the_head_it_goes_on_from() {
        let request = admin::ResumeDatabaseRequest {
            retry_key: vec![2; 16], suspension: Some(suspension()), expected_head: Some(at(DATABASE, Some(13))),
        };
        let decoded = DecodedResume::try_from(request.clone()).unwrap();
        assert_eq!((decoded.suspension_retry_key.as_ref(), decoded.expected.position), ([1; 16].as_slice(), 13));
        assert!(DecodedResume::try_from(admin::ResumeDatabaseRequest { expected_head: None, ..request }).is_err());
    }

    #[test]
    fn a_fork_names_its_version_and_another_id() {
        let request = admin::ForkDatabaseRequest {
            retry_key: vec![2; 16], parent_database_id: DATABASE.to_vec(), at: Some(0), name: "branch".into(), database_id: vec![8; 16],
        };
        assert_eq!(DecodedDatabaseFork::try_from(request.clone()).unwrap().at, Version(0));
        assert!(DecodedDatabaseFork::try_from(admin::ForkDatabaseRequest { at: None, ..request.clone() }).is_err());
        assert!(DecodedDatabaseFork::try_from(admin::ForkDatabaseRequest { database_id: DATABASE.to_vec(), ..request.clone() }).is_err());
        assert!(DecodedDatabaseFork::try_from(admin::ForkDatabaseRequest { name: String::new(), ..request }).is_err());
    }
}
