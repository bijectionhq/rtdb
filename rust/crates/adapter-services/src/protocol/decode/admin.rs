//! Parse-don't-validate decoders for the lifecycle orders of `rtdb.admin.v1`.

use prost::Message;
use bytes::Bytes;
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_cell_registers::{
    name::DatabaseName,
    records::{Db, ScopeRef},
};
use rtdb_storage_encoding::coord::{TerminalCut, Version};
use rtdb_wire::{
    admin::v1 as admin,
    told::{cut::{Named, NamedForm, named_of}, field::{Refused, present}},
};
use tonic::Status;

use super::cell::DecodedResume;
use crate::protocol::fields::{require, reserved_uuid, retry_key};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admin_step;

/// A branch of a whole database under a name, at a version that its caller chose.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDatabaseFork {
    pub parent: Db,
    pub at: Version,
    pub child: Db,
    pub name: DatabaseName,
    pub retry_key: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDatabaseSuspend {
    pub writer_epoch: Option<u64>,
    pub database: Db,
    pub retry_key: Bytes,
}

/// A restore of a database that serves, to a version of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDatabaseRestore {
    pub database: Db,
    pub target: TerminalCut,
    /// The head that the caller judged. Without one every later commit is undone.
    pub expected_head: Option<TerminalCut>,
    pub retry_key: Bytes,
}

impl TryFrom<admin::ForkDatabaseRequest> for DecodedDatabaseFork {
    type Error = Status;

    fn try_from(request: admin::ForkDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        let parent = reserved_uuid(&request.parent_database_id)?;
        let child = reserved_uuid(&request.database_id)?;
        require(admin_step::makes_another(parent.0.as_u128(), child.0.as_u128()), "A fork requires a distinct child")?;
        let at = present("at", request.at).map_err(field_refused)?;
        Ok(Self { parent, at: Version(at), child, name: name(&request.name)?, retry_key: request.retry_key.into() })
    }
}

impl TryFrom<admin::SuspendDatabaseRequest> for DecodedDatabaseSuspend {
    type Error = Status;

    fn try_from(request: admin::SuspendDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        if request.writer_epoch == Some(0) { return Err(invalid_request_status("A writer epoch must be positive")); }
        Ok(Self { database: reserved_uuid(&request.database_id)?, retry_key: request.retry_key.into(), writer_epoch: request.writer_epoch })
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

impl TryFrom<admin::RestoreDatabaseRequest> for DecodedDatabaseRestore {
    type Error = Status;

    fn try_from(request: admin::RestoreDatabaseRequest) -> Result<Self, Status> {
        retry_key(&request.retry_key)?;
        let database = reserved_uuid(&request.database_id)?;
        Ok(Self {
            database,
            target: cut("to", request.to.as_ref(), database)?,
            expected_head: request.expected_head.as_ref().map(|head| cut("expected_head", Some(head), database)).transpose()?,
            retry_key: request.retry_key.into(),
        })
    }
}

/// The suspension that an order stands on, as SuspendDatabase answered it.
struct NamedSuspension {
    scope: ScopeRef,
    retry_key: Vec<u8>,
}

impl NamedSuspension {
    fn of(wire: Option<&admin::Suspension>) -> Result<Self, Status> {
        let wire = present("suspension", wire).map_err(field_refused)?;
        let scope = suspension_scope(&wire.token)?;
        retry_key(&wire.retry_key)?;
        cut("suspension.fence", wire.fence.as_ref(), scope.database_id)?;
        Ok(Self { scope, retry_key: wire.retry_key.clone() })
    }
}

fn name(name: &str) -> Result<DatabaseName, Status> {
    DatabaseName::parse(name).map_err(|error| invalid_request_status(error.to_string()))
}

/// The scope that a token names, in the bytes that SuspendDatabase told and no others.
pub(crate) fn suspension_scope(token: &[u8]) -> Result<ScopeRef, Status> {
    let wire = crate::protocol::proto::ScopeRef::decode(token).map_err(|_| invalid_request_status("Invalid suspension token"))?;
    require(wire.encode_to_vec() == token, "Invalid suspension token")?;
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
        let reference = crate::protocol::proto::ScopeRef { database_id: DATABASE.to_vec().into(), writer_epoch: 3 };
        admin::Suspension {
            freeze: None, token: reference.encode_to_vec(),
            retry_key: vec![1; 16],
            fence: Some(at(DATABASE, Some(12))),
        }
    }

    fn restore() -> admin::RestoreDatabaseRequest {
        admin::RestoreDatabaseRequest {
            retry_key: vec![2; 16],
            database_id: DATABASE.to_vec(),
            to: Some(at(DATABASE, Some(4))),
            expected_head: Some(at(DATABASE, Some(12))),
        }
    }

    #[test]
    fn a_restore_names_its_target_and_can_name_the_head_that_was_judged() {
        let decoded = DecodedDatabaseRestore::try_from(restore()).unwrap();
        assert_eq!(decoded.database, Db(uuid::Uuid::from_bytes(DATABASE)));
        assert_eq!(decoded.target, TerminalCut { position: 4, time_micros: Some(9) });
        assert_eq!(decoded.expected_head, Some(TerminalCut { position: 12, time_micros: Some(9) }));
        let unjudged = admin::RestoreDatabaseRequest { expected_head: None, ..restore() };
        assert_eq!(DecodedDatabaseRestore::try_from(unjudged).unwrap().expected_head, None);
        for incomplete in [
            admin::RestoreDatabaseRequest { database_id: vec![], ..restore() },
            admin::RestoreDatabaseRequest { database_id: vec![0; 16], ..restore() },
            admin::RestoreDatabaseRequest { to: Some(at([8; 16], Some(4))), ..restore() },
            admin::RestoreDatabaseRequest { to: Some(at(DATABASE, None)), ..restore() },
            admin::RestoreDatabaseRequest { to: None, ..restore() },
            admin::RestoreDatabaseRequest { expected_head: Some(at([8; 16], Some(12))), ..restore() },
            admin::RestoreDatabaseRequest { retry_key: vec![2; 15], ..restore() },
        ] {
            assert!(DecodedDatabaseRestore::try_from(incomplete).is_err());
        }
    }

    #[test]
    fn a_suspension_requires_the_canonical_token_and_takes_the_epoch_0() {
        let mut token = suspension().token;
        assert_eq!(suspension_scope(&token).unwrap().writer_epoch, 3);
        token.extend_from_slice(&[0x78, 1]);
        assert!(suspension_scope(&token).is_err());
        let mut token = crate::protocol::proto::ScopeRef { database_id: DATABASE.to_vec().into(), writer_epoch: 0 }.encode_to_vec();
        assert_eq!(suspension_scope(&token).unwrap(), ScopeRef { database_id: Db(uuid::Uuid::from_bytes(DATABASE)), writer_epoch: 0 });
        token.extend_from_slice(&[0x10, 0]);
        assert!(suspension_scope(&token).is_err(), "no token states the epoch 0");
        assert!(suspension_scope(&[]).is_err());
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
