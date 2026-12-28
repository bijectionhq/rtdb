use rtdb_grpc::status;

use rtdb_cell_registers::records::Db;
use rtdb_domain::tenant::PrincipalIdentity;
use tonic::Status;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseAdminAction<'a> {
    Status { database: Db },
    Create {
        name: &'a str,
    },
    Delete {
        name: &'a str,
    },
    /// A branch of `parent` under `name`.
    Fork {
        parent: Db,
        name: &'a str,
    },
    /// Undoes commits of `database`.
    Restore {
        database: Db,
    },
    Suspend {
        database: Db,
    },
    Resume {
        database: Db,
    },
}

/// Database administration authorization supplied by the host that serves `rtdb.admin.v1.Admin`.
pub trait DatabaseAdminAuthority: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        actor: &PrincipalIdentity,
        action: DatabaseAdminAction<'_>,
    ) -> rtdb_value::error::Result<()>;
}

pub fn database_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
    super::maintenance::named_database(bytes)
        .ok_or_else(|| status::incorrect("A nonzero database id UUID is required"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_id_is_a_non_nil_uuid() {
        assert_eq!(database_id(&[3; 16]).unwrap(), [3; 16]);
        assert!(database_id(&[0; 16]).is_err());
        assert!(database_id(&[3; 15]).is_err());
        assert!(database_id(&[3; 17]).is_err());
        for at in 0..16 {
            let mut id = [0; 16];
            id[at] = 1;
            assert_eq!(database_id(&id).unwrap(), id);
        }
    }
}
