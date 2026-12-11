use bytes::Bytes;
use rtdb_value::coord::DatabaseId;

use crate::protocol::proto::refusal::{Gone, GoneCause, Reason, Rescope};

pub(crate) fn to_wire(database: DatabaseId) -> Bytes {
    Bytes::copy_from_slice(&database.0)
}

/// Admits a request for the database named by the bound route.
/// A request for another database is refused as rebound and rescoped to the bound database.
pub(crate) fn admit(bound: DatabaseId, requested: &[u8]) -> Result<(), Reason> {
    if requested == bound.0 {
        return Ok(());
    }
    Err(rebound(bound))
}

pub(crate) fn rebound(bound: DatabaseId) -> Reason {
    Reason::Gone(Gone {
        current_scope: None,
        cause: GoneCause::Rebound.into(),
        rescope: Some(Rescope {
            database_id: Some(to_wire(bound)),
            surviving_prefix: None, certificate: None,
        }),
    })
}

/// `Gone` with no rescope: the database ended and nothing names where it went.
pub fn gone(cause: GoneCause) -> Reason {
    Reason::Gone(Gone {
        current_scope: None,
        cause: cause.into(),
        rescope: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_for_a_database_after_its_name_is_rebound_is_gone_with_the_new_database() {
        let rebound = DatabaseId([2; 16]);
        assert_eq!(admit(rebound, &[2; 16]), Ok(()));
        assert_eq!(
            admit(rebound, &[1; 16]),
            Err(Reason::Gone(Gone {
                current_scope: None,
                cause: GoneCause::Rebound.into(),
                rescope: Some(Rescope {
                    database_id: Some(Bytes::from_static(&[2; 16])),
                    surviving_prefix: None, certificate: None,
                }),
            }))
        );
    }
}
