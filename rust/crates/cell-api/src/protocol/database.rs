use bytes::Bytes;

use crate::protocol::proto::refusal::{Gone, GoneCause, Reason, Rescope};

/// The 16-byte id of a database, which every adapter request names explicitly.
/// An in-place restore keeps it; a fork, a loss successor and a re-created name each have their own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(pub [u8; 16]);

impl DatabaseId {
    pub fn from_wire(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self)
    }

    pub fn to_wire(self) -> Bytes {
        Bytes::copy_from_slice(&self.0)
    }

    /// Admits a request built for `requested` on a route bound to `self`.
    /// A request for another database refuses `Gone{REBOUND}`, rescoped to this one.
    pub fn admit(self, requested: &[u8]) -> Result<(), Reason> {
        if requested == self.0 {
            return Ok(());
        }
        Err(Reason::Gone(Gone {
            current_scope: None,
            cause: GoneCause::Rebound.into(),
            rescope: Some(Rescope {
                pool: None,
                database_id: Some(self.to_wire()),
                surviving_prefix: None,
            }),
        }))
    }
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
        assert_eq!(rebound.admit(&[2; 16]), Ok(()));
        assert_eq!(
            rebound.admit(&[1; 16]),
            Err(Reason::Gone(Gone {
                current_scope: None,
                cause: GoneCause::Rebound.into(),
                rescope: Some(Rescope {
                    pool: None,
                    database_id: Some(Bytes::from_static(&[2; 16])),
                    surviving_prefix: None,
                }),
            }))
        );
    }
}
