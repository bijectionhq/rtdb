#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod birth_image;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod imported;
pub mod restore;
mod restore_fields;
mod audience;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement;
mod statement_text;

pub use birth::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LinePlace, LossStart};
pub use imported::Imported;
pub use audience::Audience;
pub use statement::{AdmittedDigest, AdmittedTerms, AudienceDigest, AudienceSalt, AudienceSeed, BirthStatement, BirthTerms};
pub use restore::{RestoreCutProof, RestoreScopeChange, Restored, RestoredCutSeal, restore_cap_time_micros};

use rtdb_storage_encoding::schema::{Schema, SchemaId};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, Result};

use crate::schemas::{BIRTH_ID, BIRTH_NAME, FORK_MATERIALIZED_ID, FORK_MATERIALIZED_NAME};

pub use crate::basis::interval::RestoreMark;

/// Nominal reservation lifetime from the first request for a caller-chosen
/// database id, in microseconds. A draining pool can end the reservation
/// earlier. Declared genesis databases are exempt. Elapsed time alone is
/// never evidence that a specific birth ended unborn.
pub const UNBORN_HOLD_MICROS: i64 = 7 * 24 * 60 * 60 * 1_000_000;

/// Drops inherited fork caps at or below `at` once the child has rewritten every capped file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkMaterialized {
    pub at: Version,
}

impl Schema for ForkMaterialized {
    const NAME: &'static str = FORK_MATERIALIZED_NAME;
    const ID: SchemaId = FORK_MATERIALIZED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(11);
        rtdb_storage_encoding::proto_field::put_number(&mut bytes, 8, self.at.0);
        Ok(bytes)
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        use rtdb_storage_encoding::proto_field::{end, take_number};
        let malformed = |error| invalid(format!("A cap materialization does not decode: {error}"));
        let (at, rest) = take_number(bytes, 8).map_err(malformed)?;
        end(rest).map_err(malformed)?;
        Ok(Self { at: Version(at) })
    }
}

impl Birth {
    /// Shortest canonical encoding of any valid `Birth` (`Created` with 16-byte database, small epoch and
    /// the 32-byte statement and audience digest).
    pub const MIN_CANONICAL_BYTES: usize = 24 + 2 * 34;

    /// A loss can carry a 32-byte imported root.
    /// Its Protobuf tags fit in one byte, as do its length prefixes except that of the whole fork, which takes two.
    /// Each point varint can take ten bytes.
    pub const MAX_CANONICAL_BYTES: usize = {
        let database = 2 + 16;
        let point = database + (1 + 10) + (1 + 10) + (2 + 32);
        let loss = database + 2 + point;
        let terms = 2 * (2 + 32);
        let fork = database + 2 + loss + terms;
        1 + 2 + fork
    };
}

impl Schema for Birth {
    const NAME: &'static str = BIRTH_NAME;
    const ID: SchemaId = BIRTH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.canonical_bytes())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::from_canonical_bytes(bytes)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn own_history() -> Anomaly {
    invalid("A fork cannot continue its own history")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unfit_import() -> Anomaly {
    invalid("An imported genesis requires its root and a nonempty predecessor cut")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unset_statement() -> Anomaly {
    invalid("A birth requires its 32-byte statement, not all zero")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn unread_birth(error: rtdb_storage_encoding::proto_field::FieldError) -> Anomaly {
    invalid(format!("A birth does not decode: {error}"))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_BIRTH)))]
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_BIRTH, message)
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut, WriterEpoch};
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::reference as proto;

    impl From<Birth> for proto::Birth {
        fn from(birth: Birth) -> Self {
            use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
            let origin = match birth {
                Birth::Created { database, writer_epoch, terms } => Origin::Created(proto::Created {
                    database: Some(database.0.to_vec()),
                    writer_epoch: Some(writer_epoch.0),
                    statement: Some(terms.statement.bytes().to_vec()),
                    audience: Some(terms.audience.bytes().to_vec()),
                }),
                Birth::Forked(fork) => {
                    let origin = match fork.origin() {
                        ForkOrigin::Branch { from } => Fork::Branch(proto::Branch {
                            parent_database_id: Some(from.database.0.to_vec()), parent_version: Some(from.version.0),
                        }),
                        ForkOrigin::SucceedsLoss { lost, start } => {
                            let start = match start {
                                LossStart::Empty => Start::Empty(proto::Empty {}),
                                LossStart::At(point) => Start::At(point.into()),
                            };
                            Fork::SucceedsLoss(proto::SucceedsLoss {
                                lost: Some(lost.0.to_vec()), start: Some(start),
                                imported_root: fork.imported_root().map(|root| root.to_vec()),
                            })
                        }
                    };
                    Origin::Forked(proto::Forked {
                        child: Some(fork.child().0.to_vec()), origin: Some(origin),
                        statement: Some(fork.terms().statement.bytes().to_vec()),
                        audience: Some(fork.terms().audience.bytes().to_vec()),
                    })
                }
            };
            Self { origin: Some(origin) }
        }
    }

    impl From<ForkPoint> for proto::ForkPoint {
        fn from(point: ForkPoint) -> Self {
            Self {
                database: Some(point.cut.basis.database.0.to_vec()),
                version: Some(point.cut.basis.version.0),
                system_time: Some(point.cut.system_time.0),
            }
        }
    }

    fn terms() -> BirthTerms {
        BirthTerms { statement: BirthStatement::new([0x5a; 32]).unwrap(), audience: AudienceDigest::new([0x5c; 32]) }
    }

    #[test]
    fn imported_genesis_commits_the_root_and_refuses_empty_history() {
        let child = DatabaseId([1; 16]);
        let lost = DatabaseId([2; 16]);
        let mut point = ForkPoint { cut: TimedCut { basis: Cut::new(lost.0, 4), system_time: Timestamp(10) } };
        let birth = |root| Birth::Forked(ForkedBirth::imported(child, lost, point, root, terms()).unwrap());
        let bytes = birth([3; 32]).canonical_bytes();
        assert_eq!(bytes, proto::Birth::from(birth([3; 32])).encode_to_vec());
        assert_eq!(Birth::try_decode(&bytes).unwrap(), birth([3; 32]));
        assert_ne!(bytes, birth([4; 32]).canonical_bytes());
        let signed = birth([3; 32]).forked().unwrap();
        let imported = signed.import_cut().unwrap();
        assert!(imported.agrees([3; 32], child.0, lost.0, 4, 10));
        assert!(!imported.agrees([3; 32], child.0, lost.0, 4, 11));
        assert_eq!(signed.child(), child);
        assert_eq!(signed.origin(), ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) });
        assert_eq!(signed.imported_root(), Some([3; 32]));
        assert!(ForkedBirth::new(child, signed.origin(), terms()).unwrap().import_cut().is_none());
        assert!(ForkedBirth::imported(child, lost, point, [0; 32], terms()).is_err());
        assert!(ForkedBirth::imported(lost, lost, point, [3; 32], terms()).is_err());
        assert!(ForkedBirth::imported(child, DatabaseId([4; 16]), point, [3; 32], terms()).is_err());
        let aligned = LinePlace { home: true, offset: 4, ordinal: 0 };
        assert_eq!(signed.open_import(1, aligned), Some(imported));
        assert!(signed.open_import(2, aligned).is_none());
        assert!(signed.open_import(1, LinePlace { offset: 0, ..aligned }).is_none());
        let mut wrong = aligned;
        wrong.ordinal = 1;
        assert!(signed.open_import(1, wrong).is_none());
        wrong = aligned;
        wrong.home = false;
        assert!(signed.open_import(1, wrong).is_none());
        assert!(!signed.opens_line(1, aligned), "an import is placed by its own root");
        for version in [i64::MAX as u64, (i64::MAX as u64) + 1, u64::MAX] {
            let mut last = point;
            last.cut.basis = Cut::new(lost.0, version);
            let signed = ForkedBirth::imported(child, lost, last, [3; 32], terms()).unwrap();
            let at_limit = LinePlace { offset: i64::MAX, ..aligned };
            assert_eq!(signed.open_import(1, at_limit).is_some(), version == i64::MAX as u64);
        }
        point.cut.basis = Cut::new(lost.0, 0);
        assert!(ForkedBirth::imported(child, lost, point, [3; 32], terms()).is_err());
    }

    #[test]
    fn an_ordinary_child_opens_its_own_log_above_the_versions_it_inherits() {
        let line = |offset| LinePlace { home: true, offset, ordinal: 0 };
        let (child, parent) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
        let from = Cut::new(parent.0, 4);
        let branch = ForkedBirth::new(child, ForkOrigin::Branch { from }, terms()).unwrap();
        let birth = Birth::Forked(branch);
        let wire = proto::Birth::from(birth).encode_to_vec();
        assert_eq!(birth.canonical_bytes(), wire);
        assert_eq!(Birth::try_decode(&wire).unwrap(), birth);
        assert_eq!(branch.point().unwrap().time_micros(), None);
        let mut extra = proto::Branch { parent_database_id: Some(parent.0.to_vec()), parent_version: Some(4) }.encode_to_vec();
        extra.extend_from_slice(&[24, 20]);
        assert!(birth_image::BranchRecord::decode(&extra).is_err());
        for (offset, opens) in [(4, true), (9, true), (3, false), (0, false), (-1, false)] {
            assert_eq!(branch.opens_line(1, line(offset)), opens, "{offset}");
        }
        assert!(!branch.opens_line(5, line(4)), "the child's log begins at one");
        assert!(!branch.opens_line(1, LinePlace { ordinal: 1, ..line(4) }));
        assert!(!branch.opens_line(1, LinePlace { home: false, ..line(4) }));
        let empty = ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost: parent, start: LossStart::Empty }, terms()).unwrap();
        assert!(empty.opens_line(1, line(0)));
        assert!(!empty.opens_line(1, line(1)));
    }

    #[test]
    fn birth_decoder_refuses_a_self_successor_and_absent_start() {
        use proto::{birth::Origin, forked::Origin as Fork, succeeds_loss::Start};
        let loss = |lost, start| proto::Birth { origin: Some(Origin::Forked(proto::Forked {
            child: Some(vec![1; 16]), origin: Some(Fork::SucceedsLoss(proto::SucceedsLoss {
                lost: Some(vec![lost; 16]), start, imported_root: None,
            })),
            statement: Some(vec![0x5a; 32]), audience: Some(vec![0x5c; 32]),
        })) };
        let self_successor = loss(1, Some(Start::Empty(proto::Empty {})));
        let missing_start = loss(2, None);
        for record in [self_successor, missing_start] {
            assert_eq!(Birth::try_decode(&record.encode_to_vec()).unwrap_err().code.name, "rtdb.history/invalid-birth");
        }
    }

    #[test]
    fn materialization_requires_a_version() {
        let materialized = ForkMaterialized { at: Version(11) };
        assert_eq!(ForkMaterialized::try_decode(&materialized.encode().unwrap()).unwrap(), materialized);
        assert!(ForkMaterialized::try_decode(&proto::ForkMaterialized { at: None }.encode_to_vec()).is_err());
    }
}
