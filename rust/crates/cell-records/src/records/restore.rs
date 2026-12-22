//! Evidence retained by a completed restore.

use super::*;
use super::restore_step::{Frozen, Ground, Refusal, Stand, admit_restore};
use crate::standing::{Service, Standing};
use rtdb_value::coord::{Lsn, TerminalCut};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreReceipt {
    pub predecessor: ServingScope,
    pub successor: ServingScope,
    pub restored: Option<RestoredCut>,
    /// Physical position of a stamped no-op restore.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker_home_lsn: Option<rtdb_value::coord::Lsn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCut {
    pub mark: crate::restore_points::RestoreMark,
    pub source_through: Lsn,
    pub source_root: [u8; 32],
    pub proof: rtdb_history::lineage::restore::RestoreCutProof,
    pub marker: rtdb_history::lineage::restore::RestoredCutSeal,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sealed_restore: Vec<u8>,
}

impl RestoredCut {
    /// The physical successor of the authenticated source checkpoint.
    pub fn marker_lsn(&self) -> rtdb_value::error::Result<Lsn> {
        rtdb_log::segment_log::next(logkeeper_contract::Lsn(self.source_through.0)).map(|lsn| Lsn(lsn.0))
    }
}

/// What the owner of the legal holds decided before it ordered a restore, with the database it decided about. A restore
/// undoes commits, and a hold is a commit. RTDB keeps no record of the holds in force, so it cannot check the decision. It
/// checks that nothing was committed after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreStatement {
    pub restored: Db,
    pub basis: RestoreBasis,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RestoreBasis {
    /// No hold stood in the database, nor in the ledger that records its holds, while exactly this suspension stood. The
    /// restore runs only while it still stands, and ends it.
    NoneStands { writer_epoch: u64, retry_key: Vec<u8>, fence: TerminalCut },
    /// An operator restores a serving database that belongs to no installation, so no hold can cover it.
    NoInstallation,
    /// An operator restores a serving database. The holds that stood were released by the signed statement of this digest.
    Released { statement: [u8; 32] },
}

impl RestoreStatement {
    /// Admits the order over the head that `current` wrote and its `standing`, or refuses it before anything is undone. A
    /// refusal leaves a suspension as it is.
    pub fn admit(&self, current: &ServingScope, standing: &Standing) -> Result<AdmittedRestore> {
        let id = current.r#ref.database_id;
        let placed = |refusal: Anomaly| refusal
            .with_context("pool", current.pool.as_str().into()).with_context("cell", current.cell.as_str().into());
        let ground = match &self.basis {
            RestoreBasis::NoneStands { writer_epoch, retry_key, fence } => Ground::Suspension(Frozen {
                epoch: *writer_epoch, retry_key, position: fence.position, time_micros: fence.time_micros,
            }),
            RestoreBasis::NoInstallation | RestoreBasis::Released { .. } => Ground::Operator,
        };
        let stand = match standing {
            Standing::Live { service: Service::Serving { .. }, .. } => Stand::Serving,
            Standing::Live { service: Service::Suspended { identity, fence, .. }, .. } if identity.database_id == id.0 => {
                Stand::Suspended(Frozen {
                    epoch: identity.writer_epoch, retry_key: &identity.retry_key,
                    position: fence.head_position, time_micros: fence.time_micros,
                })
            }
            Standing::Live { .. } | Standing::Ended(_) => Stand::Changing,
        };
        admit_restore(self.restored.0.as_u128(), id.0.as_u128(), ground, stand).map_err(|refusal| match (refusal, standing) {
            (Refusal::OtherDatabase, _) => Anomaly::from_code(crate::errors::RESTORE_STATEMENT, format!(
                "The hold decision allows the restore of {}, and the order restores {id}", self.restored,
            )),
            (Refusal::OtherStanding, Standing::Ended(_)) => Anomaly::ended(),
            (Refusal::OtherStanding, Standing::Live {
                service: Service::Suspending { identity, cut, .. } | Service::Suspended { identity, fence: cut, .. }, ..
            }) => placed(Anomaly::suspended(
                *identity.database_id.as_bytes(), identity.writer_epoch, Some((cut.head_position, cut.time_micros)),
            )),
            (Refusal::OtherStanding, Standing::Live { .. }) => placed(Anomaly::from_code(
                rtdb_writer::errors::WRITER_EPOCH_STALE, format!("{id} is not in the suspension that the restore names; nothing was undone"),
            ).with_context("database", id.0.simple().to_string().into()).with_context("writer-epoch", current.r#ref.writer_epoch.into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standing::{StandingEvent, SuspensionCut, SuspensionId};
    use rtdb_value::error::{ConflictKind, Kind};

    const ID: Uuid = Uuid::from_u128(1);

    fn head(writer_epoch: u64) -> ServingScope {
        ServingScope { r#ref: ScopeRef { database_id: Db(ID), writer_epoch }, pool: Pool::new("pool"), cell: Cell::new("cell") }
    }

    fn suspended(epoch: u64, key: &[u8], position: u64) -> Standing {
        let cut = SuspensionCut { head_position: position, head_version: 9, time_micros: Some(700), frame_digest: Some([7; 32]) };
        Standing::default().suspend_at(
            SuspensionId { database_id: ID, writer_epoch: epoch, retry_key: key.to_vec() }, cut, Some(vec![1]),
        ).unwrap()
    }

    fn named(epoch: u64, key: &[u8], fence: TerminalCut) -> RestoreStatement {
        RestoreStatement {
            restored: Db(ID), basis: RestoreBasis::NoneStands { writer_epoch: epoch, retry_key: key.to_vec(), fence },
        }
    }

    #[test]
    fn a_restore_runs_only_under_the_suspension_its_hold_decision_names() {
        let fence = TerminalCut { position: 40, time_micros: Some(700) };
        let order = named(5, b"first", fence);
        assert!(order.admit(&head(5), &suspended(5, b"first", 40)).unwrap().ends_suspension());

        for other in [suspended(6, b"first", 40), suspended(5, b"second", 40), suspended(5, b"first", 41)] {
            let refused = order.admit(&head(6), &other).unwrap_err();
            assert!(refused.is(&Kind::Conflict(ConflictKind::Suspended)), "the database stays in the suspension it has");
        }
        let untimed = named(5, b"first", TerminalCut { time_micros: None, ..fence });
        assert!(untimed.admit(&head(5), &suspended(5, b"first", 40)).is_err());

        let resumed = suspended(5, b"first", 40).step(StandingEvent::Restore { replaced_epoch: 5 }).unwrap();
        let late = order.admit(&head(8), &resumed).unwrap_err();
        assert!(late.is(&Kind::Conflict(ConflictKind::WriterEpochStale)), "a delayed order undoes nothing");
    }

    #[test]
    fn a_statement_covers_one_database_and_an_operator_never_ends_a_suspension() {
        let fence = TerminalCut { position: 40, time_micros: Some(700) };
        let foreign = RestoreStatement { restored: Db(Uuid::from_u128(2)), ..named(5, b"first", fence) };
        assert_eq!(foreign.admit(&head(5), &suspended(5, b"first", 40)).unwrap_err().code, crate::errors::RESTORE_STATEMENT);
        let operator = RestoreStatement { restored: Db(ID), basis: RestoreBasis::NoInstallation };
        assert!(!operator.admit(&head(5), &Standing::default()).unwrap().ends_suspension());
        assert!(operator.admit(&head(5), &suspended(5, b"first", 40)).unwrap_err().is(&Kind::Conflict(ConflictKind::Suspended)));
    }

    #[test]
    fn a_restored_head_ends_the_suspension_and_retires_the_epoch_it_replaces() {
        let standing = suspended(5, b"first", 40);
        let next = standing.after_restore(7).unwrap().expect("the suspension ends");
        assert_eq!(next, Standing::Live { service: Service::Serving { retired_through: 7, resumed: None }, quarantine: None, retired_move: None });
        assert_eq!(next.after_restore(9).unwrap(), None, "a serving standing passes to the restored head as it is");
    }
}
