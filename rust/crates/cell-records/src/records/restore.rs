//! Evidence retained by a completed restore.

use super::*;
use rtdb_history::disposal::{Custody, Evidence, Operation};
use super::restore_step::{Frozen, Ground, Refusal, RestoreRefusal, Stand, admit_restore, refused_for_good};
use crate::standing::{Service, Standing, SuspensionParty};
use rtdb_value::coord::{Lsn, TerminalCut, Version};
use rtdb_value::error::{HeldScope, Remedy};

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
#[serde(deny_unknown_fields)]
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
    /// restore runs only while it still stands, and ends it. `fence` is a version, as the receipt of the suspension told it. For a caller of a hosted cell, a hosted caller must have begun it.
    NoneStands { writer_epoch: u64, retry_key: Vec<u8>, fence: TerminalCut },
    /// An operator names the current commit of a standalone database. The birth,
    /// never this statement, establishes standalone custody.
    Standalone { last_commit: u64 },
    /// An operator restores a serving database. The holds that stood when `last_commit` was its last commit were released by
    /// the signed statement of this digest.
    Released { statement: [u8; 32], last_commit: u64 },
}

impl RestoreStatement {
    /// Whether an order with this decision, refused with `refusal`, is given up under its key.
    pub fn refused_for_good(&self, keeps_undone: bool, refusal: RestoreRefusal) -> bool {
        refused_for_good(matches!(self.basis, RestoreBasis::NoneStands { .. }), keeps_undone, refusal)
    }

    /// Admits the order over the head that `current` wrote, its `standing` and its `last_commit`, or refuses it before anything
    /// is undone. `sender` sent the order. A refusal leaves a suspension as it is.
    pub fn admit(
        &self, custody: Custody, current: &ServingScope, standing: &Standing, last_commit: Version, sender: &SuspensionParty,
    ) -> Result<AdmittedRestore> {
        let id = current.r#ref.database_id;
        let evidence = match &self.basis {
            RestoreBasis::NoneStands { .. } => Evidence::Suspension { by_owner: matches!(sender, SuspensionParty::Caller { .. }) },
            RestoreBasis::Standalone { .. } => Evidence::TargetOnly,
            RestoreBasis::Released { .. } => Evidence::Release,
        };
        if !custody.admits(Operation::Restore, evidence) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_STATEMENT,
                format!("{id} requires its custodian's decision under suspension before restore")));
        }
        let ground = match &self.basis {
            RestoreBasis::NoneStands { writer_epoch, retry_key, fence } => Ground::Suspension {
                named: Frozen { epoch: *writer_epoch, retry_key, position: fence.position, time_micros: fence.time_micros },
                by: sender.judged(),
            },
            RestoreBasis::Standalone { last_commit } | RestoreBasis::Released { last_commit, .. } => {
                Ground::Operator { last_commit: *last_commit }
            }
        };
        let stand = match standing {
            Standing::Live { service: Service::Serving { .. }, .. } => Stand::Serving { last_commit: last_commit.0 },
            Standing::Live { service: Service::Suspended { identity, fence, relied_on, .. }, .. } => {
                Stand::Suspended {
                    database: identity.database_id.as_u128(),
                    standing: Frozen {
                        epoch: identity.writer_epoch, retry_key: &identity.retry_key,
                        position: fence.cut_version.0, time_micros: fence.time_micros,
                    },
                    began_by: identity.began_by.judged(),
                    relied_on: *relied_on,
                }
            }
            Standing::Live { .. } | Standing::Ended(_) => Stand::Changing,
        };
        admit_restore(self.restored.0.as_u128(), id.0.as_u128(), ground, stand).map_err(|refusal| match (refusal, standing) {
            (Refusal::OtherDatabase, _) => Anomaly::from_code(crate::errors::RESTORE_STATEMENT, format!(
                "The hold decision allows the restore of {}, and the order restores {id}", self.restored,
            )),
            (Refusal::OtherCommit, _) => later_commit(id, last_commit),
            (Refusal::OtherStanding, Standing::Ended(_)) => Anomaly::ended(),
            (Refusal::OtherStanding, Standing::Live {
                service: Service::Suspending { identity, cut, .. } | Service::Suspended { identity, fence: cut, .. }, ..
            }) => identity.refusal(cut, &current.pool, &current.cell),
            (Refusal::OtherStanding, Standing::Live { .. }) => Anomaly::from_code(
                rtdb_writer::errors::WRITER_EPOCH_STALE, format!("{id} is not in the suspension that the restore names; nothing was undone"),
            ).with_held_scope(&HeldScope {
                database: *id.0.as_bytes(), writer_epoch: current.r#ref.writer_epoch,
                pool: current.pool.as_str().to_owned(), cell: current.cell.as_str().to_owned(),
            }),
        })
    }
}

/// The refusal of an operator's order whose hold decision names another last commit than the head has.
pub fn later_commit(database: Db, last_commit: Version) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!(
        "The last commit of {database} is {last_commit}, and the hold decision names another one; nothing was undone. Look at the holds again",
    )).with_context("database", database.0.simple().to_string().into()).with_context("last-commit", last_commit.0.into())
        .with_remedy(Remedy::HoldDecisionOutdated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::SuspensionOrder;
    use crate::standing::{KeptSeal, ParkedCut, StandingEvent, SuspensionId};
    use rtdb_value::error::{ConflictKind, Kind};

    const ID: Uuid = Uuid::from_u128(1);
    const AT: Version = Version(40);

    fn head(writer_epoch: u64) -> ServingScope {
        ServingScope { r#ref: ScopeRef { database_id: Db(ID), writer_epoch }, pool: Pool::new("pool"), cell: Cell::new("cell") }
    }

    #[test]
    fn managed_restore_requires_the_custodian_even_at_the_exact_last_commit() {
        let operator = SuspensionParty::operator("operator");
        for basis in [RestoreBasis::Standalone { last_commit: AT.0 },
            RestoreBasis::Released { statement: [9; 32], last_commit: AT.0 }]
        {
            let order = RestoreStatement { restored: Db(ID), basis };
            assert!(order.admit(Custody::Standalone, &head(5), &Standing::default(), AT, &operator).is_ok());
            let denied = order.admit(Custody::Managed, &head(5), &Standing::default(), AT, &operator).unwrap_err();
            assert_eq!(denied.code, crate::errors::RESTORE_STATEMENT);
        }
        let order = named(5, b"first", TerminalCut { position: 40, time_micros: Some(700) });
        let held = suspended(5, b"first", 40);
        assert!(order.admit(Custody::Managed, &head(5), &held, AT, &operator).is_err());
        assert!(order.admit(Custody::Managed, &head(5), &held, AT, &owner()).unwrap().ends_suspension());
    }

    fn suspended(epoch: u64, key: &[u8], version: u64) -> Standing { suspended_by(owner(), epoch, key, version) }

    /// Suspended at `version` of an imported database, whose log is 30 records shorter than its versions say.
    fn suspended_by(began_by: SuspensionParty, epoch: u64, key: &[u8], version: u64) -> Standing {
        let cut = ParkedCut { head_position: version - 30, head_version: 9, time_micros: Some(700), frame_digest: Some([7; 32]) }
            .suspended_at(Version(version));
        Standing::default().suspend_at(
            SuspensionId { database_id: ID, writer_epoch: epoch, retry_key: key.to_vec(), began_by }, cut, Some(KeptSeal { seal: vec![1], frame: vec![1] }),
        ).unwrap()
    }

    /// Who begins a suspension here, unless a test says otherwise.
    fn owner() -> SuspensionParty {
        SuspensionParty::caller("owner")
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
        assert!(order.admit(Custody::Standalone, &head(5), &suspended(5, b"first", 40), AT, &owner()).unwrap().ends_suspension());

        for other in [suspended(6, b"first", 40), suspended(5, b"second", 40), suspended(5, b"first", 41)] {
            let refused = order.admit(Custody::Standalone, &head(6), &other, AT, &owner()).unwrap_err();
            assert!(refused.is(&Kind::Conflict(ConflictKind::Suspended)), "the database stays in the suspension it has");
        }
        let physical = named(5, b"first", TerminalCut { position: 10, ..fence });
        assert!(physical.admit(Custody::Standalone, &head(5), &suspended(5, b"first", 40), AT, &owner()).is_err(), "the log position of the fence names nothing");
        let untimed = named(5, b"first", TerminalCut { time_micros: None, ..fence });
        assert!(untimed.admit(Custody::Standalone, &head(5), &suspended(5, b"first", 40), AT, &owner()).is_err());

        let resumed = suspended(5, b"first", 40).step(StandingEvent::Restore { replaced_epoch: 5 }).unwrap();
        let late = order.admit(Custody::Standalone, &head(8), &resumed, AT, &owner()).unwrap_err();
        assert!(late.is(&Kind::Conflict(ConflictKind::WriterEpochStale)), "a delayed order undoes nothing");
    }

    /// The restore retired the suspended epoch too. A caller that is told of a resume would look for an order that
    /// nobody gave.
    #[test]
    fn a_restore_of_a_suspended_database_is_named_and_not_its_retired_epoch() {
        use crate::standing::continuation::{Break, Continuation, LiveWriter, continuation};

        let restored = suspended(5, b"first", 40).step(StandingEvent::Restore { replaced_epoch: 5 }).unwrap();
        let live = LiveWriter { epoch: 8, retired_through: restored.writer_admission().retired_through(), restored_at: Some(41) };
        assert_eq!(live.retired_through, 5);
        for before in [None, Some(20)] {
            assert_eq!(continuation(5, before, live), Continuation::Broken(Break::Restored));
        }
        assert_eq!(continuation(5, Some(41), live), Continuation::Broken(Break::Retired));
        assert_eq!(continuation(8, Some(41), live), Continuation::Current);
    }

    #[test]
    fn a_hosted_caller_restores_under_a_hosted_freeze_and_never_under_that_of_the_cell() {
        let order = named(5, b"first", TerminalCut { position: 40, time_micros: Some(700) });
        let (another, operator) = (SuspensionParty::caller("another"), SuspensionParty::operator("operator"));
        let control = SuspensionParty::Control { principal: "control.fence-rebuild.1".into() };
        for (began_by, sender, runs) in [
            (owner(), owner(), true),
            (owner(), another.clone(), true),
            (operator.clone(), owner(), false),
            (control.clone(), owner(), false),
            (owner(), operator.clone(), true),
            (control, operator, true),
        ] {
            let held = suspended_by(began_by.clone(), 5, b"first", 40);
            match order.admit(Custody::Standalone, &head(5), &held, AT, &sender) {
                Ok(admitted) => assert!(runs && admitted.ends_suspension(), "{sender:?} under {began_by:?}"),
                Err(refused) => {
                    assert!(!runs && refused.is(&Kind::Conflict(ConflictKind::Suspended)), "{sender:?} under {began_by:?}");
                    assert_eq!(refused.context["writer-epoch"].as_u64(), Some(5));
                }
            }
        }
    }

    #[test]
    fn a_hosted_restore_does_not_end_a_suspension_that_a_drop_or_a_rebuild_relies_on() {
        let order = named(5, b"first", TerminalCut { position: 40, time_micros: Some(700) });
        let frozen = suspended(5, b"first", 40);
        assert_eq!(frozen.relied_on_by(SuspensionOrder::Freeze, 9).unwrap(), None);
        for act in [SuspensionOrder::Drop, SuspensionOrder::Rebuild] {
            let held = frozen.relied_on_by(act, 9).unwrap().unwrap();
            assert!(order.admit(Custody::Standalone, &head(5), &held, AT, &owner()).unwrap_err().is(&Kind::Conflict(ConflictKind::Suspended)));
            assert!(order.admit(Custody::Standalone, &head(5), &held, AT, &SuspensionParty::operator("operator")).unwrap().ends_suspension());
        }
    }

    #[test]
    fn a_matching_fence_from_another_database_never_ends_its_suspension() {
        let order = named(5, b"first", TerminalCut { position: 40, time_micros: Some(700) });
        let mut held = suspended(5, b"first", 40);
        let Standing::Live { service: Service::Suspended { identity, .. }, .. } = &mut held else { unreachable!() };
        identity.database_id = Uuid::from_u128(2);
        let refused = order.admit(Custody::Standalone, &head(5), &held, AT, &owner()).unwrap_err();
        assert!(refused.is(&Kind::Conflict(ConflictKind::Suspended)));
    }

    #[test]
    fn a_statement_covers_one_database_and_an_operator_never_ends_a_suspension() {
        let fence = TerminalCut { position: 40, time_micros: Some(700) };
        let foreign = RestoreStatement { restored: Db(Uuid::from_u128(2)), ..named(5, b"first", fence) };
        assert_eq!(foreign.admit(Custody::Standalone, &head(5), &suspended(5, b"first", 40), AT, &owner()).unwrap_err().code, crate::errors::RESTORE_STATEMENT);
        let operator = RestoreStatement { restored: Db(ID), basis: RestoreBasis::Standalone { last_commit: AT.0 } };
        assert!(!operator.admit(Custody::Standalone, &head(5), &Standing::default(), AT, &SuspensionParty::operator("operator")).unwrap().ends_suspension());
        assert!(operator.admit(Custody::Standalone, &head(5), &suspended(5, b"first", 40), AT, &SuspensionParty::operator("operator")).unwrap_err().is(&Kind::Conflict(ConflictKind::Suspended)));
    }

    /// A hold is a commit, so one that came after the operator looked refuses the order, also when it came between the
    /// admission and the park.
    #[test]
    fn an_operator_undoes_no_commit_it_did_not_see() {
        let serving = Standing::default();
        for basis in [RestoreBasis::Standalone { last_commit: AT.0 }, RestoreBasis::Released { statement: [3; 32], last_commit: AT.0 }] {
            let order = RestoreStatement { restored: Db(ID), basis };
            for other in [41, 39] {
                assert_eq!(order.admit(Custody::Standalone, &head(5), &serving, Version(other), &SuspensionParty::operator("operator")).unwrap_err().code, rtdb_log::errors::HEAD_MOVED);
            }
            let admitted = order.admit(Custody::Standalone, &head(5), &serving, AT, &SuspensionParty::operator("operator")).unwrap();
            assert!(admitted.covers(ID.as_u128(), false, 40));
            assert!(!admitted.covers(ID.as_u128(), false, 41), "a commit before the park");
            assert!(!admitted.covers(ID.as_u128(), true, 40) && !admitted.covers(2, false, 40));
        }
        let fence = TerminalCut { position: 40, time_micros: Some(700) };
        let named = named(5, b"first", fence).admit(Custody::Standalone, &head(5), &suspended(5, b"first", 40), AT, &owner()).unwrap();
        assert!(named.covers(ID.as_u128(), true, 41), "a suspension takes no commit, and its fence is compared instead");
    }

    #[test]
    fn a_restored_head_ends_the_suspension_and_retires_the_epoch_it_replaces() {
        let standing = suspended(5, b"first", 40);
        let next = standing.after_restore(7).unwrap().expect("the suspension ends");
        assert_eq!(next, Standing::Live { service: Service::Serving { retired_through: 7, resumed: None }, quarantine: None, retired_move: None, unbound: false });
        assert_eq!(next.after_restore(9).unwrap(), None, "a serving standing passes to the restored head as it is");
    }
}
