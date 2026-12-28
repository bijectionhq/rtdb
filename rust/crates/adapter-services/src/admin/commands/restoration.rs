use rtdb_cell::admin::Reply;
use rtdb_cell_records::restore_points::{ReadableFloor, RestorableRange, RestoreMark, RestorePoints};
use rtdb_store::register::ScopeRef;
use rtdb_cell_registers::records::{Cell, RestoreReceipt, RestoredCut, ServingScope};
use rtdb_history::lineage::restore::{ExactRestoreCut, RestoreCutProof, RestoredCutSeal};
use rtdb_storage_encoding::coord::{Lsn, Version};

use super::{Answer, db, id, optional, p, pool, step};

fn scope(v: ServingScope) -> p::ServingScope {
    p::ServingScope {
        database_id: id(v.r#ref.database_id), writer_epoch: v.r#ref.writer_epoch, cell: v.cell.0, pool: v.pool.0,
    }
}

fn serving(v: p::ServingScope) -> Option<ServingScope> {
    Some(ServingScope {
        r#ref: ScopeRef { database_id: db(v.database_id)?, writer_epoch: v.writer_epoch },
        cell: Cell::new(v.cell), pool: pool(v.pool),
    })
}

impl Answer for p::Creation {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::creation::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::Created { name, db, scope: v } if step::creation_scope(db.0.as_u128(), v.r#ref.database_id.0.as_u128()) =>
                Outcome::Created(p::Created { name, scope: Some(scope(v)) }),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::creation::Outcome;
        Some(match self.outcome? {
            Outcome::Gone(_) => Reply::Gone,
            Outcome::Created(v) => {
                let scope = serving(v.scope?)?;
                Reply::Created { name: v.name, db: scope.r#ref.database_id, scope }
            }
        })
    }
}

impl Answer for p::PointsResult {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::points_result::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::RestorePoints { name, points } => Outcome::Points(p::Points {
                name, last_commit: points.last_commit.0, system_time_micros: points.readable_floor.system_time_micros,
                history_window_secs: points.readable_floor.history_window_secs,
                from_micros: points.restorable.from_micros, through_micros: points.restorable.through_micros,
            }),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::points_result::Outcome;
        Some(match self.outcome? {
            Outcome::Gone(_) => Reply::Gone,
            Outcome::Points(v) => Reply::RestorePoints { name: v.name, points: RestorePoints {
                last_commit: Version(v.last_commit),
                readable_floor: ReadableFloor { system_time_micros: v.system_time_micros, history_window_secs: v.history_window_secs },
                restorable: RestorableRange { from_micros: v.from_micros, through_micros: v.through_micros },
            } },
        })
    }
}

fn seal(v: RestoredCutSeal) -> p::CutSeal { p::CutSeal { frame_digest: v.frame_digest.to_vec(), sealed: v.sealed } }
fn cut_seal(v: p::CutSeal) -> Option<RestoredCutSeal> {
    Some(RestoredCutSeal { frame_digest: v.frame_digest.try_into().ok()?, sealed: v.sealed })
}

fn cut(v: RestoredCut) -> p::RestoredCut {
    use p::restored_cut::Proof;
    p::RestoredCut {
        cap: v.mark.cap.0, at: v.mark.at.0, cap_time_micros: v.mark.cap_time_micros,
        source_through: v.source_through.0, source_root: v.source_root.to_vec(),
        proof: Some(match v.proof {
            RestoreCutProof::Genesis => Proof::Genesis(p::Empty {}),
            RestoreCutProof::Exact(c) => Proof::Exact(p::ExactCut { seal: Some(seal(c.seal)), frame: c.frame }),
            RestoreCutProof::ForkBirth(bytes) => Proof::ForkBirth(bytes),
            RestoreCutProof::DeclaredLoss => Proof::DeclaredLoss(p::Empty {}),
        }),
        marker: Some(seal(v.marker)), sealed_restore: v.sealed_restore,
    }
}

fn restored(v: p::RestoredCut) -> Option<RestoredCut> {
    use p::restored_cut::Proof;
    Some(RestoredCut {
        mark: RestoreMark { cap: Version(v.cap), at: Version(v.at), cap_time_micros: v.cap_time_micros },
        source_through: Lsn(v.source_through), source_root: v.source_root.try_into().ok()?,
        proof: match v.proof? {
            Proof::Genesis(_) => RestoreCutProof::Genesis,
            Proof::Exact(c) => RestoreCutProof::Exact(ExactRestoreCut { seal: cut_seal(c.seal?)?, frame: c.frame }),
            Proof::ForkBirth(bytes) => RestoreCutProof::ForkBirth(bytes),
            Proof::DeclaredLoss(_) => RestoreCutProof::DeclaredLoss,
        },
        marker: cut_seal(v.marker?)?, sealed_restore: v.sealed_restore,
    })
}

impl Answer for p::Restoration {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::restoration::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::Restored { name, receipt } => Outcome::Restored(p::Restored {
                name, predecessor: Some(scope(receipt.predecessor)), successor: Some(scope(receipt.successor)),
                restored: receipt.restored.map(cut), marker_home_lsn: receipt.marker_home_lsn.map(|v| v.0),
            }),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::restoration::Outcome;
        Some(match self.outcome? {
            Outcome::Gone(_) => Reply::Gone,
            Outcome::Restored(v) => Reply::Restored { name: v.name, receipt: RestoreReceipt {
                predecessor: serving(v.predecessor?)?, successor: serving(v.successor?)?,
                restored: optional(v.restored, restored)?, marker_home_lsn: v.marker_home_lsn.map(Lsn),
            } },
        })
    }
}
