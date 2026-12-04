use bytes::Bytes;
use rtdb_fold::{Cursor, Decision, Delivery};
use rtdb_tx::adapter::log_database_id;

use crate::{DatabaseId, proto};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeldCutEvidenceError {
    WrongCut,
    FrameUnavailable,
    LogRegressed,
}

/// Bind an already authenticated held fold cut of `database` to its retained frame digest.
/// A regression requires the backend to withdraw the view and obtain the surviving head before replying.
pub fn held_cut_evidence<V>(
    cut: &proto::Cut,
    database: DatabaseId,
    cursor: &Cursor,
    delivery: Option<&Delivery<V>>,
) -> Result<proto::ReadCutEvidence, HeldCutEvidenceError> {
    use HeldCutEvidenceError::{FrameUnavailable, LogRegressed, WrongCut};
    use proto::read_cut_evidence::{Anchor, Record};

    if cut.database_id.as_ref() != database.0
        || cursor.database_id() != log_database_id(database.0)
        || cut.position != cursor.cut()
    {
        return Err(WrongCut);
    }

    let anchor = match (cut.position.checked_sub(1), delivery) {
        (None, None) if cut.time_micros.is_none() => Anchor::Genesis(proto::Empty {}),
        (None, _) => return Err(WrongCut),
        (Some(_), None) => return Err(FrameUnavailable),
        (Some(previous), Some(delivery)) => {
            if delivery.at().0 != cut.position {
                return Err(WrongCut);
            }
            cursor
                .retained_chain(cut.position)
                .ok_or(FrameUnavailable)?;
            let predecessor = cursor.retained_chain(previous).ok_or(FrameUnavailable)?;
            let digest = match delivery {
                Delivery::Admitted(frame) => frame.stored.digest,
                Delivery::Inert { stored, .. } => *stored,
            };
            match cursor.decide_raw_position(cut.position, digest, Some(predecessor)) {
                Decision::Skip => Anchor::Record(Record {
                    frame_digest: Bytes::copy_from_slice(&digest),
                }),
                Decision::Regressed => return Err(LogRegressed),
                Decision::Apply | Decision::Gap => return Err(FrameUnavailable),
            }
        }
    };
    Ok(proto::ReadCutEvidence {
        anchor: Some(anchor),
        sealed: None,
    })
}

#[cfg(test)]
mod tests;
