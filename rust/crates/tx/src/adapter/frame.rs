use {rtdb_budget::kernel::{Cut, Digest, DatabaseId}, rtdb_value::coord::Version};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{BatchOutcome, PreparedBatch};
use crate::adapter_request::{Branch, Evidence, Head, Refusal, RetainedReceipt, RowDeadlineEdited, AddResult, WindowSide, Write};
use crate::system_time::{self, TimeReq};
use crate::transact::encoding;

/// The submit frame's layout version. 7: `Write::Define` carries its `Lineage` (column-backfill `348cf6e60e`), so a
/// version-6 frame, whose defines carry none, is refused rather than read under the new layout.
const VERSION: u8 = 7;

#[derive(Serialize, Deserialize)]
struct FrameV3<K, W, R, D, E> {
    database_id: Digest,
    predecessor_position: u64,
    predecessor_time: Option<Timestamp>,
    position: u64,
    time: Timestamp,
    observed: Timestamp,
    principal: Digest,
    retry_key: K,
    fingerprint: Digest,
    outcome: OutcomeV3<W, R, D, E>,
}

#[derive(Serialize, Deserialize)]
enum OutcomeV3<W, R, D, E> {
    Writes { branch: Branch, writes: W, adds: R, row_deadlines: D, erasures: E },
    Refused(TimeRefusalV1),
}

#[derive(Serialize, Deserialize)]
enum TimeRefusalV1 {
    OutsideEarly,
    OutsideLate,
    ClockExhausted,
}

impl PreparedBatch {
    /// Encode the payload for one ordered Submit record.
    pub fn encode_frame(&self) -> Result<Vec<u8>> {
        let outcome = match &self.outcome {
            BatchOutcome::Writes { branch, writes, adds, row_deadlines, erasures } => OutcomeV3::Writes {
                branch: *branch,
                writes: writes.as_slice(),
                adds: adds.as_slice(),
                row_deadlines: row_deadlines.as_slice(),
                erasures: erasures.as_slice(),
            },
            BatchOutcome::Refused(Refusal::OutsideWindow(WindowSide::Early)) => {
                OutcomeV3::Refused(TimeRefusalV1::OutsideEarly)
            }
            BatchOutcome::Refused(Refusal::OutsideWindow(WindowSide::Late)) => {
                OutcomeV3::Refused(TimeRefusalV1::OutsideLate)
            }
            BatchOutcome::Refused(Refusal::ClockExhausted) => {
                OutcomeV3::Refused(TimeRefusalV1::ClockExhausted)
            }
            BatchOutcome::Refused(_) => return Err(invalid_frame()),
        };
        let frame = FrameV3 {
            database_id: self.predecessor.cut.database_id.0,
            predecessor_position: self.predecessor.cut.through.0,
            predecessor_time: self.predecessor.time,
            position: self.position.0,
            time: self.time,
            observed: self.observed,
            principal: self.principal,
            retry_key: self.retry_key(),
            fingerprint: self.fingerprint,
            outcome,
        };
        encoding::encode_versioned(VERSION, &frame).map_err(|_| invalid_frame())
    }
}

/// A durable Submit payload. The log binds its predecessor and payload to the writer's ordered cut.
#[must_use]
#[derive(Debug)]
pub struct SubmitFrame(PreparedBatch);

impl SubmitFrame {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let [VERSION, payload @ ..] = bytes else {
            return Err(invalid_frame());
        };
        let frame: FrameV3<Vec<u8>, Vec<Write>, Vec<AddResult>, Vec<RowDeadlineEdited>, Vec<[u8; 16]>> =
            encoding::decode(payload).map_err(|_| invalid_frame())?;
        let predecessor = Head {
            cut: Cut {
                database_id: DatabaseId(frame.database_id),
                through: Version(frame.predecessor_position),
            },
            time: frame.predecessor_time,
        };
        let previous = predecessor.time.map(|time| time.0);
        if frame.predecessor_position.checked_add(1) != Some(frame.position)
            || frame.time == Timestamp::MAX
            || !system_time::advances(previous, frame.time.0)
            || !(16..=64).contains(&frame.retry_key.len())
        {
            return Err(invalid_frame());
        }
        let outcome = match frame.outcome {
            OutcomeV3::Writes { branch, writes, adds, row_deadlines, erasures } => {
                if writes.is_empty() && (row_deadlines.is_empty() && adds.is_empty() && erasures.is_empty() || adds.iter().any(|add| add.effective_delta != 0))
                    || adds.windows(2).any(|adds| adds[0].mutation_ordinal >= adds[1].mutation_ordinal)
                    || erasures.windows(2).any(|ids| ids[0] >= ids[1])
                    || row_deadlines.windows(2).any(|edits| edits[0].mutation_ordinal >= edits[1].mutation_ordinal)
                    || row_deadlines.iter().any(|edit| edit.armed.is_some_and(|armed| armed.event_id.is_nil()))
                {
                    return Err(invalid_frame());
                }
                BatchOutcome::Writes { branch, writes, adds, row_deadlines, erasures }
            }
            OutcomeV3::Refused(refusal) => {
                let expected =
                    system_time::assign(None, previous, TimeReq::Observed(frame.observed.0));
                if expected != Ok(frame.time.0) {
                    return Err(invalid_frame());
                }
                let refusal = match refusal {
                    TimeRefusalV1::OutsideEarly => Refusal::OutsideWindow(WindowSide::Early),
                    TimeRefusalV1::OutsideLate => Refusal::OutsideWindow(WindowSide::Late),
                    TimeRefusalV1::ClockExhausted => Refusal::ClockExhausted,
                };
                BatchOutcome::Refused(refusal)
            }
        };
        Ok(Self(PreparedBatch {
            predecessor,
            position: Version(frame.position),
            time: frame.time,
            observed: frame.observed,
            principal: frame.principal,
            retry_key: frame.retry_key,
            fingerprint: frame.fingerprint,
            outcome,
        }))
    }

    pub fn predecessor(&self) -> Head {
        self.0.predecessor()
    }

    pub fn head(&self) -> Head {
        Head {
            cut: Cut {
                database_id: self.predecessor().cut.database_id,
                through: self.0.position(),
            },
            time: Some(self.0.time()),
        }
    }

    pub fn observed(&self) -> Timestamp {
        self.0.observed()
    }

    pub fn fingerprint(&self) -> &Digest {
        self.0.fingerprint()
    }

    /// The receipt evidence this frame's record carries, its batch named by `frame_digest`.
    pub fn evidence(&self, frame_digest: Digest) -> Evidence {
        match self.outcome() {
            BatchOutcome::Writes { branch, adds, row_deadlines, erasures, .. } => Evidence::Applied {
                branch: *branch, batch_digest: frame_digest, adds: adds.clone(), row_deadlines: row_deadlines.clone(),
                erasures: erasures.clone(),
            },
            BatchOutcome::Refused(cause) => Evidence::Refused(*cause),
        }
    }

    pub fn principal(&self) -> &Digest {
        self.0.principal()
    }

    pub fn retry_key(&self) -> &[u8] {
        self.0.retry_key()
    }

    pub fn outcome(&self) -> &BatchOutcome {
        self.0.outcome()
    }

    /// Reconstruct the receipt at the original applied cut using the verified outer log record's digest.
    pub fn retained_receipt(
        &self,
        applied_head: Head,
        frame_digest: Digest,
    ) -> Result<RetainedReceipt> {
        if applied_head != self.head() {
            return Err(invalid_frame());
        }
        let recorded = self.evidence(frame_digest).recorded(applied_head).ok_or_else(invalid_frame)?;
        Ok(RetainedReceipt::Comparable {
            fingerprint: *self.0.fingerprint(),
            recorded,
        })
    }
}

fn invalid_frame() -> Anomaly {
    Anomaly::fault(
        "rtdb.adapter/invalid-submit-frame",
        "Invalid durable Submit frame",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submit_frame_checks_order_time_and_rejects_an_empty_applied_outcome() {
        let valid = || FrameV3::<Vec<u8>, Vec<Write>, Vec<AddResult>, Vec<RowDeadlineEdited>, Vec<[u8; 16]>> {
            database_id: [1; 32],
            predecessor_position: 5,
            predecessor_time: Some(Timestamp(100)),
            position: 6,
            time: Timestamp(101),
            observed: Timestamp(100),
            principal: [2; 32],
            retry_key: vec![3; 16],
            fingerprint: [4; 32],
            outcome: OutcomeV3::Refused(TimeRefusalV1::ClockExhausted),
        };
        let invalid = [
            FrameV3 {
                position: 7,
                ..valid()
            },
            FrameV3 {
                time: Timestamp::MAX,
                ..valid()
            },
            FrameV3 {
                time: Timestamp(100),
                ..valid()
            },
            FrameV3 {
                time: Timestamp(102),
                ..valid()
            },
            FrameV3 {
                retry_key: vec![3; 15],
                ..valid()
            },
            FrameV3 {
                outcome: OutcomeV3::Writes {
                    branch: Branch::Primary,
                    writes: vec![],
                    adds: vec![],
                    row_deadlines: vec![],
                    erasures: vec![],
                },
                ..valid()
            },
            FrameV3 {
                predecessor_time: None,
                time: Timestamp(100),
                outcome: OutcomeV3::Refused(TimeRefusalV1::ClockExhausted),
                ..valid()
            },
        ];
        assert!(
            SubmitFrame::decode(&encoding::encode_versioned(VERSION, &valid()).unwrap()).is_ok()
        );
        assert_eq!(
            SubmitFrame::decode(&encoding::encode_versioned(6, &valid()).unwrap()).unwrap_err().code,
            "rtdb.adapter/invalid-submit-frame",
            "a frame written before defines carried their lineage is refused"
        );
        assert_eq!(
            SubmitFrame::decode(&encoding::encode_versioned(5, &valid()).unwrap()).unwrap_err().code,
            "rtdb.adapter/invalid-submit-frame"
        );
        assert_eq!(
            SubmitFrame::decode(&encoding::encode_versioned(2, &valid()).unwrap()).unwrap_err().code,
            "rtdb.adapter/invalid-submit-frame"
        );
        for frame in invalid {
            let bytes = encoding::encode_versioned(VERSION, &frame).unwrap();
            assert_eq!(
                SubmitFrame::decode(&bytes).unwrap_err().code,
                "rtdb.adapter/invalid-submit-frame"
            );
        }

        let zero = AddResult { mutation_ordinal: 0, effective_delta: 0 };
        let applied = |adds| FrameV3 {
            outcome: OutcomeV3::Writes { branch: Branch::Primary, writes: vec![], adds, row_deadlines: Vec::<RowDeadlineEdited>::new(), erasures: Vec::new() },
            ..valid()
        };
        let one = encoding::encode_versioned(VERSION, &applied(vec![zero])).unwrap();
        let duplicate = encoding::encode_versioned(VERSION, &applied(vec![zero, zero])).unwrap();
        assert!(SubmitFrame::decode(&one).is_ok());
        assert_eq!(SubmitFrame::decode(&duplicate).unwrap_err().code, "rtdb.adapter/invalid-submit-frame");
    }
}
