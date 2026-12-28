//! One embedded decision per RTDB frame. A marker fixes the current projection
//! without consuming a decision number or changing the database version.
use std::io;

use bytes::{Buf, BufMut, BytesMut};
use rtdb_frame_evidence::frame_header::DecisionKind;
use rtdb_log::Frame;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, WriterEpoch};

use crate::decision_log::{Decision, Replay, Tip};

mod record_step;

const PREFIX: usize = 1 + 8 + 4;

pub(super) fn frame(
    database: DatabaseId, epoch: WriterEpoch, tip: Tip, kind: Option<DecisionKind>, body: &[u8],
) -> Frame {
    let mut buffer = BytesMut::with_capacity(PREFIX + body.len());
    buffer.put_u8(record_step::tag(kind));
    buffer.put_u64(tip.sequence);
    buffer.put_u32(tip.ordinal);
    buffer.put_slice(body);
    Frame { cut: Cut { database, version: tip.version }, epoch, body: buffer.freeze() }
}

pub(super) fn deliver(mut frame: Frame, prior: Tip, apply: &mut Replay<'_>) -> io::Result<Tip> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    if frame.body.len() < PREFIX { return Err(invalid()); }
    let byte = frame.body.get_u8();
    let next = Tip { version: frame.cut.version, sequence: frame.body.get_u64(), ordinal: frame.body.get_u32() };
    let Some(kind) = record_step::entry(byte, prior == next, frame.body.is_empty()).ok_or_else(invalid)? else {
        return Ok(prior);
    };
    let decision = Decision::new(prior, kind, next.version, &frame.body).ok_or_else(invalid)?;
    if decision.next() != next { return Err(invalid()); }
    apply(decision)?;
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Version;

    #[test]
    fn marker_and_decision_have_different_sequence_rules() {
        let start = Tip::birth(Version(3));
        let next = start.after(DecisionKind::Answers, Version(3)).unwrap();
        let make = |tip, kind| frame(DatabaseId([4; 16]), WriterEpoch(2), tip, kind, &[]);
        assert_eq!(deliver(make(start, None), start, &mut |_| panic!()).unwrap(), start);
        assert!(deliver(make(next, None), start, &mut |_| panic!()).is_err());
        assert_eq!(deliver(make(next, Some(DecisionKind::Answers)), start, &mut |_| Ok(())).unwrap(), next);
        assert!(deliver(make(start, Some(DecisionKind::Answers)), start, &mut |_| panic!()).is_err());
    }
}
