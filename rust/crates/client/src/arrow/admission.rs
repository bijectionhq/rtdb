//! Admits one reply to a page of a scan before its Arrow bytes are read.
use bytes::Bytes;
use rtdb_adapter_api::{v1::{query_frame::Outcome, tables as wire}, evidence::retired_wire::Walked, typed::table_versions::cut_from_wire};
use rtdb_read::filter::Keyset;
use rtdb_schema::model::{F64, Value};
use rtdb_storage_encoding::coord::{DatabaseId, TimedCut, Version};

use super::{refusal::ReadError::{self, Protocol}, request_step::{self, CursorTerm, Scalar, write_term}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_step;
use reply_step::{Answer, Envelope, Selection};

/// Bounds both the frame and the amplification by repeated nested messages before the reply is allocated.
pub(super) fn affordable(frame: usize, walked: &Walked) -> bool {
    reply_step::within_budget(walked.too_many, frame, walked.memory)
}

/// The page that a request asked for. No other query shares it.
pub(super) struct Asked<'a> {
    pub(super) database: DatabaseId,
    pub(super) at: Version,
    pub(super) after: Option<&'a Keyset>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Admitted {
    pub(super) cut: TimedCut,
    pub(super) arrow_ipc: Bytes,
    pub(super) resume: Option<Keyset>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Reply {
    Page(Admitted),
    Refused(wire::Refusal),
}

impl Asked<'_> {
    fn page_position(&self, page: &wire::ReadPage) -> Result<u64, ReadError> {
        let database = &self.database.0;
        if !reply_step::one_page(page.complete, page.speculative.is_some(), page.audit.is_some(), page.answers.len()) {
            return Err(Protocol("expected one complete, committed PrimaryRows answer"));
        }
        let named = page.cut.as_ref().ok_or(Protocol("missing cut"))?;
        let cut = named.told().map_err(|_| Protocol("invalid cut"))?;
        let position = match reply_step::select_cut(&cut.database, database, cut.position, self.at.0, cut.time_micros.is_some()) {
            Selection::Unavailable => return Err(ReadError::SelectionUnavailable),
            Selection::TimedGenesis => return Err(Protocol("genesis cannot have a commit time")),
            Selection::Exact(position) => position,
        };
        Ok(position)
    }

    pub(super) fn admit(&self, reply: rtdb_adapter_api::v1::QueryFrame) -> Result<Reply, ReadError> {
        match self.addressed(reply)? {
            Outcome::Lookup(_) | Outcome::ArrowIpc(_) | Outcome::Trailer(_) => Err(Protocol("unexpected query frame")),
            Outcome::Page(page) => self.admit_cut(page),
            Outcome::Refusal(refusal) => Ok(Reply::Refused(refusal)),
        }
    }

    /// The outcome of a reply about the requested database.
    fn addressed(&self, reply: rtdb_adapter_api::v1::QueryFrame) -> Result<Outcome, ReadError> {
        match reply_step::envelope(reply.database_id.as_ref(), &self.database.0, reply.outcome) {
            Envelope::Foreign => Err(ReadError::SelectionUnavailable),
            Envelope::Missing => Err(Protocol("ReadReply has no outcome")),
            Envelope::Addressed(outcome) => Ok(outcome),
        }
    }

    /// Admits a page at the selected cut, whose certificate opens a single log.
    fn admit_cut(&self, page: wire::ReadPage) -> Result<Reply, ReadError> {
        self.page_position(&page)?;
        let certificate = page.evidence.as_ref().and_then(|e| e.certificate.as_ref());
        let opening = certificate.map(|c| matches!(&c.opening, Some(wire::cut_certificate::Opening::SingleLog(_))));
        if !reply_step::known_opening(opening) { return Err(Protocol("unknown cut opening")); }
        self.admit_page(page)
    }

    fn admit_page(&self, page: wire::ReadPage) -> Result<Reply, ReadError> {
        let named = page.cut.as_ref().ok_or(Protocol("missing cut"))?;
        let answer = page.answers.into_iter().next().ok_or(Protocol("missing PrimaryRows answer"))?;
        let witnessed = answer.agrees_on_witness(false);
        let (arrow_ipc, cursor) = usable_rows(witnessed, sent_rows(answer.answer))?;
        let resume = cursor.map(resume).transpose()?;
        if let Some(next) = &resume {
            strictly_advances(self.after, next)?;
        }
        let cut = cut_from_wire(named).map_err(|_| Protocol("a commit without its time"))?;
        Ok(Reply::Page(Admitted { cut, arrow_ipc, resume }))
    }
}

/// The Arrow bytes of an answer and the cursor behind them.
type Payload = (Bytes, Option<wire::Keyset>);

/// The rows of an answer. None for an answer of another shape.
fn sent_rows(answer: Option<wire::answer::Answer>) -> Option<reply_step::Rows<Payload>> {
    match answer {
        Some(wire::answer::Answer::Rows(rows)) => Some(reply_step::Rows {
            bytes: rows.arrow_ipc.len(),
            ranked_resume: rows.ranked_resume.is_some(),
            ranked_meta: rows.ranked_meta.is_some(),
            payload: (rows.arrow_ipc, rows.resume),
        }),
        _ => None,
    }
}

fn usable_rows(witnessed: bool, rows: Option<reply_step::Rows<Payload>>) -> Result<Payload, ReadError> {
    match reply_step::answer(witnessed, rows) {
        Answer::Unwitnessed => Err(Protocol("PrimaryRows returned an unwitnessed footprint")),
        Answer::WrongShape => Err(Protocol("expected a Rows answer")),
        Answer::Invalid => Err(Protocol("invalid PrimaryRows answer")),
        Answer::Usable(payload) => Ok(payload),
    }
}

fn resume(keyset: wire::Keyset) -> Result<Keyset, ReadError> {
    use wire::typed_value::Value as Sent;
    let values = keyset.values.into_iter().map(|value| match value.value {
        Some(Sent::Binary(key)) => Ok(Value::Binary(key.to_vec())),
        Some(Sent::TimestampMicros(start)) => Ok(Value::Timestamp(start)),
        _ => Err(Protocol("invalid PrimaryRows resume value")),
    }).collect::<Result<_, _>>()?;
    Ok(Keyset(values))
}

/// The value as a cursor of primary keys can hold it. A cursor holds no value of another type.
fn scalar(value: &Value) -> Option<Scalar<'_>> {
    Some(match value {
        Value::Binary(bytes) => write_term(CursorTerm::Key(bytes)),
        Value::Timestamp(time) => write_term(CursorTerm::Start(*time)),
        Value::Id(bytes) => Scalar::Id(bytes),
        Value::Null => Scalar::Null,
        other => return non_key_scalar(other),
    })
}

fn non_key_scalar(value: &Value) -> Option<Scalar<'_>> {
    Some(match value {
        Value::Bool(value) => Scalar::Bool(*value),
        Value::Int64(value) => Scalar::Int64(*value),
        Value::Float64(F64(value)) => Scalar::Float64(value.to_bits()),
        Value::Utf8(text) => Scalar::Utf8(text),
        _ => return None,
    })
}

/// A page can end early without a row, but its storage key and optional valid time must advance.
pub(super) fn strictly_advances(previous: Option<&Keyset>, next: &Keyset) -> Result<(), ReadError> {
    use reply_step::Progress;

    fn position(cursor: &Keyset) -> reply_step::Cursor<'_> {
        reply_step::cursor_position(
            cursor.0.len(),
            cursor.0.first().and_then(scalar),
            cursor.0.get(1).and_then(scalar),
        )
    }

    match reply_step::progress(previous.map(position), position(next)) {
        Progress::Malformed => Err(Protocol("malformed PrimaryRows resume keyset")),
        Progress::Stalled => Err(Protocol("PrimaryRows resume cursor did not advance")),
        Progress::Forward => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::{Selection, reply_step::{select_cut, within_budget}};

    #[test]
    fn a_later_key_cannot_gain_or_drop_a_valid_time() {
        use super::{Keyset, Value::*, strictly_advances};
        let earlier = Keyset(vec![Binary(vec![1])]);
        let later = Keyset(vec![Binary(vec![2])]);
        let first = Keyset(vec![Binary(vec![1]), Timestamp(i64::MIN)]);
        let last = Keyset(vec![Binary(vec![1]), Timestamp(i64::MAX)]);
        assert!(strictly_advances(Some(&earlier), &later).is_ok());
        assert!(strictly_advances(Some(&first), &last).is_ok());
        assert!(strictly_advances(Some(&last), &later).is_err());
        let later_timed = Keyset(vec![Binary(vec![2]), Timestamp(0)]);
        assert!(strictly_advances(Some(&earlier), &later_timed).is_err());
    }

    #[test]
    fn even_a_first_cursor_requires_exactly_a_key_and_optional_valid_time() {
        use super::{Keyset, Value::*, strictly_advances};
        let key = Binary(vec![0]);
        let time = Timestamp(i64::MIN);
        let accepts = |values| strictly_advances(None, &Keyset(values)).is_ok();
        assert!(!accepts(vec![]));
        assert!(!accepts(vec![Binary(vec![])]));
        assert!(!accepts(vec![Id(vec![0])]));
        assert!(!accepts(vec![key.clone(), Int64(0)]));
        assert!(!accepts(vec![time.clone(), key.clone()]));
        assert!(!accepts(vec![key.clone(), key.clone()]));
        assert!(!accepts(vec![key.clone(), time.clone(), time.clone()]));
        assert!(accepts(vec![key.clone()]));
        assert!(accepts(vec![key, time]));
    }

    #[test]
    fn both_reply_budgets_are_inclusive_and_repetition_is_independent() {
        let frame = rtdb_wire::limits::MAX_MESSAGE_BYTES;
        let memory = 128 << 20;
        assert!(within_budget(false, frame, memory));
        assert!(!within_budget(false, frame + 1, 0));
        assert!(!within_budget(false, 0, memory + 1));
        assert!(!within_budget(true, 0, 0));
    }

    #[test]
    fn selection_mismatch_precedes_genesis_validation() {
        let selected = &[7; 16];
        assert!(matches!(select_cut(&[8; 16], selected, 0, 0, true), Selection::Unavailable));
        assert!(matches!(select_cut(&[], &[], 0, 0, false), Selection::Unavailable));
        assert!(matches!(select_cut(selected, selected, 0, 1, true), Selection::Unavailable));
        assert!(matches!(select_cut(selected, selected, 0, 0, true), Selection::TimedGenesis));
        assert!(matches!(select_cut(selected, selected, 0, 0, false), Selection::Exact(0)));
    }
}
