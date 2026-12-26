use std::{convert::Infallible, sync::LazyLock};

use bytes::Bytes;
use prost::Message;
use rtdb_wire::fields::{Rules, Schemas, adapter_extensions};

use crate::{
    ReadError, ReadError::Protocol, TypedKeyset, TypedReadPage, TypedReadRequest, TypedRowsAnswer,
    TypedValue, data::v1::{self as wire, custody::{check_footprints, sent}},
};

mod reply_step;
use reply_step::{Answer, Envelope, Evidence, Selection};

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

static SCHEMAS: LazyLock<Schemas<Infallible>> = LazyLock::new(|| {
    let descriptor = include_bytes!(concat!(env!("OUT_DIR"), "/adapter-descriptor.bin"));
    Schemas::of(&[(descriptor, MESSAGE_SIZES)], &Rules {
        extensions: &adapter_extensions,
        most: &|message, field| match (message, field) {
            (".rtdb.data.v1.ReadPage", "answers" | "cut" | "edep_evidence")
            | (".rtdb.data.v1.ReadReply", "page" | "refusal" | "database_id")
            | (".rtdb.data.v1.Answer", "rows" | "summary_footprint")
            | (".rtdb.data.v1.Answer.Rows", "footprint" | "resume" | "arrow_ipc")
            | (".rtdb.data.v1.ReadFootprint", "edep_evidence") => Some(1),
            (".rtdb.data.v1.Keyset", "values") => Some(2),
            _ => None,
        },
        admit: &|_| None,
    })
});

impl TypedReadRequest {
    /// Admit one unframed reply before exposing its Arrow bytes. No other query may share this page.
    pub fn admit_reply(&self, bytes: Bytes) -> Result<TypedReadPage, ReadError> {
        use wire::read_reply::Outcome;
        let schema = SCHEMAS.schema::<wire::ReadReply>().ok_or(Protocol("ReadReply has no descriptor"))?;
        let walked = SCHEMAS.walk(schema, &bytes, false).map_err(|_| Protocol("unread field in ReadReply"))?;
        // Bound both the frame and amplification by repeated nested messages before allocating the reply.
        if !reply_step::within_budget(walked.too_many, bytes.len(), walked.memory) {
            return Err(Protocol("ReadReply exceeds the analytical decoder's bounds"));
        }
        let reply = wire::ReadReply::decode(bytes).map_err(|_| Protocol("invalid ReadReply"))?;
        let page = match reply_step::envelope(reply.database_id.as_ref(), &self.database_id, reply.outcome) {
            Envelope::Foreign => return Err(ReadError::SelectionUnavailable),
            Envelope::Missing => return Err(Protocol("ReadReply has no outcome")),
            Envelope::Addressed(Outcome::Page(page)) => page,
            Envelope::Addressed(Outcome::Refusal(refusal)) => return Err(ReadError::from(refusal)),
        };
        if !reply_step::one_page(page.complete, page.speculative.is_some(), page.audit.is_some(), page.answers.len()) {
            return Err(Protocol("expected one complete, committed PrimaryRows answer"));
        }
        let cut = page.cut.as_ref().ok_or(Protocol("missing cut"))?.told().map_err(|_| Protocol("invalid cut"))?;
        let position = match reply_step::select_cut(&cut.database, &self.database_id, cut.position, self.at, cut.time_micros.is_some()) {
            Selection::Unavailable => return Err(ReadError::SelectionUnavailable),
            Selection::TimedGenesis => return Err(Protocol("genesis cannot have a commit time")),
            Selection::Exact(position) => position,
        };
        let certificate = page.evidence.as_ref().and_then(|e| e.certificate.as_ref());
        let opening = certificate.map(|c| matches!(&c.opening, Some(wire::cut_certificate::Opening::SingleLog(_))));
        let edep_evidence = match reply_step::page_evidence(opening, position, sent(page.edep_evidence.as_ref())) {
            Evidence::UnknownOpening => return Err(Protocol("unknown custody opening")),
            Evidence::Insufficient => return Err(Protocol("missing or insufficient custody observation")),
            Evidence::Observed(version) => version,
        };
        check_footprints(&page).map_err(Protocol)?;
        let answer = page.answers.into_iter().next().ok_or(Protocol("missing PrimaryRows answer"))?;
        let witnessed = answer.agrees_on_witness(false);
        let rows = match answer.answer {
            Some(wire::answer::Answer::Rows(rows)) => Some(reply_step::Rows {
                bytes: rows.arrow_ipc.len(),
                ranked_resume: rows.ranked_resume.is_some(),
                ranked_meta: rows.ranked_meta.is_some(),
                payload: (rows.arrow_ipc, rows.resume),
            }),
            _ => None,
        };
        let (arrow_ipc, cursor) = match reply_step::answer(witnessed, rows) {
            Answer::Unwitnessed => return Err(Protocol("PrimaryRows returned an unwitnessed footprint")),
            Answer::WrongShape => return Err(Protocol("expected a Rows answer")),
            Answer::Invalid => return Err(Protocol("invalid PrimaryRows answer")),
            Answer::Usable(payload) => payload,
        };
        let resume = cursor.map(resume).transpose()?;
        if let Some(next) = &resume {
            primary_keyset_strictly_advances(self.primary_rows.after.as_ref(), next)?;
        }
        Ok(TypedReadPage {
            cut, edep_evidence, complete: page.complete,
            answer: TypedRowsAnswer { arrow_ipc, resume },
        })
    }
}

fn resume(keyset: wire::Keyset) -> Result<TypedKeyset, ReadError> {
    use wire::typed_value::Value;
    let values = keyset.values.into_iter().map(|value| match value.value {
        Some(Value::Binary(key)) => Ok(TypedValue::Binary(key.to_vec())),
        Some(Value::TimestampMicros(start)) => Ok(TypedValue::TimestampMicros(start)),
        _ => Err(Protocol("invalid PrimaryRows resume value")),
    }).collect::<Result<_, _>>()?;
    Ok(TypedKeyset { values })
}

/// A page can end early without a row, but its storage key and optional valid time must advance.
fn primary_keyset_strictly_advances(previous: Option<&TypedKeyset>, next: &TypedKeyset) -> Result<(), ReadError> {
    fn position(cursor: &TypedKeyset) -> Result<(&[u8], Option<i64>), ReadError> {
        let key = match cursor.values.first() {
            Some(TypedValue::Binary(bytes)) => Some(bytes.as_slice()),
            _ => None,
        };
        let start = match cursor.values.get(1) {
            Some(TypedValue::TimestampMicros(time)) => Some(*time),
            _ => None,
        };
        reply_step::cursor_position(cursor.values.len(), key, start)
            .ok_or(Protocol("malformed PrimaryRows resume keyset"))
    }
    let next = position(next)?;
    if let Some(previous) = previous {
        let previous = position(previous)?;
        if !reply_step::advances(previous.0, next.0, previous.1, next.1) {
            return Err(Protocol("PrimaryRows resume cursor did not advance"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Selection, reply_step::{select_cut, within_budget}};

    #[test]
    fn a_later_key_cannot_gain_or_drop_a_valid_time() {
        use super::{TypedKeyset, TypedValue::*, primary_keyset_strictly_advances};
        let earlier = TypedKeyset { values: vec![Binary(vec![1])] };
        let later = TypedKeyset { values: vec![Binary(vec![2])] };
        let first = TypedKeyset { values: vec![Binary(vec![1]), TimestampMicros(i64::MIN)] };
        let last = TypedKeyset { values: vec![Binary(vec![1]), TimestampMicros(i64::MAX)] };
        assert!(primary_keyset_strictly_advances(Some(&earlier), &later).is_ok());
        assert!(primary_keyset_strictly_advances(Some(&first), &last).is_ok());
        assert!(primary_keyset_strictly_advances(Some(&last), &later).is_err());
        let later_timed = TypedKeyset { values: vec![Binary(vec![2]), TimestampMicros(0)] };
        assert!(primary_keyset_strictly_advances(Some(&earlier), &later_timed).is_err());
    }

    #[test]
    fn even_a_first_cursor_requires_exactly_a_key_and_optional_valid_time() {
        use super::{TypedKeyset, TypedValue::*, primary_keyset_strictly_advances};
        let key = Binary(vec![0]);
        let time = TimestampMicros(i64::MIN);
        let accepts = |values| primary_keyset_strictly_advances(None, &TypedKeyset { values }).is_ok();
        assert!(!accepts(vec![]));
        assert!(!accepts(vec![Binary(vec![])]));
        assert!(!accepts(vec![time.clone(), key.clone()]));
        assert!(!accepts(vec![key.clone(), key.clone()]));
        assert!(!accepts(vec![key.clone(), time.clone(), time.clone()]));
        assert!(accepts(vec![key.clone()]));
        assert!(accepts(vec![key, time]));
    }

    #[test]
    fn both_reply_budgets_are_inclusive_and_repetition_is_independent() {
        let frame = 64 << 20;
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
