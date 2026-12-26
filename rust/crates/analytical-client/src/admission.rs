use std::{convert::Infallible, sync::LazyLock};

use bytes::Bytes;
use prost::Message;
use rtdb_value::custody_observation::observed;
use rtdb_wire::fields::{Rules, Schemas, adapter_extensions};

use crate::{
    ReadError, ReadError::Protocol, TypedKeyset, TypedReadPage, TypedReadRequest, TypedRowsAnswer,
    TypedValue, data::v1::{self as wire, custody::{check_footprints, sent}},
};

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
        if walked.too_many || bytes.len() > 64 << 20 || walked.memory > 128 << 20 {
            return Err(Protocol("ReadReply exceeds the analytical decoder's bounds"));
        }
        let reply = wire::ReadReply::decode(bytes).map_err(|_| Protocol("invalid ReadReply"))?;
        if reply.database_id.as_ref() != self.database_id {
            return Err(ReadError::SelectionUnavailable);
        }
        let page = match reply.outcome {
            Some(Outcome::Page(page)) => page,
            Some(Outcome::Refusal(refusal)) => return Err(ReadError::from(refusal)),
            None => return Err(Protocol("ReadReply has no outcome")),
        };
        if !page.complete || page.speculative.is_some() || page.audit.is_some() || page.answers.len() != 1 {
            return Err(Protocol("expected one complete, committed PrimaryRows answer"));
        }
        let cut = page.cut.as_ref().ok_or(Protocol("missing cut"))?.told().map_err(|_| Protocol("invalid cut"))?;
        if cut.database != self.database_id || cut.position != self.at {
            return Err(ReadError::SelectionUnavailable);
        }
        if cut.position == 0 && cut.time_micros.is_some() {
            return Err(Protocol("genesis cannot have a commit time"));
        }
        if let Some(certificate) = page.evidence.as_ref().and_then(|e| e.certificate.as_ref())
            && !matches!(&certificate.opening, Some(wire::cut_certificate::Opening::SingleLog(_)))
        {
            return Err(Protocol("unknown custody opening"));
        }
        let edep_evidence = observed(sent(page.edep_evidence.as_ref()), cut.position)
            .map_err(|_| Protocol("missing or insufficient custody observation"))?;
        check_footprints(&page).map_err(Protocol)?;
        let answer = page.answers.into_iter().next().ok_or(Protocol("missing PrimaryRows answer"))?;
        if !answer.agrees_on_witness(false) {
            return Err(Protocol("PrimaryRows returned an unwitnessed footprint"));
        }
        let Some(wire::answer::Answer::Rows(rows)) = answer.answer else {
            return Err(Protocol("expected a Rows answer"));
        };
        if rows.arrow_ipc.is_empty() || rows.ranked_resume.is_some() || rows.ranked_meta.is_some() {
            return Err(Protocol("invalid PrimaryRows answer"));
        }
        let resume = rows.resume.map(resume).transpose()?;
        if let Some(next) = &resume {
            primary_keyset_strictly_advances(self.primary_rows.after.as_ref(), next)?;
        }
        Ok(TypedReadPage {
            cut, edep_evidence, complete: page.complete,
            answer: TypedRowsAnswer { arrow_ipc: rows.arrow_ipc, resume },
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
        match cursor.values.as_slice() {
            [TypedValue::Binary(key)] if !key.is_empty() => Ok((key, None)),
            [TypedValue::Binary(key), TypedValue::TimestampMicros(start)] if !key.is_empty() => Ok((key, Some(*start))),
            _ => Err(Protocol("malformed PrimaryRows resume keyset")),
        }
    }
    let next = position(next)?;
    if let Some(previous) = previous {
        let previous = position(previous)?;
        if previous.1.is_some() != next.1.is_some() || next <= previous {
            return Err(Protocol("PrimaryRows resume cursor did not advance"));
        }
    }
    Ok(())
}
