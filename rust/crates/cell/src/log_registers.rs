use std::sync::Arc;

use bytes::Bytes;
use rtdb_effects::Monotonic;
use logkeeper::{Condition, HintStore, RegisterError, RegisterStore, Tag};
use logkeeper_contract::BoxFuture;
use rtdb_store::directory::{OUTCOME_UNKNOWN, RegisterObjects};
use rtdb_log::head_feed::TaggedSummary;
use rtdb_store::{Condition as RegisterCondition, PutOutcome, TaggedRead};
use rtdb_value::error::{Anomaly, AnomalyCategory};

/// The byte-store adapter for Logkeeper heads, keeper hints and head feed registers.
pub struct LogRegisters {
    objects: RegisterObjects,
    monotonic: Arc<dyn Monotonic>,
}

impl LogRegisters {
    pub fn new(objects: RegisterObjects, monotonic: Arc<dyn Monotonic>) -> Self { Self { objects, monotonic } }
}

fn keeper_tag(tag: rtdb_store::Tag) -> std::result::Result<Tag, RegisterError> {
    tag.entity_tag().map(|etag| Tag(etag.to_owned()))
        .ok_or_else(|| RegisterError::Failed("Logkeeper registers require an entity tag".into()))
}

fn register_error(error: Anomaly) -> RegisterError {
    if error.code == OUTCOME_UNKNOWN {
        RegisterError::Ambiguous
    } else if error.category == AnomalyCategory::Busy {
        RegisterError::Busy
    } else {
        RegisterError::Failed(format!("{}: {}", error.code, error.message.unwrap_or_default()))
    }
}

impl RegisterStore for LogRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let held = self.objects.get_tagged(key).await.map_err(register_error)?;
            held.map(|(bytes, tag)| Ok((bytes, keeper_tag(tag)?))).transpose()
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            let expect = match condition {
                Condition::Absent => RegisterCondition::Absent,
                Condition::Matches(tag) => RegisterCondition::Matches(rtdb_store::Tag::new(tag.0)),
            };
            match self.objects.put_if(key, bytes, expect).await.map_err(register_error)? {
                PutOutcome::Applied(tag) => keeper_tag(tag),
                PutOutcome::Conflict => Err(RegisterError::Lost),
            }
        })
    }
}

impl rtdb_log::head_feed::FeedRegisters for LogRegisters {
    fn runtime_now(&self) -> std::time::Instant { self.monotonic.now().into_std() }

    fn list_heads<'a>(&'a self, prefix: &'a str, after: &'a str, limit: usize) -> BoxFuture<'a, Result<Vec<String>, RegisterError>> {
        Box::pin(async move { self.objects.list(prefix, Some(after), limit).await.map_err(register_error) })
    }

    fn read_tagged<'a>(&'a self, key: &'a str, tag: &'a Tag) -> BoxFuture<'a, std::result::Result<TaggedSummary, RegisterError>> {
        Box::pin(async move {
            let tag = rtdb_store::Tag::new(tag.0.clone());
            Ok(match self.objects.read_tagged(key, &tag).await.map_err(register_error)? {
                TaggedRead::Missing => TaggedSummary::Missing,
                TaggedRead::Unchanged => TaggedSummary::Unchanged,
                TaggedRead::Changed(bytes, tag) => TaggedSummary::Changed(bytes, keeper_tag(tag)?),
            })
        })
    }

    fn feed_key<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, std::result::Result<Vec<u8>, RegisterError>> {
        Box::pin(async move {
            let id = rtdb_log::log_address::database(db);
            let registers = rtdb_store::directory::Registers::on(self.objects.clone());
            let birth = registers.named_records().named(&rtdb_store::directory::Cell::new(db.cell.as_str()), rtdb_store::directory::Db(id))
                .await.map_err(register_error)?;
            Ok(birth.map_or_else(|| id.as_bytes().to_vec(), |record| record.value.feed_key))
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
        Box::pin(async move { self.objects.delete(key).await.map_err(register_error) })
    }
}

impl HintStore for LogRegisters {
    fn get<'a>(&'a self, key: String) -> BoxFuture<'a, std::result::Result<Option<Vec<u8>>, RegisterError>> {
        Box::pin(async move { Ok(self.objects.get_tagged(&key).await.map_err(register_error)?.map(|(bytes, _)| bytes.to_vec())) })
    }
}
