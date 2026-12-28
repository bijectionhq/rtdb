//! A buffered client write as submitted, and its fingerprint.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod write_intent_step;
use write_intent_step::{self as step, IntentVerb};

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::documents::{ArrowDocuments, Documents};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, walks}};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{
    transaction_api::submission::{SubmitOptions, UserMetadata},
    values::{SqlArguments, SqlBinding, TxOp},
};

/// A buffered client write request as submitted: the canonical value fingerprinted
/// before resolution and re-resolved on conflict.
#[derive(Clone, Debug)]
pub struct WriteIntent {
    pub operations: Vec<TxOp>,
    pub options: SubmitOptions,
}

impl WriteIntent {
    pub fn new(operations: Vec<TxOp>, options: SubmitOptions) -> Self {
        Self { operations, options }
    }

    /// SHA-256 of the intent's canonical value, under the `rtdb.write-intent.v3` domain tag, so every re-resolution
    /// of the same intent, and every resend of the same request, has the same fingerprint.
    ///
    /// The canonical value is the request as values, not as any transport layout: each operation is its verb, its
    /// table, its valid-time bounds and its documents, ids or SQL text and argument rows, and row and Arrow documents
    /// with the same cells are one value.
    /// Version 2 replaced the source-log envelope that version 1 hashed, so a retry digest taken before that cutover
    /// does not match one taken after it.
    pub fn fingerprint(&self, memory: &Arc<MemoryBudget>) -> Result<[u8; 32]> {
        intent_fingerprint(&self.operations, &self.options, memory)
    }
}

/// [`WriteIntent::fingerprint`] of a request whose operations stay with the caller.
pub fn intent_fingerprint(operations: &[TxOp], options: &SubmitOptions, memory: &Arc<MemoryBudget>) -> Result<[u8; 32]> {
    let mut digest = IntentDigest(Sha256::new());
    digest.0.update(WRITE_INTENT_DOMAIN);
    let SubmitOptions { default_tz, system_time, user, user_metadata } = options;
    digest.put(&step::option_fields(default_tz, system_time.as_ref(), user.as_ref()))?;
    digest.put(&user_metadata.as_ref().map(UserMetadata::value))?;
    digest.put(&operations.len())?;
    walks::each(&mut digest, operations.iter(), |digest: &mut IntentDigest, operation| digest.operation(operation, memory))?;
    Ok(digest.0.finalize().into())
}

const WRITE_INTENT_DOMAIN: &[u8] = b"rtdb.write-intent.v3\0";

/// The fingerprint's hash, fed the canonical value one bincode-encoded field at a time.
struct IntentDigest(Sha256);

impl std::io::Write for IntentDigest {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

impl IntentDigest {
    fn put<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        bincode::serialize_into(&mut *self, value)
            .map_err(|error| Anomaly::from_code(crate::errors::WRITE_INTENT_DIGEST, error.to_string()))
    }

    fn operation(&mut self, operation: &TxOp, memory: &Arc<MemoryBudget>) -> Result<()> {
        match operation {
            TxOp::Sql { sql, args, binding } => self.sql(sql, binding.as_deref(), args.as_ref()),
            TxOp::PutDocs { table, documents, valid_from, valid_to } =>
                self.rows(IntentVerb::Put, table, *valid_from, *valid_to, documents),
            TxOp::InsertDocs { table, documents, valid_from, valid_to } =>
                self.rows(IntentVerb::Insert, table, *valid_from, *valid_to, documents),
            TxOp::PatchDocs { table, documents, valid_from, valid_to } =>
                self.rows(IntentVerb::Patch, table, *valid_from, *valid_to, documents),
            TxOp::PutArrowDocs { table, documents } =>
                self.arrow(IntentVerb::Put, table, None, None, documents, memory),
            TxOp::WriteArrowDocs { table, documents, write, valid_from, valid_to } =>
                self.arrow(step::document_verb(*write), table, *valid_from, *valid_to, documents, memory),
            TxOp::DeleteDocs { table, ids, valid_from, valid_to } =>
                self.put(&step::delete_fields(table, *valid_from, *valid_to, ids.ids())),
            TxOp::EraseDocs { table, ids } => self.put(&step::erase_fields(table, ids.ids())),
        }
    }

    fn sql(&mut self, sql: &str, binding: Option<&SqlBinding>, args: Option<&SqlArguments>) -> Result<()> {
        // Resolution can reach different tables on a resend of the same request.
        let meant = step::binding_fields(binding.map(|b| (&b.search_path, &b.timezone, &b.tables)));
        self.put(&step::sql_header(sql, meant))?;
        let Some(args) = args else { return self.put(&false) };
        self.put(&step::argument_header(args.types(), args.row_count()))?;
        for row in args.rows() { self.put(&*row?)?; }
        Ok(())
    }

    fn rows(
        &mut self, verb: IntentVerb, table: &TableRef, valid_from: Option<Timestamp>, valid_to: Option<Timestamp>,
        documents: &Documents,
    ) -> Result<()> {
        self.put(&step::document_header(verb, table, valid_from, valid_to, documents.rows().len()))?;
        walks::each(self, documents.rows().iter(), |digest: &mut Self, document| digest.put(document))
    }

    fn arrow(
        &mut self, verb: IntentVerb, table: &TableRef, valid_from: Option<Timestamp>, valid_to: Option<Timestamp>,
        documents: &ArrowDocuments, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        self.put(&step::document_header(verb, table, valid_from, valid_to, documents.row_count()))?;
        // One row is read at a time, so the digest holds no more than one decoded document.
        (0..documents.row_count()).try_for_each(|row| match step::one_document(documents.document_at(row, memory)?.rows()) {
            Some(document) => self.put(document),
            None => Err(Anomaly::from_code(crate::errors::WRITE_INTENT_DIGEST, "One Arrow row reads back as one document")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_intent_fingerprint_is_deterministic_and_sensitive_to_operations_and_options() {
        let memory = MemoryBudget::new(1 << 20);
        let first = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)],
            SubmitOptions::default(),
        );
        let same = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)],
            SubmitOptions::default(),
        );
        let other_op = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (2)".into(), None)],
            SubmitOptions::default(),
        );
        let other_tz = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)],
            SubmitOptions { default_tz: "America/New_York".into(), ..SubmitOptions::default() },
        );

        let digest = first.fingerprint(&memory).unwrap();
        assert_eq!(digest, same.fingerprint(&memory).unwrap());
        assert_ne!(digest, other_op.fingerprint(&memory).unwrap());
        assert_ne!(digest, other_tz.fingerprint(&memory).unwrap());

        let bound = |schema: &str, tables| WriteIntent::new(vec![TxOp::bound_sql("INSERT INTO docs (_id) VALUES (1)".into(), None, Arc::new(
            SqlBinding { search_path: vec![schema.into()], tables, ..SqlBinding::in_public() },
        ))], SubmitOptions::default()).fingerprint(&memory).unwrap();
        assert_ne!(bound("app", Vec::new()), bound("public", Vec::new()), "the text names another table");
        assert_eq!(bound("app", Vec::new()), bound("app", vec![(TableRef::new("app", "docs"), true)]), "a resend finds what the first send made");
    }

    #[test]
    fn write_intent_fingerprint_is_the_documents_value_not_their_layout() {
        use crate::values::ArrowDocumentWrite;
        use rtdb_storage_encoding::{ordered::StructFields, value::Value};

        let memory = MemoryBudget::new(1 << 20);
        let table = TableRef::new("public", "docs");
        let rows = Documents::new(vec![StructFields::from([
            ("_id".to_owned(), Value::I64(1)), ("v".to_owned(), Value::Utf8("x".into())),
        ])], &memory).unwrap();
        let arrow = ArrowDocuments::from_rows(&rows, &memory).unwrap();
        let intent = |operation| WriteIntent::new(vec![operation], SubmitOptions::default()).fingerprint(&memory).unwrap();
        let put = intent(TxOp::PutDocs { table: table.clone(), documents: rows.clone(), valid_from: None, valid_to: None });

        let insert = intent(TxOp::InsertDocs { table: table.clone(), documents: rows.clone(), valid_from: None, valid_to: None });
        let patch = intent(TxOp::PatchDocs { table: table.clone(), documents: rows.clone(), valid_from: None, valid_to: None });
        let arrow_intent = |write| intent(TxOp::WriteArrowDocs {
            table: table.clone(), documents: arrow.clone(), write, valid_from: None, valid_to: None,
        });
        assert_eq!(put, arrow_intent(ArrowDocumentWrite::Put));
        assert_eq!(insert, arrow_intent(ArrowDocumentWrite::Insert));
        assert_eq!(patch, arrow_intent(ArrowDocumentWrite::Patch));
        assert_eq!(put, intent(TxOp::PutArrowDocs { table: table.clone(), documents: arrow }));
        assert_ne!(put, insert);
        assert_ne!(put, patch);
        assert_ne!(insert, patch);
        assert_ne!(put, intent(TxOp::PutDocs { table, documents: rows, valid_from: Some(Timestamp(1)), valid_to: None }));
    }
}
