use std::{collections::BTreeSet, io::Write};
use rtdb_catalog::PublishRecord;
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_format::table_keys::TrieKey;
use rtdb_blob::key::ObjectKey;
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, object::{ObjectName, PhysicalObjectName, published_object_key}, key_id::KeyId}, rtdb_reclaim::unit_evidence::Evidence};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[allow(clippy::indexing_slicing, reason = "The label scan proves its index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failure_step;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct CompactionFailure {
    pub event: &'static str,
    /// Qualified table name in `schema/table` form.
    pub table: String,
    pub output_trie_key: String,
    pub anomaly_code: String,
    pub anomaly_category: AnomalyCategory,
    pub operation: Option<String>,
    /// Relative requested storage key, excluding provider endpoints and local root paths.
    pub object_key: Option<String>,
    /// True for an anomaly of kind `Forbidden(PermissionDenied)`, such as storage's `rtdb.storage/permission-denied`.
    pub permission_denied: bool,
    /// Lowercase SHA-256 of a present message's UTF-8 bytes; absent messages serialize as JSON null.
    pub message_sha256: Option<String>,
}

impl CompactionFailure {
    /// Captures the job identity and typed error classification without retaining the message or arbitrary context.
    /// Only nonempty operation names containing lowercase ASCII letters, underscores or hyphens and validated object keys are retained.
    pub fn new(table: &TableRef, output: &TrieKey, error: &Anomaly) -> Self {
        let operation = error.context.get("operation").and_then(serde_json::Value::as_str)
            .filter(|value| failure_step::operation_label(value.as_bytes()))
            .map(str::to_owned);
        let object_key = error.context.get("key").and_then(serde_json::Value::as_str)
            .and_then(|key| ObjectKey::new(key).ok()).map(|key| key.to_string());
        let message_sha256 = error.message.as_ref()
            .map(|message| rtdb_value::ordered_hex::hex_bytes(&Sha256::digest(message.as_bytes())));
        Self { event: "compaction_failed", table: table.schema_and_table(), output_trie_key: output.to_string(),
            anomaly_code: error.code.name.to_owned(), anomaly_category: error.category(), operation, object_key,
            permission_denied: error.is(&rtdb_blob::error::PERMISSION_DENIED.kind), message_sha256 }
    }

    /// Writes one JSON object followed by a newline; write failures are returned to the caller.
    pub fn write_json_line(&self, mut output: impl Write) -> std::io::Result<()> {
        serde_json::to_writer(&mut output, self).map_err(std::io::Error::other)?;
        output.write_all(b"\n")
    }
}

/// A stored row with a cell that cannot be read, by its page in the file and its internal id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnjudgedRow {
    pub page: u64,
    pub iid: String,
    /// The column of the cell. Without one the cell is that of the row's units.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// Where the cell lies if not in this file: another version of the row, which the index entries are made of too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elsewhere: Option<String>,
}

impl UnjudgedRow {
    pub(crate) fn new(page: usize, iid: rtdb_value::id::Iid, column: Option<String>) -> Self {
        Self { page: failure_step::page_number(page), iid: iid.to_string(), column, elsewhere: None }
    }
}

/// The row and its cell, as the refusal and the operator's report name them.
impl std::fmt::Display for UnjudgedRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "the row {}, whose ", self.iid)?;
        match &self.column { Some(column) => write!(formatter, "column {column}")?, None => formatter.write_str("units")? }
        if let Some(place) = &self.elsewhere { write!(formatter, " of another version in {place}")?; }
        formatter.write_str(" cannot be read")
    }
}

/// One input a rewrite could not account for, as the refusal carries it from the worker to the writer. None of it is
/// user data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnaccountedFile {
    /// The store key of the file's data object.
    pub file: String,
    pub trie: String,
    /// The rows the file records.
    pub recorded: Option<u64>,
    /// The rows the rewrite read, where the refusal is of this file alone.
    pub read: Option<u64>,
    /// The first row that no rewrite can judge, where that is why the file is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unjudged: Option<UnjudgedRow>,
}

impl UnaccountedFile {
    /// What the refusal says of the units of the file's rows. A file that is refused for another reason can be judged by
    /// another build or a later try.
    pub(crate) const fn evidence(&self) -> Evidence {
        match failure_step::file_evidence(self.unjudged.is_some()) {
            failure_step::FileEvidence::Aside => Evidence::Aside,
            failure_step::FileEvidence::Again => Evidence::Again,
        }
    }

    /// Where an anomaly carries the files it refuses. A kind's own code replaces the declared code on the wire, so the
    /// writer knows the refusal by this.
    const CONTEXT: &'static str = "unaccounted_files";

    pub(crate) fn new(name: ObjectName, trie: &TrieKey, recorded: Option<u64>, read: Option<u64>) -> Result<Self> {
        Ok(Self { file: published_object_key(name)?, trie: trie.to_string(), recorded, read, unjudged: None })
    }

    /// The refusal of a rewrite of the file `name`, which holds `row`.
    pub(crate) fn unjudged(name: ObjectName, trie: &TrieKey, recorded: Option<u64>, row: UnjudgedRow) -> Anomaly {
        let message = format!("Page {} of {trie} holds {row}", row.page);
        match Self::holding(name, trie, recorded, row) { Ok(file) => Self::refuse(message, &[file]), Err(error) => error }
    }

    /// The file `name` by the first of its rows with a cell that cannot be read.
    pub(crate) fn holding(name: ObjectName, trie: &TrieKey, recorded: Option<u64>, row: UnjudgedRow) -> Result<Self> {
        Ok(Self { unjudged: Some(row), ..Self::new(name, trie, recorded, None)? })
    }

    /// `error`, which ended the writing of a rewrite, or the refusal of `unread` for it, the inputs with a cell that no reader
    /// decodes. Such a cell cannot be written under another type than its own. The file is then set aside, and its trial takes it
    /// alone, under the types it has. An error that passes, or that says itself what to do, stands.
    pub(crate) fn blamed(error: Anomaly, unread: &[Self]) -> Anomaly {
        let passes = matches!(error.category(), AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted);
        if !failure_step::can_blame(unread.len(), passes, error.is_memory_exhausted(), error.code == rtdb_unit_store::errors::MAINTENANCE_CLOSED)
            || failure_step::specific_refusal(Self::refused_by(&error).len(), RefusedGraduation::refused_by(&error))
        {
            return error;
        }
        Self::refuse(format!("A rewrite of files with a cell that no reader decodes ended with {}: {}",
            error.code.name, error.message.as_deref().unwrap_or("no message")), unread)
    }

    /// The refusal of a rewrite that does not account for the rows of `files`.
    pub(crate) fn refuse(message: String, files: &[Self]) -> Anomaly {
        match serde_json::to_value(files) {
            Ok(files) => Anomaly::from_code(crate::errors::UNACCOUNTED, message).with_context(Self::CONTEXT, files),
            Err(error) => crate::invalid(error),
        }
    }

    /// The writer's refusal of `record`: its catalog holds `recorded` rows for the file `name`, or knows of no reason for a
    /// row that the record leaves out of the `read` rows.
    pub fn refuse_record(catalog: &BoundedCatalog, record: &PublishRecord, name: ObjectName, recorded: u64, read: u64) -> Anomaly {
        let trie = catalog.live_descriptor(record, &name).and_then(|file| file.trie_key.as_deref()?.parse::<TrieKey>().ok());
        let Some(trie) = trie else { return crate::invalid(format!("A refused record rewrites {name:?}, which is not live")) };
        match Self::new(name, &trie, Some(recorded), Some(read)) {
            Ok(file) => Self::refuse(format!("The record of a rewrite accounts for {read} rows of {trie}, and the catalog holds {recorded}, \
                or the record leaves out a row for a reason the catalog does not know: {:?}", record.rewritten()
                .find(|(input, _)| *input == name).map(|(_, tally)| *tally)), &[file]),
            Err(error) => error,
        }
    }

    /// An input of a planned rewrite, as a refusal of the whole rewrite names it.
    pub(crate) fn of_input(input: &crate::job::CompactionInput) -> Result<Self> {
        Self::new(input.name(), &input.trie().key, input.recorded_rows(), None)
    }

    /// The files `error` refuses, none for any other error.
    pub fn refused_by(error: &Anomaly) -> Vec<Self> {
        error.context.get(Self::CONTEXT).and_then(|files| Vec::deserialize(files).ok()).unwrap_or_default()
    }

    pub(crate) fn name(&self) -> Result<ObjectName> { named(&self.file) }
}

/// The published object whose store key is `key`.
pub(crate) fn named(key: &str) -> Result<ObjectName> { Ok(key.parse::<PhysicalObjectName>()?.history_name()) }

/// A live file of a database that no rewrite could account for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefusedFile {
    pub database: uuid::Uuid,
    pub table: TableRef,
    pub file: UnaccountedFile,
}

impl RefusedFile {
    /// What an operator reads of the file where a rewrite copied its damaged cell and refused nothing.
    pub fn carried(&self) -> impl std::fmt::Display + '_ { CarriedCell(self) }
}

/// What an operator reads: the file, the two counts, what waits and what to do.
impl std::fmt::Display for RefusedFile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = |rows: Option<u64>| rows.map_or_else(|| "an unknown number of".to_owned(), |rows| rows.to_string());
        let UnaccountedFile { file, trie, recorded, read, unjudged } = &self.file;
        let table = self.table.schema_and_table();
        if let Some(row) = unjudged {
            let why = if row.column.is_none() { "no rewrite can tell whether an erase covers it" }
                else { "no rewrite can make its index entries or give the column another type" };
            return write!(formatter, "Page {} of {file} ({trie}) of table {table} holds {row}, so {why}. The file stays live and is left out of merges, and the other files \
                of the table go on. A pruning or an erasure that needs the file rewritten stays owed, \
                and the database goes on taking writes. Erase the row by its id. The \
                erase replaces the page, and the file is merged again within an hour", row.page);
        }
        match read {
            Some(read) => write!(formatter, "A rewrite does not account for the rows of {file} ({trie}) of table {table}: the file \
                records {} rows and the rewrite read {read}. ", count(*recorded))?,
            None => write!(formatter, "A rewrite that took {file} ({trie}) of table {table}, which records {} rows, does not account \
                for the rows it wrote. Any of its files can be at fault, so each is tried alone, or together with the files it must be \
                rewritten with, and is released when that trial passes. When its files pass and a rewrite \
                of several is refused again, an incident of the table says what follows. ", count(*recorded))?,
        }
        write!(formatter, "The file stays live and is left out of ordinary merges, and the other files of the table go on. A \
            pruning that needs the file rewritten waits. An erasure that needs it waits too, and once its deadline is near, all \
            writes of the database are refused. A level-0 file (l00) keeps one of the table's level-0 places, and when \
            refused files take them all, the table's writes and erasures are refused. Before that, deploy a build that reads the \
            file whole. A restart tries the file at once, and a running node tries it each hour")
    }
}

/// Reports of a file with a cell that no reader decodes and that a rewrite copied as it was stored, one for each file that a
/// rewrite reads. The copy has the cell too, so a file is reported again with each rewrite until the row is erased.
pub const UNREAD_CELL_TOTAL: &str = "rtdb_unread_cell_total";

/// What an operator reads of a cell that a rewrite carries on: where it is, what the rewrite does and what ends it.
pub(crate) struct CarriedCell<'a>(pub(crate) &'a RefusedFile);

impl std::fmt::Display for CarriedCell<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let RefusedFile { table, file: UnaccountedFile { file, trie, unjudged, .. }, .. } = self.0;
        write!(formatter, "{file} ({trie}) of table {}", table.schema_and_table())?;
        if let Some(row) = unjudged { write!(formatter, " holds {row}, on page {}", row.page)?; }
        formatter.write_str(". This rewrite copies the cell as it is stored, so the other rows are merged and erased as ever, and each \
            read of the cell goes on failing. The file can hold more such rows. Erase the row by its id, or write it again")
    }
}

/// A table of a database whose files pass alone and are refused together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefusedTable {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The files of the last refused rewrite. Some can have been rewritten since.
    pub files: Vec<UnaccountedFile>,
}

/// What an operator reads: the table, what was refused, what waits, for how long and what to do.
impl std::fmt::Display for RefusedTable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "A rewrite of {} files of table {} does not account for the rows it wrote, and neither did an earlier \
            one, though no file was refused on trial between them. ", self.files.len(), self.table.schema_and_table())?;
        if let Some(UnaccountedFile { file, trie, .. }) = self.files.first() {
            write!(formatter, "The last one took {file} ({trie}). ")?;
        }
        write!(formatter, "The files stay live. For an hour each file of the table is rewritten alone, or with the files it must be \
            rewritten with, and then they are merged again. This repeats until a build can merge them. Until then the table's \
            pruning waits, level-0 files roll up alone and nothing merges their outputs for good, so the table's files and the \
            cost of its reads grow. Deploy a build that can merge the files. A restart merges them at once")
    }
}

/// A job of a database, no compaction, to which no worker gave a reply that can be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefusedJob {
    pub database: uuid::Uuid,
    pub job: crate::jobs::JobKind,
}

/// What an operator reads: the job, what waits, for how long and what to do.
impl std::fmt::Display for RefusedJob {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::jobs::JobKind;

        let (what, waits) = match &self.job {
            JobKind::Compaction { .. } => ("A compaction", "Its files stay live"),
            JobKind::Artefact { .. } => ("The build of a derived file", "Reads go on without it"),
            JobKind::Sections { .. } => ("The build of an index section", "The index is not complete until it is built"),
            JobKind::ColdOffload { .. } => ("The offload of cold files", "The files stay in the hot catalog"),
            JobKind::ColdSections { .. } => ("The build of an index section of cold files", "The index is not complete until it is built"),
            JobKind::ColdErasure { .. } => ("The settlement of an erasure in cold files", "The erasure is not complete until it is settled"),
        };
        write!(formatter, "{what} of table {} got no usable reply from any worker: {:?}. {waits}. The job is asked for again \
            after an hour, or at once after a restart. Deploy workers of the same build as the node that plans the database",
            self.job.table().schema_and_table(), self.job)
    }
}

/// A job of a database that its builder had not the memory for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StarvedJob {
    pub database: uuid::Uuid,
    pub job: crate::jobs::JobKind,
}

/// The refusal of a derived publication whose uploads collection may soon take.
pub fn late_publication() -> Anomaly {
    Anomaly::from_code(crate::errors::JOB_LATE, "The claim on the uploads of a derived job ends too soon to publish it")
}

/// A job of a database that took longer than the claim on its uploads allows, so its result was not published.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LateJob {
    pub database: uuid::Uuid,
    pub job: crate::jobs::JobKind,
}

/// The index sections of a table that stay without a build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnbuiltSection {
    pub database: uuid::Uuid,
    pub table: rtdb_value::id::TableRef,
    /// The file or manifest of the last failure, where one is known.
    pub file: Option<String>,
    /// The error code of the last failure.
    pub code: String,
    /// How long the failures have gone on.
    pub minutes: u64,
}

/// What an operator reads: the table, the reason, how long it lasts, who waits and what to do.
impl std::fmt::Display for UnbuiltSection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Index sections of table {} have not been built for {} minutes. The last failure was {}",
            self.table.schema_and_table(), self.minutes, self.code)?;
        if let Some(file) = &self.file { write!(formatter, " in {file}")?; }
        write!(formatter, ". The build is tried again at each pass, and until it succeeds a new index of the table is not complete and a \
            deployment that stages it waits. Repair what the error code names, for example the rights of the workers on the key home")
    }
}

/// What `job` is, and what stands or grows while it cannot run.
fn stopped(job: &crate::jobs::JobKind) -> (&'static str, &'static str) {
    use crate::jobs::JobKind;

    match job {
        JobKind::Compaction { .. } => ("A compaction", "Its files stay live, so the table's files and the cost of its reads grow. Once \
            the table has as many level-0 files as the node allows, each write to it is refused as a compaction backlog"),
        JobKind::Artefact { .. } => ("The build of a derived file", "Reads go on without it"),
        JobKind::Sections { .. } | JobKind::ColdSections { .. } => ("The build of an index section", "The index is not complete until it is built"),
        JobKind::ColdOffload { .. } => ("The offload of cold files", "The files stay in the hot catalog"),
        JobKind::ColdErasure { .. } => ("The settlement of an erasure in cold files", "The erasure is not complete until it is settled"),
    }
}

/// What an operator reads: the job, what grows while it cannot run, when the writes stop and what to do.
impl std::fmt::Display for StarvedJob {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (what, grows) = stopped(&self.job);
        write!(formatter, "{what} of table {} was refused, because the node or worker that built it had not the memory: {:?}. {grows}. \
            Jobs of this kind and table wait a minute and are then built again. Give the node or worker more memory, or less other work",
            self.job.table().schema_and_table(), self.job)
    }
}

/// What an operator reads: the job, why its work was lost, what grows while it cannot finish and what to do.
impl std::fmt::Display for LateJob {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (what, grows) = stopped(&self.job);
        write!(formatter, "{what} of table {} was not published, because the claims on its uploads could not be renewed in \
            time while it ran: {:?}. {grows}. Jobs of this kind and table wait 15 minutes and are then built again. Look for an earlier \
            warning that the claims were not renewed: the builder did not reach the object store, or the writer did not reach the \
            keepers. A worker of an older version renews none, so there a job of more than 10 minutes always ends like this", self.job.table().schema_and_table(), self.job)
    }
}

/// Whether `error` is of the Parquet writer: a value or type that Parquet cannot hold, or a file that could not be written.
pub(crate) fn refused_by_cold_form(error: &Anomaly) -> bool { error.code.is(&rtdb_format::errors::INVALID_PARQUET) }

/// A live warm run whose cold file could not be written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefusedGraduation {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the run's data object.
    pub file: String,
    pub trie: String,
}

impl RefusedGraduation {
    /// What marks the refusal in an anomaly, because its code does not cross the wire.
    const CONTEXT: &'static str = "stays_warm";

    /// What the failure `error` of a graduation is to the planner.
    pub(crate) fn refuse(error: Anomaly) -> Anomaly {
        if !refused_by_cold_form(&error) { return error; }
        let message = error.message.unwrap_or_else(|| "The cold form cannot hold a value of this run".to_owned());
        Anomaly::from_code(crate::errors::STAYS_WARM, message).with_context(Self::CONTEXT, true.into())
    }

    pub(crate) fn refused_by(error: &Anomaly) -> bool { error.context.contains_key(Self::CONTEXT) }
}

/// What an operator reads: the run, what stays as it is and what to do.
impl std::fmt::Display for RefusedGraduation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "The run {} ({}) of table {} did not move to the cold tier, because its Parquet file could \
            not be written: a value does not fit the Parquet column of its type, or the scratch disk of the node or worker is full. The \
            run is whole. It stays live in the warm tier, and reads, merges and erasures take it as before. It is tried again each \
            hour, and at once after a restart. The failed job is logged with its output. Free the scratch disk, or let the history \
            of the row with the value expire", self.file, self.trie, self.table.schema_and_table())
    }
}

/// What a rewrite could not account for or not move to the cold tier, a job that got no usable reply, had no memory or was late,
/// or index sections that stay unbuilt, as it is reported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    File(RefusedFile),
    Table(RefusedTable),
    Job(RefusedJob),
    Graduation(RefusedGraduation),
    Memory(StarvedJob),
    Late(LateJob),
    Section(UnbuiltSection),
}

impl Refused {
    pub fn database(&self) -> uuid::Uuid {
        match self {
            Self::File(file) => file.database,
            Self::Table(table) => table.database,
            Self::Job(job) => job.database,
            Self::Graduation(run) => run.database,
            Self::Memory(job) => job.database,
            Self::Late(job) => job.database,
            Self::Section(section) => section.database,
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(file) => file.fmt(formatter),
            Self::Table(table) => table.fmt(formatter),
            Self::Job(job) => job.fmt(formatter),
            Self::Graduation(run) => run.fmt(formatter),
            Self::Memory(job) => job.fmt(formatter),
            Self::Late(job) => job.fmt(formatter),
            Self::Section(section) => section.fmt(formatter),
        }
    }
}

/// Reports of a page that holds rows outside the time bounds that its file records, one for each time a rewrite meets such a
/// page. The merge that finds one writes a file with right bounds, so a file is reported until its merge is published.
pub const ROWS_OUTSIDE_BOUNDS_TOTAL: &str = "rtdb_rows_outside_bounds_total";

/// Rows that lie outside the time bounds that their file records of their page. Reads may have left them out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutsideBounds {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the file's data object.
    pub file: String,
    pub page: usize,
    pub rows: usize,
}

/// What an operator reads: the page, what reads did and what the rewrite does.
impl std::fmt::Display for OutsideBounds {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Page {} of {} of table {} holds {} rows outside the time bounds that the file records. Reads may have \
            left them out, and may have shown rows that one of them ends or erases. This rewrite writes right bounds",
            self.page, self.file, self.table.schema_and_table(), self.rows)
    }
}

/// Reports of a file whose unit filter or unit set leaves out a unit of one of its rows, one for each time a rewrite reads such
/// a file. The merge that finds one writes a file with right evidence, so a file is reported until its merge is published. The
/// patch of an erase keeps the evidence.
pub const UNITS_MISSED_TOTAL: &str = "rtdb_units_missed_total";

/// Patches of an erase that do not fit the page that they replace, one for each time an erase tries. The erase waits.
pub const PATCH_OUTGROWN_TOTAL: &str = "rtdb_patch_outgrown_total";

/// A page that an erase cannot rewrite in its place, because it would be longer than it was. No page of this build's writer is
/// one, so another build wrote it, or a writer broke the rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutgrownPatch {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the file's data object.
    pub file: String,
    pub block: usize,
}

impl std::fmt::Display for OutgrownPatch {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Page {} of {} of table {} would be longer without the erased rows than it is, so the erase cannot rewrite it \
            and waits. The rows stay in the file", self.block, self.file, self.table.schema_and_table())
    }
}

/// Which rewrite read the rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvidenceRewrite {
    /// A merge reads every row, leaves out what an erase on record closes, and writes new evidence.
    Merge,
    /// The patch of an erase reads the pages that the erase reached, compares the filter alone, and keeps the evidence.
    Erase,
}

/// Units that a file's rows carry and its unit evidence leaves out. An erase of such a unit may have passed the file over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissedUnits {
    pub database: uuid::Uuid,
    pub table: TableRef,
    /// The store key of the file's data object.
    pub file: String,
    /// The rows that carry such a unit.
    pub rows: u64,
    pub by: EvidenceRewrite,
    /// Every such unit that an erase on record closes, whose content a merge leaves out. For a patch, those that its own erase closes.
    pub closed: BTreeSet<KeyId>,
    /// The others, at most [`Self::MOST_OPEN`] of them.
    pub open: BTreeSet<KeyId>,
}

impl MissedUnits {
    pub const MOST_OPEN: usize = 64;
}

/// What an operator reads: the units by digest, which receipts may be false and what the rewrite does.
impl std::fmt::Display for MissedUnits {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let named = |units: &BTreeSet<KeyId>| {
            units.iter().map(|unit| rtdb_value::ordered_hex::hex_bytes(&unit.0)).collect::<Vec<_>>().join(", ")
        };
        write!(formatter, "The unit filter or the unit set of {} of table {} leaves out units of {} rows. An erase of such a unit may \
            have passed the file over, and a purge receipt for it may have been false. ",
            self.file, self.table.schema_and_table(), self.rows)?;
        let (closed, open, end) = match self.by {
            EvidenceRewrite::Merge => (
                "Erases on record close these units, and this rewrite leaves out their content",
                "No erase on record closes these. Their content stays. A retired erase is not on record, so erase again each one that has \
                    a receipt",
                "This rewrite writes a right filter and set",
            ),
            EvidenceRewrite::Erase => (
                "The erase that reads this closes these units, and its search for them passed the file over, so their content can stay",
                "This erase does not close these. Erase again each one that has a receipt",
                "The patch of an erase keeps the filter and the set. The next merge of the file writes right ones and leaves out what an \
                    erase on record closes",
            ),
        };
        let (show_closed, show_open) = failure_step::unit_details(self.closed.len(), self.open.len());
        if show_closed { write!(formatter, "{closed}: {}. ", named(&self.closed))?; }
        if show_open { write!(formatter, "{open}, at most {} of them named: {}. ", Self::MOST_OPEN, named(&self.open))?; }
        formatter.write_str(end)
    }
}

/// How far the physical removal of a database's closed units is behind its legal deadlines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalState {
    /// At the configured rate every rewrite ends in time, and at the measured rate one does not.
    Slow { measured: u64 },
    /// At the configured rate a rewrite ends too late. The rewrites run before every other job.
    Late,
    /// They ran first and still end too late, so the database's writes are refused. Its erases pass.
    WritesRefused,
    /// All that could be read is in time, and some table could not be read.
    Unread,
    /// The same after the database had refused its writes. It takes them again, but not those to the tables that were unread then.
    TablesRefused,
}

/// A removal that is behind, as it is reported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovalBehind {
    pub database: uuid::Uuid,
    pub state: RemovalState,
    /// How many files still owe a rewrite, and their bytes.
    pub files: usize,
    pub bytes: u64,
    /// The store keys of those that no build of this node could rewrite.
    pub refused: Vec<String>,
    /// The tables that could not be read whole. Each may hold rows that must be gone by `erase_by`.
    pub unread: Vec<String>,
    /// Those of `unread` whose writes are refused while the other tables take theirs.
    pub refusing: Vec<String>,
    /// The earliest legal deadline among the closed units that were looked for.
    pub erase_by: Option<rtdb_value::timestamp::Timestamp>,
}

impl std::fmt::Display for RemovalBehind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.describe_projection(formatter)?;
        self.describe_state(formatter)?;
        self.describe_files(formatter)
    }
}

impl RemovalBehind {
    fn describe_projection(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if failure_step::unjudged_removal(matches!(self.state, RemovalState::Unread), matches!(self.state, RemovalState::TablesRefused)) {
            write!(formatter, "The removal of erased rows cannot be judged")
        } else {
            write!(formatter, "The removal of erased rows from {} files of {} bytes is projected past a legal deadline. ", self.files, self.bytes)
        }
    }

    fn describe_state(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.state {
            RemovalState::Unread => {}
            RemovalState::TablesRefused => write!(formatter, ". The database takes writes again, but none to {} until a pass has read them",
                self.refusing.join(", "))?,
            RemovalState::Slow { measured } => write!(formatter, "That is at the measured {measured} bytes a second. At the configured rate it would end in time")?,
            RemovalState::Late => write!(formatter, "Its rewrites run before every other job now")?,
            RemovalState::WritesRefused => write!(formatter, "Its rewrites ran first and that did not help, so the database refuses writes. \
                It takes them again once a pass projects the rewrite of every file that it can read in time")?,
        }
        Ok(())
    }

    fn describe_files(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(deadline) = failure_step::unread_details(self.unread.len(), self.erase_by.map(|at| at.0)) {
            write!(formatter, ". These tables could not be read, and rows in them may have to be gone")?;
            if let Some(at) = deadline { write!(formatter, " by {at} microseconds after 1970")?; }
            write!(formatter, ": {}", self.unread.join(", "))?;
        }
        if !failure_step::report_refusals(self.refused.len()) { return Ok(()); }
        write!(formatter, ". These files need a build that can rewrite them: {}", self.refused.join(", "))
    }
}

pub trait CompactionObserver: Send + Sync {
    /// Called synchronously once for each non-cancellation worker failure, including workers joined during shutdown.
    /// Maintenance's closed code and the Interrupted category are excluded.
    /// Implementations must return promptly and must not panic; observation does not change the job's result or retry policy.
    fn failed(&self, failure: &CompactionFailure);

    /// Called when a rewrite refuses a file, and again at an interval for as long as the catalog holds it. Called for a
    /// table when its files are refused together, and again at an interval for as long as they are not merged for it. Called
    /// for any other job when no worker gave a usable reply, and again at an interval while a plan still wants the job. Called
    /// for a run that the cold form cannot hold, and again at an interval while the catalog holds it. Called each time that a
    /// job is refused for memory. Called for index sections once they have stayed unbuilt, and again at an interval.
    fn refused(&self, refused: &Refused);

    /// Called when a removal falls behind or its state changes, and again at an interval for as long as it lasts.
    fn removal_behind(&self, behind: &RemovalBehind);

    /// Called by the node or worker that rewrites a file, for each page with rows outside its recorded time bounds.
    fn outside_bounds(&self, found: &OutsideBounds);

    /// Called by the node or worker that rewrites a file, once for each file whose unit evidence leaves out a unit of its rows.
    fn units_missed(&self, missed: &MissedUnits);

    /// Called by the node or worker that rewrites a file, once for each file with a cell that no reader decodes and that the
    /// rewrite copies as it is stored. `held` names the first row with one.
    fn unread_cell(&self, held: &RefusedFile);
}

/// Logs each failure as one ERROR event whose fields are the failure's own.
#[derive(Default)]
pub struct LoggingCompactionObserver;

impl CompactionObserver for LoggingCompactionObserver {
    fn failed(&self, failure: &CompactionFailure) {
        tracing::error!(
            event = failure.event, table = %failure.table, output_trie_key = %failure.output_trie_key,
            anomaly_code = %failure.anomaly_code, anomaly_category = ?failure.anomaly_category,
            operation = failure.operation.as_deref(), object_key = failure.object_key.as_deref(),
            permission_denied = failure.permission_denied, message_sha256 = failure.message_sha256.as_deref(),
            "Compaction job failed"
        );
    }

    fn removal_behind(&self, behind: &RemovalBehind) {
        tracing::error!(database = %behind.database, state = ?behind.state, files = behind.files, bytes = behind.bytes, refused = ?behind.refused,
            unread = ?behind.unread, erase_by_micros = behind.erase_by.map(|at| at.0),
            code = rtdb_catalog::errors::ERASURE_BEHIND.name, "{behind}");
    }

    fn outside_bounds(&self, found: &OutsideBounds) {
        tracing::error!(database = %found.database, table = %found.table.schema_and_table(), file = %found.file, page = found.page,
            rows = found.rows, code = crate::errors::OUTSIDE_BOUNDS.name, "{found}");
    }

    fn units_missed(&self, missed: &MissedUnits) {
        tracing::error!(database = %missed.database, table = %missed.table.schema_and_table(), file = %missed.file, rows = missed.rows,
            code = crate::errors::UNITS_MISSED.name, "{missed}");
    }

    fn unread_cell(&self, held: &RefusedFile) {
        tracing::error!(database = %held.database, table = %held.table.schema_and_table(), file = %held.file.file,
            trie = %held.file.trie, code = crate::errors::UNREAD_CELL.name, "{}", held.carried());
    }

    fn refused(&self, refused: &Refused) {
        match refused {
            Refused::File(file) => tracing::error!(database = %file.database, table = %file.table.schema_and_table(), file = %file.file.file,
                trie = %file.file.trie, recorded = file.file.recorded, read = file.file.read, code = crate::errors::UNACCOUNTED.name,
                "{file}"),
            Refused::Table(table) => tracing::error!(database = %table.database, table = %table.table.schema_and_table(),
                files = ?table.files, code = crate::errors::UNACCOUNTED.name, "{table}"),
            Refused::Job(job) => tracing::error!(database = %job.database, job = ?job.job, code = crate::errors::UNUSABLE_REPLY.name, "{job}"),
            Refused::Graduation(run) => tracing::warn!(database = %run.database, table = %run.table.schema_and_table(), file = %run.file,
                trie = %run.trie, code = crate::errors::STAYS_WARM.name, "{run}"),
            Refused::Memory(job) => tracing::error!(database = %job.database, job = ?job.job, code = crate::errors::JOB_MEMORY.name, "{job}"),
            Refused::Late(job) => tracing::error!(database = %job.database, job = ?job.job, code = crate::errors::JOB_LATE.name, "{job}"),
            Refused::Section(section) => tracing::error!(database = %section.database, table = %section.table.schema_and_table(),
                file = section.file.as_deref(), reason = %section.code, code = crate::errors::SECTION_UNBUILT.name, "{section}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_the_cold_form_refuses_keeps_a_run_warm_and_the_planner_knows_it_after_the_wire() {
        let refused = RefusedGraduation::refuse(Anomaly::from_code(rtdb_format::errors::INVALID_PARQUET, "too wide"));
        assert_eq!(refused.code, crate::errors::STAYS_WARM);
        let received: Anomaly = serde_json::from_slice(&serde_json::to_vec(&refused).unwrap()).unwrap();
        assert!(RefusedGraduation::refused_by(&received) && UnaccountedFile::refused_by(&received).is_empty());
        assert!(!RefusedGraduation::refused_by(&RefusedGraduation::refuse(crate::closed())));
    }

    #[test]
    fn a_failed_write_is_blamed_on_the_files_with_a_damaged_cell_unless_it_says_what_to_do() {
        let name = PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence: 7 }.history_name();
        let row = UnjudgedRow::new(3, rtdb_value::id::Iid([7; 16]), Some("uri".to_owned()));
        let file = UnaccountedFile::holding(name, &"l00-rc-b07".parse().unwrap(), Some(5), row).unwrap();
        let unread = std::slice::from_ref(&file);
        assert_eq!(UnaccountedFile::refused_by(&UnaccountedFile::blamed(crate::invalid("no such type"), unread)), [file.clone()]);
        assert_eq!(UnaccountedFile::blamed(crate::invalid("no such type"), &[]).code, crate::invalid("").code);
        assert_eq!(UnaccountedFile::blamed(crate::closed(), unread).code, crate::closed().code);
        let warm = RefusedGraduation::refuse(Anomaly::from_code(rtdb_format::errors::INVALID_PARQUET, "too wide"));
        assert!(RefusedGraduation::refused_by(&UnaccountedFile::blamed(warm, unread)));
        let held = RefusedFile { database: uuid::Uuid::from_u128(1), table: TableRef::new("public", "docs"), file };
        let shown = held.carried().to_string();
        for part in [held.file.file.as_str(), "on page 3", "public/docs", "whose column uri"] { assert!(shown.contains(part), "{part}: {shown}"); }
    }

    #[test]
    fn a_refusal_names_its_files_and_counts_after_it_crossed_the_wire() {
        let name = PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence: 7 }.history_name();
        let file = UnaccountedFile::new(name, &"l00-rc-b07".parse().unwrap(), Some(5), Some(4)).unwrap();
        let sent = UnaccountedFile::refuse("refused".into(), std::slice::from_ref(&file));
        assert_eq!(sent.code, crate::errors::UNACCOUNTED);
        let received: Anomaly = serde_json::from_slice(&serde_json::to_vec(&sent).unwrap()).unwrap();
        let files = UnaccountedFile::refused_by(&received);
        assert_eq!(files, [file]);
        assert_eq!(files[0].name().unwrap(), name);
        assert!(UnaccountedFile::refused_by(&crate::closed()).is_empty());

        let shown = RefusedFile { database: uuid::Uuid::from_u128(1), table: TableRef::new("public", "docs"), file: files[0].clone() }.to_string();
        assert!(shown.contains(&files[0].file) && shown.contains("records 5 rows") && shown.contains("read 4"), "{shown}");

        let refused = UnaccountedFile::unjudged(name, &"l00-rc-b07".parse().unwrap(), Some(5), UnjudgedRow::new(3, rtdb_value::id::Iid([7; 16]), None));
        let received: Anomaly = serde_json::from_slice(&serde_json::to_vec(&refused).unwrap()).unwrap();
        let [unjudged] = &UnaccountedFile::refused_by(&received)[..] else { panic!("one file is refused") };
        let shown = RefusedFile { database: uuid::Uuid::from_u128(1), table: TableRef::new("public", "docs"), file: unjudged.clone() }.to_string();
        for part in [unjudged.file.as_str(), "Page 3", "public/docs", &"07".repeat(16), "whose units"] { assert!(shown.contains(part), "{part}: {shown}"); }
        let row = UnjudgedRow {
            elsewhere: Some("older".to_owned()), ..UnjudgedRow::new(3, rtdb_value::id::Iid([7; 16]), Some("during".to_owned()))
        };
        let refused = UnaccountedFile::unjudged(name, &"l00-rc-b07".parse().unwrap(), Some(5), row);
        let [unread] = &UnaccountedFile::refused_by(&refused)[..] else { panic!("one file is refused") };
        assert_eq!(unread.evidence(), Evidence::Aside);
        let shown = RefusedFile { database: uuid::Uuid::from_u128(1), table: TableRef::new("public", "docs"), file: unread.clone() }.to_string();
        assert!(shown.contains("whose column during of another version in older cannot be read"), "{shown}");

        let shown = RefusedTable { database: uuid::Uuid::from_u128(1), table: TableRef::new("public", "docs"), files: files.clone() }.to_string();
        assert!(shown.contains(&files[0].file) && shown.contains("repeats until a build can merge them") && shown.contains("pruning waits"), "{shown}");
    }
}
