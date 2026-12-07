
use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryReservation;
use rtdb_fold_persisted::read::Read;
use rtdb_plan::{QuerySettings, SettingValue};
use rtdb_value::{error::{Anomaly, Result}, position::{TimeBasis, TransactionKey, TxId}, timestamp::Timestamp, value::Value};
use rtdb_value::instant_text::Instant;
use crate::{AdmittedDatabase, CatalogSnapshot, QueryContext, invalid, read_capture::DatabaseCapture};

#[async_trait::async_trait]
pub trait SnapshotAdmission: Send + Sync {
    async fn reopen(&self, token: &str, current: &QueryContext) -> Result<SqlSnapshotView>;
}

pub type SnapshotTokenIssuer = dyn Fn(SqlSnapshotView) -> Result<String> + Send + Sync;

/// Exactly the catalog and interpretation admitted for the original execution.
/// Session and request owners are installed afresh when redeeming this view.
#[derive(Clone)]
pub struct SqlSnapshotView {
    pub catalog: CatalogSnapshot,
    pub current_time: Instant,
    pub timezone: String,
    /// The portable token's original database and partition entries, with nanosecond precision.
    pub token_basis: Option<TimeBasis>,
}

impl SqlSnapshotView {
    pub fn database(&self) -> &str { &self.catalog.default_database }

    /// The catalog times a SQL snapshot token can carry.
    pub fn portable_times(&self, include_empty: bool) -> Result<TimeBasis> {
        if let Some(basis) = &self.token_basis {
            for name in self.catalog.database_names() {
                if self.catalog.database(name)?.partitions().iter().any(rtdb_fold_persisted::snapshot::Snapshot::has_overlays) { return Err(overlaid()); }
            }
            return Ok(basis.clone());
        }
        let mut databases = BTreeMap::new();
        for name in self.catalog.database_names() {
            let mut times = Vec::new();
            for snapshot in self.catalog.database(name)?.partitions() {
                if snapshot.has_overlays() { return Err(overlaid()); }
                times.push(snapshot.system_time_cap().or(snapshot.tx_basis().map(|head| head.system_time)).map(Instant::from));
            }
            if include_empty || times.iter().any(Option::is_some) { databases.insert(name.to_owned(), times); }
        }
        Ok(TimeBasis { databases })
    }

    pub fn portable_catalog_cut(&self) -> Result<Option<rtdb_budget::position::CatalogCut>> {
        Ok(self.catalog.database(self.database())?.partitions().first().and_then(|snapshot| snapshot.catalog_cut()))
    }

    pub fn retained_bytes(&self) -> Result<usize> {
        let bytes = self.token_basis.as_ref().map(basis_bound).transpose()?.unwrap_or_default();
        self.timezone.capacity().checked_add(catalog_bound(&self.catalog)?)
            .and_then(|capacity| capacity.checked_add(bytes)).ok_or_else(size_error)
    }

    /// The current catalog read at the token's times, with the current clock and zone.
    pub fn at_times(current: &QueryContext, times: &TimeBasis) -> Result<Self> {
        let replacements = current.catalog.database_names().map(|name| {
            let times = times.databases.get(name).map(Vec::as_slice);
            Ok((name, current.catalog.database(name)?.at_token_times(times)?))
        }).collect::<Result<Vec<_>>>()?;
        let mut catalog = current.catalog.clone();
        for (name, replacement) in replacements {
            let Some(DatabaseCapture::Legacy(database)) = catalog.database_capture_mut(name) else {
                return Err(invalid("snapshot-scope", "A redeemed exact cut requires new admission evidence"));
            };
            *database = replacement;
        }
        catalog.reset_sql_snapshot_view();
        Ok(Self { catalog, current_time: current.current_time, timezone: current.timezone.clone(), token_basis: None })
    }

    pub fn from_reads(current: &QueryContext, partitions: BTreeMap<String, Vec<Read>>) -> Result<Self> {
        let mut catalog = current.catalog.clone();
        for (name, replaced) in partitions {
            let Some(DatabaseCapture::Legacy(database)) = catalog.database_capture_mut(&name) else {
                return Err(invalid("snapshot-scope", "A redeemed exact cut requires new admission evidence"));
            };
            if database.partitions().len() != replaced.len() {
                return Err(invalid("snapshot-scope", "A redeemed snapshot must replace admitted partitions"));
            }
            database.set_reads(replaced);
        }
        catalog.reset_sql_snapshot_view();
        Ok(Self { catalog, current_time: current.current_time, timezone: current.timezone.clone(), token_basis: None })
    }

    pub fn from_admitted_databases(current: &QueryContext, databases: BTreeMap<String, AdmittedDatabase>) -> Result<Self> {
        let mut catalog = current.catalog.clone();
        for (name, replacement) in databases {
            let capture = catalog.database_capture_mut(&name)
                .filter(|capture| capture.snapshot().partitions().len() == replacement.snapshot().partitions().len())
                .ok_or_else(|| invalid("snapshot-scope", "A redeemed snapshot must replace admitted partitions"))?;
            *capture = DatabaseCapture::Admitted(replacement);
        }
        catalog.reset_sql_snapshot_view();
        Ok(Self { catalog, current_time: current.current_time, timezone: current.timezone.clone(), token_basis: None })
    }
}

pub(crate) struct ReadBasis {
    times: Option<TimeBasis>,
    token_basis: Option<TimeBasis>,
    snapshot_time: Option<Timestamp>,
    clock_fallback: rtdb_value::instant_text::Instant,
    pub token: Option<String>,
    admitted_token: Option<String>,
    _reservation: Arc<MemoryReservation>,
}

fn overlaid() -> Anomaly {
    Anomaly::new(rtdb_value::error::AnomalyCategory::Unsupported, "rtdb/snapshot-token-overlay", "A SQL snapshot token cannot name a read with world overlays")
}

fn size_error() -> Anomaly { invalid("settings-size", "Query setting metadata exceeds addressable memory") }
fn basis_bound(basis: &TimeBasis) -> Result<usize> {
    basis.databases.iter().try_fold(4096usize, |bytes, (name, times)| {
        bytes.checked_add(name.len().checked_mul(8).ok_or_else(size_error)?)
            .and_then(|bytes| times.len().checked_mul(256).and_then(|times| bytes.checked_add(times)))
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)
    })
}

fn catalog_bound(catalog: &CatalogSnapshot) -> Result<usize> {
    let mut bytes = 4096usize.checked_add(catalog.default_database.len()).ok_or_else(size_error)?;
    for (name, database) in catalog.database_snapshots() {
        bytes = bytes.checked_add(name.len().checked_mul(8).ok_or_else(size_error)?).and_then(|bytes| database.partitions().len().checked_mul(512).and_then(|size| bytes.checked_add(size))).ok_or_else(size_error)?;
        for partition in database.partitions() { bytes = bytes.checked_add(partition.clone_allocation_bound()?.checked_mul(4).ok_or_else(size_error)?).ok_or_else(size_error)?; }
    }
    Ok(bytes)
}

impl QueryContext {
    /// Retains API read options separately from the captured heads and SQL execution settings.
    /// `clock_fallback` is the engine clock used when a CLOCK_TIME parameter resolves to null.
    pub fn with_read_options(self: Arc<Self>, times: &TimeBasis, snapshot_time: Option<Timestamp>, clock_fallback: impl Into<rtdb_value::instant_text::Instant>) -> Result<Arc<Self>> {
        let charge = self.memory.reserve(basis_bound(times)?.checked_add(catalog_bound(&self.catalog)?).ok_or_else(size_error)?)?;
        let times = times.clone();
        let token = None;
        let mut context = self.execution_child_with_memory(Arc::clone(&self.memory));
        Arc::get_mut(&mut context).ok_or_else(|| invalid("settings-owner", "New context is unexpectedly shared"))?.read_basis = Some(Arc::new(ReadBasis { times: Some(times), token_basis: None, snapshot_time, clock_fallback: clock_fallback.into(), token, admitted_token: None, _reservation: charge }));
        Ok(context)
    }

    pub fn with_snapshot_token_issuer(mut self: Arc<Self>, issuer: Arc<SnapshotTokenIssuer>) -> Arc<Self> {
        Arc::make_mut(&mut self).snapshot_tokens = Some(issuer);
        self
    }

    pub fn with_snapshot_admission(mut self: Arc<Self>, admission: Arc<dyn SnapshotAdmission>) -> Arc<Self> {
        Arc::make_mut(&mut self).snapshot_admission = Some(admission);
        self
    }

    fn admitted_snapshot_token(&self) -> Option<&str> {
        self.read_basis.as_ref().and_then(|basis| basis.admitted_token.as_deref().or(basis.token.as_deref()))
    }

    pub fn with_snapshot_view(mut self: Arc<Self>, mut view: SqlSnapshotView, token: String) -> Result<Arc<Self>> {
        let option_cap = self.read_basis.as_ref().and_then(|basis| basis.snapshot_time);
        let clock_fallback = self.read_basis.as_ref().map_or(view.current_time, |basis| basis.clock_fallback);
        let mut bytes = token.len().checked_mul(2).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        if let Some(times) = &view.token_basis { bytes = bytes.checked_add(basis_bound(times)?).ok_or_else(size_error)?; }
        let charge = self.memory.reserve(bytes)?;
        view.catalog.runtime = self.catalog.runtime.clone();
        let mut recapped = false;
        if let Some(cap) = option_cap {
            view.token_basis = view.token_basis.map(|times| times.capped_at(cap.into()));
            for (name, database) in view.catalog.database_snapshots_mut() {
                for index in 0..database.partitions().len() {
                    let partition = &database.partitions()[index];
                    let next = if let Some(times) = &view.token_basis {
                        portable_partition_cap(times, name, index, partition)?
                    } else {
                        partition.system_time_cap().or(partition.tx_basis().map(|head| head.system_time))
                            .map(|time| time.min(cap))
                    };
                    if next != partition.system_time_cap() {
                        database.set_partition_cap(index, next)?;
                        recapped = true;
                    }
                }
            }
        }
        let context = Arc::make_mut(&mut self);
        context.catalog = view.catalog;
        context.set_current_time(view.current_time, false);
        context.set_timezone(view.timezone)?;
        let caps = captured_caps(&context.catalog);
        let effective = (!recapped && view.token_basis.is_none()).then(|| token.clone());
        context.read_basis = Some(Arc::new(ReadBasis {
            times: caps, token_basis: view.token_basis, snapshot_time: option_cap, clock_fallback,
            token: effective, admitted_token: Some(token), _reservation: charge,
        }));
        Ok(self)
    }

    pub async fn reopen_sql_snapshot(self: Arc<Self>, settings: &QuerySettings, parameters: rtdb_eval::Parameters<'_>) -> Result<Arc<Self>> {
        let Some(setting) = &settings.snapshot_token else { return Ok(self); };
        match setting_value(setting, parameters)? {
            Value::Null | Value::Undefined => Ok(self),
            Value::Utf8(token) if self.admitted_snapshot_token() == Some(token) => Ok(self),
            Value::Utf8(token) => {
                let admission = self.snapshot_admission.as_ref().ok_or_else(|| invalid("snapshot-unretained", "No SQL snapshot owner is installed"))?;
                let view = admission.reopen(token, &self).await?;
                self.with_snapshot_view(view, token.to_owned())
            }
            _ => Err(invalid("invalid-snapshot-token", "SNAPSHOT_TOKEN requires a string or null")),
        }
    }

    pub fn issue_snapshot_token(&self) -> Result<Option<String>> {
        if let Some(token) = self.snapshot_token() { return Ok(Some(token.to_owned())); }
        let Some(issuer) = &self.snapshot_tokens else { return Ok(None); };
        self.check_cancelled()?;
        let mut catalog = self.catalog.clone();
        catalog.runtime = None;
        catalog.fragmenter = None;
        catalog.fragment_origin = None;
        let token_basis = self.read_basis.as_ref().and_then(|basis| basis.token_basis.clone());
        issuer(SqlSnapshotView { catalog, current_time: self.current_time, timezone: self.timezone.clone(), token_basis }).map(Some)
    }

    pub fn with_exact_snapshot_token(mut self: Arc<Self>, token: String) -> Result<Arc<Self>> {
        let token_basis = self.read_basis.as_ref().and_then(|basis| basis.token_basis.as_ref());
        let mut bytes = token.len().checked_add(256).ok_or_else(size_error)?;
        if let Some(times) = token_basis { bytes = bytes.checked_add(basis_bound(times)?).ok_or_else(size_error)?; }
        let charge = self.memory.reserve(bytes)?;
        let token_basis = token_basis.cloned();
        let snapshot_time = self.read_basis.as_ref().and_then(|basis| basis.snapshot_time);
        let clock_fallback = self.read_basis.as_ref().map_or(self.current_time, |basis| basis.clock_fallback);
        let admitted_token = self.read_basis.as_ref().and_then(|basis| basis.admitted_token.clone());
        let caps = captured_caps(&self.catalog);
        Arc::make_mut(&mut self).read_basis = Some(Arc::new(ReadBasis {
            times: caps, token_basis, snapshot_time, clock_fallback,
            token: Some(token), admitted_token, _reservation: charge,
        }));
        Ok(self)
    }

    /// Caps the captured database at `system_time` and fixes the SQL clock at `current_time`.
    /// The context must have one partition, or one per shard's share of a read across shards (SHARD-v1 §4), and a
    /// nonempty partition must cover the cut. A shard's partition is capped at `system_time`, or at its own head's
    /// time where that is earlier: a shard holds no batch between its last one at or below the read's version and that
    /// version's time, so the two caps see the same rows, and a cap past a partition's head is refused.
    pub fn with_wire_cut(mut self: Arc<Self>, system_time: Timestamp, current_time: Instant) -> Result<Arc<Self>> {
        let database = self.catalog.default_database.clone();
        let captured = self.catalog.database(&database)?;
        let partitions = captured.partitions();
        if partitions.is_empty() || (partitions.len() != 1 && !captured.is_shared()) {
            return Err(invalid("wire-cut", "The read requires one partition"));
        }
        let shared = captured.is_shared();
        let cuts: Vec<Option<Timestamp>> = partitions.iter()
            .map(|snapshot| snapshot.tx_basis().map(|head| if shared { system_time.min(head.system_time) } else { system_time }))
            .collect();
        let times = TimeBasis { databases: BTreeMap::from([(database.clone(), cuts.iter().map(|cut| cut.map(Into::into)).collect())]) };
        self = self.with_read_options(&times, Some(system_time), current_time)?;
        let context = Arc::make_mut(&mut self);
        let database = context.catalog.database_capture_mut(&database).map(DatabaseCapture::snapshot_mut)
            .ok_or_else(|| invalid("wire-cut", "The read requires its captured database"))?;
        if database.partitions().len() != cuts.len() {
            return Err(invalid("wire-cut", "The read requires one partition"));
        }
        for (index, cut) in cuts.into_iter().enumerate() {
            database.set_partition_cap(index, cut)?;
        }
        context.set_current_time(current_time, false);
        Ok(self)
    }

    /// This context with its default database read through `read` instead, at `system_time`.
    pub fn with_wire_snapshot_store(
        mut self: Arc<Self>, read: rtdb_fold_persisted::read::Read, storage: Option<Arc<rtdb_unit_store::cache::BufferPool>>,
        system_time: Timestamp, current_time: Instant,
    ) -> Result<Arc<Self>> {
        let context = Arc::make_mut(&mut self);
        let catalog = &mut context.catalog;
        let default_database = catalog.default_database.clone();
        let Some(DatabaseCapture::Legacy(database)) = catalog.database_capture_mut(&default_database) else {
            return Err(invalid("wire-cut", "A replacement exact cut requires new admission evidence"));
        };
        let physical = read.catalog_cut().is_some();
        database.set_reads(vec![read]);
        if let Some(storage) = storage { database.replace_storage(storage); }
        catalog.reset_sql_snapshot_view();
        if !physical {
            catalog.runtime = None;
            catalog.ordered_indexes = None;
        }
        self.with_wire_cut(system_time, current_time)
    }

    /// [`Self::with_wire_snapshot_store`] for a read across shards (SHARD-v1 §4): each part with the rows it serves.
    pub fn with_wire_snapshot_parts(
        mut self: Arc<Self>, parts: Vec<(Read, rtdb_fold_persisted::read::partition_share::PartitionShare)>,
        storage: Option<Arc<rtdb_unit_store::cache::BufferPool>>, system_time: Timestamp, current_time: Instant,
    ) -> Result<Arc<Self>> {
        let context = Arc::make_mut(&mut self);
        let catalog = &mut context.catalog;
        let default_database = catalog.default_database.clone();
        let Some(DatabaseCapture::Legacy(database)) = catalog.database_capture_mut(&default_database) else {
            return Err(invalid("wire-cut", "A replacement exact cut requires new admission evidence"));
        };
        let physical = parts.iter().all(|(read, _)| read.catalog_cut().is_some());
        database.set_shared_reads(parts);
        if let Some(storage) = storage { database.replace_storage(storage); }
        catalog.reset_sql_snapshot_view();
        if !physical {
            catalog.runtime = None;
            catalog.ordered_indexes = None;
        }
        self.with_wire_cut(system_time, current_time)
    }






    pub(crate) fn apply_settings(self: Arc<Self>, settings: &QuerySettings, parameters: rtdb_eval::Parameters<'_>) -> Result<Arc<Self>> {
        self.check_cancelled()?;
        let mut bytes = catalog_bound(&self.catalog)?;
        if let Some(times) = self.read_basis.as_ref().and_then(|basis| basis.times.as_ref()) { bytes = bytes.checked_add(basis_bound(times)?).ok_or_else(size_error)?; }
        let admitted_basis = self.read_basis.as_ref().and_then(|basis| basis.token_basis.as_ref());
        if let Some(times) = admitted_basis { bytes = bytes.checked_add(basis_bound(times)?).ok_or_else(size_error)?; }
        let setting_token = settings.snapshot_token.as_ref().map(|expr| setting_value(expr, parameters)).transpose()?;
        if let Some(value) = setting_token {
            bytes = bytes.checked_add(value.retained_bytes()?.checked_mul(256).ok_or_else(size_error)?).ok_or_else(size_error)?;
        }
        let memory = self.memory.scope();
        let charge = memory.reserve(bytes)?;
        let fallback = self.read_basis.as_ref().map_or(self.current_time, |basis| basis.clock_fallback);
        let (current_time, pinned) = match settings.clock_time.as_ref() {
            None | Some(SettingValue::Literal(Value::Null | Value::Undefined)) => (self.current_time, self.statement_instant.is_pinned()),
            Some(SettingValue::TimestampLiteral(text)) => (rtdb_value::sql_time::parse_sql_timestamp_instant(text, &self.timezone)?, true),
            Some(expression) => match setting_value(expression, parameters)? {
                Value::Null | Value::Undefined => (fallback, false),
                Value::Utf8(text) => (rtdb_value::sql_time::parse_query_clock(text, &self.timezone)?, true),
                value => (rtdb_lang::query_clock_instant(value, &self.timezone)?, true),
            },
        };
        let reset_portable = admitted_basis.is_some() && matches!(setting_token, Some(Value::Null | Value::Undefined));
        let mut times = if let Some(value) = setting_token {
            match value {
                Value::Null | Value::Undefined if reset_portable => captured_times(&self.catalog, |partition| partition.tx_basis().map(|head| head.system_time)),
                Value::Null | Value::Undefined => captured_caps(&self.catalog),
                Value::Utf8(token) if self.admitted_snapshot_token() == Some(token) => captured_caps(&self.catalog),
                Value::Utf8(_) => return Err(invalid("snapshot-unretained", "SNAPSHOT_TOKEN must be readmitted before binding")),
                _ => return Err(invalid("invalid-snapshot-token", "SNAPSHOT_TOKEN requires a string or null")),
            }
        } else if let Some(basis) = &self.read_basis { basis.times.clone() }
        else { captured_caps(&self.catalog) };
        validate_basis(times.as_ref(), &self.catalog)?;
        let requested_cap = match &settings.snapshot_time {
            Some(SettingValue::TimestampLiteral(text)) =>
                Some(rtdb_value::sql_time::parse_sql_timestamp_instant(text, &self.timezone)?),
            Some(expression) => match setting_value(expression, parameters)? {
                Value::Null | Value::Undefined => None,
                Value::Utf8(text) if admitted_basis.is_some() && !matches!(text.as_str(), "infinity" | "-infinity") =>
                    Some(rtdb_value::sql_time::parse_sql_timestamp_instant(text, &self.timezone)?),
                value @ (Value::Timestamp { .. } | Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_)) if admitted_basis.is_some() =>
                    Some(rtdb_lang::query_clock_instant(value, &self.timezone)?),
                value => Some(rtdb_lang::timestamp_micros(value, &self.timezone)?.into()),
            },
            None => None,
        };
        let option_cap = self.read_basis.as_ref().and_then(|basis| basis.snapshot_time).map(Instant::from);
        let upper = match (option_cap, requested_cap) {
            (Some(option), Some(requested)) => Some(option.min(requested)),
            (option, requested) => option.or(requested),
        };
        let token_basis = admitted_basis.filter(|_| !reset_portable).map(|basis| match upper {
            Some(upper) => basis.capped_at(upper),
            None => basis.clone(),
        });
        let snapshot_time = upper.map(Instant::as_micros).transpose()?;
        if let Some(cap) = snapshot_time { times = times.map(|times| times.capped_at(cap.into())); }
        let visible = |name: &str, index: usize, partition: &rtdb_fold_persisted::snapshot::Snapshot| -> Result<Option<Timestamp>> {
            if let Some(basis) = &token_basis { return portable_partition_cap(basis, name, index, partition); }
            let cap = times.as_ref().and_then(|basis| basis.databases.get(name)).and_then(|times| times.get(index)).copied().flatten().map(|time| time.as_micros()).transpose()?;
            Ok(cap.or(snapshot_time).zip(partition.tx_basis()).map(|(cap, head)| cap.min(head.system_time)))
        };
        let mut recapped = false;
        'databases: for (name, database) in self.catalog.database_snapshots() {
            for (index, partition) in database.partitions().iter().enumerate() {
                if visible(name, index, partition)? != partition.system_time_cap() { recapped = true; break 'databases; }
            }
        }
        let token = if recapped || token_basis.as_ref() != admitted_basis { None } else { self.snapshot_token().map(str::to_owned) };
        let admitted_token = self.read_basis.as_ref().and_then(|basis| basis.admitted_token.clone());
        let catalog = if recapped {
            let mut catalog = self.catalog.clone();
            for (name, database) in catalog.database_snapshots_mut() {
                for index in 0..database.partitions().len() {
                    let visible = visible(name, index, &database.partitions()[index])?;
                    database.set_partition_cap(index, visible)?;
                }
            }
            Some(catalog)
        } else { None };
        let mut context = self.execution_child_with_memory(memory);
        let mutable = Arc::get_mut(&mut context).ok_or_else(|| invalid("settings-owner", "New context is unexpectedly shared"))?;
        if let Some(catalog) = catalog { mutable.catalog = catalog; }
        mutable.set_current_time(current_time, pinned);
        mutable.read_basis = Some(Arc::new(ReadBasis { times, token_basis, snapshot_time, clock_fallback: fallback, token, admitted_token, _reservation: charge }));
        Ok(context)
    }
}

fn setting_value<'a>(expression: &'a SettingValue, parameters: rtdb_eval::Parameters<'a>) -> Result<&'a Value> {
    match expression {
        SettingValue::Literal(value) => Ok(value),
        SettingValue::Parameter { index } => parameters.get(*index)?.ok_or_else(|| invalid("missing-parameter", "Query setting parameter is absent")),
        SettingValue::TimestampLiteral(_) => Err(invalid("invalid-setting-value", "An unadmitted timestamp literal requires CLOCK_TIME resolution")),
        SettingValue::Unevaluated { .. } => Err(invalid("invalid-setting-value", "Query settings resolve literals and parameters, not scalar expressions")),
    }
}

fn captured_caps(catalog: &CatalogSnapshot) -> Option<TimeBasis> {
    captured_times(catalog, rtdb_fold_persisted::snapshot::Snapshot::system_time_cap)
}

fn captured_times(catalog: &CatalogSnapshot, time: impl Fn(&rtdb_fold_persisted::snapshot::Snapshot) -> Option<Timestamp>) -> Option<TimeBasis> {
    let databases: BTreeMap<_, _> = catalog.database_snapshots().filter_map(|(name, database)| {
        let times: Vec<_> = database.partitions().iter().map(|snapshot| time(snapshot).map(Into::into)).collect();
        times.iter().any(Option::is_some).then(|| (name.clone(), times))
    }).collect();
    (!databases.is_empty()).then_some(TimeBasis { databases })
}

fn portable_partition_cap(basis: &TimeBasis, name: &str, index: usize, partition: &rtdb_fold_persisted::snapshot::Snapshot) -> Result<Option<Timestamp>> {
    let Some(head) = partition.tx_basis() else { return Ok(None); };
    let time = basis.databases.get(name).and_then(|times| times.get(index)).copied().flatten();
    Ok(Some(match time {
        Some(time) => time.as_micros()?.min(head.system_time),
        None => head.system_time,
    }))
}

fn validate_basis(basis: Option<&TimeBasis>, catalog: &CatalogSnapshot) -> Result<()> {
    for (name, database) in catalog.database_snapshots() {
        for (index, snapshot) in database.partitions().iter().enumerate() {
            if let Some(requested) = basis.and_then(|basis| basis.databases.get(name)).and_then(|times| times.get(index)).copied().flatten() {
                if !head_covers(snapshot.tx_basis(), requested) {
                    return Err(unindexed_tx(requested, snapshot.tx_basis()));
                }
            }
        }
    }
    Ok(())
}

/// Whether a partition head can serve a read capped at `requested`.
/// A cut at the earliest system time admits no transaction, so every head, including an empty one, covers it.
pub fn head_covers(head: Option<TransactionKey>, requested: Instant) -> bool {
    requested <= Timestamp::MIN.into() || head.is_some_and(|head| requested <= head.system_time.into())
}

/// The anomaly for a read basis whose system time is after a database's latest completed transaction.
pub fn unindexed_tx(requested: Instant, latest: Option<TransactionKey>) -> Anomaly {
    let instant = |time: Instant| time.to_iso_string().unwrap_or_else(|_| format!("{time:?}"));
    let latest_text = latest.map_or_else(|| "nil".to_owned(), |key| format!("#xt/tx-key {{:tx-id {}, :system-time #xt/instant \"{}\"}}", key.tx_id.0, instant(key.system_time.into())));
    let error = Anomaly::incorrect("xtdb/unindexed-tx", format!("system-time ({}) is after the latest completed tx ({latest_text})", instant(requested)));
    let context = || -> Result<Anomaly> {
        let latest = match latest {
            None => serde_json::Value::Null,
            Some(key) => serde_json::json!({
                "tx-id": key.tx_id.0,
                "system-time": Instant::from(key.system_time).to_iso_string()?,
            }),
        };
        Ok(error
            .clone()
            .with_context("latest-completed-tx", latest)
            .with_context("system-time", serde_json::Value::String(requested.to_iso_string()?)))
    };
    context().unwrap_or(error)
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;
    use rtdb_fold_persisted::PartitionState;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_testkit::snapshot::over_bare_snapshot;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;
    use {rtdb_value::{time::Interval, ordered::StructFields, id::TableRef}, rtdb_budget::memory::MemoryBudget};

    #[test]
    fn settings_that_keep_every_partition_cap_share_the_captured_catalog() {
        let memory = MemoryBudget::new(1 << 26);
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        for tx in [1, 2] {
            let mut buffer = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx) }, Arc::clone(&memory)).unwrap();
            buffer.put(TableRef::new("public", "docs"), StructFields::from([("_id".into(), Value::I64(tx))]), Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
            state.apply(&buffer.stage().unwrap()).unwrap();
        }
        let database = crate::DatabaseSnapshot::from_read(over_bare_snapshot(state.value().snapshot()), Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let context = QueryContext::new(catalog, memory, Timestamp(100), "UTC", crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new()).unwrap();
        let cap = |context: &QueryContext| context.catalog.database("xtdb").unwrap().partitions()[0].system_time_cap();
        let kept = Arc::clone(&context).apply_settings(&QuerySettings::default(), rtdb_eval::Parameters::Values(&[])).unwrap();
        assert!(kept.catalog.shares_database_snapshots(&context.catalog));
        assert_eq!((cap(&kept), cap(&context)), (Some(Timestamp(2)), Some(Timestamp(2))));
        let times = TimeBasis { databases: BTreeMap::from([("xtdb".to_owned(), vec![Some(Timestamp(1).into())])]) };
        let earlier = Arc::clone(&context).with_read_options(&times, None, Timestamp(100)).unwrap();
        let capped = Arc::clone(&earlier).apply_settings(&QuerySettings::default(), rtdb_eval::Parameters::Values(&[])).unwrap();
        assert!(!capped.catalog.shares_database_snapshots(&earlier.catalog));
        assert_eq!((cap(&capped), cap(&earlier)), (Some(Timestamp(1)), Some(Timestamp(2))));
    }

    #[test]
    fn relation_lookups_after_a_partition_swap_answer_from_the_new_snapshot() {
        use rtdb_lang::PgCatalogLookup;
        let memory = MemoryBudget::new(1 << 26);
        let partition = |table: &str| {
            let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
            let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
            let mut buffer = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
            buffer.put(TableRef::new("public", table), StructFields::from([("_id".into(), Value::I64(1))]), Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
            state.apply(&buffer.stage().unwrap()).unwrap();
            over_bare_snapshot(state.value().snapshot())
        };
        let database = crate::DatabaseSnapshot::from_read(partition("before"), Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(100), "UTC", crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new()).unwrap();
        let scope = rtdb_budget::allocation::AllocationScope::new(&memory).unwrap();
        let before = context.catalog.relation_oid(Some("public"), "before", &scope).unwrap();
        assert!(before.is_some());

        let view = SqlSnapshotView::from_reads(&context, BTreeMap::from([("xtdb".into(), vec![partition("after")])])).unwrap();
        assert_eq!(view.catalog.relation_oid(Some("public"), "before", &scope).unwrap(), None);
        let after = view.catalog.relation_oid(Some("public"), "after", &scope).unwrap().unwrap();
        assert_eq!(view.catalog.relation_name(after, &scope).unwrap().as_deref(), Some("after"));
        assert_eq!(context.catalog.relation_oid(Some("public"), "before", &scope).unwrap(), before);
        assert_eq!(context.catalog.relation_oid(Some("public"), "after", &scope).unwrap(), None);
    }

    #[tokio::test]
    async fn snapshot_token_combines_with_clock_time_and_snapshot_time() {
        struct StaticAdmission(BTreeMap<String, Read>);
        #[async_trait::async_trait]
        impl SnapshotAdmission for StaticAdmission {
            async fn reopen(&self, token: &str, current: &QueryContext) -> Result<SqlSnapshotView> {
                let read = self.0.get(token).cloned().ok_or_else(|| invalid("snapshot-unretained", "unknown token"))?;
                SqlSnapshotView::from_reads(current, BTreeMap::from([("xtdb".into(), vec![read])]))
            }
        }

        let memory = MemoryBudget::new(1 << 26);
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        for tx in [1, 2] {
            let mut buffer = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx) }, Arc::clone(&memory)).unwrap();
            buffer.put(TableRef::new("public", "docs"), StructFields::from([("_id".into(), Value::I64(tx))]), Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
            state.apply(&buffer.stage().unwrap()).unwrap();
        }
        let head = over_bare_snapshot(state.value().snapshot());
        let cap1 = head.clone().with_system_time_cap(Some(Timestamp(1))).unwrap();
        let cap2 = head.clone().with_system_time_cap(Some(Timestamp(2))).unwrap();
        let admission = Arc::new(StaticAdmission(BTreeMap::from([("tok1".into(), cap1), ("tok2".into(), cap2)])));
        let database = crate::DatabaseSnapshot::from_read(head, Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let base = QueryContext::new(catalog, memory, Timestamp(100), "UTC", crate::QueryOptions::default(), &tokio_util::sync::CancellationToken::new())
            .unwrap()
            .with_snapshot_admission(admission);

        // SETTING SNAPSHOT_TOKEN + CLOCK_TIME keeps the token and updates the query clock.
        let settings = QuerySettings {
            snapshot_token: Some(SettingValue::Literal(Value::Utf8("tok2".into()))),
            clock_time: Some(SettingValue::TimestampLiteral("2025-01-01T00:00:00Z".into())),
            snapshot_time: None,
        };
        let reopened = Arc::clone(&base).reopen_sql_snapshot(&settings, rtdb_eval::Parameters::Values(&[])).await.unwrap();
        let applied = reopened.apply_settings(&settings, rtdb_eval::Parameters::Values(&[])).unwrap();
        assert_eq!(applied.snapshot_token(), Some("tok2"));
        assert_eq!(applied.current_time, rtdb_value::sql_time::parse_sql_timestamp_instant("2025-01-01T00:00:00Z", "UTC").unwrap());
        assert_eq!(applied.catalog.database("xtdb").unwrap().partitions()[0].system_time_cap(), Some(Timestamp(2)));

        // SETTING SNAPSHOT_TOKEN + SNAPSHOT_TIME lowers the cap and clears the cached token so it re-encodes.
        let capped_settings = QuerySettings {
            snapshot_token: Some(SettingValue::Literal(Value::Utf8("tok2".into()))),
            clock_time: Some(SettingValue::TimestampLiteral("2025-01-01T00:00:00Z".into())),
            snapshot_time: Some(SettingValue::Literal(Value::Timestamp { value: 1, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) })),
        };
        let reopened = Arc::clone(&base).reopen_sql_snapshot(&capped_settings, rtdb_eval::Parameters::Values(&[])).await.unwrap();
        let applied = reopened.apply_settings(&capped_settings, rtdb_eval::Parameters::Values(&[])).unwrap();
        assert_eq!(applied.snapshot_token(), None);
        assert_eq!(applied.catalog.database("xtdb").unwrap().partitions()[0].system_time_cap(), Some(Timestamp(1)));
        assert_eq!(applied.current_time, rtdb_value::sql_time::parse_sql_timestamp_instant("2025-01-01T00:00:00Z", "UTC").unwrap());

        // Read-option SNAPSHOT_TIME applied alongside a reopened token lowers the cap on admission and stays idempotent on reopen.
        let with_cap = Arc::clone(&base).with_read_options(&TimeBasis::default(), Some(Timestamp(1)), Timestamp(100)).unwrap();
        let reopened = with_cap.reopen_sql_snapshot(&settings, rtdb_eval::Parameters::Values(&[])).await.unwrap();
        assert_eq!(reopened.snapshot_token(), None);
        assert_eq!(reopened.catalog.database("xtdb").unwrap().partitions()[0].system_time_cap(), Some(Timestamp(1)));
        let reopened_again = reopened.reopen_sql_snapshot(&settings, rtdb_eval::Parameters::Values(&[])).await.unwrap();
        let applied = reopened_again.apply_settings(&settings, rtdb_eval::Parameters::Values(&[])).unwrap();
        assert_eq!(applied.snapshot_token(), None);
        assert_eq!(applied.catalog.database("xtdb").unwrap().partitions()[0].system_time_cap(), Some(Timestamp(1)));
    }
}
