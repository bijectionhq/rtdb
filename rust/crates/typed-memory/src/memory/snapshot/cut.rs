//! One retained cut, written as an edit of the cut before it.
//!
//! The first cut of a history is an edit of the empty state, so a history holds its state once and then only what each commit
//! changed. Both directions go over the parts that two cuts do not share, and a decoded cut shares the rest with the one
//! before it. The bytes are a function of the two cuts alone and not of what they happen to share.
//!
//! What an edit takes away stands in the cut before it, which the same history holds. So an edit names nothing that the
//! retained cuts do not hold themselves, and an erase that has taken a row from every cut has taken it from every edit.

use imbl::{ordmap::DiffItem, ordset::DiffItem as SetDiff};
use rtdb_index::section::{Sign, SignedEntry, WideSummary};
use rtdb_typed_model::{
    checkpoint::Catalog, generation_floor::GenerationFloor, instant::{Op, Reduction, Sample},
    submit::{interest::DeclaredInterest, RowDeadlineAddress},
};
use {rtdb_value::id::TableRef, rtdb_domain::table_versions::TableVersions};
use serde::{Serialize, de::DeserializeOwned};

use super::{*, stats::StatsStep};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_w40_step;

use cut_w40_step::{Advance, Basis, TableSource};

/// What turns one collection into the next, ascending by key: the keys that go, and the entries that come or change.
struct Edits<K, V> {
    gone: Vec<K>,
    put: Vec<(K, V)>,
}

impl<K, V> Edits<K, V> {
    fn none() -> Self { Self { gone: Vec::new(), put: Vec::new() } }

    fn is_empty(&self) -> bool { cut_step::empty_edit(self.gone.len(), self.put.len()) }
}

impl<K: Ord, V: PartialEq> Edits<K, V> {
    /// Both sides ascend by key.
    fn between(prior: impl IntoIterator<Item = (K, V)>, next: impl IntoIterator<Item = (K, V)>) -> Self {
        let mut edits = Self::none();
        let (mut prior, mut next) = (prior.into_iter().peekable(), next.into_iter().peekable());
        loop {
            let (old, new) = (prior.peek(), next.peek());
            let order = old.zip(new).map_or(0, |((old, _), (new, _))| old.cmp(new) as i8);
            match cut_w40_step::advance(old.is_some(), new.is_some(), order) {
                Advance::End => return edits,
                Advance::Gone => edits.gone.extend(prior.next().map(|(key, _)| key)),
                Advance::Put => edits.put.extend(next.next()),
                Advance::Both => {
                    if let (Some((_, old)), Some((key, new))) = (prior.next(), next.next()) && old != new {
                        edits.put.push((key, new));
                    }
                }
            }
        }
    }
}

impl<'a, K: Ord, V: PartialEq> Edits<&'a K, &'a V> {
    /// Skips the nodes that both maps share.
    fn of(prior: &'a imbl::OrdMap<K, V>, next: &'a imbl::OrdMap<K, V>) -> Self {
        let mut edits = Self::none();
        for item in prior.diff(next) {
            match item {
                DiffItem::Add(key, value) | DiffItem::Update { new: (key, value), .. } => edits.put.push((key, value)),
                DiffItem::Remove(key, _) => edits.gone.push(key),
            }
        }
        edits
    }

    /// Nothing where both cuts hold the very same map.
    fn of_map(prior: &'a BTreeMap<K, V>, next: &'a BTreeMap<K, V>) -> Self {
        if std::ptr::eq(prior, next) { Self::none() } else { Self::between(prior, next) }
    }
}

impl<K: Serialize, V: Serialize> Edits<K, V> {
    fn write(&self, out: &mut impl std::io::Write) -> Result<()> {
        snapshot_write!(out, (&self.gone, &self.put));
        Ok(())
    }
}

impl<K: DeserializeOwned + Ord, V: DeserializeOwned> Edits<K, V> {
    fn read(input: &mut &[u8]) -> Result<Self> {
        let (gone, put): (Vec<K>, Vec<(K, V)>) = snapshot_read!(input);
        Self::ascending(gone, put)
    }
}

impl<K: Ord, V> Edits<K, V> {
    fn ascending(gone: Vec<K>, put: Vec<(K, V)>) -> Result<Self> {
        let writes = put.is_sorted_by(|(left, _), (right, _)| left < right);
        if !cut_step::ordered_edit(ascends(&gone), writes) { return Err(invalid()); }
        Ok(Self { gone, put })
    }

    fn turn(self, map: &mut BTreeMap<K, V>) -> Result<()> {
        for key in &self.gone { map.remove(key).ok_or_else(invalid)?; }
        map.extend(self.put);
        Ok(())
    }
}

/// Whether each key comes once and in order.
fn ascends<K: Ord>(keys: &[K]) -> bool { keys.is_sorted_by(|left, right| left < right) }

/// Writes `entry` as an edit of `prior`, or of the empty state where nothing that the reader has comes before it.
pub(in crate::memory) fn encode_cut(prior: Option<&Entry>, entry: &Entry, out: &mut impl std::io::Write) -> Result<()> {
    let empty = State::default();
    let (before, state) = (prior.map_or(&empty, |prior| &*prior.state), &*entry.state);
    let tables: Vec<_> = state.tables.iter()
        .filter_map(|(name, table)| TableEdit::between(name, before.tables.get(name), table)).collect();
    snapshot_write!(out, prior.is_some());
    encode_registers(before, state, &tables, out)?;
    encode_versions(before, state, out)?;
    encode_carries(before, state, out)?;
    encode_series(before, state, out)?;
    let gone: Vec<_> = before.tables.keys().filter(|name| !state.tables.contains_key(*name)).collect();
    snapshot_write!(out, (gone, tables.len()));
    for table in &tables { table.encode(out)?; }
    encode_changes(entry, out)?;
    encode_sections(before, entry, out)
}

/// Reads the cut at `at`. `prior` is the cut before it in the same history.
pub(super) fn decode_cut(
    input: &mut &[u8], at: u64, prior: Option<&Entry>, closed: &BTreeSet<KeyId>, epoch: usize,
) -> Result<Entry> {
    let follows: bool = snapshot_read!(input);
    let mut state = match cut_w40_step::basis(follows, prior) {
        Basis::Empty if prior.is_none() => State::default(),
        Basis::Prior(prior) => State::clone(&prior.state),
        Basis::Empty | Basis::Missing => return Err(invalid()),
    };
    let definitions = decode_registers(input, &mut state, at)?;
    decode_versions(input, &mut state)?;
    decode_carries(input, &mut state, epoch)?;
    decode_series(input, &mut state, at, closed)?;
    decode_tables(input, &mut state, definitions, at, closed)?;
    for builtin in std::iter::once(retention_hold_definition()).chain(rtdb_typed_model::bound::ledger_tables()) {
        if !state.tables.contains_key(&builtin.table) { return Err(invalid()); }
    }
    let mut entry = decode_changes(input)?;
    decode_sections(input, &mut state, &entry.delta)?;
    entry.state = Arc::new(state);
    Ok(entry)
}

/// The registers of a cut, the definitions of its new and redefined tables, and its change interests.
fn encode_registers(before: &State, state: &State, tables: &[TableEdit<'_>], out: &mut impl std::io::Write) -> Result<()> {
    let interests = if Arc::ptr_eq(&before.interests, &state.interests) { Edits::none() } else {
        Edits::between(declared(before), declared(state))
    };
    let catalog = Catalog {
        definitions: tables.iter().filter(|table| table.redefined).map(|table| table.next.def.clone()).collect(),
        interests: interests.put.into_iter().map(|(_, entry)| entry).collect(),
    };
    snapshot_write!(out, (state.ancestry.0, state.time, state.incarnation, state.custody_edep));
    snapshot_write!(out, (catalog.encode().map_err(|_| invalid())?, interests.gone));
    Edits::of_map(before.generation_floors.entries(), state.generation_floors.entries()).write(out)?;
    Edits::of(&before.named_globals, &state.named_globals).write(out)?;
    Edits::of(&before.deadlines, &state.deadlines).write(out)?;
    let mut expiries = (Vec::new(), Vec::new());
    for item in before.expiries.diff(&state.expiries) {
        match item {
            SetDiff::Add(entry) => expiries.1.push(entry),
            SetDiff::Remove(entry) => expiries.0.push(entry),
        }
    }
    snapshot_write!(out, expiries);
    Edits::between(dropped(before), dropped(state)).write(out)
}

fn declared(state: &State) -> impl Iterator<Item = (RowDeadlineAddress, DeclaredInterest)> {
    state.interests.declared().map(|entry| (entry.interest.deadline.clone(), entry.clone()))
}

fn dropped(state: &State) -> impl Iterator<Item = (&TableName, (&Option<ScopeTagColumn>, bool))> {
    state.dropped.iter().map(|(name, left)| (name, (&left.visibility, left.placed)))
}

/// Turns the registers, and returns the definitions of the tables that are new or redefined, in the order of the tables.
fn decode_registers(input: &mut &[u8], state: &mut State, at: u64) -> Result<Vec<Defined>> {
    decode_clock(input, state, at)?;
    let (definitions, told) = decode_catalog(input, state)?;
    turn_floors(state, Edits::read(input)?)?;
    turn_globals(state, Edits::read(input)?, at)?;
    let armed = turn_deadlines(state, Edits::read(input)?);
    if cut_step::check_pairs(told, armed) && !state.pairs_interests() { return Err(invalid()); }
    let (gone, put): (Vec<(i64, TableName, Vec<u8>)>, Vec<(i64, TableName, Vec<u8>)>) = snapshot_read!(input);
    turn_expiries(state, gone, put)?;
    turn_dropped(state, Edits::read(input)?)?;
    Ok(definitions)
}

fn decode_clock(input: &mut &[u8], state: &mut State, at: u64) -> Result<()> {
    let (ancestry, time, incarnation, custody_edep): (Digest, Option<Timestamp>, u64, Option<u64>) = snapshot_read!(input);
    if !snapshot_step::timed_soundly(time.is_some(), at) { return Err(invalid()); }
    state.ancestry = ancestry::Ancestry(ancestry);
    (state.time, state.incarnation, state.custody_edep) = (time, incarnation, custody_edep);
    Ok(())
}

/// The definitions that come with a cut, and whether it changes an interest.
fn decode_catalog(input: &mut &[u8], state: &mut State) -> Result<(Vec<Defined>, bool)> {
    let (catalog, ended): (Vec<u8>, Vec<RowDeadlineAddress>) = snapshot_read!(input);
    let catalog = Catalog::decode(&catalog).map_err(|_| invalid())?;
    let told = !cut_step::empty_edit(ended.len(), catalog.interests.len());
    if told { turn_interests(state, &ended, catalog.interests)?; }
    Ok((catalog.definitions, told))
}

fn turn_globals(state: &mut State, globals: Edits<Vec<u8>, Version>, at: u64) -> Result<()> {
    if globals.put.iter().any(|(_, version)| !snapshot_step::known_at(version.0, at)) { return Err(invalid()); }
    for key in &globals.gone { state.named_globals.remove(key).ok_or_else(invalid)?; }
    state.named_globals.extend(globals.put);
    Ok(())
}

/// Returns whether a row got other slots.
fn turn_deadlines(state: &mut State, deadlines: Edits<RowAddress, Slots>) -> bool {
    let armed = !deadlines.is_empty();
    for address in deadlines.gone { state.deadlines.replace(address, Slots::default()); }
    for (address, slots) in deadlines.put { state.deadlines.replace(address, slots); }
    armed
}

fn turn_dropped(state: &mut State, dropped: Edits<TableName, (Option<ScopeTagColumn>, bool)>) -> Result<()> {
    for name in &dropped.gone { state.dropped.remove(name).ok_or_else(invalid)?; }
    state.dropped.extend(dropped.put.into_iter().map(|(name, (visibility, placed))| (name, Dropped { visibility, placed })));
    Ok(())
}

fn turn_interests(state: &mut State, ended: &[RowDeadlineAddress], put: Vec<DeclaredInterest>) -> Result<()> {
    let mut held: BTreeMap<_, _> = declared(state).collect();
    for deadline in ended { held.remove(deadline).ok_or_else(invalid)?; }
    held.extend(put.into_iter().map(|entry| (entry.interest.deadline.clone(), entry)));
    state.interests = Arc::new(InterestRegistry::new(held.into_values())?);
    Ok(())
}

/// A register only raises its floors, and a restore can bring lower ones back, so changed floors are made again.
fn turn_floors(state: &mut State, edits: Edits<[u8; 32], GenerationFloor>) -> Result<()> {
    if edits.is_empty() { return Ok(()); }
    let mut held = state.generation_floors.entries().clone();
    edits.turn(&mut held)?;
    state.generation_floors = Default::default();
    for (protection, floor) in held { state.generation_floors.raise(protection, floor); }
    Ok(())
}

fn turn_expiries(state: &mut State, gone: Vec<(i64, TableName, Vec<u8>)>, put: Vec<(i64, TableName, Vec<u8>)>) -> Result<()> {
    for entry in gone {
        state.expiries.remove(&entry).ok_or_else(invalid)?;
        let (expires, table, key) = entry;
        let bucket = state.expiries_by_table.get_mut(&table).ok_or_else(invalid)?;
        bucket.remove(&(expires, key));
        if bucket.is_empty() { state.expiries_by_table.remove(&table); }
    }
    for (expires, table, key) in put {
        rtdb_value::place::split_key(&key).ok_or_else(invalid)?;
        state.expiries_by_table.entry(table.clone()).or_default().insert((expires, key.clone()));
        state.expiries.insert((expires, table, key));
    }
    Ok(())
}

fn encode_versions(before: &State, state: &State, out: &mut impl std::io::Write) -> Result<()> {
    let (prior, next) = (&before.table_versions, &state.table_versions);
    snapshot_write!(out, (next.catalog, next.erasure));
    let tables = if Arc::ptr_eq(prior, next) { Edits::none() } else { Edits::between(prior.tables(), next.tables()) };
    tables.write(out)
}

fn decode_versions(input: &mut &[u8], state: &mut State) -> Result<()> {
    let (catalog, erasure): (u64, u64) = snapshot_read!(input);
    let edits = Edits::<TableRef, u64>::read(input)?;
    if edits.put.iter().any(|(_, version)| !cut_step::stored_version(*version)) { return Err(invalid()); }
    let held = &state.table_versions;
    if cut_step::keep_versions(edits.is_empty(), held.catalog, held.erasure, catalog, erasure) { return Ok(()); }
    let mut tables: BTreeMap<_, _> = held.tables().map(|(table, version)| (table.clone(), version)).collect();
    edits.turn(&mut tables)?;
    state.table_versions = Arc::new(TableVersions::new(catalog, erasure, tables));
    Ok(())
}

fn encode_carries(before: &State, state: &State, out: &mut impl std::io::Write) -> Result<()> {
    let (prior, next) = (&*before.carries, &*state.carries);
    snapshot_write!(out, next.reflected_erases);
    Edits::of_map(&prior.kept_counts, &next.kept_counts).write(out)?;
    Edits::of_map(&prior.settled, &next.settled).write(out)?;
    let grouped = Edits::of_map(&prior.grouped, &next.grouped);
    snapshot_write!(out, (&grouped.gone, grouped.put.len()));
    for (key, summary) in grouped.put {
        let sums: Vec<_> = summary.sums.iter().map(|sum| sum.to_le_bytes()).collect();
        snapshot_write!(out, (key, summary.rows, summary.length, sums));
    }
    Ok(())
}

fn decode_carries(input: &mut &[u8], state: &mut State, epoch: usize) -> Result<()> {
    type Group = (SectionKey, Vec<u8>, Timestamp);
    let reflected: usize = snapshot_read!(input);
    if !snapshot_step::erases_reflected(reflected, epoch) { return Err(invalid()); }
    let counts = Edits::<Group, u64>::read(input)?;
    let settled = Edits::<CarryEvent, Timestamp>::read(input)?;
    let (gone, count): (Vec<Group>, usize) = snapshot_read!(input);
    let mut put = Vec::new();
    for _ in 0..count {
        let (key, rows, length, sums): (Group, _, _, _) = snapshot_read!(input);
        put.push((key, WideSummary::from_le_sums(rows, length, sums)));
    }
    let grouped = Edits::ascending(gone, put)?;
    if cut_step::keep_carries(
        counts.is_empty(), settled.is_empty(), grouped.is_empty(), state.carries.reflected_erases, reflected,
    ) { return Ok(()); }
    let carries = Arc::make_mut(&mut state.carries);
    carries.reflected_erases = reflected;
    counts.turn(&mut carries.kept_counts)?;
    settled.turn(&mut carries.settled)?;
    grouped.turn(&mut carries.grouped)
}

fn encode_series(before: &State, state: &State, out: &mut impl std::io::Write) -> Result<()> {
    let edits = Edits::of(&before.instant_series, &state.instant_series);
    snapshot_write!(out, (&edits.gone, edits.put.len()));
    for (key, series) in edits.put {
        let held = before.instant_series.get(key);
        let samples = Edits::between(held.into_iter().flat_map(|held| held.iter()), series.iter());
        snapshot_write!(out, (key, samples.gone, samples.put.into_iter().map(|(_, sample)| sample).collect::<Vec<_>>()));
    }
    Ok(())
}

fn decode_series(input: &mut &[u8], state: &mut State, at: u64, closed: &BTreeSet<KeyId>) -> Result<()> {
    type Address = (TableName, Vec<u8>, Vec<u8>);
    let (gone, count): (Vec<Address>, usize) = snapshot_read!(input);
    // The decoder leaves out the address of a series without samples, so one that goes can be missing.
    for key in &gone { state.instant_series.remove(key); }
    for _ in 0..count {
        let (key, gone, put): (Address, Vec<i64>, Vec<(Version, Sample)>) = snapshot_read!(input);
        if !samples_stand(&put, at, closed) { return Err(invalid()); }
        let mut series = state.instant_series.remove(&key).unwrap_or_default();
        turn_series(&mut series, gone, put);
        // An earlier build kept the address of a series that had lost every sample.
        if !series.is_empty() { state.instant_series.insert(key, series); }
    }
    Ok(())
}

/// Whether the samples come in order, and each stands at the cut `at`.
fn samples_stand(put: &[(Version, Sample)], at: u64, closed: &BTreeSet<KeyId>) -> bool {
    let stands = |(version, sample): &(Version, Sample)|
        snapshot_step::sample_stands(version.0, at, sample.is_erased(|unit| closed.contains(unit)));
    put.is_sorted_by(|(_, left), (_, right)| cut_step::sample_before(left.at_micros, right.at_micros)) && put.iter().all(stands)
}

/// The samples of one commit go in as the commit put them. Those of several versions are indexed with the rest at once.
fn turn_series(series: &mut Arc<rtdb_typed_model::read::series::IndexedTimeline>, gone: Vec<i64>, put: Vec<(Version, Sample)>) {
    if !gone.is_empty() {
        let gone: BTreeSet<_> = gone.into_iter().collect();
        Arc::make_mut(series).retain(|sample| !gone.contains(&sample.at_micros));
    }
    let Some(&(version, _)) = put.first() else { return };
    let uniform = put.iter().all(|(other, _)| cut_step::sample_version(version.0, other.0));
    if cut_step::series_delta(series.len(), uniform) {
        let mut reduction = Reduction::<Sample>::default();
        for (_, sample) in put { reduction.push(&Op::Put(sample)); }
        Arc::make_mut(series).apply(version, &reduction);
        return;
    }
    let mut rows = rtdb_typed_model::read::series::Timeline::clone(series);
    rows.extend(put.into_iter().map(|(version, sample)| (sample.at_micros, (version, sample))));
    *series = Arc::new(rtdb_typed_model::read::series::IndexedTimeline::from_timeline(rows));
}

/// What a commit changed of one table. A new table is an edit of one without rows.
struct TableEdit<'a> {
    name: &'a TableName,
    prior: Option<&'a Table>,
    next: &'a Table,
    /// Whether its definition is written with it.
    redefined: bool,
    rows: Edits<&'a Vec<u8>, &'a EventList>,
    stats: StatsStep<'a>,
}

impl<'a> TableEdit<'a> {
    fn between(name: &'a TableName, prior: Option<&'a Arc<Table>>, next: &'a Arc<Table>) -> Option<Self> {
        if prior.is_some_and(|prior| Arc::ptr_eq(prior, next)) { return None; }
        let (prior, next) = (prior.map(|prior| &**prior), &**next);
        let rows = match prior {
            Some(prior) => Edits::of(&prior.rows.0, &next.rows.0),
            None => Edits { gone: Vec::new(), put: next.rows.iter().collect() },
        };
        let (redefined, recounted) = Self::renewed(prior, next);
        let stats = StatsStep::between(prior.filter(|_| !recounted).map(|prior| &prior.stats), &next.stats);
        let same = prior.is_some_and(|prior| (prior.defined_at, prior.generation) == (next.defined_at, next.generation));
        if cut_step::omit_table(same, recounted, rows.is_empty(), stats.keeps()) { return None; }
        Some(Self { name, prior, next, redefined, rows, stats })
    }

    /// Whether the definition of a table is written with it, and whether its statistics are counted again.
    fn renewed(prior: Option<&Table>, next: &Table) -> (bool, bool) {
        let redefined = prior.is_none_or(|prior| prior.def != next.def);
        (redefined, cut_step::recount_stats(redefined, prior.is_none_or(|prior| prior.visibility != next.visibility)))
    }

    fn encode(&self, out: &mut impl std::io::Write) -> Result<()> {
        let table = self.next;
        snapshot_write!(out, (self.name, self.redefined, table.defined_at, &table.visibility, table.generation));
        snapshot_write!(out, (&self.rows.gone, self.rows.put.len()));
        for (key, events) in &self.rows.put {
            encode_row(key, self.prior.and_then(|prior| prior.rows.get(key)), events, out)?;
        }
        self.stats.encode(out)
    }
}

/// Writes the places of the versions that went, the versions whose content an erase changed, and those that came after the rest.
fn encode_row(key: &[u8], prior: Option<&EventList>, next: &EventList, out: &mut impl std::io::Write) -> Result<()> {
    let (mut gone, mut changed) = (Vec::new(), Vec::new());
    let mut rest = next.iter().peekable();
    for (index, old) in prior.into_iter().flatten().enumerate() {
        match rest.next_if(|new| cut_step::same_event(new.version == old.version, new.valid == old.valid)) {
            None => gone.push(index),
            Some(new) if std::ptr::eq(old, new) || old == new => {}
            Some(new) => changed.push((index, new)),
        }
    }
    let added: Vec<_> = rest.collect();
    snapshot_write!(out, (key, next.purged, gone, changed.len(), added.len()));
    for (index, event) in changed {
        snapshot_write!(out, index);
        encode_event(event, out)?;
    }
    for event in added { encode_event(event, out)?; }
    Ok(())
}

fn encode_event(event: &Event, out: &mut impl std::io::Write) -> Result<()> {
    snapshot_write!(out, (event.version, event.owner, event.valid));
    match &event.operation {
        EventOperation::Put(row) => snapshot_write!(out, (0u8, row)),
        EventOperation::Delete(units) => snapshot_write!(out, (1u8, units)),
        EventOperation::Erased => snapshot_write!(out, 2u8),
    }
    Ok(())
}

fn decode_tables(
    input: &mut &[u8], state: &mut State, definitions: Vec<Defined>, cut: u64, closed: &BTreeSet<KeyId>,
) -> Result<()> {
    let mut definitions = definitions.into_iter();
    let (gone, count): (Vec<TableName>, usize) = snapshot_read!(input);
    for name in &gone {
        state.tables.remove(name).ok_or_else(invalid)?;
        Arc::make_mut(&mut state.definitions).remove(name);
    }
    let mut last: Option<TableName> = None;
    for _ in 0..count { last = Some(decode_table(input, state, &mut definitions, last.as_ref(), cut, closed)?); }
    if definitions.next().is_some() { return Err(invalid()); }
    Ok(())
}

/// Turns one table, and returns its name. `last` is the table before it.
fn decode_table(
    input: &mut &[u8], state: &mut State, definitions: &mut impl Iterator<Item = Defined>, last: Option<&TableName>, cut: u64,
    closed: &BTreeSet<KeyId>,
) -> Result<TableName> {
    let (name, redefined, defined_at, visibility, generation):
        (TableName, bool, Version, Option<ScopeTagColumn>, u64) = snapshot_read!(input);
    let unnamed = snapshot_step::table_unnamed(last.is_some_and(|last| *last >= name), state.dropped.contains_key(&name));
    if !cut_step::table_header(unnamed, snapshot_step::known_at(defined_at.0, cut)) { return Err(invalid()); }
    let prior = state.tables.get(&name).cloned();
    let mut table = match cut_w40_step::table_source(prior.as_deref(), decode_definition(redefined, &name, definitions)?) {
        TableSource::Kept(prior) => Table::clone(prior),
        TableSource::Redefined(prior, def) => Table { def, ..Table::clone(prior) },
        TableSource::Fresh(def) => Table::new(def, defined_at, None, generation),
        TableSource::Undefined => return Err(invalid()),
    };
    (table.defined_at, table.visibility, table.generation) = (defined_at, visibility, generation);
    let turned = decode_rows(input, &mut table, cut, closed)?;
    table.stats = stats::TableStats::default();
    table.stats = stats::TableStats::decode_step(input, prior.as_ref().map(|prior| &prior.stats), &table, &turned)?;
    if redefined { state.insert_table(name.clone(), table); } else { state.tables.insert(name.clone(), Arc::new(table)); }
    Ok(name)
}

fn decode_definition(redefined: bool, name: &TableName, definitions: &mut impl Iterator<Item = Defined>) -> Result<Option<Defined>> {
    if !redefined { return Ok(None); }
    let def = definitions.next().ok_or_else(invalid)?;
    if def.def.table != *name { return Err(invalid()); }
    def.def.validate().map_err(|_| invalid())?;
    Ok(Some(def))
}

/// Turns the rows of a table, and returns what each of them held before and holds now.
fn decode_rows(input: &mut &[u8], table: &mut Table, cut: u64, closed: &BTreeSet<KeyId>) -> Result<Vec<stats::TurnedRow>> {
    let (gone, count): (Vec<Vec<u8>>, usize) = snapshot_read!(input);
    let mut turned = Vec::new();
    for key in gone {
        let held = table.rows.get(&key).cloned().ok_or_else(invalid)?;
        table.forget(&key);
        turned.push((Some(held), None));
    }
    let mut last: Option<Vec<u8>> = None;
    for _ in 0..count {
        let (key, prior, events) = decode_row(input, table, cut, closed)?;
        if !snapshot_step::row_new(events.len(), last.is_some_and(|last| last >= key)) { return Err(invalid()); }
        turned.push((prior, Some(events)));
        last = Some(key);
    }
    Ok(turned)
}

fn decode_row(
    input: &mut &[u8], table: &mut Table, cut: u64, closed: &BTreeSet<KeyId>,
) -> Result<(Vec<u8>, Option<EventList>, EventList)> {
    let (key, purged, gone, changed, added): (Vec<u8>, bool, Vec<usize>, usize, usize) = snapshot_read!(input);
    rtdb_value::place::split_key(&key).ok_or_else(invalid)?;
    let prior = table.rows.get(&key).cloned();
    let mut events = prior.clone().unwrap_or_default();
    if !cut_w40_step::slots_stand(&gone, events.len()) { return Err(invalid()); }
    decode_changed(input, &key, purged, closed, changed, &mut events)?;
    let rewritten = cut_step::rewrite_prefix(changed, gone.len());
    if !gone.is_empty() { events = events.without(&gone.into_iter().collect()); }
    events.purged = purged;
    let first = cut_w40_step::first_turned(rewritten, events.len());
    for _ in 0..added { decode_added(input, &key, purged, cut, closed, &mut events)?; }
    if !table.turn_row(&key, events.clone(), first) { return Err(invalid()); }
    Ok((key, prior, events))
}

/// Puts the content that an erase left into the versions that it changed.
fn decode_changed(
    input: &mut &[u8], key: &[u8], purged: bool, closed: &BTreeSet<KeyId>, changed: usize, events: &mut EventList,
) -> Result<()> {
    for _ in 0..changed {
        let index: usize = snapshot_read!(input);
        let event = decode_event(input, key, purged, closed)?;
        if !cut_step::event_slot(index, events.len()) { return Err(invalid()); }
        let old = &events[index];
        if !cut_step::same_event(old.version == event.version, old.valid == event.valid) { return Err(invalid()); }
        *events.slot_mut(index) = Arc::new(event);
    }
    Ok(())
}

/// Reads one version that comes after those of the row.
fn decode_added(
    input: &mut &[u8], key: &[u8], purged: bool, cut: u64, closed: &BTreeSet<KeyId>, events: &mut EventList,
) -> Result<()> {
    let event = decode_event(input, key, purged, closed)?;
    if !snapshot_step::event_placed(event.at, cut, events.last().map(|last| last.at)) { return Err(invalid()); }
    events.push(event);
    Ok(())
}

fn decode_event(input: &mut &[u8], key: &[u8], purged: bool, closed: &BTreeSet<KeyId>) -> Result<Event> {
    let (version, owner, valid, tag): (VersionId, [u8; 16], ValidTime, u8) = snapshot_read!(input);
    if !snapshot_step::holds_somewhere(valid.from, valid.to) { return Err(invalid()); }
    let event = Event { version, at: version.version, owner, valid, operation: decode_operation(input, tag, purged, key, valid)? };
    if event.erased(closed) { return Err(invalid()); }
    Ok(event)
}

fn decode_operation(input: &mut &[u8], tag: u8, purged: bool, key: &[u8], valid: ValidTime) -> Result<EventOperation> {
    Ok(match snapshot_step::event_form(tag, purged) {
        snapshot_step::EventForm::Put => {
            let row: Row = snapshot_read!(input);
            if !snapshot_w29_step::image_fits(row.key() == key, row.valid == valid) { return Err(invalid()); }
            EventOperation::Put(row)
        }
        snapshot_step::EventForm::Delete => EventOperation::Delete(snapshot_read!(input)),
        snapshot_step::EventForm::Erased => EventOperation::Erased,
        snapshot_step::EventForm::Refused => return Err(invalid()),
    })
}

fn encode_changes(entry: &Entry, out: &mut impl std::io::Write) -> Result<()> {
    snapshot_write!(out, (&entry.delta, &entry.expiry_transfers, &entry.changes, &entry.erased.by_table,
        &entry.erased.labels, entry.erased.inherited, &entry.erased.series, entry.feed.len()));
    for event in entry.feed.iter() {
        snapshot_write!(out, (event.series_ordinal, &event.change, &event.removal.units, event.removal.masked,
            event.removal.masks_image, event.removal.masked_put, &event.visibility));
    }
    Ok(())
}

/// What the commit of a cut did, over a state that is yet to be set.
fn decode_changes(input: &mut &[u8]) -> Result<Entry> {
    let (delta, expiry_transfers, changes, by_table, labels, inherited, series, count): (_, _, _, _, _, _, _, usize) = snapshot_read!(input);
    let mut feed = Vec::new();
    for _ in 0..count {
        let (series_ordinal, change, units, masked, masks_image, masked_put, visibility) = snapshot_read!(input);
        feed.push(StoredChange { series_ordinal, change, removal: Removal { units, masked, masks_image, masked_put }, visibility });
    }
    Ok(Entry { state: Arc::default(), delta, expiry_transfers, changes,
        erased: ErasedAddresses { by_table, labels, inherited, series }, feed: Arc::new(feed) })
}

/// The place of a posting in its section.
type PostingOrder = (Vec<u8>, VersionId, u64, Sign);

fn posting_order(entry: &SignedEntry) -> PostingOrder { (entry.key.clone(), entry.version, entry.at, entry.sign) }

/// The sections of `before` with the postings of the commit, which its changes hold already.
fn with_postings(before: &State, delta: &IndexDelta) -> imbl::OrdMap<SectionKey, HeadSection> {
    let mut sections = before.sections.clone();
    for (key, entries) in delta { sections.entry(key.clone()).or_default().apply(entries); }
    sections
}

/// Preserves signed postings, including partial valid-time retractions. A commit adds those of its delta, so only what differs
/// from that is written: a dropped section, a new index over old rows, the postings that an erase took, and a restore.
fn encode_sections(before: &State, entry: &Entry, out: &mut impl std::io::Write) -> Result<()> {
    let expected = with_postings(before, &entry.delta);
    let edits = Edits::of(&expected, &entry.state.sections);
    snapshot_write!(out, (&edits.gone, edits.put.len()));
    for (key, section) in edits.put {
        let held = expected.get(key);
        let postings = Edits::between(
            held.into_iter().flat_map(|held| held.entries()).map(|entry| (posting_order(entry), entry)),
            section.entries().map(|entry| (posting_order(entry), entry)),
        );
        snapshot_write!(out, (key, postings.gone, postings.put.into_iter().map(|(_, entry)| entry).collect::<Vec<_>>()));
    }
    Ok(())
}

fn decode_sections(input: &mut &[u8], state: &mut State, delta: &IndexDelta) -> Result<()> {
    state.sections = with_postings(state, delta);
    let (gone, count): (Vec<SectionKey>, usize) = snapshot_read!(input);
    for key in &gone { state.sections.remove(key).ok_or_else(invalid)?; }
    for _ in 0..count {
        let (key, gone, put): (SectionKey, Vec<PostingOrder>, Vec<SignedEntry>) = snapshot_read!(input);
        let in_order = put.is_sorted_by(|left, right| posting_order(left) < posting_order(right));
        if !cut_step::ordered_edit(ascends(&gone), in_order) { return Err(invalid()); }
        let mut section = state.sections.get(&key).cloned().unwrap_or_default();
        if !gone.is_empty() {
            let (held, gone) = (section.len(), gone.into_iter().collect::<BTreeSet<_>>());
            section = section.retaining(|entry| !gone.contains(&posting_order(entry)));
            if !snapshot_w29_step::section_whole(section.len() + gone.len(), held) { return Err(invalid()); }
        }
        section.apply(&put);
        state.sections.insert(key, section);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_first_retained_cut_can_start_from_empty() {
        let db = MemoryDatabase::create([1; 16], [9; 32]);
        let entry = db.history[&0].as_ref();
        let mut bytes = Vec::new();
        encode_cut(None, entry, &mut bytes).unwrap();
        assert!(decode_cut(&mut bytes.as_slice(), 0, Some(entry), &BTreeSet::new(), 0).is_err());
        bytes.clear();
        encode_cut(Some(entry), entry, &mut bytes).unwrap();
        assert!(decode_cut(&mut bytes.as_slice(), 0, None, &BTreeSet::new(), 0).is_err());
    }

    #[test]
    fn retained_edit_rejects_disorder_in_either_stream() {
        assert!(Edits::ascending(vec![2, 1], vec![(3, 4)]).is_err());
        assert!(Edits::ascending(vec![1], vec![(2, 3), (2, 4)]).is_err());
        assert!(Edits::ascending(vec![1, 1], vec![(2, 3)]).is_err());
    }

    #[test]
    fn retained_edit_round_trips_one_sided_and_mixed_changes() {
        let before = BTreeMap::from([(1, 2), (3, 4)]);
        for after in [before.clone(), BTreeMap::new(), BTreeMap::from([(1, 2), (3, 5)]), BTreeMap::from([(2, 3)])] {
            let mut bytes = Vec::new();
            Edits::between(&before, &after).write(&mut bytes).unwrap();
            let mut input = bytes.as_slice();
            let edits = Edits::read(&mut input).unwrap();
            assert!(input.is_empty());
            assert_eq!(edits.is_empty(), before == after);
            let mut restored = before.clone();
            edits.turn(&mut restored).unwrap();
            assert_eq!(restored, after);
        }
    }
}
