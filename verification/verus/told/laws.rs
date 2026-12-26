// What a message says after it has crossed the wire, where a slip destroys something. The code that holds the generated
// structs carries the fields by name, and the tables of rtdb-wire and rtdb-typed alone say what they mean.
use crate::carried::{
    self, bound_message, bound_says, entry_ids, erase_hold, fork, id_range, restored, restored_message, retract, series_span, span_message, total, window, window_message,
    RestoredForm,
};
use crate::cold_summary_fields;
use crate::cut::{named_form, named_of, one_cut, said, Named, NamedForm};
use crate::holds::{
    one_region_ruling, one_statement, placed, region_form, region_of, statement_form, statement_of, Placement, RegionForm, RegionRuling,
    Ruling, RulingForm, Statement, StatementForm,
};
use crate::cell::v1::{ForkFilterEntry, ForkRequest, IdRange};
use crate::data::v1::{index_def::Total, EraseUnits, Retract};
use crate::family::proto::{mutation::Retract as KeptRetract, typed_index_def::Total as KeptTotal, EraseUnits as KeptErase, TableRef};
use crate::edits_step;
use crate::proto::scoped_hold_edit::Command;
use crate::folded_fields;
use crate::hold_and_mask_fields;
use crate::issued::{issued_form, issued_of, one_issued, Issued, IssuedForm};
use crate::kept_fields;
use crate::native_fields;
use crate::publication_fields;
use crate::reach::{limit_of, one_limit, reach, says};
use crate::submit::Instant;
use crate::said_limits;
use crate::restore_fields;
use crate::root_fields;
use crate::row_times;
use crate::table::{adapter_extensions, excluded_fields, field_at, Outside};
use crate::unit::{one_unit, unit_form, unit_of, Unit, UnitForm};
use crate::v1::{CountAtMost, CountRangeConstraint, TransactRequest};
use vstd::prelude::*;

verus! {

/// M59. Zero time and a stationary frame keep both presence bits.
fn total_frame_crosses(time: i64, moving: bool) {
    let fields = crate::total_frame::fields(time, moving);
    let read = crate::total_frame::read(fields.0, fields.1);
    assert(read == Ok((time, moving)));
}

/// M59. An admitted image re-encodes exactly. Missing coordinates are never defaulted.
fn total_frame_reencodes(time: Option<i64>, moving: Option<bool>) {
    let read = crate::total_frame::read(time, moving);
    match read {
        Ok((at, choice)) => {
            let fields = crate::total_frame::fields(at, choice);
            assert(fields == (time, moving));
        },
        Err(error) => {
            assert(time is None || moving is None);
            assert(time is None ==> error.field == "total.frame.live_at_micros");
            assert(time is Some ==> error.field == "total.frame.moving_valid_time");
        },
    }
}

/// The decision over a drop that was written is the one that is read.
fn a_hold_decision_crosses(statement: &Statement) {
    let form = statement_form(statement);
    let read = statement_of(form);
    assert(form.says(*statement));
    assert(read is Ok);
    proof { one_statement(form, read->Ok_0, *statement); }
    assert(read->Ok_0 == *statement);
}

/// A decision that names no restore is never read as one that names one, nor the other way round, and half an id is none.
fn a_decision_keeps_the_restore_that_it_names(form: StatementForm<'_>) {
    let read = statement_of(form);
    assert(read matches Ok(statement) ==> (statement.restore is Some) == (form.restore is Some));
    assert(form.restore matches Some(id) && id@.len() != 32 ==> read is Err);
}

/// A decision that does not say at which version the holds were read is no decision, whichever way it was taken.
fn a_decision_without_its_reading_drops_nothing(form: StatementForm<'_>)
    requires
        form.ruling matches Some(ruling) && match ruling {
            RulingForm::NoneStands { position, .. } => position is None,
            RulingForm::ParentEnd { position, .. } => position is None,
            _ => false,
        },
{
    let read = statement_of(form);
    assert(read is Err);
}

/// Silence is no decision.
fn silence_drops_nothing(form: StatementForm<'_>)
    requires form.ruling is None,
{
    let read = statement_of(form);
    assert(read is Err);
}

/// The decision over a lost region that was written is the one that is read.
fn a_region_decision_crosses(ruling: &RegionRuling) {
    let form = region_form(ruling);
    let read = region_of(Some(form));
    assert(form.says(*ruling));
    assert(read is Ok);
    proof { one_region_ruling(form, read->Ok_0, *ruling); }
    assert(read->Ok_0 == *ruling);
}

/// A reading without its time is never taken for one at the start of all time, and never for one after the cut.
fn a_reading_without_its_time_is_refused(readings: &[u8]) {
    let read = region_of(Some(RegionForm::NoneStands { readings, read_micros: None }));
    assert(read is Err);
}

/// The cut that was written is the cut that is read, also at zero, by a reader that asks for its database.
fn a_named_cut_crosses(cut: &Named) {
    let form = named_form(cut);
    let read = named_of(form, cut.database);
    assert(form.says(*cut));
    assert(read is Ok);
    proof { one_cut(form, read->Ok_0, *cut); }
    assert(read->Ok_0 == *cut);
}

/// The cut that was written is the cut that is read by a reader that asks for no database.
fn a_cut_crosses(cut: &Named) {
    let form = named_form(cut);
    let read = said(form);
    assert(form.says(*cut));
    assert(read is Ok);
    proof { one_cut(form, read->Ok_0, *cut); }
    assert(read->Ok_0 == *cut);
}

/// A cut that lost its position says no cut, also not the empty database.
fn a_lost_position_says_no_cut(form: NamedForm<'_>)
    requires form.position is None,
{
    let read = said(form);
    assert(read matches Ok(cut) ==> form.says(cut));
    assert(read is Err);
}

/// An order over one database never takes the cut of another one.
fn a_cut_of_another_database_is_refused(cut: &Named, database: [u8; 16])
    requires cut.database@ != database@,
{
    let form = named_form(cut);
    let read = named_of(form, database);
    assert(form.says(*cut));
    assert(read matches Ok(other) ==> form.database@ == other.database@);
    assert(read is Err);
}

/// A cut without its position is never the empty database.
fn a_cut_without_its_position_is_refused(form: NamedForm<'_>, database: [u8; 16])
    requires form.position is None,
{
    let read = named_of(form, database);
    assert(read is Err);
}

/// The generation that was written is the one that is read, also the first one.
fn a_generation_crosses(unit: &Unit) {
    let form = unit_form(unit);
    let read = unit_of(form);
    assert(form.says(*unit));
    assert(read is Ok);
    proof { one_unit(form, read->Ok_0, *unit); }
    assert(read->Ok_0 == *unit);
}

/// A unit without its generation closes nothing.
fn a_unit_without_its_generation_is_refused(form: UnitForm<'_>)
    requires form.generation is None,
{
    let read = unit_of(form);
    assert(read is Err);
}

/// The issuer that was written is the one that is read, also in the first epoch.
fn an_issuer_crosses(issued: &Issued) {
    let form = issued_form(issued);
    let read = issued_of(form);
    assert(form.says(*issued));
    assert(read is Ok);
    proof { one_issued(form, read->Ok_0, *issued); }
    assert(read->Ok_0 == *issued);
}

/// An issuer without its epoch is not one of the first epoch.
fn an_issuer_without_its_epoch_is_refused(form: IssuedForm<'_>)
    requires form.store_epoch is None,
{
    let read = issued_of(form);
    assert(read is Err);
}

/// The limit that was written is the one that is read, and to have none is written too.
fn a_limit_crosses<T>(field: &'static str, limit: Option<T>) {
    let ghost sent = limit;
    let told = Some(reach(limit));
    assert(says(told, sent));
    let read = limit_of(field, told);
    assert(read is Ok);
    proof { one_limit(told, read->Ok_0, sent); }
    assert(read->Ok_0 == sent);
}

/// Silence is never "everything".
fn silence_reaches_nothing<T>(field: &'static str) {
    let read = limit_of::<T>(field, None);
    assert(read is Err);
}

/// The window that was written is the one that is read, and its start is never its end.
fn a_window_crosses(not_before: Option<i64>, before: Option<i64>) {
    let sent = window_message(not_before, before);
    let told = window(&sent);
    let from = limit_of("within.start", told.from);
    let to = limit_of("within.end", told.to);
    assert(from is Ok && to is Ok);
    proof {
        one_limit(told.from, from->Ok_0, not_before);
        one_limit(told.to, to->Ok_0, before);
    }
    assert(from->Ok_0 == not_before && to->Ok_0 == before);
}

/// An adapter must refuse a certificate tag as an extension even if the embedded schema declares it.
fn certificate_tags_take_precedence(message: &str, fields: &[u32], number: u32) {
    let extensions = adapter_extensions(message);
    let read = field_at(fields, extensions, number);
    assert((read matches Err(Outside::Extension)) <==> excluded_fields(message@).contains(number));
}

/// A field that the table of its message does not have is refused, whatever its number and whatever else the message is
/// made of.
fn a_field_outside_the_table_is_never_passed_over(fields: &[u32], extensions: &[u32], number: u32)
    requires !fields@.contains(number),
{
    let read = field_at(fields, extensions, number);
    assert(read is Err);
}

/// The restore that a marker was made for is the one that is read from it.
fn a_restore_marker_crosses(mark: RestoredForm) {
    let sent = restored_message(mark);
    let read = restored(&sent);
    assert(read matches Some(told) && told == mark);
}

/// The samples that a removal of a series names are the ones that are read, and an erase that says no hold is read so.
fn a_series_removal_crosses(from: i64, to: Option<i64>) {
    let sent = span_message(from, to);
    let told = series_span(&sent);
    let read = limit_of("span.end", told.to);
    assert(told.from == Some(from));
    assert(says(told.to, to));
    proof { if read is Ok { one_limit(told.to, read->Ok_0, to); } }
    assert(read matches Ok(end) && end == to);
}

/// The same in the record, where a lost end is told apart from one that is not there.
fn a_kept_series_removal_crosses(from: i64, to: Option<i64>) {
    let kept = folded_fields::span_message(from, to);
    let told = folded_fields::series_span(&kept);
    assert(told.from == Some(from) && told.to == Some(to));
}

/// The valid time that a stored row or a stored delete names is the one that is read.
fn a_kept_valid_time_crosses(from: i64, to: Option<i64>) {
    let kept = kept_fields::valid_message(from, to);
    let told = kept_fields::valid_ends(&kept);
    assert(told.from == Some(from) && says(told.to, to));
}

/// An erase that lost its hold is refused, on the wire and in the record.
fn an_erase_without_its_hold_is_refused(sent: &EraseUnits, kept: &KeptErase)
    requires sent.spared is None, kept.spared is None,
{
    let sent = limit_of("erase.spared", erase_hold(sent));
    let kept = limit_of("the hold of an erase", kept_fields::erase_hold(kept));
    assert(sent is Err && kept is Err);
}

/// A total that lost its bound is refused, on the wire and in the record. It never lets every spend through.
fn a_total_without_its_bound_is_refused(sent: &Total, kept: &KeptTotal)
    requires sent.limit is None, kept.limit is None,
{
    let sent = limit_of("total.limit", total(sent).bound);
    let kept = limit_of("the bound of a total", kept_fields::total(kept).bound);
    assert(sent is Err && kept is Err);
}

/// A fork that lost its filter or its audience is refused, and so is an entry that lost its ids or the end of them.
fn a_fork_never_widens_by_silence(sent: &ForkRequest, entry: &ForkFilterEntry, range: &IdRange)
    requires sent.inherits is None, sent.bound_to is None, entry.ids is None, range.end is None,
{
    let form = fork(sent);
    let filter = limit_of("fork.inherits", form.inherits);
    let audience = limit_of("fork.bound_to", form.audience);
    let ids = limit_of("fork.entry.ids", entry_ids(entry));
    let end = limit_of("fork.entry.ids.end", id_range(range).end);
    assert(filter is Err && audience is Err && ids is Err && end is Err);
}

/// The stretch of history that a removal names is the one that is read, on the wire.
fn a_removal_crosses(row: u8, units: u8, from: Option<Instant>, to: Option<Instant>) {
    let sent = Retract { row, from: Some(bound_message(from)), to: Some(bound_message(to)), units };
    let told = retract(&sent);
    assert(says(bound_says(sent.from), from) && says(bound_says(sent.to), to));
    assert(says(told.from, from) && says(told.to, to));
}

/// And in the record of the submission, which a replay reads.
fn a_kept_removal_crosses(table: u8, place: u8, id: u8, units: u8, from: Option<Instant>, to: Option<Instant>) {
    let kept = KeptRetract {
        table, place, id, from: Some(kept_fields::bound_message(from)), to: Some(kept_fields::bound_message(to)), units,
    };
    let told = kept_fields::retract(&kept);
    assert(says(told.from, from) && says(told.to, to));
}

/// What a sender may say of a place is what the reader takes, and nothing else passes either of them.
fn a_placement_crosses(placement: Placement<'_>) {
    if let Ok(sent) = placed(Some(placement)) {
        let read = placed(Some(sent));
        assert(read == Ok::<Placement<'_>, crate::needed::Refused>(placement));
    }
}

/// A hold that does not say where its copies go is refused.
fn a_hold_without_a_place_is_refused() {
    let read = placed(None);
    assert(read is Err);
}

/// A range that a request counts comes back from the record with its own ends and its own time.
fn a_kept_count_crosses(table: TableRef, index: String, ends: said_limits::Ends, n: u64) {
    let ghost sent = ends;
    let told = kept_fields::count(kept_fields::count_message(table, index, ends, n));
    assert(told.ends.lower == Some(sent.lower) && told.ends.upper == Some(sent.upper));
    assert(told.ends.valid_at == Some(sent.valid_at) && told.n == Some(n));
}

/// The same for a constraint of a table.
fn a_kept_constraint_crosses(row: folded_fields::CountRow) {
    let ghost sent = row;
    let told = folded_fields::count(folded_fields::count_message(row));
    assert(told.key == Some(sent.key) && told.schema == Some(sent.schema) && told.table == Some(sent.table));
    assert(told.index == Some(sent.index) && told.n == Some(sent.n));
    assert(told.ends.lower == Some(sent.ends.lower) && told.ends.upper == Some(sent.ends.upper));
    assert(told.ends.valid_at == Some(sent.ends.valid_at));
}

/// A guard whose time was lost is refused, and never looks at the time of the transaction.
fn a_guard_without_its_time_is_refused(wire: CountAtMost)
    requires wire.valid_at is None,
{
    let told = native_fields::count_guard(wire);
    let read = limit_of("count.valid_at", told.range.valid_at);
    assert(read is Err);
}

/// Nor is a lost end read as one that is not there.
fn a_count_without_an_end_is_refused(wire: CountRangeConstraint)
    requires wire.upper is None,
{
    let told = native_fields::count_constraint(wire);
    let read = limit_of("count.upper", told.upper);
    assert(read is Err);
}
/// A restore that is replayed goes back to the version that its writer named, and the database is not the kept fork.
fn a_restore_goes_back_where_it_was_sent(row: restore_fields::RestoredRow, scope: restore_fields::ScopeRow) {
    let ghost sent = row;
    let ghost named = scope;
    let told = restore_fields::restored(restore_fields::restored_message(row));
    assert(told.position == Some(sent.position) && told.at == Some(sent.at) && told.previous_marker == sent.previous_marker);
    assert(told.cap == Some(sent.cap) && told.marker_commit_micros == Some(sent.marker_commit_micros));
    let whose = restore_fields::scope(restore_fields::scope_message(scope));
    assert(whose.database == Some(named.database) && whose.kept_database == named.kept_database);
    assert(whose.predecessor_epoch == Some(named.predecessor_epoch) && whose.successor_epoch == Some(named.successor_epoch));
}

/// A replay writes the arm that the writer decided, under the guards that chose it.
fn a_kept_write_keeps_its_arms(row: kept_fields::WriteRow) {
    let ghost sent = row;
    let told = kept_fields::write(kept_fields::write_message(row));
    assert(told.then == Some(sent.then) && told.otherwise == Some(sent.otherwise));
    assert(told.guards == sent.guards && told.requires == sent.requires && told.window == Some(sent.window));
}

/// M59. A retained publication takes four independent signed instants across two nested messages.
/// Reading the required fields preserves each pair and the publication address.
fn retained_edit_clocks_round_trip(hold: hold_and_mask_fields::RetainRow, observed: i64, history_floor: i64) {
    let ghost sent = hold;
    let (valid_at, expires_at) = edits_step::retain_clock(hold.valid_at, hold.expires_at);
    let retained = hold_and_mask_fields::retain_message(hold_and_mask_fields::RetainRow {
        id: hold.id, owner: hold.owner, basis: hold.basis, valid_at, expires_at,
        row: hold.row, address: hold.address, publication_written: hold.publication_written,
    });
    let (observed_at, floor) = edits_step::edit_clock(observed, history_floor);
    let command = Command::Retain(retained);
    let ghost original = command;
    let message = hold_and_mask_fields::edit_message(hold_and_mask_fields::EditRow { observed_at, floor, command });
    let read = hold_and_mask_fields::edit(message);
    let times = edits_step::read_times(
        crate::needed::present("observed_at", read.observed_at),
        crate::needed::present("floor", read.floor),
    );
    assert(times == Ok((observed, history_floor)));
    assert(read.command == Some(original));
    if let Some(Command::Retain(inner)) = read.command {
        let row = hold_and_mask_fields::retain(inner);
        let window = edits_step::read_times(
            crate::needed::present("valid_at", row.valid_at),
            crate::needed::present("expires_at", row.expires_at),
        );
        assert(window == Ok((sent.valid_at, sent.expires_at)));
        assert(row.address == Some(sent.address) && row.row == Some(sent.row));
        assert(row.id == Some(sent.id) && row.owner == Some(sent.owner));
        assert(row.basis == Some(sent.basis) && row.publication_written == Some(sent.publication_written));
    }
}

/// A hold is on the basis that was asked for and ends when it was to end, in both of its records.
fn a_hold_keeps_its_basis_and_its_end(folded: hold_and_mask_fields::RetainRow, kept: kept_fields::RetainRow) {
    let ghost asked = folded;
    let ghost named = kept;
    let told = hold_and_mask_fields::retain(hold_and_mask_fields::retain_message(folded));
    assert(told.basis == Some(asked.basis) && told.publication_written == Some(asked.publication_written));
    assert(told.expires_at == Some(asked.expires_at) && told.valid_at == Some(asked.valid_at));
    let read = kept_fields::hold_retain(kept_fields::hold_retain_message(kept));
    assert(read.basis == Some(named.basis) && read.publication_written == Some(named.publication_written));
    assert(read.expires_at == Some(named.expires_at) && read.valid_at == Some(named.valid_at));
}

/// An inherited erase reaches the versions that it named, and one that lost a part of its mark is not taken for none.
fn a_mask_reaches_what_it_named(subject: hold_and_mask_fields::SubjectRow, mark: hold_and_mask_fields::Mark) {
    let ghost sent = subject;
    let told = hold_and_mask_fields::masked_subject(hold_and_mask_fields::masked_subject_message(subject));
    assert(sent.through matches Some(through) ==> told.through == hold_and_mask_fields::Told::Whole(through));
    assert(sent.through is None ==> told.through is Nothing);
    let exact = crate::needed::whole("exact", told.exact_count, told.exact);
    assert(exact == Ok::<Vec<_>, crate::needed::Refused>(sent.exact));
    let exact = hold_and_mask_fields::exact_mark(hold_and_mask_fields::exact_mark_message(mark));
    assert(exact == Some(mark));
}

/// A root covers the version that its writer said, where it is the log position as well.
fn a_root_covers_what_it_said(row: root_fields::RootRow) {
    let ghost sent = row;
    let through = row.through.0;
    let told = root_fields::root(root_fields::root_message(row));
    let version = root_fields::covered_version(through, told.frontier);
    assert(version == Some(sent.frontier.0) && told.writer_history_floor == Some(sent.writer_history_floor));
    assert(told.through == Some(sent.through.0) && told.reader_lease_floor == Some(sent.reader_lease_floor));
}

/// A write whose deadline was lost is refused, also where its whole window was, and never lands at a later time.
fn a_write_without_its_deadline_is_refused(wire: TransactRequest)
    requires wire.window matches Some(window) ==> window.end is None,
{
    let told = native_fields::write(wire);
    let read = limit_of("window.before", told.window.before);
    assert(read is Err);
}

/// A change of a cold archive is judged against the root and the manifest that it was planned over.
fn a_cold_plan_names_its_root(
    row: publication_fields::ColdPlanRow, planned: crate::proto::publication::PlannedMark, next: publication_fields::ColdPlanRow,
    successor_key: String,
) {
    let ghost sent = row;
    let ghost wanted = next;
    let ghost key = successor_key;
    let wire = publication_fields::replacement_message(row, planned, None);
    let told = publication_fields::replacement(&wire);
    assert(told.plan.through == Some(sent.through) && told.plan.frontier == Some(sent.frontier));
    assert(*told.plan.root == Some(sent.root) && *told.plan.manifest == Some(sent.manifest));
    let wire = publication_fields::successor_message(next, successor_key, Vec::new(), None);
    let told = publication_fields::successor(&wire);
    assert(told.plan.through == Some(wanted.through) && told.plan.frontier == Some(wanted.frontier));
    assert(*told.plan.manifest_key == Some(wanted.manifest_key) && *told.successor_key == Some(key));
}

/// A rewrite may leave out the rows that its writer named, and none for the reason of another bound.
fn a_publication_keeps_its_bounds(wire: crate::proto::Publication, sent: publication_fields::Bounds) {
    let wire = publication_fields::planned_over(wire, sent);
    let told = publication_fields::bounds(&wire);
    assert(told.base == sent.base && told.absorbs_erase == sent.absorbs_erase);
    assert(told.dropped_below == sent.dropped_below);
    assert(told.horizon == sent.horizon && told.pruning_horizon == sent.pruning_horizon && told.retry_floor == sent.retry_floor);
}

/// The bounds by which a read passes over a cold manifest are those that were stored.
fn a_cold_summary_keeps_its_bounds(row: cold_summary_fields::SummaryRow) {
    let ghost sent = row;
    let told = cold_summary_fields::summary(cold_summary_fields::summary_message(row));
    assert(told.min_system_from == Some(sent.min_system_from) && told.max_system_from == Some(sent.max_system_from));
    assert(told.min_recency == Some(sent.min_recency) && told.max_recency == Some(sent.max_recency));
    assert(told.erase_settled_through == Some(sent.erase_settled_through) && told.max_through == Some(sent.max_through));
}

/// A maximum end supplied by only one part is preserved even if neither part supplies a minimum.
fn a_partial_time_survives_the_wire(left: row_times::RowTimes, right: row_times::RowTimes)
    requires left.valid_to.most is None, right.valid_to.most is Some,
{
    let wire = row_times::row_times_message(row_times::merged(left, right));
    let told = row_times::row_times(&wire);
    assert(told.valid_to.most == right.valid_to.most);
}

/// The stored times of a file that was written from two parts enclose each row of both.
fn a_file_encloses_the_rows_of_its_parts(left: row_times::RowTimes, right: row_times::RowTimes, valid_from: i64, system_from: i64)
    requires left.valid_from.encloses(valid_from), right.system_from.encloses(system_from),
{
    let wire = row_times::row_times_message(row_times::merged(left, right));
    let told = row_times::row_times(&wire);
    assert(told.valid_from.encloses(valid_from));
    assert(told.system_from.encloses(system_from));
}

/// A guard watches the places and the families that its sender named, on the wire and in the log.
fn a_guard_watches_what_was_named(
    table: crate::messages::data::v1::Table, rows: carried::SelectorRow, valid: crate::messages::data::v1::ValidSelect,
    filter: Option<crate::messages::data::v1::Filter>, stored: kept_fields::SelectorRow,
) {
    let ghost sent = rows;
    let ghost asked = filter;
    let wire = carried::guarded_message(table, rows, valid, filter);
    assert(wire.filter == asked);
    let told = carried::guarded(&wire);
    assert(*told.places == sent.places && *told.families == sent.families);
    let ghost sent = stored;
    let told = kept_fields::guarded(kept_fields::guarded_message(stored));
    assert(told.places == sent.places && told.families == sent.families && told.filter == sent.filter);
}

/// A feed delivers the rows that were selected.
fn a_feed_selects_what_was_named(
    table: crate::messages::data::v1::Table, rows: carried::SelectorRow, filter: Option<crate::messages::data::v1::Filter>,
) {
    let ghost sent = rows;
    let ghost asked = filter;
    let wire = carried::selected_message(table, rows, filter, false, None);
    assert(wire.filter == asked && !wire.ids_only);
    let told = carried::selected(&wire);
    assert(*told.places == sent.places && *told.families == sent.families);
}

/// A client makes its guard of what the answer read.
fn a_footprint_keeps_what_was_read(
    table: crate::messages::data::v1::Table, row: carried::FootprintRow, dependency: crate::messages::data::v1::read_footprint::Dependency,
) {
    let ghost sent = row;
    let wire = carried::footprint_message(table, row, dependency);
    let told = carried::footprint(&wire);
    assert(*told.rows.places == sent.rows.places && *told.rows.families == sent.rows.families);
    assert(told.statistics_limited == Some(sent.statistics_limited) && told.may_be_sampled == Some(sent.may_be_sampled));
    assert(*told.count_digest == sent.count_digest && *told.aggregate_digest == sent.aggregate_digest);
}

/// Who holds a unique name is told whole, on the wire and in the log.
fn a_holder_crosses_whole(row: carried::HolderRow, stored: kept_fields::HolderRow) {
    let ghost sent = row;
    let wire = carried::holder_message(row);
    let told = carried::holder(&wire);
    assert(*told.id == sent.id && *told.database == sent.database && *told.custody == sent.custody);
    assert(told.position == sent.position && told.valid_from == sent.valid_from && told.valid_to == sent.valid_to);
    let ghost sent = stored;
    let told = kept_fields::holder(kept_fields::holder_message(stored));
    assert(told.id == Some(sent.id) && told.database == Some(sent.database) && told.custody == Some(sent.custody));
    assert(told.position == Some(sent.position) && told.valid_from == Some(sent.valid_from) && told.valid_to == sent.valid_to);
}

/// What a total takes off for expired rows is counted once, at the version and the time where they settled.
fn a_grouped_expiry_settles_where_it_did(row: folded_fields::CarryRow) {
    let ghost sent = row;
    let told = folded_fields::carry(folded_fields::carry_message(row));
    assert(told.schema == Some(sent.schema) && told.table == Some(sent.table));
    assert(told.projection == Some(sent.projection) && told.ordered_group == Some(sent.ordered_group));
    assert(told.sums == sent.sums);
    assert(told.generation == Some(sent.generation) && told.rows == Some(sent.rows) && told.live_erase == Some(sent.live_erase));
    assert(told.admitted_micros == Some(sent.admitted_micros) && told.admitted_version == Some(sent.admitted_version));
    assert(told.absorbed_place == sent.absorbed_place && told.absorbed_shard == sent.absorbed_shard);
}

/// M59 for each signed coefficient, between the two Arrow big-endian conversions.
fn grouped_coefficient_round_trip(bytes: [u8; 32], below: bool, above: bool) {
    let written = crate::checkpoint::write_coefficient(bytes);
    let read = crate::record_field::fixed::<32>(written.as_slice());
    assert(read is Some);
    if let Some(value) = read {
        let admitted = crate::checkpoint::coefficient(value, below, above);
        assert(admitted is Some <==> !below && !above);
        assert(admitted matches Some(kept) ==> kept@ == bytes@);
    }
}

fn grouped_coefficient_canonical(field: &[u8]) {
    match crate::record_field::fixed::<32>(field) {
        Some(bytes) => {
            let written = crate::checkpoint::write_coefficient(bytes);
            assert(written@ == field@);
        },
        None => { assert(field@.len() != 32); },
    }
}

/// A list whose loss would leave a duty undone arrives with the entries that its sender counted, or it is refused.
fn a_counted_list_crosses(sent: Vec<u64>, arrived: Vec<u64>) {
    let ghost written = sent@;
    let count = crate::needed::counted(sent.as_slice());
    let read = crate::needed::whole("list", Some(count), arrived);
    assert(read matches Ok(list) ==> list@.len() == written.len());
    assert(arrived@.len() == 0 && written.len() > 0 ==> read is Err);
    assert(arrived@ == written ==> (read matches Ok(list) && list@ == written));
}

/// Who reads the text of a refusal can tell a field that was left out from one that is zero or that names something else.
fn a_refusal_tells_what_was_wrong(one: crate::needed::Lack, other: crate::needed::Lack) {
    let said = crate::needed::words(one);
    let also = crate::needed::words(other);
    assert(said@ == also@ ==> one == other);
}

}
