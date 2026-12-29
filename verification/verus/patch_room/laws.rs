// Why an erase can always rewrite a page in its place: whatever rows it takes, no buffer of the page gets longer.
//
// A page is taken here as its columns, and each child of a list, a struct, a union or a run-end column counts as one more
// column. What an erase does to a column at any depth is one of three things, and it does it to any set of its entries.

use crate::patch_room::marked;
use vstd::prelude::*;

verus! {

/// What one entry puts into its column: a row, an item of a list, a value of a leg, or a run.
pub struct Entry { pub bytes: nat, pub null: bool }

/// What an erase does to the entries that it hits.
pub enum Fate {
    /// The entry goes. This holds for the values of a put at every depth, and for a run once all of its rows go. A run stays
    /// whole or goes, and two runs never become more than two.
    Leaves,
    /// The entry becomes a null. This holds for the evidence of an event.
    Empties,
    /// The entry stays without its bytes, as an entity key does, or with as many, as a time does.
    Blanks,
}

pub enum Offsets { Absent, Short, Long }

/// The buffers of one column, each of which is uncompressed in a page of events.
pub struct Column {
    pub entries: Seq<Entry>,
    pub fate: Fate,
    pub offsets: Offsets,
    /// Its values are bits, and an entry has no bytes of its own.
    pub bits: bool,
}

#[verifier::opaque]
pub open spec fn bytes_of(entries: Seq<Entry>) -> int
    decreases entries.len(),
{
    if entries.len() == 0 { 0 } else { bytes_of(entries.drop_last()) + entries.last().bytes }
}

#[verifier::opaque]
pub open spec fn nulls_of(entries: Seq<Entry>) -> int
    decreases entries.len(),
{
    if entries.len() == 0 { 0 } else { nulls_of(entries.drop_last()) + (if entries.last().null { 1int } else { 0 }) }
}

/// The entries of a column after an erase that hits those that `hit` marks.
#[verifier::opaque]
pub open spec fn left(entries: Seq<Entry>, fate: Fate, hit: Seq<bool>) -> Seq<Entry>
    decreases entries.len(),
{
    if entries.len() == 0 {
        Seq::empty()
    } else {
        let front = left(entries.drop_last(), fate, hit);
        let last = entries.last();
        if !hit[entries.len() - 1] {
            front.push(last)
        } else {
            match fate {
                Fate::Leaves => front,
                Fate::Empties => front.push(Entry { bytes: 0, null: true }),
                Fate::Blanks => front.push(Entry { bytes: 0, null: last.null }),
            }
        }
    }
}

pub proof fn an_erase_adds_nothing(entries: Seq<Entry>, fate: Fate, hit: Seq<bool>)
    ensures
        left(entries, fate, hit).len() <= entries.len(),
        0 <= bytes_of(left(entries, fate, hit)) <= bytes_of(entries),
        !(fate is Empties) ==> nulls_of(left(entries, fate, hit)) <= nulls_of(entries),
    decreases entries.len(),
{
    reveal_with_fuel(left, 1);
    reveal_with_fuel(bytes_of, 1);
    reveal_with_fuel(nulls_of, 1);
    if entries.len() > 0 {
        an_erase_adds_nothing(entries.drop_last(), fate, hit);
        let front = left(entries.drop_last(), fate, hit);
        assert forall|entry: Entry| (#[trigger] front.push(entry)).drop_last() == front && front.push(entry).last() == entry by {
            assert(front.push(entry).drop_last() =~= front);
        }
    }
}

/// The room of a buffer in a body, whose buffers begin at multiples of eight.
pub open spec fn padded(length: int) -> int { (length + 7) / 8 * 8 }

pub open spec fn bitmap(rows: int) -> int { (rows + 7) / 8 }

/// The bytes of a column in the body of a page.
pub open spec fn room(column: Column) -> int {
    let rows = column.entries.len() as int;
    let marks = if marked(nulls_of(column.entries), column.fate is Empties) { padded(bitmap(rows)) } else { 0 };
    let offsets = match column.offsets {
        Offsets::Absent => 0,
        Offsets::Short => padded(4 * (rows + 1)),
        Offsets::Long => padded(8 * (rows + 1)),
    };
    let values = if column.bits { padded(bitmap(rows)) } else { padded(bytes_of(column.entries)) };
    marks + offsets + values
}

pub open spec fn erased(column: Column, hit: Seq<bool>) -> Column {
    Column { entries: left(column.entries, column.fate, hit), ..column }
}

proof fn a_shorter_buffer_takes_no_more_room(less: int, more: int)
    requires 0 <= less <= more,
    ensures 0 <= padded(less) <= padded(more), 0 <= bitmap(less) <= bitmap(more),
{
}

pub proof fn a_column_takes_no_more_room(column: Column, hit: Seq<bool>)
    ensures room(erased(column, hit)) <= room(column),
{
    an_erase_adds_nothing(column.entries, column.fate, hit);
    let (after, before) = (erased(column, hit).entries, column.entries);
    let (fewer, rows) = (after.len() as int, before.len() as int);
    a_shorter_buffer_takes_no_more_room(fewer, rows);
    a_shorter_buffer_takes_no_more_room(bitmap(fewer), bitmap(rows));
    a_shorter_buffer_takes_no_more_room(4 * (fewer + 1), 4 * (rows + 1));
    a_shorter_buffer_takes_no_more_room(8 * (fewer + 1), 8 * (rows + 1));
    a_shorter_buffer_takes_no_more_room(bytes_of(after), bytes_of(before));
}

/// The body of a page.
#[verifier::opaque]
pub open spec fn body(columns: Seq<Column>) -> int
    decreases columns.len(),
{
    if columns.len() == 0 { 0 } else { body(columns.drop_last()) + room(columns.last()) }
}

pub open spec fn patched(columns: Seq<Column>, hits: Seq<Seq<bool>>) -> Seq<Column> {
    Seq::new(columns.len(), |at: int| erased(columns[at], hits[at]))
}

/// PATCH-ROOM-1: for every page and every set of entries that an erase hits in each of its columns, the page without them fits
/// the page as it was.
pub proof fn a_patched_page_is_never_longer(columns: Seq<Column>, hits: Seq<Seq<bool>>)
    ensures body(patched(columns, hits)) <= body(columns),
    decreases columns.len(),
{
    reveal_with_fuel(body, 1);
    if columns.len() > 0 {
        let last = columns.len() - 1;
        a_patched_page_is_never_longer(columns.drop_last(), hits);
        assert(patched(columns, hits).drop_last() =~= patched(columns.drop_last(), hits));
        assert(patched(columns, hits).last() == erased(columns.last(), hits[last]));
        a_column_takes_no_more_room(columns.last(), hits[last]);
    }
}

}
