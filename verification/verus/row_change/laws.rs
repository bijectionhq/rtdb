// What the page of a feed tells of a row, whatever its caller reads. `project_row_touches` calls the functions named here.
use crate::row_change::{Ended, LedgerErase, RowErases, RowVersion, Told, is_taken, names_erased};
use vstd::prelude::*;

verus! {

/// A version whose image is erased shows no image, no admission and no transition, to any reader.
fn an_erased_image_is_never_shown(version: RowVersion, ended: Ended, visible: bool, marker: bool, whole: bool)
    requires is_taken(version),
{
    let out = version.telling(ended, visible, marker, whole);
    assert(!(out.told is Put) && !out.admitted && !out.can_transit && out.origin is Unstated);
}

/// `RowCommit::replaced_hidden` masks an image for a reader of every row alone. A reader of some rows then hears of an erasure only
/// by a removal that ended an image that he read.
fn a_reader_of_some_rows_hears_of_an_erasure_by_what_he_read(version: RowVersion, readable: bool, visible: bool, marker: bool, whole: bool)
    requires !version.commit.discloses,
{
    let out = version.telling(Ended { readable, masked: false }, visible, marker, whole);
    assert(names_erased(out.told) ==> readable && version.stored is Delete && version.hidden);
}

/// A reader of an image is told of the removal that ended it, unless an erase of the whole row covers the removal. That erase then
/// tells him.
fn a_removal_is_told_to_each_reader_of_what_it_ended(version: RowVersion, masked: bool, visible: bool, marker: bool, whole: bool)
    requires version.stored is Delete, !version.hidden || version.alone,
{
    let out = version.telling(Ended { readable: true, masked }, visible, marker, whole);
    assert(out.visible && (out.told is Delete || out.told is ErasedRemoval));
}

/// The images that a version ended go with it, or the version names the row as erased and shows none.
fn a_told_erasure_shows_no_image(version: RowVersion, ended: Ended, visible: bool, marker: bool, whole: bool) {
    let out = version.telling(ended, visible, marker, whole);
    assert(names_erased(out.told) ==> !out.shows_ended);
    assert(out.visible && names_erased(out.told) && !whole ==> out.ends_row);
}

/// Where the page does not read the images that a version ended, they would have changed nothing.
fn what_is_not_asked_changes_nothing(version: RowVersion, ended: Ended, visible: bool, marker: bool, whole: bool) {
    let asks = version.asks_ended();
    let out = version.telling(ended, visible, marker, whole);
    let unread = version.telling(Ended { readable: false, masked: false }, visible, marker, whole);
    assert(!asks ==> out == unread && !out.shows_ended);
}

/// The page tells of each erase of a row: by the ledger, by the erase that the history holds, or by both where images follow.
fn no_erase_is_left_out(erase: LedgerErase, visible: bool) {
    let told = erase.is_told();
    let again = erase.puts_again(visible);
    assert(told || erase.stored);
    assert(told && erase.stored ==> (again <==> visible));
    assert(again ==> told);
}

/// The newest erase stays the newest, whatever order the erases are read in.
fn an_order_of_erases_changes_nothing(erases: RowErases, a: u64, b: u64, through: u64) {
    let one = erases.with(a, through).with(b, through);
    let other = erases.with(b, through).with(a, through);
    assert(one.newest == other.newest);
    assert(one.reached == other.reached);
}

}
