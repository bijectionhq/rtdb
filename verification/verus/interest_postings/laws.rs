use vstd::{prelude::*, std_specs::btree::*};

use crate::{
    interval_step::{Told, Touch},
    interval_tree::Order,
    places::{Stands, naming, takes},
    posting_step::{self, Destinations, Found, Heading, Image, Key, Shape, Table, among, concerned, delist, enlist, meets, plain, premises, reads, reads_alike, stands},
    witness_step::{Depends, Watchers, disturbed, disturbs, unwatch, watch, watched, watching},
};

verus! {

/// An interest that was listed is found by every row that lies at one of its destinations and meets its shape, whatever
/// else was listed and withdrawn meanwhile.
pub(crate) fn a_listed_interest_is_found<K: Key, I: Key, C: Heading, W: Key, O: Order<T> + Heading, T, R: Image<C, W, O, T>>(
    table: Table<K, I, C, W, O, T>, own: (Destinations<K>, Shape<I, C, W, O, T>, u64), later: (Destinations<K>, Shape<I, C, W, O, T>, u64),
    gone: (Destinations<K>, Shape<I, C, W, O, T>, u64), place: K, family: K, row: I, images: Vec<R>,
)
    requires
        premises::<I, C, W, O, T>(), reads_alike::<C, W, O, T, R>(), plain::<K>(), stands(table), own.2 != later.2, own.2 != gone.2,
        reads(own.0, place, family), meets(own.1, own.2, row, images@),
{
    let mut table = table;
    enlist(&mut table, &own.0, &own.1, own.2);
    enlist(&mut table, &later.0, &later.1, later.2);
    delist(&mut table, &gone.0, &gone.1, gone.2);
    assert(posting_step::listed(table, own.0, own.1, own.2));
    let mut found = Found { ids: Vec::new(), sets: Vec::new() };
    concerned(&table, &place, &family, Some((&row, &images)), &mut found);
    assert(posting_step::told(found, own.2));
}

/// Without an image every interest at a destination of the row is found.
pub(crate) fn an_unknown_row_finds_every_interest<K: Key, I: Key, C: Heading, W: Key, O: Order<T> + Heading, T, R: Image<C, W, O, T>>(
    table: Table<K, I, C, W, O, T>, own: (Destinations<K>, Shape<I, C, W, O, T>, u64), place: K, family: K, none: Option<(&I, &Vec<R>)>,
)
    requires premises::<I, C, W, O, T>(), reads_alike::<C, W, O, T, R>(), plain::<K>(), stands(table), reads(own.0, place, family), none is None,
{
    let mut table = table;
    enlist(&mut table, &own.0, &own.1, own.2);
    let mut found = Found { ids: Vec::new(), sets: Vec::new() };
    concerned(&table, &place, &family, none, &mut found);
    assert(posting_step::told(found, own.2));
}

/// A witness that was listed is judged after every touch of a page that disturbs it, whatever else the page touched.
pub(crate) fn a_disturbed_witness_is_found<K: Key>(
    watchers: Watchers<K>, on: Depends<K>, id: u64, gone: Depends<K>, other: u64, first: (Touch, K), second: (Touch, K),
)
    requires
        plain::<K>(), watching(watchers), id != other,
        disturbs(on, first.0, first.1) || disturbs(on, second.0, second.1),
{
    let mut watchers = watchers;
    watch(&mut watchers, &on, id);
    unwatch(&mut watchers, &gone, other);
    assert(watched(watchers, on, id));
    let mut told = Told { all: false, whole: false, routed: false };
    let mut found = Found { ids: Vec::new(), sets: Vec::new() };
    disturbed(&watchers, first.0, &first.1, &mut told, &mut found);
    let ghost before = found;
    disturbed(&watchers, second.0, &second.1, &mut told, &mut found);
    assert(posting_step::told(before, id) ==> posting_step::told(found, id));
    assert(posting_step::told(found, id));
}

/// A row lies at a destination of an interest exactly where its selection takes the place of the row.
pub(crate) fn a_selection_reads_the_places_that_it_takes<K: Ord>(to: Destinations<K>, place: K, family: K, listed: bool, prefix_match: bool)
    requires
        to.every == (to.places@.len() == 0 && to.families@.len() == 0),
        listed == among(to.places@, place), prefix_match == among(to.families@, family),
{
    let by = naming(to.places.len() > 0, to.families.len() > 0, false);
    let everywhere = takes(by, Stands { listed: false, prefix_match: false, member: false });
    let taken = takes(by, Stands { listed, prefix_match, member: false });
    assert(everywhere == to.every);
    assert(taken == reads(to, place, family));
}

}
