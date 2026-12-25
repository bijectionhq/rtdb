//! One statement means the same tables for each of its argument rows, and two statements are not made one where that differs.

use crate::join_step::joins;
use crate::names_once::{reaches, stays_missing};
use vstd::prelude::*;

verus! {

/// NAMES-ONCE-1. A name that reached nothing before the first row reaches nothing for a later row, whatever the first one made.
fn a_later_row_reaches_no_table_that_an_earlier_one_made<T>(made: Option<T>) -> (out: Option<T>)
    ensures out is None,
{
    reaches(stays_missing(false, false), made)
}

/// NAMES-ONCE-2. An execution whose statement reads stored rows stays a statement of its own.
fn a_reading_execution_stays_its_own(next: Option<bool>) -> (out: bool)
    ensures !out,
{
    joins(Some(true), next)
}

}
