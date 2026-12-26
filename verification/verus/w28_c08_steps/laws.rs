//! What the steps give together, in the order that their callers take them.

use crate::{kind_step, staging_step};
use crate::kind_step::Kind;
use crate::staging_step::Use;
use vstd::prelude::*;

verus! {

/// A metric that only rises starts with the process, so a reader can tell a restart from a fall.
proof fn a_rising_metric_starts_with_the_process(kind: Kind)
    requires kind_step::rises(kind),
    ensures kind_step::spans(kind),
{
}

/// Every row of a counter or of a timer has one unit, so two of one name never conflict.
proof fn a_fixed_unit_does_not_depend_on_the_row(kind: Kind, one: Option<bool>, other: Option<bool>)
    requires kind is Counter || kind is Timer,
    ensures kind_step::unit(kind, one) == kind_step::unit(kind, other),
{
}

/// A unit that a kind takes from its row is sent as it was stated.
proof fn an_open_unit_is_the_stated_one(kind: Kind, one: Option<bool>, other: Option<bool>)
    requires !(kind is Counter), !(kind is Timer), kind_step::unit(kind, one) == kind_step::unit(kind, other),
    ensures one == other,
{
}

/// Only a use that writes makes or empties a file, which `OpenOptions` would otherwise refuse as invalid.
proof fn a_file_is_made_or_emptied_only_to_be_written(wanted: Use)
    requires staging_step::alone(wanted) || staging_step::made(wanted) || staging_step::emptied(wanted),
    ensures staging_step::written(wanted),
{
}

/// A file that has to be new is never one whose content goes.
proof fn a_new_file_empties_none(wanted: Use)
    requires staging_step::alone(wanted),
    ensures !staging_step::made(wanted), !staging_step::emptied(wanted),
{
}

/// Each use opens the file to read it or to write it.
proof fn no_use_opens_for_nothing(wanted: Use)
    ensures staging_step::read(wanted) || staging_step::written(wanted),
{
}

}
