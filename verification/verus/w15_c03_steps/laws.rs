//! Composition laws for the decisions used by the production callers.

use crate::{deployment_step as deployment, expressions_step as expressions, iam_step as iam, logging_step as logging, staged_step as staged};
use crate::grant_types::{Principal, Write};
use vstd::prelude::*;

verus! {

/// Rows that hold from the commit on are puts, and a table that may also delete takes each of them.
proof fn a_data_table_takes_what_an_index_takes(act: staged::Act)
    ensures staged::moves(act, false) ==> staged::moves(act, true),
{
}

/// The order of the tables does not change what a write says that it keeps.
proof fn kept_bytes_ignore_the_order(total: int, one: int, other: int, most: int)
    requires 0 <= total, 0 <= one, 0 <= other, 0 <= most,
    ensures
        staged::capped(staged::capped(total + one, most) + other, most)
            == staged::capped(staged::capped(total + other, most) + one, most),
{
}

/// A role that only creates never deletes, and one whose put has no condition may also delete.
proof fn an_untagged_put_belongs_to_one_that_deletes(form: Write)
    ensures
        iam::tag_of(form) == Some(iam::PutTag::Absent) ==> !iam::deletes(form),
        iam::tag_of(form) is None <==> iam::deletes(form),
{
}

/// Only a node writes the sidecars beside log heads.
proof fn only_a_node_writes_heads(principal: Principal)
    ensures
        iam::right(principal) is Write <==> principal is Node,
        iam::right(principal) is Read <==> principal is Follower,
{
}

/// The bits of a column of validity hold every row, with less than a byte to spare.
proof fn validity_covers_every_row(rows: usize)
    ensures rows <= expressions::blocks(rows) * 8 < rows + 8,
{
}

/// An incident is written whatever the levels say.
proof fn an_incident_is_always_written(event: bool, target: bool, error: bool, admitted: bool)
    ensures logging::incident(event, target, error) ==> logging::written(logging::incident(event, target, error), event, admitted),
{
}

/// The level of a logger holds for all that stands below the loggers below it.
proof fn a_level_reaches_through_the_hierarchy(top: Seq<u8>, middle: Seq<u8>, logger: Seq<u8>)
    requires logging::above(top, middle), logging::above(middle, logger),
    ensures logging::above(top, logger),
{
    assert forall|i: int| 0 <= i < top.len() implies #[trigger] top[i] == logger[i] by {
        assert(top[i] == middle[i]);
        assert(middle[i] == logger[i]);
    }
    if top.len() < middle.len() {
        assert(middle[top.len() as int] == logger[top.len() as int]);
    }
}

proof fn a_line_has_one_form(value: Seq<u8>)
    ensures !(logging::spells_text(value) && logging::spells_json(value)),
{
}

/// Each provider admits the letters of the one before it.
proof fn the_alphabets_grow(byte: u8)
    ensures
        deployment::has(deployment::Alphabet::Account, byte) ==> deployment::has(deployment::Alphabet::Bucket, byte),
        deployment::has(deployment::Alphabet::Bucket, byte) ==> deployment::has(deployment::Alphabet::Table, byte),
        deployment::has(deployment::Alphabet::Table, byte) ==> deployment::has(deployment::Alphabet::Namespace, byte),
{
}

/// The name of an Azure account would name a container as well.
proof fn an_account_names_a_container(name: Seq<u8>)
    requires deployment::spelled(deployment::Alphabet::Account, name, 3, 24),
    ensures deployment::spelled(deployment::Alphabet::Bucket, name, 1, usize::MAX),
{
    assert forall|i: int| 0 <= i < name.len() implies deployment::has(deployment::Alphabet::Bucket, #[trigger] name[i]) by {
        assert(deployment::has(deployment::Alphabet::Account, name[i]));
    }
}

/// A part of a logger's name is spelled as a bucket is.
proof fn a_component_is_spelled_as_a_bucket(byte: u8)
    ensures logging::letter(byte) ==> deployment::has(deployment::Alphabet::Bucket, byte),
{
}

}
