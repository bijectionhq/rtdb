//! Whether the entries of an index answer a query without its rows, and which entry stands for a vector.
//!
//! The Verus area is `index_answer`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a query needs, and what the entries of an index hold of it.
#[derive(Clone, Copy)]
pub(crate) struct Needs {
    /// Each visible row version has one entry.
    pub one_entry_a_row: bool,
    /// The table has valid time, or its rows expire.
    pub timed: bool,
    /// An entry names its slice of valid time and its expiry.
    pub entries_are_timed: bool,
    /// A write is not in the index yet.
    pub unindexed_writes: bool,
    /// Who may see a row does not show in its entry.
    pub hidden_visibility: bool,
    /// The answer names the units of a row.
    pub units: bool,
    /// A condition reads a column that the entry does not hold as it is.
    pub unheld_condition: bool,
    /// The answer gives rows, and a column of them is not held as it is.
    pub unheld_column: bool,
    /// The answer gives rows with the database that wrote them, which can be another one.
    pub foreign_origin: bool,
}

/// The entry that a SQL row has at the generation in which each row has one, or in a learned one.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Posting {
    /// By the cell of its vector.
    Cell,
    /// Under the rows without a vector.
    Null,
    /// Under the rows whose value the probe has to judge.
    Residual,
    /// None: the entry of the flat generation stands for it.
    Flat,
}

/// The value of a SQL row in the column of a vector index.
#[derive(Clone, Copy)]
pub(crate) enum Operand {
    Null,
    /// No vector that a distance can be taken of.
    Other,
    /// A vector of so many components. `routable` says that they are finite and not all zero.
    Vector { components: usize, routable: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Something that the query asks of a row does not show in the entries.
pub(crate) open spec fn misses(needs: Needs) -> bool {
    ||| needs.timed && !needs.entries_are_timed
    ||| needs.hidden_visibility
    ||| needs.units
    ||| needs.unheld_condition
    ||| needs.unheld_column
    ||| needs.foreign_origin
}

/// The rows and the entries are not one to one, so a count of entries is no count of rows.
pub(crate) open spec fn uneven(needs: Needs) -> bool { !needs.one_entry_a_row || needs.unindexed_writes }

pub(crate) open spec fn fits(operand: Operand, dimensions: usize) -> bool {
    operand matches Operand::Vector { components, routable } && components == dimensions && routable
}

}

/// Whether the entries alone answer the query.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!uneven(needs) && !misses(needs))))]
pub(crate) fn entries_answer(needs: Needs) -> bool {
    needs.one_entry_a_row && !needs.unindexed_writes && (!needs.timed || needs.entries_are_timed)
        && !(needs.hidden_visibility || needs.units || needs.unheld_condition || needs.unheld_column || needs.foreign_origin)
}

/// The entry of a SQL row in a vector index of so many dimensions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Flat <==> (!flat && !fits(operand, dimensions)),
        out is Cell <==> fits(operand, dimensions),
        out is Null <==> (flat && operand is Null),
        out is Residual <==> (flat && !(operand is Null) && !fits(operand, dimensions)),
))]
pub(crate) fn posting(operand: Operand, dimensions: usize, flat: bool) -> Posting {
    match operand {
        Operand::Vector { components, routable } if components == dimensions && routable => Posting::Cell,
        _ if !flat => Posting::Flat,
        Operand::Null => Posting::Null,
        _ => Posting::Residual,
    }
}
