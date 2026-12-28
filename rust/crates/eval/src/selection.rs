//! Short-circuiting selection nodes (`CASE`, `SimpleCase`, `BETWEEN`, `COALESCE`, `IN`, `AND`, `OR`)
//! operating on active row masks (Pass I §3.3, M12b).
//!
//! When a branch has zero active rows, neither the branch nor any `RunConstSlot` inside it is
//! evaluated.

use rtdb_lang::Volatility;
use rtdb_storage_encoding::{logical::LogicalType, order::PredicateOrder};

use crate::{program::ProgramNode, row_mask::RowMask};
use selection_step as step;

#[path = "selection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;

impl RowMask {
    pub fn iter(&self) -> RowMaskIter<'_> {
        match self {
            Self::All(n) => RowMaskIter::Span(step::whole_span(*n)),
            Self::One(row) => RowMaskIter::Span(step::single_span(*row)),
            Self::Indices(rows) => RowMaskIter::Listed { rows, at: 0 },
        }
    }
}

/// A walk over the active rows of a mask in order.
pub enum RowMaskIter<'a> {
    /// The rows from the first up to the second.
    Span((usize, usize)),
    Listed { rows: &'a [usize], at: usize },
}

impl Iterator for RowMaskIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        match self {
            Self::Span((at, end)) => {
                let row = step::span_row(*at, *end);
                *at = step::span_after(*at, *end);
                row
            }
            Self::Listed { rows, at } => {
                let row = step::listed_row(rows, *at);
                *at = step::span_after(*at, rows.len());
                row
            }
        }
    }
}

/// Conditional selection node lowered into [`crate::program::LoweredNode::Selection`].
#[derive(Clone, Debug)]
pub enum SelectionNode {
    Case {
        volatility: Volatility,
        branches: Vec<(ProgramNode, ProgramNode)>,
        otherwise: Box<ProgramNode>,
        data_type: LogicalType,
    },
    SimpleCase {
        operand: Box<ProgramNode>,
        branches: Vec<(ProgramNode, ProgramNode)>,
        otherwise: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Between {
        operand: Box<ProgramNode>,
        low: Box<ProgramNode>,
        high: Box<ProgramNode>,
        symmetric: bool,
        order: PredicateOrder,
        data_type: LogicalType,
    },
    Coalesce {
        items: Vec<ProgramNode>,
        data_type: LogicalType,
    },
    In {
        input: Box<ProgramNode>,
        values: Vec<ProgramNode>,
        negated: bool,
        data_type: LogicalType,
    },
    And {
        left: Box<ProgramNode>,
        right: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Or {
        left: Box<ProgramNode>,
        right: Box<ProgramNode>,
        data_type: LogicalType,
    },
}

impl SelectionNode {
    pub fn data_type(&self) -> &LogicalType {
        match self {
            Self::Case { data_type, .. }
            | Self::SimpleCase { data_type, .. }
            | Self::Between { data_type, .. }
            | Self::Coalesce { data_type, .. }
            | Self::In { data_type, .. }
            | Self::And { data_type, .. }
            | Self::Or { data_type, .. } => data_type,
        }
    }
}
