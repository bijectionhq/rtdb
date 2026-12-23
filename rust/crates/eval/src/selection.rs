//! Short-circuiting selection nodes (`CASE`, `SimpleCase`, `BETWEEN`, `COALESCE`, `IN`, `AND`, `OR`)
//! operating on active row masks (Pass I §3.3, M12b).
//!
//! When a branch has zero active rows, neither the branch nor any `RunConstSlot` inside it is
//! evaluated.

use rtdb_lang::Volatility;
use rtdb_value::{logical::LogicalType, order::PredicateOrder};

use crate::program::ProgramNode;

/// Active row mask passed through short-circuiting selection nodes.
#[derive(Clone, Debug)]
pub enum RowMask {
    /// All `0..len` rows are active.
    All(usize),
    /// One active row.
    One(usize),
    /// Only the listed sorted row indices are active.
    Indices(Vec<usize>),
}

impl RowMask {
    pub fn len(&self) -> usize {
        match self {
            Self::All(n) => *n,
            Self::One(_) => 1,
            Self::Indices(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> RowMaskIter<'_> {
        match self {
            Self::All(n) => RowMaskIter::Range(0..*n),
            Self::One(row) => RowMaskIter::Range(*row..*row + 1),
            Self::Indices(v) => RowMaskIter::Slice(v.iter()),
        }
    }
}

pub enum RowMaskIter<'a> {
    Range(std::ops::Range<usize>),
    Slice(std::slice::Iter<'a, usize>),
}

impl Iterator for RowMaskIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        match self {
            Self::Range(r) => r.next(),
            Self::Slice(s) => s.next().copied(),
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
