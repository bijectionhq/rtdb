//! A retained definition and the index runs and counting epochs it inherits.

use std::collections::BTreeMap;
use serde::{Deserialize, Serialize};
use rtdb_storage_encoding::coord::Cut as Basis;
use rtdb_value::timestamp::Timestamp;

use crate::branch_table::BranchTable;
use crate::fold_meta_step;
use super::{DefinitionLine, keeps_group_counts};

/// One definition of a table, at the transaction that set it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(from = "DefinedWire", into = "DefinedWire")]
pub(crate) struct Defined {
    pub(crate) basis: Basis,
    /// `None` only for a definition folded before definitions carried their time.
    pub(crate) system_time: Option<Timestamp>,
    pub(crate) definition: BranchTable,
    /// What the evicted definitions before this one contributed to the runs that reach back through them; set only on
    /// the oldest retained definition.
    pub(crate) carried: Carried,
}

/// The start of each run an evicted definition belonged to and its oldest retained successor continues, so that
/// eviction changes no index version and no counting epoch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Carried {
    /// By index name: the basis since which the index has been declared unchanged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) index_since: BTreeMap<String, Basis>,
    /// By grouped constraint: the position of its counting epoch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) count_epochs: BTreeMap<String, u64>,
}

impl Carried {
    fn is_empty(&self) -> bool {
        fold_meta_step::carried_is_empty(self.index_since.is_empty(), self.count_epochs.is_empty())
    }
}

impl Defined {
    /// Where this definition stands on its table's line of definitions.
    pub(crate) fn line(&self) -> DefinitionLine {
        DefinitionLine {
            position: self.basis.position(), set: self.system_time.map(|set| set.0),
            generation: self.definition.generation, dropped: self.definition.dropped,
        }
    }

    /// Whether a read at `basis` has this definition or a later one behind it.
    pub(crate) fn reached_by(&self, basis: Basis) -> bool {
        fold_meta_step::defined_reached_by(
            self.basis.database_id() == basis.database_id(),
            self.line().reached_by(basis.position()),
        )
    }

    fn carry_indexes(&self, current: &BranchTable, carried: &mut Carried) {
        let previous = &self.definition;
        for (name, index) in &current.indexes {
            if fold_meta_step::defined_carry_index(previous.dropped, current.dropped, previous.indexes.get(name) == Some(index)) {
                let since = fold_meta_step::run_start(self.carried.index_since.get(name).copied(), self.basis);
                carried.index_since.insert(name.clone(), since);
            }
        }
    }

    fn carry_count_epochs(&self, current: &BranchTable, carried: &mut Carried) {
        let previous = &self.definition;
        for constraint in current.grouped_constraints.keys() {
            if keeps_group_counts(Some(previous), current, constraint) {
                let epoch = fold_meta_step::run_start(self.carried.count_epochs.get(constraint).copied(), self.basis.position());
                carried.count_epochs.insert(constraint.clone(), epoch);
            }
        }
    }

    /// The runs `next` continues from this definition, which is being evicted.
    pub(crate) fn carry_into(&self, next: &mut Self) {
        let mut carried = Carried::default();
        self.carry_indexes(&next.definition, &mut carried);
        self.carry_count_epochs(&next.definition, &mut carried);
        next.carried = carried;
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum DefinedWire {
    Carrying(Basis, BranchTable, Timestamp, Carried),
    Timed(Basis, BranchTable, Timestamp),
    Untimed(Basis, BranchTable),
}

impl From<DefinedWire> for Defined {
    fn from(wire: DefinedWire) -> Self {
        match wire {
            DefinedWire::Carrying(basis, definition, time, carried) => Self { basis, system_time: Some(time), definition, carried },
            DefinedWire::Timed(basis, definition, time) => Self { basis, system_time: Some(time), definition, carried: Carried::default() },
            DefinedWire::Untimed(basis, definition) => Self { basis, system_time: None, definition, carried: Carried::default() },
        }
    }
}

impl From<Defined> for DefinedWire {
    fn from(defined: Defined) -> Self {
        match (fold_meta_step::defined_wire_kind(defined.system_time.is_some(), defined.carried.is_empty()), defined.system_time) {
            (fold_meta_step::DefinedWireKind::Carrying, Some(time)) => Self::Carrying(defined.basis, defined.definition, time, defined.carried),
            (fold_meta_step::DefinedWireKind::Timed, Some(time)) => Self::Timed(defined.basis, defined.definition, time),
            _ => Self::Untimed(defined.basis, defined.definition),
        }
    }
}
