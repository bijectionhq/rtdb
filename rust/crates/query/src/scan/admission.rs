use std::{borrow::Cow, collections::BTreeSet};

use rtdb_expr::{ArrowParameterCell, ParameterLookup, Parameters};
use rtdb_plan::{Expr, Relation, RelationNode, Scan};
use rtdb_temporal::basis::Admission;
use rtdb_types::{Anomaly, Iid, Result, Value};

use crate::QueryContext;

pub(crate) fn require_query(
    relation: &Relation,
    context: &QueryContext,
    parameters: Parameters<'_>,
) -> Result<()> {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
        context.check_cancelled()?;
        match relation.node() {
            RelationNode::Scan(scan) => require_scan(scan, context, parameters),
            RelationNode::Apply {
                input,
                dependent,
                arguments,
                ..
            }
            | RelationNode::Mark {
                input,
                dependent,
                arguments,
                ..
            } if !arguments.is_empty() => {
                require_query(input, context, parameters)?;
                let masked = CorrelatedInputs {
                    parameters,
                    arguments,
                };
                require_query(dependent, context, Parameters::Lookup(&masked))
            }
            _ => relation
                .children()
                .into_iter()
                .try_for_each(|child| require_query(child, context, parameters)),
        }
    })
}

struct CorrelatedInputs<'a> {
    parameters: Parameters<'a>,
    arguments: &'a [(usize, Expr)],
}

impl CorrelatedInputs<'_> {
    fn is_bound(&self, index: usize) -> bool {
        self.arguments
            .iter()
            .any(|(argument, _)| *argument == index)
    }
}

impl ParameterLookup for CorrelatedInputs<'_> {
    fn width(&self) -> usize {
        self.parameters.width()
    }

    fn value(&self, index: usize) -> Result<Option<&Value>> {
        if self.is_bound(index) {
            return Ok(None);
        }
        self.parameters.get(index)
    }

    fn known_value(&self, index: usize) -> Option<&Value> {
        (!self.is_bound(index))
            .then(|| self.parameters.known(index))
            .flatten()
    }

    fn arrow_cell(&self, index: usize) -> Option<ArrowParameterCell<'_>> {
        (!self.is_bound(index))
            .then(|| self.parameters.arrow_cell(index))
            .flatten()
    }
}

pub(crate) fn require_scan(
    scan: &Scan,
    context: &QueryContext,
    parameters: Parameters<'_>,
) -> Result<()> {
    if !context.catalog.permits_table(&scan.table.name) {
        return Ok(());
    }
    let Some(read) = context.catalog.read_admission(&scan.table.name.database)? else {
        return Ok(());
    };
    let table = &scan.table.name.table;
    let mut erasures = read
        .for_table(table)
        .filter(|erase| read.basis().admit(erase.time, true, false) == Admission::Refuse)
        .peekable();
    if erasures.peek().is_none() {
        return Ok(());
    }
    let iids: Option<Cow<'_, BTreeSet<Iid>>> = scan
        .iids
        .as_ref()
        .map(Cow::Borrowed)
        .or_else(|| super::id_selection(scan, parameters).map(Cow::Owned));
    let interval = if read.uses_uuid_iids(table) {
        let Ok(interval) = super::id_interval(scan, parameters) else {
            return Ok(());
        };
        interval
    } else {
        None
    };
    let erased = erasures.any(|erase| {
        iids.as_ref().is_none_or(|iids| iids.contains(&erase.iid))
            && interval.is_none_or(|(lo, hi)| lo <= erase.iid && erase.iid <= hi)
    });
    if erased {
        return Err(Anomaly::incorrect(
            "rtdb/erased-under-view",
            "An erasure after the cut touches this read",
        ));
    }
    Ok(())
}
