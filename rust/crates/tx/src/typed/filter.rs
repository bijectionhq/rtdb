//! Predicates: the one `where` language of typed reads, guards and feed selections, and its single evaluator.
//! A [`Predicate`] always names its table and a nonempty set of places, so neither a read nor a guard can be written
//! without the place filter.
//!
//! Evaluation is two-valued: a comparison, membership, prefix or containment test with a `Null` side is false, `IsNull`
//! is the only test that holds on `Null`, and `Not` negates.
//! A guard is judged with exactly this meaning.

use std::{cmp::Ordering, collections::BTreeSet};

use serde::{Deserialize, Serialize};

use super::model::{ColumnType, MAX_FILTER_TERMS, MAX_PLACES, Row, TableDef, TableName, ValidTime, Value, family_of, row_key};

/// A column a predicate or an order names. `_place` is not one: places are selected by [`Predicate::places`] alone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Column {
    Id,
    /// The row version's units, as a list of `Binary` values.
    Units,
    ValidFrom,
    ValidTo,
    Expires,
    Field(String),
}

impl Column {
    /// The value of this column in `row`; an absent value is `Null`.
    pub fn value(&self, row: &Row) -> Value {
        match self {
            Self::Id => Value::Id(row.id.clone()),
            Self::Units => Value::List(row.units.iter().map(|unit| Value::Binary(unit.clone())).collect()),
            Self::ValidFrom => Value::Timestamp(row.valid.from),
            Self::ValidTo => row.valid.to.map_or(Value::Null, Value::Timestamp),
            Self::Expires => row.expires.map_or(Value::Null, Value::Timestamp),
            Self::Field(name) => row.columns.get(name).cloned().unwrap_or(Value::Null),
        }
    }

    fn check<'a>(&self, def: &'a TableDef) -> Result<Option<&'a ColumnType>, String> {
        match self {
            Self::Field(name) => def.column(name).map(|column| Some(&column.ty)).ok_or_else(|| format!("Table {} has no column {name}", def.table)),
            Self::ValidFrom | Self::ValidTo if !def.valid_time => Err(format!("Table {} has no valid time", def.table)),
            Self::Expires if !def.expires => Err(format!("Table {} has no lifetime", def.table)),
            _ => Ok(None),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Compare {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Compare {
    fn holds(self, ordering: Ordering) -> bool {
        match self {
            Self::Eq => ordering.is_eq(),
            Self::Ne => ordering.is_ne(),
            Self::Lt => ordering.is_lt(),
            Self::Le => ordering.is_le(),
            Self::Gt => ordering.is_gt(),
            Self::Ge => ordering.is_ge(),
        }
    }
}

/// One key of an order. `_id` ascending always follows the last key, so every order is total.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OrderKey {
    pub column: Column,
    pub descending: bool,
}

/// A keyset position: the order keys' values of one row, then its `_id`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Keyset(pub Vec<Value>);

impl Keyset {
    pub fn of(order: &[OrderKey], row: &Row) -> Self {
        Self(order.iter().map(|key| key.column.value(row)).chain([Value::Id(row.id.clone())]).collect())
    }

    /// Compares two positions under `order`, by their common prefix and then by length.
    pub fn compare(order: &[OrderKey], left: &Self, right: &Self) -> Ordering {
        for (index, (left, right)) in left.0.iter().zip(&right.0).enumerate() {
            let ordering = left.cmp(right);
            let ordering = if order.get(index).is_some_and(|key| key.descending) { ordering.reverse() } else { ordering };
            if ordering.is_ne() {
                return ordering;
            }
        }
        left.0.len().cmp(&right.0.len())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum KeysetSide {
    /// Strictly after the position, in the order's direction.
    After,
    /// At or before the position, in the order's direction.
    Through,
}

/// A `where` tree over one table's columns.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Filter {
    Compare { column: Column, op: Compare, value: Value },
    In { column: Column, values: Vec<Value> },
    Prefix { column: Column, prefix: Value },
    IsNull(Column),
    Contains { column: Column, value: Value },
    Keyset { order: Vec<OrderKey>, key: Keyset, side: KeysetSide },
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
}

impl Filter {
    /// The row is unexpired at `now`.
    pub fn live_at(now: i64) -> Self {
        Self::Or(vec![
            Self::IsNull(Column::Expires),
            Self::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(now) },
        ])
    }

    pub fn matches(&self, row: &Row) -> bool {
        match self {
            Self::Compare { column, op, value } => {
                let left = column.value(row);
                !left.is_null() && !value.is_null() && op.holds(left.cmp(value))
            }
            Self::In { column, values } => {
                let left = column.value(row);
                !left.is_null() && values.contains(&left)
            }
            Self::Prefix { column, prefix } => match (column.value(row), prefix) {
                (Value::Utf8(text), Value::Utf8(prefix)) => text.starts_with(prefix.as_str()),
                (Value::Binary(bytes), Value::Binary(prefix)) | (Value::Id(bytes), Value::Binary(prefix)) => bytes.starts_with(prefix),
                _ => false,
            },
            Self::IsNull(column) => column.value(row).is_null(),
            Self::Contains { column, value } => {
                !value.is_null() && matches!(column.value(row), Value::List(items) if items.contains(value))
            }
            Self::Keyset { order, key, side } => {
                let ordering = Keyset::compare(order, &Keyset::of(order, row), key);
                match side {
                    KeysetSide::After => ordering.is_gt(),
                    KeysetSide::Through => ordering.is_le(),
                }
            }
            Self::And(terms) => terms.iter().all(|term| term.matches(row)),
            Self::Or(terms) => terms.iter().any(|term| term.matches(row)),
            Self::Not(term) => !term.matches(row),
        }
    }

    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        let mut terms = 0usize;
        self.check_within(def, &mut terms)
    }

    fn check_within(&self, def: &TableDef, terms: &mut usize) -> Result<(), String> {
        *terms += 1;
        if *terms > MAX_FILTER_TERMS {
            return Err(format!("A predicate holds more than {MAX_FILTER_TERMS} terms"));
        }
        match self {
            Self::Compare { column, .. } | Self::Prefix { column, .. } | Self::IsNull(column) | Self::Contains { column, .. } => {
                column.check(def).map(drop)
            }
            Self::In { column, values } => {
                if values.is_empty() || values.len() > MAX_FILTER_TERMS {
                    return Err("A membership test names between one and 1024 values".to_owned());
                }
                column.check(def).map(drop)
            }
            Self::Keyset { order, key, .. } => {
                if key.0.len() != order.len() + 1 {
                    return Err("A keyset position holds one value per order key, then the id".to_owned());
                }
                check_order(order, def)
            }
            Self::And(nested) | Self::Or(nested) => {
                if nested.is_empty() {
                    return Err("A conjunction or disjunction holds at least one term".to_owned());
                }
                nested.iter().try_for_each(|term| term.check_within(def, terms))
            }
            Self::Not(term) => term.check_within(def, terms),
        }
    }

    /// The ids a filter pins its rows to, when its top-level conjunction tests `_id` for equality or membership:
    /// a row outside them never matches, so a judge reads only these rows.
    pub fn pinned_ids(&self) -> Option<BTreeSet<Vec<u8>>> {
        let pinned = |filter: &Filter| match filter {
            Self::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id) } => Some(BTreeSet::from([id.clone()])),
            Self::In { column: Column::Id, values } => values.iter().map(|value| match value {
                Value::Id(id) => Some(id.clone()),
                _ => None,
            }).collect(),
            _ => None,
        };
        match self {
            Self::And(terms) => terms.iter().filter_map(pinned).reduce(|left, right| left.intersection(&right).cloned().collect()),
            other => pinned(other),
        }
    }
}

/// Checks an order: every key names an orderable column once.
pub fn check_order(order: &[OrderKey], def: &TableDef) -> Result<(), String> {
    for (index, key) in order.iter().enumerate() {
        if order[..index].iter().any(|prior| prior.column == key.column) {
            return Err("An order names a column twice".to_owned());
        }
        if key.column == Column::Units || key.column.check(def)?.is_some_and(|ty| !ty.ordered()) {
            return Err("An order names a column the store cannot order".to_owned());
        }
    }
    Ok(())
}

/// Which valid times a predicate selects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ValidSelect {
    All,
    At(i64),
    Overlaps(ValidTime),
}

impl ValidSelect {
    pub fn admits(&self, valid: &ValidTime) -> bool {
        match self {
            Self::All => true,
            Self::At(instant) => valid.contains(*instant),
            Self::Overlaps(interval) => valid.overlaps(interval),
        }
    }
}

/// The rows of one table, at named places, that satisfy an optional filter.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Predicate {
    pub table: TableName,
    /// Explicit places. With `families`, nonempty and at most [`MAX_PLACES`].
    pub places: BTreeSet<Vec<u8>>,
    /// Place families: a family selects every place whose bytes up to the member separator (a zero byte) are it.
    #[serde(default)]
    pub families: BTreeSet<Vec<u8>>,
    pub valid: ValidSelect,
    pub filter: Option<Filter>,
}

impl Predicate {
    pub fn matches(&self, row: &Row) -> bool {
        self.admits_place(&row.place) && self.valid.admits(&row.valid) && self.filter.as_ref().is_none_or(|filter| filter.matches(row))
    }

    /// Whether `place` is one of the predicate's places or a member of one of its families.
    pub fn admits_place(&self, place: &[u8]) -> bool {
        self.places.contains(place) || self.families.contains(family_of(place))
    }

    /// The rows a predicate pins by id, as storage keys: each pinned id at each explicit place. A family names no
    /// closed set of places, so a predicate with one pins no key.
    pub fn pinned_keys(&self) -> Option<BTreeSet<Vec<u8>>> {
        if !self.families.is_empty() { return None; }
        let ids = self.pinned_ids()?;
        Some(self.places.iter().flat_map(|place| ids.iter().map(move |id| row_key(place, id))).collect())
    }

    pub fn and(&self, conjunct: Filter) -> Self {
        let filter = match &self.filter {
            None => conjunct,
            Some(Filter::And(terms)) => Filter::And(terms.iter().cloned().chain([conjunct]).collect()),
            Some(filter) => Filter::And(vec![filter.clone(), conjunct]),
        };
        Self { filter: Some(filter), ..self.clone() }
    }

    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        if def.table != self.table {
            return Err("A predicate is checked against another table".to_owned());
        }
        let selectors = self.places.len() + self.families.len();
        if selectors == 0 || selectors > MAX_PLACES {
            return Err("A predicate names between one and 64 places and families".to_owned());
        }
        if !def.valid_time && self.valid != ValidSelect::All {
            return Err(format!("Table {} has no valid time", def.table));
        }
        self.filter.as_ref().map_or(Ok(()), |filter| filter.check(def))
    }

    /// The ids the predicate pins its rows to, if its filter does.
    pub fn pinned_ids(&self) -> Option<BTreeSet<Vec<u8>>> { self.filter.as_ref().and_then(Filter::pinned_ids) }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn row(id: &[u8], place: &[u8], n: i64) -> Row {
        Row {
            id: id.to_vec(), place: place.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("n".to_owned(), Value::Int64(n))]),
        }
    }

    fn n(op: Compare, value: i64) -> Filter { Filter::Compare { column: Column::Field("n".into()), op, value: Value::Int64(value) } }

    #[test]
    fn a_null_side_never_compares_and_only_is_null_holds_on_null() {
        let mut absent = row(b"a", b"p", 1);
        absent.columns.clear();
        assert!(!n(Compare::Ne, 5).matches(&absent));
        assert!(!Filter::Not(Box::new(Filter::IsNull(Column::Field("n".into())))).matches(&absent));
        assert!(Filter::IsNull(Column::Field("n".into())).matches(&absent));
    }

    #[test]
    fn a_predicate_selects_only_its_places() {
        let predicate = Predicate {
            table: TableName::new("app", "t").unwrap(), places: BTreeSet::from([b"p".to_vec()]), valid: ValidSelect::All,
            filter: Some(n(Compare::Ge, 2)),
        };
        assert!(predicate.matches(&row(b"a", b"p", 2)));
        assert!(!predicate.matches(&row(b"a", b"q", 2)), "another place");
        assert!(!predicate.matches(&row(b"a", b"p", 1)));
    }

    #[test]
    fn a_keyset_bound_splits_an_order_at_its_position() {
        let order = vec![OrderKey { column: Column::Field("n".into()), descending: true }];
        let at = Keyset::of(&order, &row(b"m", b"p", 5));
        let after = Filter::Keyset { order: order.clone(), key: at.clone(), side: KeysetSide::After };
        assert!(after.matches(&row(b"a", b"p", 4)), "a lower n follows in descending order");
        assert!(after.matches(&row(b"z", b"p", 5)), "the id breaks the tie");
        assert!(!after.matches(&row(b"m", b"p", 5)), "the position itself");
        let through = Filter::Keyset { order, key: at, side: KeysetSide::Through };
        assert!(through.matches(&row(b"m", b"p", 5)));
    }

    #[test]
    fn an_id_conjunct_pins_the_rows_a_judge_reads() {
        let id = |bytes: &[u8]| Value::Id(bytes.to_vec());
        let filter = Filter::And(vec![
            Filter::In { column: Column::Id, values: vec![id(b"a"), id(b"b")] },
            Filter::Compare { column: Column::Id, op: Compare::Eq, value: id(b"b") },
        ]);
        assert_eq!(filter.pinned_ids(), Some(BTreeSet::from([b"b".to_vec()])));
        assert_eq!(Filter::Or(vec![n(Compare::Eq, 1)]).pinned_ids(), None);
    }
}
