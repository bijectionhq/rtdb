//! The operands and the positions that an admission refuses.

use std::{borrow::Cow, fmt};

use super::{Column, Compare, Filter, Keyset, OrderKey, Predicate, kind::{self, Fault, Kind}, meaning};
use crate::model::{ColumnType, EXPIRES, ID, MAX_KEY_BYTES, TableDef, UNITS, VALID_FROM, VALID_TO, Value};

/// A test whose operand is of a kind that its column does not compare with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MistypedOperand {
    column: Column,
    fault: Fault,
}

impl fmt::Display for MistypedOperand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let column = self.column.name();
        match self.fault {
            Fault::Operand { wants, given } => write!(f, "The operand for column {column} must be {wants:?}, and it is {given:?}"),
            Fault::Item { wants, given } => write!(f, "The operand for an item of column {column} must be {wants:?}, and it is {given:?}"),
            Fault::NoList(kind) => write!(f, "Column {column} is {kind:?}, and a containment test needs a list"),
            Fault::NoPrefix(kind) => write!(f, "Column {column} is {kind:?}, and a prefix test needs text, bytes or an id"),
            Fault::NoOrder(kind) => write!(f, "Column {column} is {kind:?}, and a range test needs a column with an order"),
        }
    }
}

impl Column {
    fn name(&self) -> &str {
        match self {
            Self::Id => ID,
            Self::Units => UNITS,
            Self::ValidFrom => VALID_FROM,
            Self::ValidTo => VALID_TO,
            Self::Expires => EXPIRES,
            Self::Field(name) => name,
        }
    }

    /// The type of the values that the column shows, if its table has it.
    fn shown<'a>(&self, def: &'a TableDef) -> Option<Cow<'a, ColumnType>> {
        Some(match self {
            Self::Id => Cow::Owned(ColumnType::Id),
            Self::Units => Cow::Owned(ColumnType::List(Box::new(ColumnType::Binary))),
            Self::ValidFrom | Self::ValidTo | Self::Expires => Cow::Owned(ColumnType::Timestamp),
            Self::Field(name) => Cow::Borrowed(def.readable_type(name)?),
        })
    }
}

impl Kind {
    fn of_type(ty: &ColumnType) -> Self {
        match ty {
            ColumnType::Bool => Self::Bool,
            ColumnType::Int64 => Self::Int64,
            ColumnType::Float64 => Self::Float64,
            ColumnType::Utf8 => Self::Utf8,
            ColumnType::Binary => Self::Binary,
            ColumnType::Timestamp => Self::Timestamp,
            ColumnType::Id => Self::Id,
            ColumnType::Vector { .. } => Self::Vector,
            ColumnType::Point => Self::Point,
            ColumnType::List(_) => Self::List,
            ColumnType::Struct(_) => Self::Struct,
            ColumnType::Decimal { .. } => Self::Decimal,
            ColumnType::Geometry => Self::Geometry,
        }
    }

    /// The kind of `value`; a null has none.
    fn of_value(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Null => return None,
            Value::Bool(_) => Self::Bool,
            Value::Int64(_) => Self::Int64,
            Value::Float64(_) => Self::Float64,
            Value::Utf8(_) => Self::Utf8,
            Value::Binary(_) => Self::Binary,
            Value::Timestamp(_) => Self::Timestamp,
            Value::Id(_) => Self::Id,
            Value::Vector(_) => Self::Vector,
            Value::Point { .. } => Self::Point,
            Value::List(_) => Self::List,
            Value::Struct(_) => Self::Struct,
            Value::Decimal { .. } => Self::Decimal,
            Value::Geometry(_) => Self::Geometry,
        })
    }
}

fn operand(ty: &ColumnType, value: &Value) -> Option<Fault> {
    kind::compared(Kind::of_type(ty), Kind::of_value(value)).or_else(|| items(ty, value))
}

fn items(ty: &ColumnType, value: &Value) -> Option<Fault> {
    let (ColumnType::List(item), Value::List(values)) = (ty, value) else { return None };
    values.iter().find_map(|value| kind::listed(Kind::of_type(item), Kind::of_value(value)).or_else(|| items(item, value)))
}

fn contained(ty: &ColumnType, value: &Value) -> Option<Fault> {
    let ColumnType::List(item) = ty else { return Some(Fault::NoList(Kind::of_type(ty))) };
    kind::contained(Kind::of_type(item), Kind::of_value(value)).or_else(|| items(item, value))
}

impl Keyset {
    /// The first order value, or the id after them, of a kind that its column does not compare with. A null is of every
    /// kind, as an absent value has a place in every order.
    pub(crate) fn mistyped(&self, order: &[OrderKey], def: &TableDef) -> Option<MistypedOperand> {
        order.iter().map(|key| &key.column).chain([&Column::Id]).zip(&self.0).find_map(|(column, value)| {
            operand(column.shown(def)?.as_ref(), value).map(|fault| MistypedOperand { column: column.clone(), fault })
        })
    }
}

impl Filter {
    /// The first test whose operand is of a kind that its column does not compare with. A null operand is of every kind,
    /// as its test is unknown for each row.
    pub(crate) fn mistyped_operand(&self, def: &TableDef) -> Option<MistypedOperand> {
        let (column, fault) = match self {
            Self::Compare { column, op: Compare::Eq | Compare::Ne, value } =>
                (column, operand(column.shown(def)?.as_ref(), value)),
            Self::Compare { column, op: Compare::Lt | Compare::Le | Compare::Gt | Compare::Ge, value } =>
                (column, kind::ranged(Kind::of_type(column.shown(def)?.as_ref()), Kind::of_value(value))),
            Self::In { column, values } => {
                let ty = column.shown(def)?;
                (column, values.iter().find_map(|value| operand(&ty, value)))
            }
            Self::Contains { column, value } => (column, contained(column.shown(def)?.as_ref(), value)),
            Self::And(terms) | Self::Or(terms) => return terms.iter().find_map(|term| term.mistyped_operand(def)),
            Self::Not(term) => return term.mistyped_operand(def),
            Self::Keyset { order, key, .. } => return key.mistyped(order, def),
            Self::Prefix { column, prefix } => (column, kind::begun(Kind::of_type(column.shown(def)?.as_ref()), Kind::of_value(prefix))),
            Self::IsNull(_) | Self::PlaceSet { .. } | Self::PlaceSetUnion { .. } => return None,
        };
        fault.map(|fault| MistypedOperand { column: column.clone(), fault })
    }
}

/// The id or unit column of a conjunct whose every operand is empty or longer than a key, which no row holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnheldKey(Column);

impl fmt::Display for UnheldKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "No row has the key that the test over column {} names, as it is empty or longer than {MAX_KEY_BYTES} bytes", self.0.name())
    }
}

impl Filter {
    /// The first top-level conjunct that names no key a row can have. A null operand and bounds that no value meets are not
    /// asked about: a program computes both, and nothing then matches as it means.
    fn unheld_key(&self) -> Option<UnheldKey> {
        let unheld = |key: &[u8]| !(1..=MAX_KEY_BYTES).contains(&key.len());
        let (column, unheld) = match self {
            Self::And(terms) => return terms.iter().find_map(Self::unheld_key),
            Self::Compare { column: Column::Id, .. } | Self::In { column: Column::Id, .. } =>
                (Column::Id, meaning::named_ids(self).is_some_and(|ids| ids.iter().all(|id| unheld(id)))),
            Self::Prefix { column: Column::Id, prefix: Value::Binary(prefix) } => (Column::Id, prefix.len() > MAX_KEY_BYTES),
            Self::Contains { column: Column::Units, value: Value::Binary(unit) } => (Column::Units, unheld(unit)),
            _ => return None,
        };
        unheld.then_some(UnheldKey(column))
    }
}

impl Predicate {
    /// [`Filter::unheld_key`] of the test over a row.
    pub(crate) fn unheld_key(&self) -> Option<UnheldKey> { self.row_filter().and_then(Filter::unheld_key) }

    /// [`Filter::mistyped_operand`] of the test over a row, which is the residual of a place set.
    pub(crate) fn mistyped_operand(&self, def: &TableDef) -> Option<MistypedOperand> {
        self.row_filter().and_then(|filter| filter.mistyped_operand(def))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::KeysetSide, model::{ColumnDef, F64, TableName}};

    fn def() -> TableDef {
        let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("app", "kinds").unwrap(),
            columns: vec![
                column("n", ColumnType::Int64), column("name", ColumnType::Utf8), column("f", ColumnType::Float64), column("d", ColumnType::Decimal { precision: 9, scale: 2 }),
                column("tags", ColumnType::List(Box::new(ColumnType::Utf8))), column("counts", ColumnType::List(Box::new(ColumnType::Int64))),
            ],
            indexes: vec![], valid_mode: true.into(), expires: true, place_by: None, domain: None,
        }
    }

    fn field(name: &str) -> Column { Column::Field(name.into()) }

    fn message(filter: &Filter) -> Option<String> {
        let told = filter.mistyped_operand(&def()).map(|operand| operand.to_string());
        assert_eq!(filter.check(&def()).err(), told, "the check tells what the operand is");
        told
    }

    #[test]
    fn a_test_over_two_kinds_is_refused_by_column_and_kinds() {
        use Compare::{Eq, Ge, Gt, Le, Lt, Ne};
        let half = || Value::Float64(F64(0.5));
        for op in [Eq, Ne, Lt, Le, Gt, Ge] {
            let test = |column, value| message(&Filter::Compare { column, op, value });
            assert_eq!(test(field("n"), half()).unwrap(), "The operand for column n must be Int64, and it is Float64");
            assert_eq!(test(field("f"), Value::Int64(1)).unwrap(), "The operand for column f must be Float64, and it is Int64");
            assert_eq!(test(Column::Id, Value::Binary(vec![1])).unwrap(), "The operand for column _id must be Id, and it is Binary");
            assert_eq!(test(Column::ValidTo, Value::Int64(1)).unwrap(), "The operand for column _valid_to must be Timestamp, and it is Int64");
            for (column, value) in [
                (field("n"), Value::Decimal { scale: 1, unscaled: 5 }), (field("d"), Value::Int64(1)), (field("n"), Value::Null),
                (Column::Id, Value::Id(vec![1])), (Column::Expires, Value::Timestamp(1)),
            ] {
                assert_eq!(test(column, value), None);
            }
        }
        let member = |values| Filter::In { column: field("n"), values };
        assert!(message(&member(vec![Value::Int64(1), Value::Null, half()])).is_some());
        assert_eq!(message(&member(vec![Value::Int64(1), Value::Null, Value::Decimal { scale: 0, unscaled: 2 }])), None);
        assert!(message(&Filter::Not(Box::new(Filter::Or(vec![Filter::IsNull(field("n")), member(vec![half()])])))).is_some());
    }

    #[test]
    fn a_column_without_an_order_takes_equality_alone() {
        use Compare::{Eq, Ge, Gt, Le, Lt, Ne};
        let test = |column, op, value| message(&Filter::Compare { column, op, value });
        let tags = || Value::List(vec![Value::Utf8("a".into())]);
        for op in [Eq, Ne] {
            assert_eq!(test(field("tags"), op, tags()), None);
        }
        for op in [Lt, Le, Gt, Ge] {
            for value in [tags(), Value::Null] {
                assert_eq!(test(field("tags"), op, value).unwrap(), "Column tags is List, and a range test needs a column with an order");
            }
            assert!(test(Column::Units, op, Value::List(vec![])).is_some());
        }
    }

    #[test]
    fn a_conjunct_that_names_no_key_of_a_row_is_found() {
        let key = |length| vec![1; length];
        let named = |filter: Filter| Filter::And(vec![Filter::IsNull(field("n")), filter]).unheld_key().map(|UnheldKey(column)| column);
        let id = |op, length| Filter::Compare { column: Column::Id, op, value: Value::Id(key(length)) };
        let among = |values: Vec<Value>| Filter::In { column: Column::Id, values };
        let unit = |length| Filter::Contains { column: Column::Units, value: Value::Binary(key(length)) };
        for length in [0, MAX_KEY_BYTES + 1] {
            assert_eq!(named(id(Compare::Eq, length)), Some(Column::Id));
            assert_eq!(named(among(vec![Value::Id(key(length))])), Some(Column::Id));
            assert_eq!(named(unit(length)), Some(Column::Units));
            assert_eq!(named(id(Compare::Gt, length)), None, "a bound is no key");
            assert_eq!(named(among(vec![Value::Id(key(length)), Value::Id(key(1))])), None);
            assert_eq!(named(Filter::Not(Box::new(id(Compare::Eq, length)))), None);
            assert_eq!(named(Filter::Compare { column: field("name"), op: Compare::Eq, value: Value::Utf8(String::new()) }), None);
        }
        for length in [1, MAX_KEY_BYTES] {
            assert_eq!((named(id(Compare::Eq, length)), named(unit(length))), (None, None));
        }
        let nothing = Filter::And(vec![Filter::IsNull(Column::Id), Filter::Not(Box::new(Filter::IsNull(Column::Id)))]);
        for computed in [nothing, among(vec![Value::Null]), Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Null }] {
            assert_eq!(named(computed), None);
        }
    }

    #[test]
    fn a_containment_test_takes_the_kind_of_an_item() {
        let holds = |column, value| message(&Filter::Contains { column, value });
        assert_eq!(holds(Column::Units, Value::Binary(vec![1])), None);
        assert_eq!(holds(field("tags"), Value::Utf8("a".into())), None);
        assert_eq!(holds(field("counts"), Value::Decimal { scale: 1, unscaled: 10 }), None);
        assert_eq!(holds(field("tags"), Value::Null), None);
        assert_eq!(holds(field("tags"), Value::Int64(1)).unwrap(), "The operand for an item of column tags must be Utf8, and it is Int64");
        assert_eq!(holds(Column::Units, Value::Id(vec![1])).unwrap(), "The operand for an item of column _units must be Binary, and it is Id");
        assert_eq!(holds(field("n"), Value::Int64(1)).unwrap(), "Column n is Int64, and a containment test needs a list");
        let whole = Filter::Compare { column: field("counts"), op: Compare::Eq, value: Value::List(vec![Value::Decimal { scale: 0, unscaled: 1 }]) };
        assert_eq!(message(&whole).unwrap(), "The operand for an item of column counts must be Int64, and it is Decimal");
    }

    #[test]
    fn a_position_holds_the_kinds_of_its_order_and_then_an_id() {
        let id = || Value::Id(vec![1]);
        let at = |columns: &[&str], values: Vec<Value>| message(&Filter::Keyset {
            order: columns.iter().map(|name| OrderKey { column: field(name), descending: false }).collect(),
            key: Keyset(values), side: KeysetSide::After,
        });
        for value in [Value::Int64(1), Value::Null, Value::Decimal { scale: 1, unscaled: 15 }] {
            assert_eq!(at(&["n", "f"], vec![value, Value::Null, id()]), None);
        }
        assert_eq!(at(&[], vec![Value::Id(vec![])]), None);
        assert_eq!(at(&["n"], vec![Value::Binary(vec![1]), id()]).unwrap(), "The operand for column n must be Int64, and it is Binary");
        assert_eq!(at(&["n", "f"], vec![Value::Int64(1), Value::Int64(1), id()]).unwrap(), "The operand for column f must be Float64, and it is Int64");
        assert_eq!(at(&["n"], vec![Value::Int64(1), Value::Binary(vec![1])]).unwrap(), "The operand for column _id must be Id, and it is Binary");
    }

    #[test]
    fn a_prefix_test_takes_the_beginning_of_its_column() {
        let begins = |column, prefix| message(&Filter::Prefix { column, prefix });
        assert_eq!(begins(Column::Id, Value::Binary(vec![1])), None);
        assert_eq!(begins(Column::Id, Value::Null), None);
        assert_eq!(begins(field("name"), Value::Utf8("a".into())), None);
        assert_eq!(begins(Column::Id, Value::Id(vec![1])).unwrap(), "The operand for column _id must be Binary, and it is Id");
        assert_eq!(begins(field("name"), Value::Binary(vec![1])).unwrap(), "The operand for column name must be Utf8, and it is Binary");
        assert_eq!(begins(field("n"), Value::Int64(1)).unwrap(), "Column n is Int64, and a prefix test needs text, bytes or an id");
    }
}
