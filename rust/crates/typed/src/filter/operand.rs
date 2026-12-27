//! The operands and the positions that an admission refuses.

#[path = "operand_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operand_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operand_w43_step;

use std::{borrow::Cow, fmt};

use super::{Column, Compare, Filter, Keyset, OrderKey, Predicate, kind::{self, Fault, Kind}, meaning, needs::conjuncts, unmet::{Conjunct, first_refused, is_key}};
use crate::model::{ColumnType, EXPIRES, ID, MAX_KEY_BYTES, TableDef, UNITS, VALID_FROM, VALID_TO, Value, canonical_geometry};

/// A test whose operand is of a kind that its column does not compare with, or of a shape that no value of the column has.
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
            fault @ (Fault::NoList(kind) | Fault::NoPrefix(kind) | Fault::NoOrder(kind) | Fault::NoSpatial(kind)) =>
                write!(f, "Column {column} is {kind:?}, and {}", test_requirement(fault)),
            Fault::Length { wants, given } => write!(f, "The operand for column {column} must be a vector of {wants} components, and it has {given}"),
            fault @ (Fault::UnknownField | Fault::MissingField | Fault::NullWithin | Fault::NotCanonical) =>
                write!(f, "The operand for column {column} {}", shape_message(fault)),
        }
    }
}

fn test_requirement(fault: Fault) -> &'static str {
    match fault {
        Fault::NoSpatial(_) => "a spatial test needs a point or geometry",
        Fault::NoList(_) => "a containment test needs a list",
        Fault::NoPrefix(_) => "a prefix test needs text, bytes or an id",
        _ => "a range test needs a column with an order",
    }
}

fn shape_message(fault: Fault) -> &'static str {
    match fault {
        Fault::UnknownField => "has a struct field that the column does not declare",
        Fault::MissingField => "lacks a struct field that the column requires",
        Fault::NullWithin => "has a null within a list or a struct, and no row stores one",
        _ => "must be a WGS84 geometry in canonical WKB, as a row stores it",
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
    pub(crate) fn of_type(ty: &ColumnType) -> Self {
        let non_spatial = Self::plain_type(ty).or_else(|| Self::composed_type(ty));
        operand_w43_step::declared_kind(non_spatial, matches!(ty, ColumnType::Point))
    }

    fn plain_type(ty: &ColumnType) -> Option<Self> {
        Some(match ty {
            ColumnType::Bool => Self::Bool,
            ColumnType::Int64 => Self::Int64,
            ColumnType::Float64 => Self::Float64,
            ColumnType::Utf8 => Self::Utf8,
            ColumnType::Binary => Self::Binary,
            ColumnType::Timestamp => Self::Timestamp,
            ColumnType::Id => Self::Id,
            ColumnType::Vector { .. } | ColumnType::List(_) | ColumnType::Struct(_) | ColumnType::Decimal { .. }
            | ColumnType::Point | ColumnType::Geometry => return None,
        })
    }

    fn composed_type(ty: &ColumnType) -> Option<Self> {
        Some(match ty {
            ColumnType::Vector { .. } => Self::Vector,
            ColumnType::List(_) => Self::List,
            ColumnType::Struct(_) => Self::Struct,
            ColumnType::Decimal { .. } => Self::Decimal,
            ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary
            | ColumnType::Timestamp | ColumnType::Id | ColumnType::Point | ColumnType::Geometry => return None,
        })
    }

    /// The kind of `value`; a null has none.
    fn of_value(value: &Value) -> Option<Self> {
        Self::of_plain(value).or_else(|| Self::of_composed(value))
    }

    /// The kind of a value that is one number, one instant or one run of bytes.
    fn of_plain(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Bool(_) => Self::Bool,
            Value::Int64(_) => Self::Int64,
            Value::Float64(_) => Self::Float64,
            Value::Utf8(_) => Self::Utf8,
            Value::Binary(_) => Self::Binary,
            Value::Timestamp(_) => Self::Timestamp,
            Value::Id(_) => Self::Id,
            Value::Null | Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Decimal { .. } | Value::Geometry(_) => return None,
        })
    }

    /// The kind of a value that is made of parts.
    fn of_composed(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Vector(_) => Self::Vector,
            Value::Point { .. } => Self::Point,
            Value::List(_) => Self::List,
            Value::Struct(_) => Self::Struct,
            Value::Decimal { .. } => Self::Decimal,
            Value::Geometry(_) => Self::Geometry,
            Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_) | Value::Binary(_) | Value::Timestamp(_) | Value::Id(_) => return None,
        })
    }
}

fn operand(ty: &ColumnType, value: &Value) -> Option<Fault> {
    let given = Kind::of_value(value);
    let fault = kind::compared(Kind::of_type(ty), given);
    if operand_step::needs_shape(fault.is_some(), given.is_none()) { shape(ty, value) } else { fault }
}

/// The fault of what a value holds. No row stores a value with one, so equality with it says nothing.
fn shape(ty: &ColumnType, value: &Value) -> Option<Fault> {
    match (ty, value) {
        (ColumnType::List(item), Value::List(values)) => values.iter()
            .find_map(|value| kind::listed(Kind::of_type(item), Kind::of_value(value)).or_else(|| shape(item, value))),
        (ColumnType::Vector { dims }, Value::Vector(components)) => kind::measured(*dims, components.len()),
        (ColumnType::Struct(fields), Value::Struct(values)) => struct_shape(fields, values),
        (ColumnType::Geometry, Value::Geometry(wkb)) => operand_step::geometry_fault(canonical_geometry(wkb)).then_some(Fault::NotCanonical),
        _ => None,
    }
}

fn struct_shape(fields: &[crate::model::FieldType], values: &std::collections::BTreeMap<String, Value>) -> Option<Fault> {
    values.iter().find_map(|(name, value)| {
        let field = fields.iter().find(|field| field.name == *name);
        kind::fielded(field.map(|field| (Kind::of_type(&field.ty), field.nullable)), Some(Kind::of_value(value)))
            .or_else(|| shape(&field?.ty, value))
    }).or_else(|| fields.iter().any(|field| operand_step::missing_required(values.contains_key(&field.name), field.nullable))
        .then_some(Fault::MissingField))
}

fn comparison(ty: &ColumnType, op: Compare, value: &Value) -> Option<Fault> {
    match op {
        Compare::Eq | Compare::Ne => operand(ty, value),
        Compare::Lt | Compare::Le | Compare::Gt | Compare::Ge => kind::ranged(Kind::of_type(ty), Kind::of_value(value)),
    }
}

fn contained(ty: &ColumnType, value: &Value) -> Option<Fault> {
    let ColumnType::List(item) = ty else { return Some(Fault::NoList(Kind::of_type(ty))) };
    kind::contained(Kind::of_type(item), Kind::of_value(value)).or_else(|| shape(item, value))
}

impl Keyset {
    /// The first order value, or the id after them, of a kind that its column does not compare with. A null is of every
    /// kind, as an absent value has a place in every order.
    pub(crate) fn mistyped(&self, order: &[OrderKey], def: &TableDef) -> Option<MistypedOperand> {
        let width = operand_step::keyset_width(order.len(), self.0.len());
        self.0.iter().take(width).enumerate().find_map(|(index, value)| {
            let column = order.get(index).map_or(&Column::Id, |key| &key.column);
            operand(column.shown(def)?.as_ref(), value).map(|fault| MistypedOperand { column: column.clone(), fault })
        })
    }
}

impl Filter {
    /// The first test whose operand is of a kind that its column does not compare with. A null operand is of every kind,
    /// as its test is unknown for each row.
    pub(crate) fn mistyped_operand(&self, def: &TableDef) -> Option<MistypedOperand> {
        let (column, fault) = match self {
            Self::Compare { column, op, value } => (column, comparison(column.shown(def)?.as_ref(), *op, value)),
            Self::In { column, values } => {
                let ty = column.shown(def)?;
                (column, values.iter().find_map(|value| operand(&ty, value)))
            }
            Self::Contains { column, value } => (column, contained(column.shown(def)?.as_ref(), value)),
            Self::Prefix { column, prefix } => (column, kind::begun(Kind::of_type(column.shown(def)?.as_ref()), Kind::of_value(prefix))),
            Self::Spatial { column, .. } => {
                let fault = operand_w43_step::spatial_fault(Kind::of_type(def.readable_type(column)?))?;
                return Some(MistypedOperand { column: Column::Field(column.clone()), fault });
            }
            Self::IsNull(_) | Self::PlaceSet { .. } | Self::PlaceSetUnion { .. } => return None,
            Self::And(_) | Self::Or(_) | Self::Not(_) | Self::Keyset { .. } => return self.nested_operand(def),
        };
        fault.map(|fault| MistypedOperand { column: column.clone(), fault })
    }

    fn nested_operand(&self, def: &TableDef) -> Option<MistypedOperand> {
        match self {
            Self::And(terms) | Self::Or(terms) => terms.iter().find_map(|term| term.mistyped_operand(def)),
            Self::Not(term) => term.mistyped_operand(def),
            Self::Keyset { order, key, .. } => key.mistyped(order, def),
            _ => None,
        }
    }
}

/// Why no row can meet a predicate that its caller meant to be met by one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Unmet {
    /// Every operand of a conjunct over the id or the unit column is empty or longer than a key.
    Key(Column),
    /// A conjunct asks a copy under a hold for a unit that is neither its hold's nor its record's.
    HeldUnit,
    /// The whole condition asks for a null in a column that holds none.
    Null(Column),
}

impl fmt::Display for Unmet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Key(column) => write!(f, "No row has the key that the test over column {} names, as it is empty or longer than {MAX_KEY_BYTES} bytes", column.name()),
            Self::HeldUnit => write!(f, "A filter over {} sees only the unit of the hold and the unit of the record on a copy, so no copy has the unit that the test names. Read the copies and compare their images", Column::Units.name()),
            Self::Null(column) => write!(f, "No row has a null in column {}, so no row meets the condition", column.name()),
        }
    }
}

impl Column {
    fn holds_null(&self, def: &TableDef) -> bool {
        match self {
            Self::Field(name) => operand_step::field_holds_null(def.column(name).map(|column| column.nullable)),
            Self::Id | Self::Units | Self::ValidFrom | Self::ValidTo | Self::Expires =>
                operand_step::system_holds_null(matches!(self, Self::ValidTo), matches!(self, Self::Expires)),
        }
    }
}

impl Filter {
    /// The column that a conjunct asks about, and what a row can hold for it. Bounds that no value meets are not asked about.
    fn meetable(&self, def: &TableDef) -> (Conjunct, Column) {
        let held = |key: &[u8]| is_key(key.len(), MAX_KEY_BYTES);
        match self {
            Self::IsNull(column) => (Conjunct::Null(column.holds_null(def)), column.clone()),
            Self::Prefix { column: Column::Id, prefix: Value::Binary(prefix) } => (Conjunct::Key(operand_step::id_prefix(prefix.len(), MAX_KEY_BYTES)), Column::Id),
            Self::Contains { column: Column::Units, value: Value::Binary(unit) } =>
                (Conjunct::Key(operand_step::unit_visible(held(unit), def.table.is_retention_hold(), crate::erase::is_shown_on_a_copy(unit))), Column::Units),
            _ => (meaning::named_ids(self).map_or(Conjunct::Other, |ids| Conjunct::Key(ids.iter().any(|id| held(id)))), Column::Id),
        }
    }
}

impl Predicate {
    /// Why no row can meet this predicate.
    pub(crate) fn unmet(&self, def: &TableDef) -> Option<Unmet> {
        let filter = self.row_filter()?;
        let (asked, mut columns): (Vec<_>, Vec<_>) = conjuncts(filter).into_iter().map(|term| term.meetable(def)).unzip();
        let at = first_refused(&asked, operand_step::null_is_decisive(matches!(filter, Filter::And(_))))?;
        let column = columns.swap_remove(at);
        let reason = operand_step::refusal(matches!(filter, Filter::IsNull(_)), matches!(column, Column::Units), def.table.is_retention_hold());
        Some(match reason {
            operand_step::Refusal::Null => Unmet::Null(column),
            operand_step::Refusal::HeldUnit => Unmet::HeldUnit,
            operand_step::Refusal::Key => Unmet::Key(column),
        })
    }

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
            indexes: vec![], valid_mode: true.into(), expires: true, place_by: None,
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
        let def = def();
        let named = |filter: Filter| Predicate {
            table: def.table.clone(), places: Default::default(), families: Default::default(), valid: crate::filter::ValidSelect::All,
            filter: Some(Filter::And(vec![Filter::IsNull(field("n")), filter])),
        }.unmet(&def).map(|unmet| match unmet { Unmet::Key(column) | Unmet::Null(column) => column, Unmet::HeldUnit => Column::Units });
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
    fn a_copy_under_a_hold_is_asked_for_no_unit_but_its_holds_and_its_records() {
        let held = crate::model::retention_hold_definition();
        let unmet = |def: &TableDef, filter| Predicate {
            table: def.table.clone(), places: Default::default(), families: Default::default(), valid: crate::filter::ValidSelect::All, filter: Some(filter),
        }.unmet(def);
        let unit = |unit: Vec<u8>| Filter::Contains { column: Column::Units, value: Value::Binary(unit) };
        let subject = b"unit/subject".to_vec();
        for other in [subject.clone(), rtdb_value::key_id::held_unit(&subject), b"hold:short".to_vec(), vec![]] {
            assert_eq!(unmet(&held, unit(other.clone())), Some(Unmet::HeldUnit));
            assert_eq!(unmet(&held, Filter::And(vec![Filter::IsNull(Column::ValidTo), unit(other.clone())])), Some(Unmet::HeldUnit));
            assert_eq!(unmet(&held, Filter::Not(Box::new(unit(other)))), None);
        }
        assert_eq!(unmet(&held, unit(rtdb_domain::typed_tables::hold_unit(b"case"))), None);
        assert_eq!(unmet(&held, unit(rtdb_value::key_id::held_source(b"record"))), None);
        assert_eq!(unmet(&def(), unit(subject)), None, "a row of another table shows each unit that it carries");
    }

    #[test]
    fn a_null_test_that_no_row_meets_is_found_as_a_whole_condition_alone() {
        let mut def = def();
        def.columns.push(ColumnDef { name: "always".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
        let unmet = |filter: Filter| Predicate {
            table: def.table.clone(), places: Default::default(), families: Default::default(), valid: crate::filter::ValidSelect::All, filter: Some(filter),
        }.unmet(&def);
        for column in [Column::Id, Column::Units, Column::ValidFrom, field("always")] {
            let null = || Filter::IsNull(column.clone());
            assert_eq!(unmet(null()), Some(Unmet::Null(column.clone())));
            assert_eq!(unmet(Filter::And(vec![null(), Filter::Not(Box::new(null()))])), None, "nothing is selected on purpose");
            assert_eq!(unmet(Filter::Not(Box::new(null()))), None);
        }
        for column in [Column::ValidTo, Column::Expires, field("n")] {
            assert_eq!(unmet(Filter::IsNull(column)), None);
        }
    }

    #[test]
    fn an_equality_takes_a_value_of_the_shape_that_a_row_stores() {
        use crate::model::{F32, FieldType};
        let part = |name: &str, ty, nullable| FieldType { name: name.into(), ty, nullable };
        let vector = |length| Value::Vector(vec![F32(0.0); length]);
        let record = |fields: Vec<(&str, Value)>| Value::Struct(fields.into_iter().map(|(name, value)| (name.into(), value)).collect());
        let struct_type = ColumnType::Struct(vec![part("a", ColumnType::Int64, false), part("v", ColumnType::Vector { dims: 2 }, true)]);
        let one = || ("a", Value::Int64(1));
        for (ty, value, fault) in [
            (ColumnType::Vector { dims: 2 }, vector(2), None),
            (ColumnType::Vector { dims: 2 }, vector(3), Some(Fault::Length { wants: 2, given: 3 })),
            (ColumnType::List(Box::new(ColumnType::Vector { dims: 2 })), Value::List(vec![vector(2), vector(1)]), Some(Fault::Length { wants: 2, given: 1 })),
            (struct_type.clone(), record(vec![one()]), None),
            (struct_type.clone(), record(vec![one(), ("v", Value::Null)]), Some(Fault::NullWithin)),
            (ColumnType::List(Box::new(ColumnType::Int64)), Value::List(vec![Value::Int64(1), Value::Null]), Some(Fault::NullWithin)),
            (ColumnType::List(Box::new(struct_type.clone())), Value::List(vec![record(vec![one(), ("v", Value::Null)])]), Some(Fault::NullWithin)),
            (struct_type.clone(), Value::Null, None),
            (struct_type.clone(), record(vec![one(), ("v", vector(3))]), Some(Fault::Length { wants: 2, given: 3 })),
            (struct_type.clone(), record(vec![("v", vector(2))]), Some(Fault::MissingField)),
            (struct_type.clone(), record(vec![one(), ("b", Value::Null)]), Some(Fault::UnknownField)),
            (struct_type, record(vec![("a", Value::Decimal { scale: 0, unscaled: 1 })]), Some(Fault::Item { wants: Kind::Int64, given: Kind::Decimal })),
            (ColumnType::Geometry, Value::Geometry(vec![1, 2, 3]), Some(Fault::NotCanonical)),
        ] {
            assert_eq!(operand(&ty, &value), fault, "{value:?}");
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
