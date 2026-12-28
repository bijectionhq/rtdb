#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod logical_step;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use crate::ordered::{StructFields, OrderedSet};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_join;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_unit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_type;

pub use logical_step::RunEndWidth;
pub use scalar_type::{IntervalUnit, ScalarType};
pub use time_unit::TimeUnit;
#[cfg(verus_keep_ghost)]
pub use time_unit::units;

impl TimeUnit {
    pub fn rescale_ticks(self, value: i64, target: Self) -> Result<i64> {
        i64::try_from(i128::from(value) * i128::from(target.units_per_second()) / i128::from(self.units_per_second()))
            .map_err(|_| tick_overflow())
    }

    /// Rounds timestamp ticks down to the containing microsecond, including before the epoch.
    pub fn timestamp_micros(self, value: i64) -> Result<rtdb_value::timestamp::Timestamp> {
        time_unit::floor_micros(self, value).map(rtdb_value::timestamp::Timestamp).ok_or_else(tick_overflow)
    }

    pub fn midnight_ticks(self, epoch_day: i64) -> Result<i64> {
        epoch_day.checked_mul(86_400).and_then(|seconds| seconds.checked_mul(self.units_per_second())).ok_or_else(tick_overflow)
    }

    pub fn local_ticks(self, value: i64, zone: Option<&crate::zone::ZoneId>) -> Result<i64> {
        let Some(zone) = zone else { return Ok(value); };
        let per_second = self.units_per_second();
        let offset = i64::from(zone.offset_at(value.div_euclid(per_second))?.seconds());
        value.checked_add(offset.checked_mul(per_second).ok_or_else(tick_overflow)?).ok_or_else(tick_overflow)
    }

    pub fn nanos(self, ticks: i64) -> i128 { time_unit::nanos(self, ticks) }

    pub fn units_per_second(self) -> i64 { time_unit::per_second(self) }
}

fn tick_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "data exception - overflow error")
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ListKind {
    List,
    Set,
    Map { sorted: bool },
    FixedSizeList(i32),
    TimestampTzRange,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum LogicalType {
    Nothing,
    Null,
    Scalar(ScalarType),
    List { kind: ListKind, element: Box<LogicalType> },
    Struct(StructFields<LogicalType>),
    Maybe(Box<LogicalType>),
    Union(OrderedSet<LogicalType>),
    RunEndEncoded { width: RunEndWidth, value: Box<LogicalType> },
}


impl LogicalType {
    /// True when this type is already a single unencoded leaf leg (`Null` or `Scalar`).
    pub fn is_plain_leg(&self) -> bool {
        logical_step::plain_leg(matches!(self, Self::Null), matches!(self, Self::Scalar(_)))
    }

    /// True when this type's unencoded legs are exactly `{Null}` without allocating a set.
    pub fn is_only_null(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Nothing => false,
            Self::Maybe(value) => matches!(value.as_ref(), Self::Nothing) || value.is_only_null(),
            Self::RunEndEncoded { value, .. } => value.is_only_null(),
            Self::Union(legs) => Self::only_null_legs(legs),
            _ => false,
        }
    }

    fn only_null_legs(legs: &OrderedSet<Self>) -> bool {
        let mut saw_null = false;
        for leg in legs {
            if matches!(leg, Self::Nothing) {
                continue;
            }
            if !leg.is_only_null() {
                return false;
            }
            saw_null = true;
        }
        saw_null
    }

    /// True when any unencoded leg equals `Self::Scalar(scalar)` without allocating.
    pub fn contains_scalar(&self, scalar: &ScalarType) -> bool {
        self.any_scalar_leg(|leg| leg == scalar)
    }

    /// True when any unencoded scalar leg satisfies `predicate` without allocating.
    pub fn any_scalar_leg(&self, mut predicate: impl FnMut(&ScalarType) -> bool) -> bool {
        self.any_scalar_leg_ref(&mut predicate)
    }

    fn any_scalar_leg_ref(&self, predicate: &mut impl FnMut(&ScalarType) -> bool) -> bool {
        match self {
            Self::Scalar(scalar) => predicate(scalar),
            Self::Maybe(value) | Self::RunEndEncoded { value, .. } => value.any_scalar_leg_ref(predicate),
            Self::Union(legs) => legs.iter().any(|leg| leg.any_scalar_leg_ref(predicate)),
            _ => false,
        }
    }

    /// True when every unencoded leg satisfies `predicate` without allocating a set.
    pub fn all_legs_match(&self, mut predicate: impl FnMut(&Self) -> bool) -> bool {
        self.all_legs_match_ref(&mut predicate)
    }

    fn all_legs_match_ref(&self, predicate: &mut impl FnMut(&Self) -> bool) -> bool {
        match self {
            Self::Nothing => true,
            Self::Null | Self::Scalar(_) => predicate(self),
            Self::Maybe(value) => value.all_legs_match_ref(predicate) && predicate(&Self::Null),
            Self::RunEndEncoded { value, .. } => value.all_legs_match_ref(predicate),
            Self::Union(legs) => legs.iter().all(|leg| leg.all_legs_match_ref(predicate)),
            other => predicate(&other.unencoded()),
        }
    }

    fn union_storage(legs: &OrderedSet<Self>, mut bytes: usize) -> Result<usize> {
        let overflow = || Anomaly::from_code(rtdb_value::errors::TYPE_SIZE, "Logical type size exceeds usize");
        for leg in legs {
            bytes = bytes.checked_add(256).and_then(|n| logical_step::leg_bytes(n, leg.retained_bytes().ok()?)).ok_or_else(overflow)?;
        }
        Ok(bytes)
    }

    /// Includes inline storage and owned capacities, with conservative tree-node overhead.
    pub fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = std::mem::size_of::<Self>();
        let overflow = || Anomaly::from_code(rtdb_value::errors::TYPE_SIZE, "Logical type size exceeds usize");
        match self {
            Self::Scalar(ScalarType::Timestamp { timezone: Some(timezone), .. }) => bytes = bytes.checked_add(timezone.capacity()).ok_or_else(overflow)?,
            Self::List { element, .. } | Self::Maybe(element) | Self::RunEndEncoded { value: element, .. } => bytes = logical_step::leg_bytes(bytes, element.retained_bytes()?).ok_or_else(overflow)?,
            Self::Struct(fields) => for (name, ty) in fields {
                bytes = logical_step::field_bytes(bytes, name.capacity(), std::mem::size_of::<String>()).ok_or_else(overflow)?;
                bytes = logical_step::leg_bytes(bytes, ty.retained_bytes()?).ok_or_else(overflow)?;
            },
            Self::Union(legs) => return Self::union_storage(legs, bytes),
            _ => {}
        }
        Ok(bytes)
    }

    pub fn list(element: Self) -> Self { Self::List { kind: ListKind::List, element: Box::new(element) } }

    /// Visits every unencoded non-bottom value leg in first-seen order without allocating a set.
    fn visit_unencoded_legs(&self, f: &mut impl FnMut(Self)) {
        match self {
            Self::Nothing => {}
            Self::Maybe(value) => {
                value.visit_unencoded_legs(f);
                f(Self::Null);
            }
            Self::Union(values) => {
                for value in values {
                    value.visit_unencoded_legs(f);
                }
            }
            Self::RunEndEncoded { value, .. } => value.visit_unencoded_legs(f),
            value => f(value.unencoded()),
        }
    }

    /// Returns value kinds with physical encodings removed at every depth, in the order they were first seen.
    pub fn legs(&self) -> OrderedSet<Self> {
        match self {
            Self::Nothing => OrderedSet::new(),
            Self::Maybe(value) => { let mut legs = value.legs(); legs.insert(Self::Null); legs }
            Self::Union(values) => values.iter().flat_map(Self::legs).collect(),
            Self::RunEndEncoded { value, .. } => value.legs(),
            value => OrderedSet::from([value.unencoded()]),
        }
    }

    /// An empty leg set denotes an unknown prepared parameter and yields `Null`.
    /// The lattice join retains `Nothing` when no input contributes a leg.
    pub fn from_legs(legs: impl IntoIterator<Item = Self>) -> Self {
        let mut iter = legs.into_iter();
        let Some(first) = iter.next() else { return Self::Null; };
        let Some(second) = iter.next() else {
            return match first {
                Self::Nothing | Self::Null => Self::Null,
                Self::Scalar(_) => first,
                other => Self::from_unencoded_legs([other.unencoded()]),
            };
        };
        Self::from_unencoded_legs(
            [first, second]
                .into_iter()
                .chain(iter)
                .map(|leg| leg.unencoded()),
        )
    }

    /// `from_legs` for inputs whose leaves are already unencoded, so nested types are not rebuilt again.
    fn from_unencoded_legs(legs: impl IntoIterator<Item = Self>) -> Self {
        let mut nullable = false;
        let mut single: Option<Self> = None;
        let mut flat: Option<OrderedSet<Self>> = None;
        fn push_value(value: LogicalType, nullable: bool, single: &mut Option<LogicalType>, flat: &mut Option<OrderedSet<LogicalType>>) {
            if let Some(set) = flat.as_mut() {
                set.insert(value);
            } else if let Some(existing) = single.take() {
                if existing == value {
                    *single = Some(existing);
                } else {
                    let mut set = OrderedSet::new();
                    set.insert(existing);
                    if nullable {
                        set.insert(LogicalType::Null);
                    }
                    set.insert(value);
                    *flat = Some(set);
                }
            } else {
                *single = Some(value);
            }
        }

        fn push(leg: LogicalType, nullable: &mut bool, single: &mut Option<LogicalType>, flat: &mut Option<OrderedSet<LogicalType>>) {
            match leg {
                LogicalType::Nothing => {}
                LogicalType::Null => {
                    *nullable = true;
                    if let Some(set) = flat.as_mut() {
                        set.insert(LogicalType::Null);
                    }
                }
                LogicalType::Maybe(value) => {
                    push(*value, nullable, single, flat);
                    push(LogicalType::Null, nullable, single, flat);
                }
                LogicalType::Union(values) => {
                    for value in values {
                        push(value, nullable, single, flat);
                    }
                }
                value => push_value(value, *nullable, single, flat),
            }
        }
        fn promote_prefix(single: &mut Option<LogicalType>, flat: &mut Option<OrderedSet<LogicalType>>) {
            if let Some(first) = single.take() {
                let mut set = OrderedSet::new();
                set.insert(LogicalType::Null);
                set.insert(first);
                *flat = Some(set);
            }
        }

        let mut null_before_single = false;
        for leg in legs {
            if logical_step::starts_with_null(single.is_some(), flat.is_some(), nullable, matches!(leg, LogicalType::Null)) {
                null_before_single = true;
            }
            if logical_step::materialize_prefix(flat.is_some(), null_before_single, !matches!(leg, LogicalType::Nothing | LogicalType::Null))
            {
                promote_prefix(&mut single, &mut flat);
            }
            push(leg, &mut nullable, &mut single, &mut flat);
        }
        Self::finish_legs(single, flat, nullable)
    }

    fn finish_legs(single: Option<Self>, flat: Option<OrderedSet<Self>>, nullable: bool) -> Self {
        if let Some(set) = flat {
            return Self::from_legs_set(set);
        }
        match (single, nullable) {
            (None, _) => Self::Null,
            (Some(value), false) => value,
            (Some(value), true) => Self::Maybe(Box::new(value)),
        }
    }

    /// A union keeps its null leg where it was first seen.
    fn from_legs_set(legs: OrderedSet<Self>) -> Self {
        let nullable = legs.contains(&Self::Null);
        let values = logical_step::non_null_count(legs.len(), nullable);
        if values == 0 { return Self::Null; }
        if values == 1 {
            let value = legs.into_iter().find(|leg| *leg != Self::Null).unwrap_or(Self::Nothing);
            return if nullable { Self::Maybe(Box::new(value)) } else { value };
        }
        Self::Union(legs)
    }

    pub fn maybe(self) -> Self {
        match self {
            Self::Nothing | Self::Null => Self::Null,
            value @ Self::Maybe(_) => value,
            Self::RunEndEncoded { width, value } => Self::RunEndEncoded { width, value: Box::new((*value).maybe()) },
            Self::Union(mut legs) => { legs.insert(Self::Null); Self::from_legs(legs) }
            value => Self::Maybe(Box::new(value)),
        }
    }

    pub fn nullable(&self) -> bool {
        match self {
            Self::Null | Self::Maybe(_) => true,
            Self::RunEndEncoded { value, .. } => value.nullable(),
            Self::Union(legs) => legs.iter().any(Self::nullable),
            _ => false,
        }
    }

    pub fn is_unencoded(&self) -> bool {
        match self {
            Self::Nothing | Self::Null | Self::Scalar(_) => true,
            Self::RunEndEncoded { .. } => false,
            Self::List { element, .. } | Self::Maybe(element) => element.is_unencoded(),
            Self::Struct(children) => children.values().all(Self::is_unencoded),
            Self::Union(legs) => legs.iter().all(Self::is_unencoded),
        }
    }

    pub fn as_unencoded(&self) -> std::borrow::Cow<'_, Self> {
        if self.is_unencoded() {
            std::borrow::Cow::Borrowed(self)
        } else {
            std::borrow::Cow::Owned(self.unencoded())
        }
    }

    pub fn unencoded(&self) -> Self {
        match self {
            Self::RunEndEncoded { value, .. } => value.unencoded(),
            Self::Maybe(value) => match value.unencoded() {
                Self::Union(mut legs) => { legs.insert(Self::Null); Self::from_unencoded_legs(legs) }
                value => value.maybe(),
            },
            Self::Union(legs) => Self::from_unencoded_legs(legs.iter().map(Self::unencoded)),
            Self::List { kind, element } => Self::List { kind: kind.clone(), element: Box::new(element.unencoded()) },
            Self::Struct(children) => Self::Struct(children.iter().map(|(name, ty)| (name.clone(), ty.unencoded())).collect()),
            value => value.clone(),
        }
    }

    /// Replaces the outer layout while retaining child encodings and nullability.
    /// Null and bottom return an unsupported-run-end-type error.
    pub fn run_end_encoded(self, width: RunEndWidth) -> Result<Self> {
        let value = match self { Self::RunEndEncoded { value, .. } => *value, value => value };
        if !logical_step::run_end_allowed(matches!(value, Self::Nothing), matches!(value, Self::Null)) {
            return Err(Anomaly::from_code(rtdb_value::errors::RUN_END_TYPE, "Null and bottom have no run-end encoding"));
        }
        Ok(Self::RunEndEncoded { width, value: Box::new(value) })
    }

    pub fn absent_contribution(has_put_rows: bool) -> Self {
        if has_put_rows { Self::Null } else { Self::Nothing }
    }

    fn joins_nullable_scalar(&self, other: &Self) -> bool {
        let Self::Maybe(inner) = self else { return false; };
        let Self::Scalar(scalar) = inner.as_ref() else { return false; };
        match other {
            Self::Null => true,
            Self::Scalar(right) => scalar == right,
            Self::Maybe(value) => matches!(value.as_ref(), Self::Scalar(right) if scalar == right),
            _ => false,
        }
    }

    pub fn join(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Scalar(a), Self::Scalar(b)) if a == b => self.clone(),
            (Self::Nothing, other) => other.unencoded(),
            (this, Self::Nothing) => this.unencoded(),
            (Self::Null, Self::Null) => Self::Null,
            (Self::Scalar(_), Self::Null) => Self::Maybe(Box::new(self.clone())),
            (Self::Null, Self::Scalar(_)) => Self::Maybe(Box::new(other.clone())),
            _ => self.join_composite(other),
        }
    }

    fn join_composite(&self, other: &Self) -> Self {
        if self.joins_nullable_scalar(other) { return self.clone(); }
        if other.joins_nullable_scalar(self) { return other.clone(); }
        if self == other && self.is_unencoded() { return self.clone(); }
        Self::join_all([self, other])
    }

    pub fn join_all<'a>(types: impl IntoIterator<Item = &'a Self>) -> Self {
        Self::join_iter(&mut types.into_iter())
    }

    /// Legs keep the order they were first seen in; lists of one kind, and all structs, merge into the slot of the first.
    fn join_iter(types: &mut dyn Iterator<Item = &Self>) -> Self {
        enum Slot { Leg(LogicalType), List(ListKind, LogicalType), Struct }
        fn merge_list(slots: &mut Vec<Slot>, kind: ListKind, element: LogicalType) {
            match slots.iter_mut().find_map(|slot| match slot {
                Slot::List(existing, old) if *existing == kind => Some(old),
                _ => None,
            }) {
                Some(old) => *old = old.join(&element),
                None => slots.push(Slot::List(kind, element)),
            }
        }

        fn add_leg(slots: &mut Vec<Slot>, structs: &mut Vec<StructFields<LogicalType>>, leg: LogicalType) {
            match leg {
                LogicalType::List { kind, element } => merge_list(slots, kind, *element),
                LogicalType::Struct(children) => {
                    if structs.is_empty() { slots.push(Slot::Struct); }
                    structs.push(children);
                }
                other => if !slots.iter().any(|slot| matches!(slot, Slot::Leg(existing) if *existing == other)) { slots.push(Slot::Leg(other)); },
            }
        }

        let mut slots: Vec<Slot> = Vec::new();
        let mut structs: Vec<StructFields<Self>> = Vec::new();
        for ty in types {
            ty.visit_unencoded_legs(&mut |leg| add_leg(&mut slots, &mut structs, leg));
        }
        if slots.is_empty() { return Self::Nothing; }
        let mut merged_struct = Self::merge_structs(&structs);
        Self::from_unencoded_legs(slots.into_iter().map(|slot| match slot {
            Slot::Leg(leg) => leg,
            Slot::List(kind, element) => Self::List { kind, element: Box::new(element) },
            Slot::Struct => Self::Struct(merged_struct.take().unwrap_or_default()),
        }))
    }

    fn merge_structs(structs: &[StructFields<Self>]) -> Option<StructFields<Self>> {
        (!structs.is_empty()).then(|| {
            let names: OrderedSet<&String> = structs.iter().flat_map(|fields| fields.keys()).collect();
            names.into_iter().map(|name| (name.clone(), Self::join_iter(&mut structs.iter().map(|fields| fields.get(name).unwrap_or(&Self::Null))))).collect::<StructFields<_>>()
        })
    }

    fn is_period_bound(&self) -> bool {
        match self {
            Self::Maybe(bound) => bound.is_period_bound(),
            Self::Scalar(ScalarType::Timestamp { unit, timezone: Some(zone) }) => logical_step::period_unit(*unit == TimeUnit::Microsecond, zone == "UTC"),
            _ => false,
        }
    }

    fn validate_union(legs: &OrderedSet<Self>) -> Result<()> {
        let count = logical_step::non_null_count(legs.len(), legs.contains(&Self::Null));
        if !logical_step::valid_union(count) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, "A union requires at least two non-null legs"));
        }
        for leg in legs {
            let plain = matches!(leg, Self::Null | Self::Scalar(_) | Self::List { .. } | Self::Struct(_));
            if !logical_step::valid_union_leg(plain, leg.is_unencoded()) {
                return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, "Union legs must be plain monomorphic types"));
            }
            leg.validate()?;
        }
        Ok(())
    }

    fn validate_run_child(value: &Self) -> Result<()> {
        if !logical_step::valid_run_child(matches!(value, Self::Nothing), matches!(value, Self::Null), matches!(value, Self::RunEndEncoded { .. })) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, "Invalid run-end value type"));
        }
        value.validate()
    }

    fn validate_list(kind: &ListKind, element: &Self) -> Result<()> {
        if matches!(kind, ListKind::FixedSizeList(size) if !logical_step::valid_width(*size)) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, "Negative fixed-size list width"));
        }
        element.validate()?;
        // A period has its bounds in microseconds. Bounds of another unit would be read as so many microseconds.
        if *kind == ListKind::TimestampTzRange && !element.is_period_bound() {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, "The bounds of a period are timestamps in microseconds with the time zone UTC"));
        }
        Ok(())
    }

    fn validate_maybe(value: &Self) -> Result<()> {
        if !matches!(value, Self::Scalar(_) | Self::List { .. } | Self::Struct(_)) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, "Maybe requires a non-null monomorphic value type"));
        }
        value.validate()
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Maybe(value) => Self::validate_maybe(value)?,
            Self::Union(legs) => Self::validate_union(legs)?,
            Self::RunEndEncoded { value, .. } => Self::validate_run_child(value)?,
            Self::List { kind, element } => Self::validate_list(kind, element)?,
            Self::Struct(children) => { for child in children.values() { child.validate()?; } }
            Self::Scalar(scalar) => scalar.validate()?,
            Self::Nothing | Self::Null => {}
        }
        Ok(())
    }
}

impl ScalarType {
    pub fn validate(&self) -> Result<()> {
        let invalid = match self {
            Self::FixedSizeBinary(width) => !logical_step::valid_width(*width),
            Self::Decimal { bit_width, .. } => !logical_step::decimal_width(*bit_width),
            Self::Time { unit, bit_width } => *bit_width != logical_step::time_width(*unit >= TimeUnit::Microsecond),
            _ => false,
        };
        if invalid { Err(Anomaly::from_code(rtdb_value::errors::INVALID_TYPE, format!("Invalid scalar type {self:?}"))) } else { Ok(()) }
    }
}

/// Returns the opened-vector type, reinterpreting unsigned integer storage at its signed width.
/// Child layouts and nullability are retained; union legs that become equal are joined.
pub fn execution_type(physical: &LogicalType) -> LogicalType {
    use LogicalType as T;
    match physical {
        T::Scalar(scalar) => match crate::scalar_table::signed_type(scalar) {
            Some(signed) => T::Scalar(signed),
            None => physical.clone(),
        },
        T::Maybe(value) => execution_type(value).maybe(),
        T::RunEndEncoded { width, value } => T::RunEndEncoded { width: *width, value: Box::new(execution_type(value)) },
        T::List { kind, element } => T::List { kind: kind.clone(), element: Box::new(execution_type(element)) },
        T::Struct(fields) => T::Struct(fields.iter().map(|(name, ty)| (name.clone(), execution_type(ty))).collect()),
        T::Union(legs) => T::join_all(&legs.iter().map(execution_type).collect::<Vec<_>>()),
        T::Nothing | T::Null => physical.clone(),
    }
}
