use crate::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use crate::ordered::{StructFields, OrderedSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TimeUnit { Second, Millisecond, Microsecond, Nanosecond }

impl TimeUnit {
    pub fn rescale_ticks(self, value: i64, target: Self) -> Result<i64> {
        i64::try_from(i128::from(value) * i128::from(target.units_per_second()) / i128::from(self.units_per_second()))
            .map_err(|_| tick_overflow())
    }

    /// Rounds timestamp ticks down to the containing microsecond, including before the epoch.
    pub fn timestamp_micros(self, value: i64) -> Result<crate::timestamp::Timestamp> {
        let micros = (i128::from(value) * 1_000_000).div_euclid(i128::from(self.units_per_second()));
        i64::try_from(micros).map(crate::timestamp::Timestamp).map_err(|_| tick_overflow())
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

    pub fn units_per_second(self) -> i64 {
        match self { Self::Second => 1, Self::Millisecond => 1_000, Self::Microsecond => 1_000_000, Self::Nanosecond => 1_000_000_000 }
    }
}

fn tick_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::OVERFLOW_ERROR, "data exception - overflow error")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum IntervalUnit { YearMonth, DayTime, MonthDayNano }

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RunEndWidth { I16, I32, I64 }

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ScalarType {
    Bool,
    I8, I16, I32, I64,
    U8, U16, U32, U64,
    F16, F32, F64,
    Utf8, Binary, FixedSizeBinary(i32),
    Decimal { precision: i32, scale: i32, bit_width: u16 },
    DateDay, DateMilli,
    Time { unit: TimeUnit, bit_width: u8 },
    Timestamp { unit: TimeUnit, timezone: Option<String> },
    Duration(TimeUnit),
    Interval(IntervalUnit),
    IntervalMonthDayMicro,
    Keyword, Uuid, Uri, Oid, RegClass, RegProc,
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

    /// Whether this type admits text and no non-text values besides null.
    pub fn is_clear_search_text(&self) -> bool {
        self.contains_scalar(&ScalarType::Utf8)
            && self.all_legs_match(|leg| matches!(leg, Self::Scalar(ScalarType::Utf8) | Self::Null))
    }

    /// True when this type is already a single unencoded leaf leg (`Null` or `Scalar`).
    pub fn is_plain_leg(&self) -> bool {
        matches!(self, Self::Null | Self::Scalar(_))
    }

    /// True when this type's unencoded legs are exactly `{Null}` without allocating a set.
    pub fn is_only_null(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Nothing => false,
            Self::Maybe(value) => matches!(value.as_ref(), Self::Nothing) || value.is_only_null(),
            Self::RunEndEncoded { value, .. } => value.is_only_null(),
            Self::Union(legs) => {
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
            _ => false,
        }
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

    /// Includes inline storage and owned capacities, with conservative tree-node overhead.
    pub fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = std::mem::size_of::<Self>();
        let overflow = || Anomaly::from_code(crate::errors::TYPE_SIZE, "Logical type size exceeds usize");
        match self {
            Self::Scalar(ScalarType::Timestamp { timezone: Some(timezone), .. }) => bytes = bytes.checked_add(timezone.capacity()).ok_or_else(overflow)?,
            Self::List { element, .. } | Self::Maybe(element) | Self::RunEndEncoded { value: element, .. } => bytes = bytes.checked_add(element.retained_bytes()?).ok_or_else(overflow)?,
            Self::Struct(fields) => for (name, ty) in fields {
                bytes = bytes.checked_add(256).and_then(|n| n.checked_add(name.capacity())).and_then(|n| n.checked_add(std::mem::size_of::<String>())).ok_or_else(overflow)?;
                bytes = bytes.checked_add(ty.retained_bytes()?).ok_or_else(overflow)?;
            },
            Self::Union(legs) => for leg in legs { bytes = bytes.checked_add(256).and_then(|n| n.checked_add(leg.retained_bytes().ok()?)).ok_or_else(overflow)?; },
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
                value => {
                    if let Some(set) = flat.as_mut() {
                        set.insert(value);
                    } else if let Some(existing) = single.as_ref() {
                        if existing != &value {
                            let mut set = OrderedSet::new();
                            if *nullable {
                                // Preserve null-before-second-leg ordering only when null arrived first.
                                // When single was present before null, single goes first.
                                set.insert(single.take().unwrap());
                                set.insert(LogicalType::Null);
                            } else {
                                set.insert(single.take().unwrap());
                            }
                            set.insert(value);
                            *flat = Some(set);
                        }
                    } else if *nullable {
                        // Null was seen before this first non-null value; remember order in case a second non-null arrives.
                        *single = Some(value);
                    } else {
                        *single = Some(value);
                    }
                }
            }
        }
        let mut null_before_single = false;
        for leg in legs {
            if single.is_none() && flat.is_none() && !nullable && matches!(leg, LogicalType::Null) {
                null_before_single = true;
            }
            if flat.is_none() && null_before_single && single.is_some() && !matches!(leg, LogicalType::Nothing | LogicalType::Null) {
                let mut set = OrderedSet::new();
                set.insert(LogicalType::Null);
                set.insert(single.take().unwrap());
                flat = Some(set);
            }
            push(leg, &mut nullable, &mut single, &mut flat);
        }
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
        let values = legs.len() - usize::from(nullable);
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
        if matches!(value, Self::Nothing | Self::Null) {
            return Err(Anomaly::from_code(crate::errors::RUN_END_TYPE, "Null and bottom have no run-end encoding"));
        }
        Ok(Self::RunEndEncoded { width, value: Box::new(value) })
    }

    pub fn absent_contribution(has_put_rows: bool) -> Self {
        if has_put_rows { Self::Null } else { Self::Nothing }
    }

    pub fn join(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Scalar(a), Self::Scalar(b)) if a == b => self.clone(),
            (Self::Nothing, other) => other.unencoded(),
            (this, Self::Nothing) => this.unencoded(),
            (Self::Null, Self::Null) => Self::Null,
            (Self::Scalar(_), Self::Null) => Self::Maybe(Box::new(self.clone())),
            (Self::Null, Self::Scalar(_)) => Self::Maybe(Box::new(other.clone())),
            (Self::Maybe(a), Self::Scalar(b)) if matches!(a.as_ref(), Self::Scalar(x) if x == b) => self.clone(),
            (Self::Scalar(a), Self::Maybe(b)) if matches!(b.as_ref(), Self::Scalar(x) if x == a) => other.clone(),
            (Self::Maybe(a), Self::Maybe(b)) if matches!((a.as_ref(), b.as_ref()), (Self::Scalar(x), Self::Scalar(y)) if x == y) => self.clone(),
            (Self::Maybe(a), Self::Null) if matches!(a.as_ref(), Self::Scalar(_)) => self.clone(),
            (Self::Null, Self::Maybe(b)) if matches!(b.as_ref(), Self::Scalar(_)) => other.clone(),
            (a, b) if a == b && a.is_unencoded() => a.clone(),
            _ => Self::join_all([self, other]),
        }
    }

    pub fn join_all<'a>(types: impl IntoIterator<Item = &'a Self>) -> Self {
        Self::join_iter(&mut types.into_iter())
    }

    /// Legs keep the order they were first seen in; lists of one kind, and all structs, merge into the slot of the first.
    fn join_iter(types: &mut dyn Iterator<Item = &Self>) -> Self {
        enum Slot { Leg(LogicalType), List(ListKind, LogicalType), Struct }
        let mut slots: Vec<Slot> = Vec::new();
        let mut structs: Vec<StructFields<Self>> = Vec::new();
        for ty in types {
            ty.visit_unencoded_legs(&mut |leg| {
                match leg {
                    Self::List { kind, element } => match slots.iter_mut().find_map(|slot| match slot { Slot::List(existing, old) if *existing == kind => Some(old), _ => None }) {
                        Some(old) => *old = old.join(&element),
                        None => slots.push(Slot::List(kind, *element)),
                    },
                    Self::Struct(children) => {
                        if structs.is_empty() { slots.push(Slot::Struct); }
                        structs.push(children);
                    }
                    other => if !slots.iter().any(|slot| matches!(slot, Slot::Leg(existing) if *existing == other)) { slots.push(Slot::Leg(other)); },
                }
            });
        }
        if slots.is_empty() { return Self::Nothing; }
        let mut merged_struct = (!structs.is_empty()).then(|| {
            let names: OrderedSet<&String> = structs.iter().flat_map(|fields| fields.keys()).collect();
            names.into_iter().map(|name| (name.clone(), Self::join_iter(&mut structs.iter().map(|fields| fields.get(name).unwrap_or(&Self::Null))))).collect::<StructFields<_>>()
        });
        Self::from_unencoded_legs(slots.into_iter().map(|slot| match slot {
            Slot::Leg(leg) => leg,
            Slot::List(kind, element) => Self::List { kind, element: Box::new(element) },
            Slot::Struct => Self::Struct(merged_struct.take().unwrap_or_default()),
        }))
    }

    /// Returns the computation type in the numeric/temporal promotion order.
    /// This is separate from the lattice join: joining `I32` and `I64` retains two legs.
    pub fn least_upper_bound(types: &[Self]) -> Option<Self> {
        let mut result: Option<Self> = None;
        let mut any_leg = false;
        let mut failed = false;
        for ty in types {
            ty.visit_unencoded_legs(&mut |leg| {
                any_leg = true;
                if failed || leg == Self::Null {
                    return;
                }
                match result.take() {
                    None => result = Some(leg),
                    Some(prev) => match (prev, leg) {
                        (Self::Scalar(left), Self::Scalar(right)) => match left.promote(&right) {
                            Some(promoted) => result = Some(Self::Scalar(promoted)),
                            None => failed = true,
                        },
                        _ => failed = true,
                    },
                }
            });
            if failed {
                return None;
            }
        }
        match result {
            Some(ty) => Some(ty),
            None => Some(if !any_leg { Self::Nothing } else { Self::Null }),
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Maybe(value) if !matches!(value.as_ref(), Self::Scalar(_) | Self::List { .. } | Self::Struct(_)) => {
                return Err(Anomaly::from_code(crate::errors::INVALID_TYPE, "Maybe requires a non-null monomorphic value type"));
            }
            Self::Maybe(value) => value.validate()?,
            Self::Union(legs) => {
                if legs.iter().filter(|leg| **leg != Self::Null).count() < 2 {
                    return Err(Anomaly::from_code(crate::errors::INVALID_TYPE, "A union requires at least two non-null legs"));
                }
                for leg in legs {
                    if !matches!(leg, Self::Null | Self::Scalar(_) | Self::List { .. } | Self::Struct(_)) || !leg.is_unencoded() {
                        return Err(Anomaly::from_code(crate::errors::INVALID_TYPE, "Union legs must be plain monomorphic types"));
                    }
                    leg.validate()?;
                }
            }
            Self::RunEndEncoded { value, .. } => {
                if matches!(value.as_ref(), Self::Nothing | Self::Null | Self::RunEndEncoded { .. }) {
                    return Err(Anomaly::from_code(crate::errors::INVALID_TYPE, "Invalid run-end value type"));
                }
                value.validate()?;
            }
            Self::List { kind, element } => {
                if matches!(kind, ListKind::FixedSizeList(size) if *size < 0) {
                    return Err(Anomaly::from_code(crate::errors::INVALID_TYPE, "Negative fixed-size list width"));
                }
                element.validate()?;
            }
            Self::Struct(children) => { for child in children.values() { child.validate()?; } }
            Self::Scalar(scalar) => scalar.validate()?,
            Self::Nothing | Self::Null => {}
        }
        Ok(())
    }
}

impl ScalarType {
    fn signed_width(&self) -> Option<u8> {
        match self { Self::I8 => Some(8), Self::I16 => Some(16), Self::I32 => Some(32), Self::I64 => Some(64), _ => None }
    }
    fn float_width(&self) -> Option<u8> {
        match self { Self::F16 => Some(16), Self::F32 => Some(32), Self::F64 => Some(64), _ => None }
    }
    fn is_integer(&self) -> bool { matches!(self, Self::I8 | Self::I16 | Self::I32 | Self::I64 | Self::U8 | Self::U16 | Self::U32 | Self::U64) }
    pub fn promote(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (left, right) if left.signed_width().is_some() && right.signed_width().is_some() => {
                Some(if left.signed_width()? >= right.signed_width()? { left.clone() } else { right.clone() })
            }
            (left, right) if left.float_width().is_some() && right.float_width().is_some() => {
                Some(if left.float_width()? >= right.float_width()? { left.clone() } else { right.clone() })
            }
            (left, right) if left.is_integer() && right.float_width().is_some() => Some(right.clone()),
            (left, right) if left.float_width().is_some() && right.is_integer() => Some(left.clone()),
            (left @ Self::Decimal { .. }, right) if right.is_integer() => Some(left.clone()),
            (left, right @ Self::Decimal { .. }) if left.is_integer() => Some(right.clone()),
            (Self::Decimal { .. }, right) if right.float_width().is_some() => Some(right.clone()),
            (left, Self::Decimal { .. }) if left.float_width().is_some() => Some(left.clone()),
            (Self::Decimal { precision: lp, scale: ls, .. }, Self::Decimal { precision: rp, scale: rs, .. }) => {
                let scale = (*ls).max(*rs);
                let integer_digits = lp.wrapping_sub(*ls).max(rp.wrapping_sub(*rs));
                let precision = integer_digits.wrapping_add(scale);
                let bit_width = if precision <= 9 { 32 } else if precision <= 18 { 64 } else if precision <= 38 { 128 } else { 256 };
                Some(Self::Decimal { precision, scale, bit_width })
            }
            (Self::Duration(left), Self::Duration(right)) => Some(Self::Duration((*left).max(*right))),
            (Self::Time { unit: left, .. }, Self::Time { unit: right, .. }) => {
                let unit = (*left).max(*right);
                let bit_width = if unit >= TimeUnit::Microsecond { 64 } else { 32 };
                Some(Self::Time { unit, bit_width })
            }
            (Self::Timestamp { unit: left, timezone: lz }, Self::Timestamp { unit: right, timezone: rz }) => {
                let timezone = match (lz, rz) {
                    (None, None) => None,
                    (Some(lz), Some(rz)) => Some(if lz == rz { lz.clone() } else { "Z".to_owned() }),
                    _ => return None,
                };
                Some(Self::Timestamp { unit: (*left).max(*right), timezone })
            }
            _ => None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        let invalid = match self {
            Self::FixedSizeBinary(width) => *width < 0,
            Self::Decimal { bit_width, .. } => !matches!(bit_width, 32 | 64 | 128 | 256),
            Self::Time { unit, bit_width } => *bit_width != if *unit >= TimeUnit::Microsecond { 64 } else { 32 },
            _ => false,
        };
        if invalid { Err(Anomaly::from_code(crate::errors::INVALID_TYPE, format!("Invalid scalar type {self:?}"))) } else { Ok(()) }
    }
}
