use std::fmt;
use crate::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entity;
pub use entity::{EntityId, Keyword, TypedRange};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod id_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod handle;
pub use handle::Handle;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table;
pub use table::TableRef;

impl Keyword {
    /// Accepts a Clojure keyword spelling, with or without its leading colon.
    pub fn parse(value: impl AsRef<str>) -> Result<Self> {
        let value = value.as_ref();
        let (_, name) = value.split_at(id_step::name_start(value.as_bytes()));
        if !id_step::keyword_spelled(name.as_bytes(), name.chars().any(char::is_whitespace)) {
            return Err(Anomaly::from_code(crate::errors::INVALID_KEYWORD, "Invalid keyword spelling"));
        }
        Ok(Self::named(name.to_owned()))
    }
    pub fn retained_bytes(&self) -> usize { self.0.capacity() }
    pub fn from_name(name: impl crate::error::Wording) -> Self { Self::named(name.worded()) }
}

impl From<String> for Keyword { fn from(value: String) -> Self { Self::from_name(value) } }
impl From<Keyword> for String {
    fn from(value: Keyword) -> Self { value.into_text() }
}
impl fmt::Display for Keyword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, ":{}", self.as_str()) }
}

impl EntityId {
    #[cfg(feature = "arrow")]
    pub fn as_value(&self) -> crate::value::Value {
        match self {
            Self::String(value) => crate::value::Value::Utf8(value.clone()),
            Self::Keyword(value) => crate::value::Value::Keyword(value.clone()),
            Self::Integer(value) => crate::value::Value::I64(*value),
            Self::Uuid(value) => crate::value::Value::Uuid(*value),
            Self::Binary(value) => crate::value::Value::Binary(value.clone()),
        }
    }

    pub fn from_handle_bytes(handle: &[u8]) -> Result<Self> {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_HANDLE, "Invalid complete typed identity");
        let text = |bytes| std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| invalid());
        Ok(match Handle::split(handle).ok_or_else(invalid)? {
            Handle::String(value) => Self::String(text(value)?),
            Handle::Keyword(value) => Self::Keyword(Keyword::from_name(text(value)?)),
            Handle::Integer(value) => Self::Integer(value),
            Handle::Uuid(value) => Self::Uuid(id_step::uuid_bytes(value).ok_or_else(invalid)?),
            Handle::Binary(value) => Self::Binary(value.to_vec()),
        })
    }

    pub fn retained_bytes(&self) -> usize {
        match self {
            Self::String(value) => value.capacity(),
            Self::Keyword(value) => value.retained_bytes(),
            Self::Binary(value) => value.capacity(),
            Self::Integer(_) | Self::Uuid(_) => 0,
        }
    }

    pub fn uuid(value: &str) -> Result<Self> {
        uuid::Uuid::parse_str(value).map(|value| Self::Uuid(*value.as_bytes()))
            .map_err(|_| Anomaly::invalid_entity_id("Invalid UUID ID"))
    }
}

/// The refusal of a typed range that holds no id: its end at or below its start.
pub const INVALID_TYPED_RANGE: &str = "rtdb/invalid-typed-range";

impl TypedRange {
    /// `[start, end)` over encodings; no `end` is unbounded. Refuses [`INVALID_TYPED_RANGE`] unless `start < end`.
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        Self::stated(start, end).map_err(|fault| Anomaly::from_code(crate::errors::INVALID_TYPED_RANGE, fault.text()))
    }

    /// `[start, end)` between two ids of one type; refuses [`INVALID_TYPED_RANGE`] for ids of two types, whose range
    /// would hold every id of each type between theirs. A range over every id of a type is [`Self::new`] over its tag.
    pub fn between(start: &EntityId, end: Option<&EntityId>) -> Result<Self> {
        Self::among(start, end).map_err(|fault| Anomaly::from_code(crate::errors::INVALID_TYPED_RANGE, fault.text()))
    }
}

impl TableRef {
    pub fn new(schema: impl crate::error::Wording, table: impl crate::error::Wording) -> Self {
        Self { schema: schema.worded(), table: table.worded() }
    }

    pub fn parse(value: &str) -> Result<Self> {
        let (schema, table) = value.split_once('.').unwrap_or(("public", value));
        let spelled = |part: &str| id_step::part_spelled(part.as_bytes(), b'/');
        if !id_step::at_most_once(value.as_bytes(), b'.') || !spelled(schema) || !spelled(table) {
            return Err(Self::invalid(value));
        }
        Ok(Self::new(schema, table))
    }

    fn invalid(value: &str) -> Anomaly {
        Anomaly::from_code(crate::errors::INVALID_TABLE_REF, format!("Invalid table reference: '{value}'"))
            .with_context("table-ref", value.into())
    }

    pub fn schema_and_table(&self) -> String { format!("{}/{}", self.schema, self.table) }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}.{}", self.schema, self.table) }
}

#[cfg(test)]
mod typed_range_tests {
    use std::cmp::Ordering;

    use super::*;

    /// Boundary ids of every type: integers at both edges of each byte width and of the sign, strings and keywords
    /// with shared prefixes, embedded NULs and multi-byte characters, and uuids and binaries at their extremes.
    fn boundaries() -> Vec<EntityId> {
        let texts = ["", "\0", "\0\0", "a", "a\0", "a\0b", "a\u{1}", "ab", "abc", "b", "z\u{7f}", "\u{80}", "é", "\u{ffff}", "\u{10ffff}"];
        let mut ids = Vec::new();
        for value in [i64::MIN, i64::MIN + 1, -(1 << 32), -(1 << 31) - 1, -(1 << 31), -65_536, -256, -255, -2, -1, 0, 1, 2, 255, 256,
            65_535, (1 << 31) - 1, 1 << 31, 1 << 32, i64::MAX - 1, i64::MAX]
        {
            ids.push(EntityId::Integer(value));
        }
        for text in texts {
            ids.push(EntityId::String(text.to_owned()));
            if !text.is_empty() { ids.push(EntityId::Keyword(Keyword::from_name(text))); }
        }
        for bytes in [[0; 16], { let mut low = [0; 16]; low[15] = 1; low }, { let mut high = [0; 16]; high[0] = 0x80; high }, [0xff; 16]] {
            ids.push(EntityId::Uuid(bytes));
        }
        for bytes in [&[][..], &[0], &[0, 0], &[0, 1], &[1], &[0x7f], &[0x80], &[0xff], &[0xff, 0]] {
            ids.push(EntityId::Binary(bytes.to_vec()));
        }
        ids
    }

    /// `count` ids drawn from a fixed xorshift seed, spread over every type.
    fn drawn(count: usize) -> Vec<EntityId> {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || { state ^= state << 13; state ^= state >> 7; state ^= state << 17; state };
        (0..count).map(|_| {
            let word = next();
            let short = |word: u64| (0..word % 5).map(|shift| (word >> (8 * shift)) as u8).collect::<Vec<u8>>();
            match word % 5 {
                0 => EntityId::String(short(next()).into_iter().map(|byte| char::from(byte % 0x80)).collect()),
                1 => EntityId::Keyword(Keyword::from_name(format!("k{}", next() % 1000))),
                2 => EntityId::Integer(next() as i64 >> (next() % 64)),
                3 => EntityId::Uuid([next().to_be_bytes(), next().to_be_bytes()].concat().try_into().unwrap()),
                _ => EntityId::Binary(short(next())),
            }
        }).collect()
    }

    fn corpus() -> Vec<EntityId> { boundaries().into_iter().chain(drawn(400)).collect() }

    #[test]
    fn borrowed_handle_parts_match_the_complete_encoding() {
        for id in boundaries() {
            let mut word = [0xff; 8];
            let (tag, payload) = id.handle_parts(&mut word);
            assert_eq!(id.handle_bytes().split_first(), Some((&tag, payload)));
        }
    }

    #[test]
    fn the_typed_encodings_byte_order_is_the_ids_order() {
        let ids = corpus();
        for left in &ids {
            assert_eq!(&EntityId::from_handle_bytes(&left.handle_bytes()).unwrap(), left, "the encoding decodes to its id");
            for right in &ids {
                assert_eq!(left.handle_bytes().cmp(&right.handle_bytes()), left.cmp(right), "{left:?} against {right:?}");
            }
        }
        assert_eq!(EntityId::Integer(-1).cmp(&EntityId::Integer(0)), Ordering::Less, "the id order is the integers' own");
    }

    #[test]
    fn a_typed_range_holds_exactly_the_ids_between_its_bounds() {
        let ids = boundaries();
        for lo in &ids {
            for hi in ids.iter().filter(|hi| *hi > lo && std::mem::discriminant(*hi) == std::mem::discriminant(lo)) {
                let range = TypedRange::between(lo, Some(hi)).unwrap();
                let open = TypedRange::between(lo, None).unwrap();
                for id in &ids {
                    assert_eq!(range.contains(id), lo <= id && id < hi, "{id:?} in [{lo:?}, {hi:?})");
                    assert_eq!(open.contains(id), lo <= id, "{id:?} in [{lo:?}, ..)");
                }
            }
        }
    }

    #[test]
    fn a_typed_range_over_one_tag_holds_every_id_of_that_type_alone() {
        let integers = TypedRange::new(vec![2], Some(vec![3])).unwrap();
        for id in corpus() {
            assert_eq!(integers.contains(&id), matches!(id, EntityId::Integer(_)), "{id:?}");
        }
        let everything = TypedRange::new(Vec::new(), None).unwrap();
        assert!(corpus().iter().all(|id| everything.contains(id)));
    }

    #[test]
    fn a_typed_range_between_ids_of_different_types_is_refused() {
        let refused = TypedRange::between(&EntityId::String("a".into()), Some(&EntityId::Integer(1))).unwrap_err();
        assert_eq!(refused.code.name, INVALID_TYPED_RANGE);
        assert!(TypedRange::between(&EntityId::Integer(1), Some(&EntityId::Integer(2))).is_ok());
        assert!(TypedRange::between(&EntityId::Integer(1), None).is_ok(), "an open range holds every id above its start");
    }

    #[test]
    fn a_typed_range_whose_end_is_not_above_its_start_is_refused() {
        for (start, end) in [(vec![2], vec![2]), (vec![3], vec![2]), (vec![2, 0], vec![2])] {
            assert_eq!(TypedRange::new(start, Some(end)).unwrap_err().code.name, INVALID_TYPED_RANGE);
        }
    }
}
