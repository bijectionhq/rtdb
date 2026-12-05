//! Which entities an erase by predicate names (rtdb-multi `PredicateEraseReachesDescendants`): those whose id lies in
//! one of its typed ranges. A predicate names ids, never iids, so it is evaluated where the id is read.

use serde::{Deserialize, Serialize};

use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, INVALID_TYPED_RANGE, TypedRange}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasePredicate {
    ranges: Vec<TypedRange>,
}

impl ErasePredicate {
    /// Refuses [`INVALID_TYPED_RANGE`] for no ranges, which name no entity.
    pub fn new(ranges: Vec<TypedRange>) -> Result<Self> {
        if ranges.is_empty() {
            return Err(Anomaly::incorrect(INVALID_TYPED_RANGE, "An erase predicate holds at least one range"));
        }
        Ok(Self { ranges })
    }

    /// The predicate over adapter keys: each byte range `[start, end)` names the string ids and the binary ids whose
    /// bytes lie in it, and the range with an empty start and no end names every id.
    pub fn over_keys(ranges: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>) -> Result<Self> {
        const STRING: u8 = 0;
        const BINARY: u8 = 4;
        let mut typed = Vec::new();
        for (start, end) in ranges {
            if start.is_empty() && end.is_none() {
                typed.push(TypedRange::new(Vec::new(), None)?);
                continue;
            }
            for tag in [STRING, BINARY] {
                let bound = |bytes: &[u8]| [&[tag][..], bytes].concat();
                typed.push(TypedRange::new(bound(&start), Some(end.as_deref().map_or_else(|| vec![tag + 1], bound)))?);
            }
        }
        Self::new(typed)
    }

    pub fn ranges(&self) -> &[TypedRange] { &self.ranges }

    pub fn matches(&self, id: &EntityId) -> bool {
        self.ranges.iter().any(|range| range.contains(id))
    }

    /// [`Self::matches`] over the id whose [`EntityId::handle_bytes`] are `handle`, for a reader that holds the
    /// encoding rather than the id.
    pub fn matches_handle(&self, handle: &[u8]) -> bool {
        self.ranges.iter().any(|range| range.contains_handle(handle))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string(text: &str) -> EntityId { EntityId::String(text.into()) }

    #[test]
    fn a_key_range_names_the_string_and_binary_ids_its_bytes_spell_and_no_other_type() {
        let predicate = ErasePredicate::over_keys([(b"s".to_vec(), Some(b"t".to_vec()))]).unwrap();
        for (id, named) in [
            (string("s"), true), (string("sz"), true), (string("t"), false), (string("a"), false),
            (EntityId::Binary(b"sa".to_vec()), true), (EntityId::Binary(b"u".to_vec()), false),
            (EntityId::Keyword(rtdb_value::id::Keyword::from_name("sa")), false), (EntityId::Integer(1), false),
        ] {
            assert_eq!(predicate.matches(&id), named, "{id:?}");
            assert_eq!(predicate.matches_handle(&id.handle_bytes()), named, "{id:?} by its handle");
        }
    }

    #[test]
    fn an_open_key_range_holds_every_string_above_its_start_and_the_whole_range_every_id() {
        let open = ErasePredicate::over_keys([(b"m".to_vec(), None)]).unwrap();
        assert!(open.matches(&string("zzz")) && !open.matches(&string("a")) && !open.matches(&EntityId::Integer(9)));
        let whole = ErasePredicate::over_keys([(Vec::new(), None)]).unwrap();
        assert!([string("a"), EntityId::Integer(-3), EntityId::Uuid([7; 16])].iter().all(|id| whole.matches(id)));
    }

    #[test]
    fn a_predicate_with_no_range_or_an_inverted_one_is_refused() {
        assert_eq!(ErasePredicate::new(Vec::new()).unwrap_err().code, INVALID_TYPED_RANGE);
        assert_eq!(ErasePredicate::over_keys([(b"t".to_vec(), Some(b"s".to_vec()))]).unwrap_err().code, INVALID_TYPED_RANGE);
    }

    #[test]
    fn a_typed_predicate_names_integer_ids_by_their_order() {
        let predicate = ErasePredicate::new(vec![
            TypedRange::between(&EntityId::Integer(-5), Some(&EntityId::Integer(5))).unwrap(),
        ]).unwrap();
        assert!(predicate.matches(&EntityId::Integer(-5)) && predicate.matches(&EntityId::Integer(4)));
        assert!(!predicate.matches(&EntityId::Integer(5)) && !predicate.matches(&string("0")));
    }
}
