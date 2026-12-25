//! Which fields a message has. A field that is not in the table of its message is refused and never passed over, because the
//! code that decodes a message drops it without a word.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a number names no field of a message.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Outside {
    /// The number carries evidence that this build cannot check.
    Extension,
    /// The message had such a field, or will have one.
    NoField,
}

/// Where `number` stands in `numbers`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !numbers@.contains(number),
    out matches Some(at) ==> at < numbers@.len() && numbers@[at as int] == number,
))]
fn find(numbers: &[u32], number: u32) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        at <= numbers@.len(),
        forall|i: int| 0 <= i < at ==> #[trigger] numbers@[i] != number,
        decreases numbers@.len() - at,
    ))]
    while at < numbers.len() {
        if numbers[at] == number {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// The place of the field `number` in the table `fields` of its message. A number of `extensions` is refused even where the
/// table has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> fields@.contains(number) && !extensions@.contains(number),
    out matches Ok(at) ==> at < fields@.len() && fields@[at as int] == number,
    (out matches Err(Outside::Extension)) <==> extensions@.contains(number),
))]
pub fn field_at(fields: &[u32], extensions: &[u32], number: u32) -> Result<usize, Outside> {
    if find(extensions, number).is_some() {
        return Err(Outside::Extension);
    }
    match find(fields, number) {
        Some(at) => Ok(at),
        None => Err(Outside::NoField),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_field_of_the_table_has_a_place() {
        assert_eq!(field_at(&[1, 3, 7], &[], 3), Ok(1));
        assert_eq!(field_at(&[1, 3, 7], &[], 2), Err(Outside::NoField));
        assert_eq!(field_at(&[], &[], 1), Err(Outside::NoField));
        assert_eq!(field_at(&[1, 3], &[3, 9], 3), Err(Outside::Extension));
        assert_eq!(field_at(&[1, 3], &[3, 9], 9), Err(Outside::Extension));
    }
}
