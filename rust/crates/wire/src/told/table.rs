//! Which fields a message has. A field that is not in the table of its message is refused and never passed over, because the
//! code that decodes a message drops it without a word.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a number names no field of a message.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outside {
    /// The number carries evidence that this build cannot check.
    Extension,
    /// The message had such a field, or will have one.
    NoField,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Tags reserved for evidence that cannot be checked by this build.
pub open spec fn excluded_fields(message: Seq<char>) -> Seq<u32> {
    if message == ".rtdb.peer.observation.v1.RestoreDone"@ { seq![7u32, 8, 9, 10, 11] }
    else if message == ".rtdb.v1.tables.CutCertificate"@ { seq![17u32] }
    else if message == ".rtdb.v1.tables.ReadPage"@ || message == ".rtdb.peer.directory.v1.PoolWatchHead"@ { seq![12u32, 13] }
    else if message == ".rtdb.v1.tables.OwnerFrame.Sealed"@ { seq![3u32, 4, 5] }
    else if message == ".rtdb.v1.tables.Applied"@ { seq![14u32] }
    else if message == ".rtdb.peer.observation.v1.HeadEvidence"@ { seq![14u32, 15] }
    else if message == ".rtdb.peer.observation.v1.ForkBirthEvidence"@ { seq![3u32] }
    else { Seq::empty() }
}

}

/// Numbers of a placed certificate, selected by the full protobuf name including its leading dot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= excluded_fields(message@)))]
pub fn adapter_extensions(message: &str) -> &'static [u32] {
    if message == ".rtdb.peer.observation.v1.RestoreDone" { &[7, 8, 9, 10, 11] }
    else if message == ".rtdb.v1.tables.CutCertificate" { &[17] }
    else if message == ".rtdb.v1.tables.ReadPage" || message == ".rtdb.peer.directory.v1.PoolWatchHead" { &[12, 13] }
    else if message == ".rtdb.v1.tables.OwnerFrame.Sealed" { &[3, 4, 5] }
    else if message == ".rtdb.v1.tables.Applied" { &[14] }
    else if message == ".rtdb.peer.observation.v1.HeadEvidence" { &[14, 15] }
    else if message == ".rtdb.peer.observation.v1.ForkBirthEvidence" { &[3] }
    else { &[] }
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
    // Most messages declare consecutive fields starting at one. Check the actual tag even there.
    if number > 0 {
        let place = (number - 1) as usize;
        if place < fields.len() && fields[place] == number {
            return Ok(place);
        }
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
    fn dense_and_reordered_tables_give_extensions_precedence_over_the_numbered_slot() {
        for fields in [[1, 2, 3, 4], [4, 2, 3, 7], [3, 1, 9, 2]] {
            for number in [0, 1, 2, 3, 4, 7, 9, u32::MAX] {
                let expected = fields.iter().position(|&tag| tag == number).ok_or(Outside::NoField);
                assert_eq!(field_at(&fields, &[], number), expected);
                assert_eq!(field_at(&fields, &[number], number), Err(Outside::Extension));
            }
        }
    }

    #[test]
    fn certificate_tags_override_their_descriptor_only_in_the_named_message() {
        let cases: &[(&str, &[u32])] = &[
            (".rtdb.v1.tables.CutCertificate", &[17]),
            (".rtdb.v1.tables.ReadPage", &[12, 13]),
            (".rtdb.v1.tables.OwnerFrame.Sealed", &[3, 4, 5]),
            (".rtdb.v1.tables.Applied", &[14]),
            (".rtdb.peer.directory.v1.PoolWatchHead", &[12, 13]),
            (".rtdb.peer.observation.v1.HeadEvidence", &[14, 15]),
            (".rtdb.peer.observation.v1.ForkBirthEvidence", &[3]),
            (".rtdb.peer.observation.v1.RestoreDone", &[7, 8, 9, 10, 11]),
        ];
        for &(name, tags) in cases {
            let excluded = adapter_extensions(name);
            assert_eq!(excluded, tags);
            for &tag in tags {
                assert_eq!(field_at(tags, excluded, tag), Err(Outside::Extension));
            }
            assert!(adapter_extensions(name.trim_start_matches('.')).is_empty());
            assert!(adapter_extensions(&format!("{name}.Child")).is_empty());
        }
    }

    #[test]
    fn only_a_field_of_the_table_has_a_place() {
        assert_eq!(field_at(&[1, 3, 7], &[], 3), Ok(1));
        assert_eq!(field_at(&[1, 3, 7], &[], 2), Err(Outside::NoField));
        assert_eq!(field_at(&[], &[], 1), Err(Outside::NoField));
        assert_eq!(field_at(&[1, 3], &[3, 9], 3), Err(Outside::Extension));
        assert_eq!(field_at(&[1, 3], &[3, 9], 9), Err(Outside::Extension));
    }
}
