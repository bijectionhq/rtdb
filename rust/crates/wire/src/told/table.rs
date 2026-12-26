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

#[cfg(verus_keep_ghost)]
verus! {

/// Tags reserved for evidence that cannot be checked by this build.
pub open spec fn excluded_fields(message: Seq<char>) -> Seq<u32> {
    if message == ".rtdb.cell.v1.RestoreDone"@ { seq![7u32, 8, 9, 10, 11] }
    else if message == ".rtdb.data.v1.EdepEvidence"@ { seq![2u32] }
    else if message == ".rtdb.data.v1.CutCertificate"@ { seq![17u32] }
    else if message == ".rtdb.data.v1.ReadPage"@ || message == ".rtdb.cell.v1.PoolWatchHead"@ { seq![12u32, 13] }
    else if message == ".rtdb.data.v1.OwnerFrame.Sealed"@ { seq![3u32, 4, 5] }
    else if message == ".rtdb.data.v1.Applied"@ || message == ".rtdb.cell.v1.ForkRequest"@ { seq![14u32] }
    else if message == ".rtdb.cell.v1.HeadEvidence"@ { seq![14u32, 15] }
    else if message == ".rtdb.cell.v1.ForkBirthEvidence"@ { seq![3u32] }
    else { Seq::empty() }
}

}

/// Numbers of a placed certificate, selected by the full protobuf name including its leading dot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= excluded_fields(message@)))]
pub fn adapter_extensions(message: &str) -> &'static [u32] {
    if message == ".rtdb.cell.v1.RestoreDone" { &[7, 8, 9, 10, 11] }
    else if message == ".rtdb.data.v1.EdepEvidence" { &[2] }
    else if message == ".rtdb.data.v1.CutCertificate" { &[17] }
    else if message == ".rtdb.data.v1.ReadPage" || message == ".rtdb.cell.v1.PoolWatchHead" { &[12, 13] }
    else if message == ".rtdb.data.v1.OwnerFrame.Sealed" { &[3, 4, 5] }
    else if message == ".rtdb.data.v1.Applied" || message == ".rtdb.cell.v1.ForkRequest" { &[14] }
    else if message == ".rtdb.cell.v1.HeadEvidence" { &[14, 15] }
    else if message == ".rtdb.cell.v1.ForkBirthEvidence" { &[3] }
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
    match find(fields, number) {
        Some(at) => Ok(at),
        None => Err(Outside::NoField),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_tags_override_their_descriptor_only_in_the_named_message() {
        let cases: &[(&str, &[u32])] = &[
            (".rtdb.data.v1.EdepEvidence", &[2]),
            (".rtdb.data.v1.CutCertificate", &[17]),
            (".rtdb.data.v1.ReadPage", &[12, 13]),
            (".rtdb.data.v1.OwnerFrame.Sealed", &[3, 4, 5]),
            (".rtdb.data.v1.Applied", &[14]),
            (".rtdb.cell.v1.PoolWatchHead", &[12, 13]),
            (".rtdb.cell.v1.HeadEvidence", &[14, 15]),
            (".rtdb.cell.v1.ForkBirthEvidence", &[3]),
            (".rtdb.cell.v1.ForkRequest", &[14]),
            (".rtdb.cell.v1.RestoreDone", &[7, 8, 9, 10, 11]),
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
