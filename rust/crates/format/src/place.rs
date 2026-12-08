//! A typed row's storage key: its place and its id. A row's identity is both, so the same id at two places names two
//! rows, and places group into families by their bytes up to the member separator.

/// The family a place belongs to: its bytes up to the member separator, a zero byte.
pub fn family_of(place: &[u8]) -> &[u8] {
    place.iter().position(|byte| *byte == 0).map_or(place, |end| &place[..end])
}

/// The storage key of the row `id` at `place`: a row's identity is its place and its id, so the same id at two places
/// names two rows. The key is the place's length (two bytes, big-endian), the place, then the id.
pub fn row_key(place: &[u8], id: &[u8]) -> Vec<u8> {
    let length = u16::try_from(place.len()).unwrap_or(u16::MAX);
    let mut key = Vec::with_capacity(2 + place.len() + id.len());
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(place);
    key.extend_from_slice(id);
    key
}

/// The place and id a storage key names.
pub fn split_key(key: &[u8]) -> Option<(&[u8], &[u8])> {
    let length = usize::from(u16::from_be_bytes(key.get(..2)?.try_into().ok()?));
    let place = key.get(2..2 + length)?;
    Some((place, &key[2 + length..]))
}
