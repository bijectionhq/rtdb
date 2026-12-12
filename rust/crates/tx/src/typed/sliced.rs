//! Canonical qualifiers beside the ordinary protobuf of a request or publication part.

use rtdb_typed::{fence::FenceNamespace, model::PlaceBy, submit::Mutation};

const PREFIX: &[u8] = b"\0rtdb/sliced-operations/v1\0";
const ITEM_BYTES: usize = 8 + 32;

pub(crate) fn qualify<'a>(ops: impl Iterator<Item = &'a Mutation>, payload: Vec<u8>) -> Vec<u8> {
    let mut qualifiers = Vec::new();
    for (ordinal, op) in ops.enumerate() {
        if let Some(namespace) = op.definition().and_then(|def| def.place_by.as_ref()).and_then(PlaceBy::tenancy_namespace) {
            qualifiers.extend_from_slice(&(ordinal as u64).to_be_bytes());
            qualifiers.extend_from_slice(&namespace.0);
        }
    }
    if qualifiers.is_empty() { return payload; }
    [PREFIX, &(qualifiers.len() as u64).to_be_bytes(), qualifiers.as_slice(), payload.as_slice()].concat()
}

pub(crate) fn open(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let Some(extended) = bytes.strip_prefix(PREFIX) else { return Some((&[], bytes)); };
    let (length, rest) = extended.split_first_chunk::<8>()?;
    let length = usize::try_from(u64::from_be_bytes(*length)).ok()?;
    if length == 0 || length % ITEM_BYTES != 0 { return None; }
    rest.split_at_checked(length)
}

pub(crate) fn restore<'a>(mut ops: impl Iterator<Item = &'a mut Mutation>, qualifiers: &[u8]) -> Option<()> {
    let mut next = 0;
    for entry in qualifiers.chunks_exact(ITEM_BYTES) {
        let (ordinal, namespace) = entry.split_first_chunk::<8>()?;
        let ordinal = usize::try_from(u64::from_be_bytes(*ordinal)).ok()?;
        let def = ops.nth(ordinal.checked_sub(next)?)?.definition_mut()?;
        if def.place_by.as_ref() != Some(&PlaceBy::place()) { return None; }
        def.place_by = Some(PlaceBy::sliced(FenceNamespace(namespace.try_into().ok()?)));
        next = ordinal.checked_add(1)?;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::{model::{TableDef, TableName}, submit::Submit};

    #[test]
    fn staged_and_ordered_sliced_definitions_bind_the_namespace() {
        let ops = |namespace| vec![Mutation::Define(TableDef {
            table: TableName::new("app", "custody").unwrap(), columns: vec![], indexes: vec![],
            valid_time: false, expires: false, place_by: Some(PlaceBy::sliced(FenceNamespace([namespace; 32]))),
        })];
        let request = |namespace| crate::transact::GuardedWrite::adapter([1; 32], Submit {
            database_id: [2; 32], retry_key: vec![3; 16], guards: vec![], ops: ops(namespace), alternative: None, within: None,
        });
        let part = crate::publication::Part::new(vec![], ops(4), None).unwrap();
        assert_ne!(part.encode(), crate::publication::Part::new(vec![], ops(5), None).unwrap().encode());
        assert_eq!(crate::publication::Part::decode(&part.encode()).unwrap(), part);
        let left = request(4);
        let right = request(5);
        let canonical = left.canonical_request().unwrap();
        let recovered = canonical.decode().unwrap();
        assert_eq!(recovered.adapter_submit().unwrap().1.ops, ops(4));
        assert_ne!(canonical, right.canonical_request().unwrap());
        assert_ne!(crate::adapter::fingerprint(left.adapter_submit().unwrap().1).unwrap(),
            crate::adapter::fingerprint(right.adapter_submit().unwrap().1).unwrap());
    }
}
