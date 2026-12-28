use rtdb_columnar::EntityIdRef;
use rtdb_storage_encoding::id::TableRef;

#[test]
fn a_borrowed_identity_keys_to_the_iid_of_its_owned_identity() {
    let iids = rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "docs"));
    for id in [
        EntityIdRef::String("spot"),
        EntityIdRef::Keyword("places/spot"),
        EntityIdRef::Integer(i64::MIN),
        EntityIdRef::Uuid([4; 16]),
        EntityIdRef::Binary(&[0, 1, 2]),
    ] {
        assert_eq!(id.iid_in(&iids), iids.of(&id.into_owned()), "{id:?}");
    }
}
