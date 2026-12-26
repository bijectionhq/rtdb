//! Run with cargo run -p rtdb-typed-memory --example family_image.
//! The caller keeps live token keys outside the plaintext image.
use std::collections::BTreeMap;
use rtdb_typed_memory::memory::{ForkShare, MemoryDatabase, family::{Families, KeptCopy}};
use rtdb_value::error::Anomaly;

fn main() -> Result<(), Anomaly> {
    let (parent, branch) = ([1; 16], [2; 16]);
    let keys = BTreeMap::from([(parent, [3; 32]), (branch, [4; 32])]);
    let mut directory = Families::default();
    let root = MemoryDatabase::create(parent, keys[&parent]);
    directory.register_root(&root, None)?;
    let copy = directory.fork(&root, 0, KeptCopy { id: branch, token_key: keys[&branch] }, ForkShare::Branch(None))?;
    let image = directory.export_full_snapshot_bytes([&root, &copy])?;
    let (restored, members) = Families::from_full_snapshot_bytes(&keys, &image)?;
    assert_eq!(restored.next_reservation(), directory.next_reservation());
    assert!(restored.next_reservation().is_some());
    assert_eq!(restored.root(branch), Some(parent));
    assert_eq!(members[&branch].cut(), copy.cut());
    Ok(())
}
