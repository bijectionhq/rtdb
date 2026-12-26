//! Run with cargo run -p rtdb-typed-memory --example durable_family.
//! Example keys are fixed for readability. Supply independent random
//! member keys and keep the directory secret outside the directory.
use std::{fs, io};
use rtdb_typed_memory::{
    durable::LocalFamily,
    memory::{ForkShare, family::KeptCopy},
};

fn main() -> io::Result<()> {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let (scope, secret) = ([1; 16], [2; 32]);
    let (root, branch) = ([3; 16], [4; 16]);
    let mut store = LocalFamily::create(&path, scope, &secret)?;
    let cut = store.transaction(|state| {
        state.create_root(root, [5; 32])?;
        state.fork(root, 0, KeptCopy { id: branch, token_key: [6; 32] }, ForkShare::Branch(None))?;
        let cut = state.members[&branch].cut();
        state.metadata = b"branch created".to_vec();
        Ok(cut)
    })?;
    drop(store);
    let reopened = LocalFamily::open(&path, scope, &secret)?;
    let snapshot = reopened.snapshot()?;
    assert_eq!(snapshot.families.root(branch), Some(root));
    assert_eq!(snapshot.members[&branch].cut(), cut);
    assert_eq!(snapshot.metadata, b"branch created");
    drop(reopened);
    fs::remove_dir_all(path)
}
