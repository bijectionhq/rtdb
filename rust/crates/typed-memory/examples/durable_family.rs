//! Run with cargo run -p rtdb-typed-memory --example durable_family.
//! Example keys are fixed for readability. Supply independent random
//! member keys and keep the directory secret outside the directory.
use std::{fs, io};
use rtdb_local_log::Directory;
use rtdb_value::timestamp::Timestamp;
use rtdb_typed_memory::{
    durable::LocalFamily,
    memory::{ForkShare, family::KeptCopy},
};

fn main() -> io::Result<()> {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let (scope, secret) = ([1; 16], [2; 32]);
    let (root, branch) = ([3; 16], [4; 16]);
    let mut store = LocalFamily::create(Directory::new(&path), scope, &secret, || Timestamp(100))?;
    let cut = store.transaction(|| Timestamp(100), |state| {
        state.create_root(root, [5; 32])?;
        state.fork(root, 0, KeptCopy { id: branch, token_key: [6; 32] }, ForkShare::Branch(None))?;
        let cut = state.member(branch).unwrap().cut();
        state.metadata = b"branch created".to_vec();
        Ok(cut)
    })?;
    drop(store);
    let reopened = LocalFamily::open(Directory::new(&path), scope, &secret, || Timestamp(100))?;
    let generation = reopened.sequence();
    reopened.observe(|snapshot| {
        assert_eq!(snapshot.root(branch), Some(root));
        assert_eq!(snapshot.member(branch).unwrap().cut(), cut);
        assert_eq!(snapshot.metadata, b"branch created");
    })?;
    assert_eq!(reopened.sequence(), generation);
    let mut reopened = reopened;
    reopened.checkpoint()?;
    assert_eq!(reopened.sequence(), generation);
    drop(reopened);
    let compacted = LocalFamily::open(Directory::new(&path), scope, &secret, || Timestamp(200))?;
    assert_eq!(compacted.sequence(), generation);
    assert_eq!(compacted.observe(|state| state.metadata.clone())?, b"branch created");
    drop(compacted);
    fs::remove_dir_all(path)
}
