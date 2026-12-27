
use sha2::{Digest as _, Sha256};

pub fn anchor_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/anchor-namespace/v1").into() }
