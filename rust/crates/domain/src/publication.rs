//! Cell-ordered commitment shared by the staging directory and its clients.

use rtdb_value::hash::Digest;
use sha2::{Digest as _, Sha256};

#[derive(Clone)]
pub struct Manifest(Sha256);

impl Default for Manifest {
    fn default() -> Self {
        Self(Sha256::new_with_prefix(b"rtdb.tx/staged-publication/cell-manifest\0"))
    }
}

impl Manifest {
    /// Append in directory order. The directory uses inclusive endpoints, or None for Home.
    pub fn append(&mut self, endpoints: Option<(u64, u64)>, name: &[u8], part: &Digest) {
        match endpoints {
            None => self.0.update([0xfe]),
            Some((start, last)) => {
                self.0.update([0xff]);
                self.0.update(start.to_be_bytes());
                self.0.update(last.to_be_bytes());
            }
        }
        self.0.update((name.len() as u64).to_be_bytes());
        self.0.update(name);
        self.0.update(part);
    }

    pub fn finish(self) -> Digest {
        self.0.finalize().into()
    }
}
