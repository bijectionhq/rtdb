//! Cell-ordered commitment shared by the staging directory and its clients.

use rtdb_storage_encoding::hash::Digest;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header;
use header::Scope;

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
        let (scope, length) = header::frame(endpoints, name.len());
        match scope {
            Scope::Home(tag) => self.0.update(tag),
            Scope::Cell(tag, start, last) => {
                self.0.update(tag);
                self.0.update(start);
                self.0.update(last);
            }
        }
        self.0.update(length);
        self.0.update(name);
        self.0.update(part);
    }

    pub fn finish(self) -> Digest {
        self.0.finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::{Digest, Manifest};
    use sha2::{Digest as _, Sha256};

    #[test]
    fn manifest_frames_home_and_inclusive_cells_in_directory_order() {
        let mut manifest = Manifest::default();
        manifest.append(None, b"", &[9; 32]);
        manifest.append(Some((1, u64::MAX)), b"a\0b", &[7; 32]);
        manifest.append(Some((0, 0)), b"z", &[3; 32]);

        let mut expected = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/cell-manifest\0");
        expected.update([0xfe]);
        expected.update(0u64.to_be_bytes());
        expected.update([9; 32]);
        expected.update([0xff]);
        expected.update(1u64.to_be_bytes());
        expected.update(u64::MAX.to_be_bytes());
        expected.update(3u64.to_be_bytes());
        expected.update(b"a\0b");
        expected.update([7; 32]);
        expected.update([0xff]);
        expected.update([0; 16]);
        expected.update(1u64.to_be_bytes());
        expected.update(b"z");
        expected.update([3; 32]);
        let digest: Digest = expected.finalize().into();
        assert_eq!(manifest.finish(), digest);
    }
}
