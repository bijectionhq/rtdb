//! The provider boundary for keyed identities.
//! A fresh HMAC context signs the concatenation of its updates under its original key.
//! The streaming and framing tests in `keyed_message` exercise this premise against the one-shot provider.

use crate::symmetric_primitives::{HmacSha256, HmacSha256Context};
use super::{place_with, row_with, value_with};

/// A digest that is still taking its message.
pub trait Running: Sized {
    fn take(&mut self, bytes: &[u8]);
    fn end(self) -> [u8; 32];
}

/// A key that starts an independent digest for each message.
pub trait Keyed<R: Running> {
    fn begin(&self) -> R;
}

impl Running for HmacSha256Context {
    fn take(&mut self, bytes: &[u8]) { self.update(bytes); }
    fn end(self) -> [u8; 32] { self.sign() }
}

impl Keyed<HmacSha256Context> for HmacSha256 {
    fn begin(&self) -> HmacSha256Context { self.context() }
}

fn sign_parts<R: Running, K: Keyed<R>, const N: usize>(key: &K, parts: [&[u8]; N]) -> [u8; 32] {
    let mut run = key.begin();
    let total: usize = parts.iter().map(|part| part.len()).sum();
    if total <= 128 {
        let mut buf = [0u8; 128];
        let mut offset = 0usize;
        for part in parts {
            let end = offset + part.len();
            if let Some(dst) = buf.get_mut(offset..end) {
                dst.copy_from_slice(part);
            }
            offset = end;
        }
        if let Some(slice) = buf.get(..total) {
            run.take(slice);
        }
    } else {
        for part in parts {
            run.take(part);
        }
    }
    run.end()
}

/// The digest of the row of `schema.table` whose key is `payload` of the kind `tag`.
pub fn row<R: Running, K: Keyed<R>>(key: &K, domain: &[u8], schema: &[u8], table: &[u8], tag: u8, payload: &[u8]) -> [u8; 32] {
    row_with(|parts| sign_parts(key, parts), domain, schema, table, tag, payload)
}

/// The digest of the place of `group` whose locality is `payload` of the kind `tag`.
pub fn place<R: Running, K: Keyed<R>>(key: &K, domain: &[u8], group: &[u8], tag: u8, payload: &[u8]) -> [u8; 32] {
    place_with(|parts| sign_parts(key, parts), domain, group, tag, payload)
}

/// The digest of `cell` under `name`, a column or a constraint of `schema.table`.
pub fn value<R: Running, K: Keyed<R>>(key: &K, domain: &[u8], schema: &[u8], table: &[u8], name: &[u8], cell: &[u8]) -> [u8; 32] {
    value_with(|parts| sign_parts(key, parts), domain, schema, table, name, cell)
}
