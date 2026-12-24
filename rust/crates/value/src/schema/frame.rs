//! The bytes and identity of one persisted family.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SchemaId(pub [u8; 32]);

/// One family name, exact schema identity and payload. The schema type
/// selects the encoder or decoder at the call site.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Framed {
    family: String,
    schema: SchemaId,
    bytes: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Framed {
        pub closed spec fn fields(&self) -> (Seq<char>, [u8; 32], Seq<u8>) {
            (self.family@, self.schema.0, self.bytes@)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Framed {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.fields() == (family@, schema.0, bytes@),
    ))]
    pub fn from_parts(family: String, schema: SchemaId, bytes: Vec<u8>) -> Self {
        Self { family, schema, bytes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.fields().0,))]
    pub fn family(&self) -> &str { self.family.as_str() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.fields().1,))]
    pub fn schema(&self) -> SchemaId { self.schema }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.fields().2,))]
    pub fn bytes(&self) -> &[u8] { self.bytes.as_slice() }
}

pub(super) enum Mismatch {
    Family,
    Schema,
}

impl Framed {
    /// Select only this family's exact current descriptor. A wrong
    /// family is reported first even if the descriptor also differs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out == Err(Mismatch::Family)) == (self.fields().0 != family@),
        (out == Err(Mismatch::Schema)) == (self.fields().0 == family@ && self.fields().1 != schema.0),
        (out is Ok) == (self.fields().0 == family@ && self.fields().1 == schema.0),
        out matches Ok(bytes) ==> bytes@ == self.fields().2,
    ))]
    pub(super) fn open_as(&self, family: &str, schema: SchemaId) -> Result<&[u8], Mismatch> {
        if self.family() != family { return Err(Mismatch::Family); }
        if self.schema.0 != schema.0 { return Err(Mismatch::Schema); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.schema.0 =~= schema.0); }
        Ok(self.bytes())
    }
}
