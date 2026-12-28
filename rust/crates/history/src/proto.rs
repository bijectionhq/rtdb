//! Protobuf fields for admission and restore. Writers emit the declaration's numbered fields in order.
//! Readers accept reordered fields and skip unknown ones, including bounded groups, as the schema reader did.
use rtdb_storage_encoding::proto_field::{put_bytes, put_number, put_signed};

type Read<T> = Result<T, &'static str>;

pub(crate) struct Fields<'a>(pub &'a [u8]);

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wire;
use wire::{Digit, Field, Wire};

impl<'a> Field<'a> {
    pub fn text(self) -> Read<String> {
        std::str::from_utf8(self.bytes()?).map(str::to_owned).map_err(|_| "Invalid UTF-8 field")
    }

    fn signed(self) -> Read<i64> {
        Ok(rtdb_scalar::varint::unzigzag(self.number()?))
    }
}

impl<'a> Fields<'a> {
    fn varint(&mut self) -> Read<u64> {
        let (mut held, mut index) = (0, 0);
        loop {
            let (&byte, rest) = self.0.split_first().ok_or("Truncated varint")?;
            self.0 = rest;
            match wire::digit(held, byte, index) {
                Digit::More(n, next) => (held, index) = (n, next),
                Digit::Last(value) => return Ok(value),
                Digit::Overflow => return Err("Varint overflow"),
            }
        }
    }

    fn take(&mut self, len: usize) -> Read<&'a [u8]> {
        let (bytes, rest) = self.0.split_at_checked(len).ok_or("Truncated field")?;
        self.0 = rest;
        Ok(bytes)
    }

    fn key(&mut self) -> Read<(u32, u32)> {
        let key = u32::try_from(self.varint()?).map_err(|_| "Invalid field key")?;
        wire::field_key(key).ok_or("Field zero")
    }

    fn value(&mut self, tag: u32, kind: u32, depth: u8) -> Read<Field<'a>> {
        match wire::wire_type(kind, depth) {
            Wire::Varint => return Ok(Field::Number(self.varint()?)),
            Wire::Skip(width) => { self.take(width)?; }
            Wire::Delimited => {
                let len = usize::try_from(self.varint()?).map_err(|_| "Field length overflow")?;
                return Ok(Field::Bytes(self.take(len)?));
            }
            Wire::Group(remaining) => loop {
                let (child, kind) = self.key()?;
                if wire::closes_group(tag, child, kind) { break; }
                self.value(child, kind, remaining)?;
            },
            Wire::Invalid => return Err("Invalid wire type or group nesting"),
        }
        Ok(Field::Other)
    }

    pub fn next(&mut self) -> Read<Option<(u32, Field<'a>)>> {
        if self.0.is_empty() { return Ok(None); }
        let (tag, wire) = self.key()?;
        Ok(Some((tag, self.value(tag, wire, 100)?)))
    }
}

#[derive(Default)]
pub(crate) struct Restored {
    pub cap: Option<i64>,
    pub position: Option<u64>,
    pub at: Option<u64>,
    pub root: Option<Vec<u8>>,
    pub scope_change: Option<RestoreScopeChange>,
    pub previous_marker: Option<u64>,
    pub marker_commit_micros: Option<i64>,
}

#[derive(Default)]
pub(crate) struct RestoreScopeChange {
    pub database: Option<Vec<u8>>,
    pub retry_digest: Option<Vec<u8>>,
    pub predecessor_epoch: Option<u64>,
    pub successor_epoch: Option<u64>,
    pub pool: Option<String>,
    pub cell: Option<String>,
    pub cut_time_micros: Option<i64>,
    pub proof: Option<Proof>,
}

#[derive(Default)]
pub(crate) struct RestoredCutSeal {
    pub frame_digest: Option<Vec<u8>>,
    pub sealed: Option<Vec<u8>>,
    pub frame: Option<Vec<u8>>,
}

pub(crate) struct RestoreGenesis {}
pub(crate) struct RestoreLoss {}

pub(crate) mod restore_scope_change {
    pub(crate) enum Proof {
        Genesis(super::RestoreGenesis),
        Exact(super::RestoredCutSeal),
        ForkBirth(Vec<u8>),
        DeclaredLoss(super::RestoreLoss),
    }
}
use restore_scope_change::Proof;

impl Restored {
    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(n) = self.cap { put_signed(&mut out, 8, n); }
        if let Some(n) = self.position { put_number(&mut out, 16, n); }
        if let Some(n) = self.at { put_number(&mut out, 24, n); }
        if let Some(b) = &self.root { put_bytes(&mut out, 34, b); }
        if let Some(s) = &self.scope_change { put_bytes(&mut out, 50, &s.encode_to_vec()); }
        if let Some(n) = self.previous_marker { put_number(&mut out, 56, n); }
        if let Some(n) = self.marker_commit_micros { put_signed(&mut out, 64, n); }
        out
    }

    pub fn decode(bytes: &[u8]) -> Read<Self> {
        let mut fields = Fields(bytes);
        let mut record = Self::default();
        while let Some((tag, field)) = fields.next()? {
            match tag {
                1 => record.cap = Some(field.signed()?),
                2 => record.position = Some(field.number()?),
                3 => record.at = Some(field.number()?),
                4 => record.root = Some(field.bytes()?.to_vec()),
                6 => record.scope_change.get_or_insert_default().merge(field.bytes()?)?,
                7 => record.previous_marker = Some(field.number()?),
                8 => record.marker_commit_micros = Some(field.signed()?),
                _ => {}
            }
        }
        Ok(record)
    }
}

impl RestoreScopeChange {
    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(b) = &self.database { put_bytes(&mut out, 10, b); }
        if let Some(b) = &self.retry_digest { put_bytes(&mut out, 18, b); }
        if let Some(n) = self.predecessor_epoch { put_number(&mut out, 24, n); }
        if let Some(n) = self.successor_epoch { put_number(&mut out, 32, n); }
        if let Some(s) = &self.pool { put_bytes(&mut out, 42, s.as_bytes()); }
        if let Some(s) = &self.cell { put_bytes(&mut out, 50, s.as_bytes()); }
        if let Some(n) = self.cut_time_micros { put_signed(&mut out, 56, n); }
        match &self.proof {
            Some(Proof::Genesis(_)) => put_bytes(&mut out, 66, &[]),
            Some(Proof::Exact(seal)) => {
                let mut nested = Vec::new();
                if let Some(b) = &seal.frame_digest { put_bytes(&mut nested, 10, b); }
                if let Some(b) = &seal.sealed { put_bytes(&mut nested, 18, b); }
                if let Some(b) = &seal.frame { put_bytes(&mut nested, 26, b); }
                put_bytes(&mut out, 74, &nested);
            }
            Some(Proof::ForkBirth(b)) => put_bytes(&mut out, 82, b),
            Some(Proof::DeclaredLoss(_)) => put_bytes(&mut out, 90, &[]),
            None => {}
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Read<Self> {
        let mut scope = Self::default();
        scope.merge(bytes)?;
        Ok(scope)
    }

    fn merge(&mut self, bytes: &[u8]) -> Read<()> {
        let mut fields = Fields(bytes);
        while let Some((tag, field)) = fields.next()? {
            match tag {
                1 => self.database = Some(field.bytes()?.to_vec()),
                2 => self.retry_digest = Some(field.bytes()?.to_vec()),
                3 => self.predecessor_epoch = Some(field.number()?),
                4 => self.successor_epoch = Some(field.number()?),
                5 => self.pool = Some(field.text()?),
                6 => self.cell = Some(field.text()?),
                7 => self.cut_time_micros = Some(field.signed()?),
                8 | 11 => {
                    let mut empty = Fields(field.bytes()?);
                    while empty.next()?.is_some() {}
                    self.proof = Some(if tag == 8 { Proof::Genesis(RestoreGenesis {}) } else { Proof::DeclaredLoss(RestoreLoss {}) });
                }
                9 => {
                    let mut seal = match self.proof.take() {
                        Some(Proof::Exact(seal)) => seal,
                        _ => RestoredCutSeal::default(),
                    };
                    let mut nested = Fields(field.bytes()?);
                    while let Some((tag, value)) = nested.next()? {
                        match tag {
                            1 => seal.frame_digest = Some(value.bytes()?.to_vec()),
                            2 => seal.sealed = Some(value.bytes()?.to_vec()),
                            3 => seal.frame = Some(value.bytes()?.to_vec()),
                            _ => {}
                        }
                    }
                    self.proof = Some(Proof::Exact(seal));
                }
                10 => self.proof = Some(Proof::ForkBirth(field.bytes()?.to_vec())),
                _ => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_one_payload_bit_fits_in_the_tenth_byte() {
        let mut bytes = [0xff; 10];
        bytes[9] = 1;
        assert_eq!(Fields(&bytes).varint(), Ok(u64::MAX));
        bytes[9] = 2;
        assert_eq!(Fields(&bytes).varint(), Err("Varint overflow"));
        assert_eq!(Fields(&bytes[..9]).varint(), Err("Truncated varint"));
        let mut input = Fields(&[0x80, 0, 8]);
        assert_eq!(input.varint(), Ok(0));
        assert_eq!(input.0, &[8]);
    }

    #[test]
    fn a_group_consumes_only_its_matching_end_at_the_right_depth() {
        let mut input = Fields(&[11, 19, 20, 12, 8, 42]);
        assert!(matches!(input.next(), Ok(Some((1, Field::Other)))));
        assert!(matches!(input.next(), Ok(Some((1, Field::Number(42))))));
        for bytes in [&[11, 20][..], &[12], &[7], &[14], &[15]] {
            assert!(Fields(bytes).next().is_err());
        }
        let mut nested = vec![11; 100];
        nested.extend([12; 100]);
        assert!(Fields(&nested).next().is_ok());
        nested.insert(0, 11);
        nested.push(12);
        assert!(Fields(&nested).next().is_err());
    }
}
