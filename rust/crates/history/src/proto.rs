//! Protobuf fields for admission and restore. Writers emit the declaration's numbered fields in order.
//! Readers accept reordered fields and skip unknown ones, including bounded groups, as the schema reader did.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::proto_field::{put_bytes, put_number, put_signed};
use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

type Read<T> = Result<T, &'static str>;

pub(crate) struct Fields<'a>(pub &'a [u8]);

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wire;
use wire::{Digit, Field, Wire};

impl<'a> Field<'a> {
    pub fn text(self) -> Read<String> {
        std::str::from_utf8(self.bytes()?).map(str::to_owned).map_err(|_| "Invalid UTF-8 field")
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Field<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Field::Number(code) => out == Ok::<i64, &'static str>(varint::decoded_signed(code)),
        _ => out is Err,
    }))]
    fn signed(self) -> Read<i64> {
        Ok(varint::unzigzag(self.number()?))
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod restore_scope_change;
pub(crate) use restore_scope_change::{RestoreGenesis, RestoreLoss, RestoredCutSeal};
use restore_scope_change::{
    Evidence, Proof, Record, Scope, Seal, evidence_field, evidence_key, prior_seal,
    record_field, record_key, scope_field, scope_key, seal_field, seal_key,
};

impl Restored {
    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(n) = self.cap { put_signed(&mut out, record_key(Record::Cap), n); }
        if let Some(n) = self.position { put_number(&mut out, record_key(Record::Position), n); }
        if let Some(n) = self.at { put_number(&mut out, record_key(Record::At), n); }
        if let Some(b) = &self.root { put_bytes(&mut out, record_key(Record::Root), b); }
        if let Some(s) = &self.scope_change { put_bytes(&mut out, record_key(Record::Scope), &s.encode_to_vec()); }
        if let Some(n) = self.previous_marker { put_number(&mut out, record_key(Record::PreviousMarker), n); }
        if let Some(n) = self.marker_commit_micros { put_signed(&mut out, record_key(Record::MarkerTime), n); }
        out
    }

    pub fn decode(bytes: &[u8]) -> Read<Self> {
        let mut fields = Fields(bytes);
        let mut record = Self::default();
        while let Some((tag, field)) = fields.next()? {
            record.read_field(tag, field)?;
        }
        Ok(record)
    }

    fn read_field(&mut self, tag: u32, field: Field<'_>) -> Read<()> {
        match record_field(tag) {
            Some(Record::Cap) => self.cap = Some(field.signed()?),
            Some(Record::Position) => self.position = Some(field.number()?),
            Some(Record::At) => self.at = Some(field.number()?),
            Some(Record::Root) => self.root = Some(field.bytes()?.to_vec()),
            Some(Record::Scope) => self.scope_change.get_or_insert_default().merge(field.bytes()?)?,
            Some(Record::PreviousMarker) => self.previous_marker = Some(field.number()?),
            Some(Record::MarkerTime) => self.marker_commit_micros = Some(field.signed()?),
            None => {}
        }
        Ok(())
    }
}

impl RestoreScopeChange {
    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(b) = &self.database { put_bytes(&mut out, scope_key(Scope::Database), b); }
        if let Some(b) = &self.retry_digest { put_bytes(&mut out, scope_key(Scope::RetryDigest), b); }
        if let Some(n) = self.predecessor_epoch { put_number(&mut out, scope_key(Scope::Predecessor), n); }
        if let Some(n) = self.successor_epoch { put_number(&mut out, scope_key(Scope::Successor), n); }
        if let Some(s) = &self.pool { put_bytes(&mut out, scope_key(Scope::Pool), s.as_bytes()); }
        if let Some(s) = &self.cell { put_bytes(&mut out, scope_key(Scope::Cell), s.as_bytes()); }
        if let Some(n) = self.cut_time_micros { put_signed(&mut out, scope_key(Scope::CutTime), n); }
        Proof::append(self.proof.as_ref(), &mut out);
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
            self.read_field(tag, field)?;
        }
        Ok(())
    }

    fn read_field(&mut self, tag: u32, field: Field<'_>) -> Read<()> {
        match scope_field(tag) {
            Some(Scope::Database) => self.database = Some(field.bytes()?.to_vec()),
            Some(Scope::RetryDigest) => self.retry_digest = Some(field.bytes()?.to_vec()),
            Some(Scope::Predecessor) => self.predecessor_epoch = Some(field.number()?),
            Some(Scope::Successor) => self.successor_epoch = Some(field.number()?),
            Some(Scope::Pool) => self.pool = Some(field.text()?),
            Some(Scope::Cell) => self.cell = Some(field.text()?),
            Some(Scope::CutTime) => self.cut_time_micros = Some(field.signed()?),
            None => self.read_proof(tag, field)?,
        }
        Ok(())
    }

    fn read_proof(&mut self, tag: u32, field: Field<'_>) -> Read<()> {
        let Some(arm) = evidence_field(tag) else { return Ok(()) };
        let bytes = field.bytes()?;
        self.proof = Some(match arm {
            Evidence::Genesis => { empty_message(bytes)?; Proof::Genesis(RestoreGenesis {}) }
            Evidence::DeclaredLoss => { empty_message(bytes)?; Proof::DeclaredLoss(RestoreLoss {}) }
            Evidence::ForkBirth => Proof::ForkBirth(bytes.to_vec()),
            Evidence::Exact => {
                let mut seal = prior_seal(self.proof.take());
                seal.merge(bytes)?;
                Proof::Exact(seal)
            }
        });
        Ok(())
    }
}

fn empty_message(bytes: &[u8]) -> Read<()> {
    let mut fields = Fields(bytes);
    while fields.next()?.is_some() {}
    Ok(())
}

impl Proof {
    fn append(proof: Option<&Self>, out: &mut Vec<u8>) {
        let Some(proof) = proof else { return };
        match proof {
            Self::Genesis(_) => put_bytes(out, evidence_key(Evidence::Genesis), &[]),
            Self::Exact(seal) => put_bytes(out, evidence_key(Evidence::Exact), &seal.encode_to_vec()),
            Self::ForkBirth(b) => put_bytes(out, evidence_key(Evidence::ForkBirth), b),
            Self::DeclaredLoss(_) => put_bytes(out, evidence_key(Evidence::DeclaredLoss), &[]),
        }
    }
}

impl RestoredCutSeal {
    fn encode_to_vec(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(b) = &self.frame_digest { put_bytes(&mut out, seal_key(Seal::FrameDigest), b); }
        if let Some(b) = &self.sealed { put_bytes(&mut out, seal_key(Seal::Sealed), b); }
        if let Some(b) = &self.frame { put_bytes(&mut out, seal_key(Seal::Frame), b); }
        out
    }

    fn merge(&mut self, bytes: &[u8]) -> Read<()> {
        let mut fields = Fields(bytes);
        while let Some((tag, field)) = fields.next()? {
            match seal_field(tag) {
                Some(Seal::FrameDigest) => self.frame_digest = Some(field.bytes()?.to_vec()),
                Some(Seal::Sealed) => self.sealed = Some(field.bytes()?.to_vec()),
                Some(Seal::Frame) => self.frame = Some(field.bytes()?.to_vec()),
                None => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_exact_seal_distinguishes_absent_fields_from_empty_bytes() {
        let empty = [74, 0];
        let present = [74, 6, 10, 0, 18, 0, 26, 0];
        let mut scope = RestoreScopeChange::decode(&empty).unwrap();
        assert_eq!(scope.encode_to_vec(), empty);
        for other in [[66, 0], [82, 0], [90, 0]] {
            scope.merge(&present).unwrap();
            scope.merge(&empty).unwrap();
            assert_eq!(scope.encode_to_vec(), present);
            scope.merge(&other).unwrap();
            scope.merge(&empty).unwrap();
            assert_eq!(scope.encode_to_vec(), empty);
        }
    }

    #[test]
    fn exact_fragments_merge_until_another_proof_arm_replaces_them() {
        let first = [74, 3, 10, 1, 42];
        let last = [74, 3, 26, 1, 99];
        let mut scope = RestoreScopeChange::decode(&first).unwrap();
        scope.merge(&[96, 7]).unwrap();
        scope.merge(&last).unwrap();
        assert_eq!(scope.encode_to_vec(), [74, 6, 10, 1, 42, 26, 1, 99]);
        scope.merge(&[66, 0]).unwrap();
        scope.merge(&last).unwrap();
        assert_eq!(scope.encode_to_vec(), last);
        assert!(RestoreScopeChange::decode(&[90, 1, 8]).is_err());
    }

    #[test]
    fn restore_keeps_explicit_defaults_and_ignores_the_gap_before_scope() {
        let record = Restored::decode(&[64, 0, 40, 1, 16, 5, 8, 1, 16, 0, 50, 0]).unwrap();
        assert_eq!(record.cap, Some(-1));
        assert_eq!(record.encode_to_vec(), [8, 1, 16, 0, 50, 0, 64, 0]);
        assert!(Restored::decode(&[10, 0]).is_err());
    }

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
