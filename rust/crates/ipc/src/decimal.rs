use std::sync::Arc;
use arrow_schema::{Schema, SchemaRef};
use rtdb_columnar::map_schema_fields;
use rtdb_storage_encoding::decimal_arrow::{
    DecimalParameters, INTERNAL_DECIMAL_PRECISION_KEY, INTERNAL_DECIMAL_SCALE_KEY, decimal_field_parameters,
    decimal_parameters, with_decimal_parameters,
};
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "decimal_step.rs"]
mod step;

pub(crate) struct DecimalSchema { native: SchemaRef, pub wire: SchemaRef, decimals: Vec<DecimalParameters> }
impl DecimalSchema {
    pub fn new(schema: &Schema) -> Result<Self> {
        if schema.metadata().keys().any(|key| reserved(key)) { return Err(invalid("Decimal annotation belongs to a field")); }
        let mut decimals = Vec::new();
        let wire = map_schema_fields(schema, |mut field| {
            if let Some(parameters) = decimal_field_parameters(&field)? { decimals.push(parameters); }
            let mut metadata = field.metadata().clone();
            metadata.remove(INTERNAL_DECIMAL_SCALE_KEY);
            metadata.remove(INTERNAL_DECIMAL_PRECISION_KEY);
            field.set_metadata(metadata);
            Ok(field)
        })?;
        Ok(Self { native: Arc::new(schema.clone()), wire: Arc::new(wire), decimals })
    }
    pub fn validate_batch(&self, batch: &arrow_array::RecordBatch) -> Result<()> {
        if batch.schema().as_ref() != self.native.as_ref() {
            return Err(Anomaly::from_code(crate::errors::ARROW_SCHEMA, "Arrow page schema differs from its declared stream schema"));
        }
        Ok(())
    }
    pub fn patch_message(&self, bytes: &mut [u8]) -> Result<()> {
        let schema = rtdb_arrow_ipc::root_as_message(bytes).map_err(invalid)?.header_as_schema().ok_or_else(|| invalid("Arrow message has no schema"))?;
        let patches = patches(schema, &self.decimals)?;
        apply(bytes, &patches)
    }
}

fn visit<'a>(schema: rtdb_arrow_ipc::Schema<'a>, mut field: impl FnMut(rtdb_arrow_ipc::Field<'a>) -> Result<()>) -> Result<()> {
    fn descend<'a>(value: rtdb_arrow_ipc::Field<'a>, field: &mut impl FnMut(rtdb_arrow_ipc::Field<'a>) -> Result<()>, depth: usize) -> Result<()> {
        if let Some(children) = value.children() {
            for child in children {
                let next = step::child_depth(depth).ok_or_else(|| invalid("Arrow field nesting exceeds the decoder limit"))?;
                descend(child, field, next)?;
            }
        }
        field(value)
    }
    if let Some(fields) = schema.fields() { for value in fields { descend(value, &mut field, 0)?; } }
    Ok(())
}

fn bit_width(schema: rtdb_arrow_ipc::Schema<'_>, decimal: rtdb_arrow_ipc::Decimal<'_>) -> Result<u16> {
    step::read_width(decimal.bitWidth(), schema.endianness() == rtdb_arrow_ipc::Endianness::Big)
        .map_err(|error| invalid(match error {
            step::WidthFault::Unsupported => "Arrow decimal bit width is unsupported",
            step::WidthFault::BigEndian => "Big-endian decimal IPC is unsupported",
        }))
}

fn has_reserved_key<'a>(mut entries: impl Iterator<Item = rtdb_arrow_ipc::KeyValue<'a>>) -> bool {
    entries.any(|entry| entry.key().is_some_and(reserved))
}

pub fn validate(schema: rtdb_arrow_ipc::Schema<'_>) -> Result<()> {
    if schema.custom_metadata().is_some_and(|entries| has_reserved_key(entries.iter())) {
        return Err(invalid("External schema contains reserved decimal metadata"));
    }
    visit(schema, |field| validate_field(schema, field))
}

fn validate_field(schema: rtdb_arrow_ipc::Schema<'_>, field: rtdb_arrow_ipc::Field<'_>) -> Result<()> {
    if field.custom_metadata().is_some_and(|entries| has_reserved_key(entries.iter())) {
        return Err(invalid("External field contains reserved decimal metadata"));
    }
    if field.type_type() == rtdb_arrow_ipc::Type::Decimal {
        let decimal = field.type_as_decimal().ok_or_else(|| invalid("Arrow decimal field has no metadata"))?;
        bit_width(schema, decimal)?;
    }
    Ok(())
}

pub fn decode(schema: rtdb_arrow_ipc::Schema<'_>) -> Result<Schema> {
    validate(schema)?;
    let mut decimals = Vec::new();
    let mut replacements = Vec::new();
    visit(schema, |field| {
        if let Some(decimal) = field.type_as_decimal() {
            let bit_width = bit_width(schema, decimal)?;
            decimals.push(DecimalParameters { precision: decimal.precision(), scale: decimal.scale(), bit_width });
            append(&mut replacements, decimal, patch::native(decimal.precision(), decimal.scale()))?;
        }
        Ok(())
    })?;
    let native = native_schema(schema, replacements)?;
    let mut decimals = decimals.into_iter();
    let restored = map_schema_fields(&native, |field| {
        if decimal_parameters(field.data_type()).is_some() { with_decimal_parameters(field, decimals.next().ok_or_else(|| invalid("Decimal schema field count differs"))?) }
        else { Ok(field) }
    })?;
    if !step::all_consumed(decimals.len()) { return Err(invalid("Decimal schema field count differs")); }
    Ok(restored)
}

/// Arrow's schema with the native carriers of its decimals, in a copy only where a parameter does not fit its carrier.
fn native_schema(schema: rtdb_arrow_ipc::Schema<'_>, replacements: Vec<(usize, i32)>) -> Result<Schema> {
    if step::needs_copy(replacements.len()) {
        let mut bytes = schema.table().buf().to_vec();
        apply(&mut bytes, &replacements)?;
        let root = u32::try_from(schema.table().loc()).map_err(invalid)?.to_le_bytes();
        step::write_root(&mut bytes, root).ok_or_else(|| invalid("Arrow schema has no root offset"))?;
        rtdb_arrow_ipc::convert::checked_schema(rtdb_arrow_ipc::root_as_schema(&bytes).map_err(invalid)?).map_err(invalid_schema)
    } else {
        rtdb_arrow_ipc::convert::checked_schema(schema).map_err(invalid_schema)
    }
}

fn patches(schema: rtdb_arrow_ipc::Schema<'_>, decimals: &[DecimalParameters]) -> Result<Vec<(usize, i32)>> {
    let mut decimals = decimals.iter();
    let mut patches = Vec::new();
    visit(schema, |field| {
        if let Some(decimal) = field.type_as_decimal() {
            let parameters = decimals.next().ok_or_else(|| invalid("Decimal wire field count differs"))?;
            let stored = (decimal.precision(), decimal.scale(), decimal.bitWidth());
            let replacements = patch::wire(parameters.precision, parameters.scale, parameters.bit_width, stored)
                .ok_or_else(|| invalid("Decimal wire carrier differs"))?;
            append(&mut patches, decimal, replacements)?;
        }
        Ok(())
    })?;
    if !step::all_consumed(decimals.len()) { return Err(invalid("Decimal wire field count differs")); }
    Ok(patches)
}
fn append(patches: &mut Vec<(usize, i32)>, decimal: rtdb_arrow_ipc::Decimal<'_>, replacements: patch::Replacements) -> Result<()> {
    for (parameter, replacement) in [(rtdb_arrow_ipc::Decimal::VT_PRECISION, replacements.0), (rtdb_arrow_ipc::Decimal::VT_SCALE, replacements.1)] {
        if let Some(value) = replacement {
            let offset = decimal.table().vtable().get(parameter);
            let position = patch::position(decimal.table().loc(), offset).map_err(patch_error)?;
            patches.push((position, value));
        }
    }
    Ok(())
}
fn apply(bytes: &mut [u8], patches: &[(usize, i32)]) -> Result<()> {
    for (offset, value) in patches {
        patch::write(bytes, *offset, value.to_le_bytes()).map_err(patch_error)?;
    }
    Ok(())
}
fn patch_error(error: patch::Fault) -> Anomaly {
    invalid(match error {
        patch::Fault::Missing => "Decimal carrier omitted its parameter slot",
        patch::Fault::Overflow => "Decimal parameter offset overflow",
        patch::Fault::Outside => "Decimal parameter exceeds metadata",
    })
}
fn reserved(key: &str) -> bool {
    step::reserved_key(key, INTERNAL_DECIMAL_PRECISION_KEY, INTERNAL_DECIMAL_SCALE_KEY)
}
fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_METADATA, message.to_string()) }
/// A schema that states no type we know has the code of any other Arrow message that cannot be read.
fn invalid_schema(error: arrow_schema::ArrowError) -> Anomaly { Anomaly::from_code(rtdb_columnar::errors::INVALID_ARROW, error.to_string()) }
