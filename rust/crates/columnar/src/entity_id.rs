use arrow_array::Array;
use arrow_schema::Field;
use {
    rtdb_storage_encoding::id::Iid,
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::{id::{EntityId, Handle, Keyword}, logical::{LogicalType, ScalarType}},
    rtdb_storage_encoding::id::HandleIids,
};

use crate::{from_field, raw_cell::{self, Raw}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod id_step;
use id_step::{CellForm, CellTurn, IdType, Leg};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EntityIdRef<'a> {
    String(&'a str),
    Keyword(&'a str),
    Integer(i64),
    Uuid([u8; 16]),
    Binary(&'a [u8]),
}

impl<'a> EntityIdRef<'a> {
    /// The handle tag and sign-biased integer payload preserve typed identity order bytewise.
    pub fn handle_parts<'b>(&'b self, integer: &'b mut [u8; 8]) -> (u8, &'b [u8]) {
        let handle = self.handle();
        *integer = handle.word();
        handle.parts(integer)
    }

    fn handle(&self) -> Handle<'_> {
        match self {
            Self::String(value) => Handle::String(value.as_bytes()),
            Self::Keyword(value) => Handle::Keyword(value.as_bytes()),
            Self::Integer(value) => Handle::Integer(*value),
            Self::Uuid(value) => Handle::Uuid(value),
            Self::Binary(value) => Handle::Binary(value),
        }
    }

    pub fn from_handle_bytes(handle: &'a [u8]) -> Result<Self> {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_HANDLE, "Invalid complete typed identity");
        let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid());
        Ok(match Handle::split(handle).ok_or_else(invalid)? {
            Handle::String(value) => Self::String(text(value)?),
            Handle::Keyword(value) => Self::Keyword(text(value)?),
            Handle::Integer(value) => Self::Integer(value),
            Handle::Uuid(value) => Self::Uuid(value.try_into().map_err(|_| invalid())?),
            Handle::Binary(value) => Self::Binary(value),
        })
    }

    /// This id's iid in the table `iids` names.
    pub fn iid_in(self, iids: &impl HandleIids) -> Iid {
        let mut integer = [0; 8];
        let (tag, payload) = self.handle_parts(&mut integer);
        iids.iid_for_handle(tag, payload)
    }

    pub fn into_owned(self) -> EntityId {
        match self {
            Self::String(text) => EntityId::String(text.to_owned()),
            Self::Keyword(name) => EntityId::Keyword(Keyword::from_name(name.to_owned())),
            Self::Integer(value) => EntityId::Integer(value),
            Self::Uuid(value) => EntityId::Uuid(value),
            Self::Binary(value) => EntityId::Binary(value.to_vec()),
        }
    }
}

impl<'a> From<&'a EntityId> for EntityIdRef<'a> {
    fn from(id: &'a EntityId) -> Self {
        match id {
            EntityId::String(text) => Self::String(text),
            EntityId::Keyword(keyword) => Self::Keyword(keyword.as_str()),
            EntityId::Integer(value) => Self::Integer(*value),
            EntityId::Uuid(value) => Self::Uuid(*value),
            EntityId::Binary(value) => Self::Binary(value),
        }
    }
}

/// Borrows a complete entity ID from its active Arrow leg.
pub fn read_entity_id<'a>(field: &Field, array: &'a dyn Array, row: usize) -> Result<EntityIdRef<'a>> {
    read_id(field, array, row, false)
}

pub fn read_owned_entity_id<'a>(field: &Field, array: &'a dyn Array, row: usize) -> Result<EntityIdRef<'a>> {
    read_id(field, array, row, true)
}

fn read_id<'a>(field: &Field, array: &'a dyn Array, row: usize, owned: bool) -> Result<EntityIdRef<'a>> {
    let (field, array, row) = id_cell(field, array, row)?;
    let logical = from_field(field)?;
    borrow_id_scalar(&logical, array, row, false, owned).ok_or_else(invalid)
}

fn id_cell<'f, 'a>(field: &'f Field, array: &'a dyn Array, row: usize) -> Result<(&'f Field, &'a dyn Array, usize)> {
    if !id_step::cell_stands(row, array.len(), field.data_type() == array.data_type()) { return Err(invalid()); }
    let held = crate::parts::held(field, array, row).map_err(|_| invalid())?;
    match (id_step::cell_turn(held.is_some(), array.is_null(row)), held) {
        (CellTurn::Descend, Some(held)) => id_cell(held.field, held.array, held.row),
        (CellTurn::Take, None) => Ok((field, array, row)),
        _ => Err(invalid()),
    }
}

fn id_type(scalar: &ScalarType) -> IdType {
    use ScalarType::*;
    match scalar {
        Utf8 => IdType::Utf8,
        Keyword => IdType::Keyword,
        other => numeric_or_binary(other),
    }
}

fn numeric_or_binary(scalar: &ScalarType) -> IdType {
    use ScalarType::*;
    match scalar {
        I8 | I16 | I32 | I64 => IdType::Signed,
        U8 | U16 | U32 | U64 => IdType::Unsigned,
        Binary => IdType::Binary,
        Uuid => IdType::Uuid,
        _ => IdType::Other,
    }
}

fn cell_form(raw: Raw<'_>) -> CellForm {
    match raw {
        Raw::Text(_) => CellForm::Text,
        Raw::I8(_) | Raw::I16(_) | Raw::I32(_) | Raw::I64(_) | Raw::U8(_) | Raw::U16(_) | Raw::U32(_) | Raw::U64(_) => CellForm::Integer,
        Raw::Bytes(_) => CellForm::Bytes,
        Raw::Fixed(bytes) => CellForm::Fixed(bytes.len()),
        _ => CellForm::Other,
    }
}

/// Whether the integer in a cell has the width and the sign of its type.
fn is_same_integer(scalar: &ScalarType, raw: Raw<'_>) -> bool {
    use ScalarType::*;
    matches!((scalar, raw), (I8, Raw::I8(_)) | (I16, Raw::I16(_)) | (I32, Raw::I32(_)) | (I64, Raw::I64(_))
        | (U8, Raw::U8(_)) | (U16, Raw::U16(_)) | (U32, Raw::U32(_)) | (U64, Raw::U64(_)))
}

fn borrow_leg(leg: Leg, raw: Raw<'_>) -> Option<EntityIdRef<'_>> {
    match (leg, raw) {
        (Leg::String, Raw::Text(text)) => Some(EntityIdRef::String(text)),
        (Leg::Keyword, Raw::Text(text)) => Some(EntityIdRef::Keyword(text)),
        (Leg::Integer, raw) => raw.signed().map(EntityIdRef::Integer),
        (leg, raw) => borrow_bytes(leg, raw),
    }
}

fn borrow_bytes(leg: Leg, raw: Raw<'_>) -> Option<EntityIdRef<'_>> {
    match (leg, raw) {
        (Leg::Binary, Raw::Bytes(bytes)) => Some(EntityIdRef::Binary(bytes)),
        (Leg::Uuid, Raw::Fixed(bytes)) => Some(EntityIdRef::Uuid(bytes.try_into().ok()?)),
        _ => None,
    }
}

pub(crate) fn borrow_id_scalar<'a>(
    logical: &LogicalType, array: &'a dyn Array, row: usize, execution: bool, owned: bool,
) -> Option<EntityIdRef<'a>> {
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    let LogicalType::Scalar(scalar) = logical else { return None; };
    let (_, raw) = raw_cell::read(array, row).ok()??;
    borrow_leg(id_step::leg(id_type(scalar), cell_form(raw), is_same_integer(scalar, raw), execution, owned)?, raw)
}

pub(crate) fn invalid() -> Anomaly {
    Anomaly::invalid_entity_id("An ID must be a string, keyword, signed integer, or UUID")
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use std::sync::Arc;

    use arrow_array::{ArrayRef, UnionArray, builder::{BinaryBuilder, FixedSizeBinaryBuilder, Int64Builder, StringBuilder}};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, UnionMode};

    use super::*;
    use crate::to_field;

    fn entity_id_type() -> LogicalType {
        LogicalType::from_legs([ScalarType::Utf8, ScalarType::Keyword, ScalarType::I64, ScalarType::Uuid, ScalarType::Binary].map(LogicalType::Scalar))
    }

    /// Builds the dense Arrow union used for a batch of complete entity identifiers.
    fn entity_id_array<'a>(ids: impl IntoIterator<Item = EntityIdRef<'a>>) -> Result<ArrayRef> {
        try_entity_id_array(ids.into_iter().map(Ok))
    }

    /// Builds the dense identity union from fallibly read cells in row order.
    fn try_entity_id_array<'a>(ids: impl IntoIterator<Item = Result<EntityIdRef<'a>>>) -> Result<ArrayRef> {
        let field = to_field("_id", &entity_id_type())?;
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else { return Err(invalid()); };
        let types = fields.iter().map(|(tag, field)| Ok((tag, from_field(field)?))).collect::<Result<Vec<_>>>()?;
        let tag = |scalar| {
            let logical = LogicalType::Scalar(scalar);
            types.iter().find(|(_, ty)| ty == &logical).map(|(tag, _)| *tag).ok_or_else(invalid)
        };
        let (strings, keywords, integers, uuids) = (tag(ScalarType::Utf8)?, tag(ScalarType::Keyword)?, tag(ScalarType::I64)?, tag(ScalarType::Uuid)?);
        let binaries = tag(ScalarType::Binary)?;
        let ids = ids.into_iter();
        let capacity = ids.size_hint().0;
        let mut text = StringBuilder::with_capacity(capacity, 0);
        let mut keyword = StringBuilder::with_capacity(capacity, 0);
        let mut integer = Int64Builder::with_capacity(capacity);
        let mut uuid = FixedSizeBinaryBuilder::with_capacity(capacity, 16);
        let mut binary = BinaryBuilder::with_capacity(capacity, 0);
        let mut type_ids = Vec::with_capacity(capacity);
        let mut offsets = Vec::with_capacity(capacity);
        let mut counts = [0i32; 5];
        for id in ids {
            let (tag, count) = match id? {
                EntityIdRef::String(value) => { text.append_value(value); (strings, &mut counts[0]) }
                EntityIdRef::Keyword(value) => { keyword.append_value(value); (keywords, &mut counts[1]) }
                EntityIdRef::Integer(value) => { integer.append_value(value); (integers, &mut counts[2]) }
                EntityIdRef::Uuid(value) => { uuid.append_value(value).map_err(crate::arrow_error)?; (uuids, &mut counts[3]) }
                EntityIdRef::Binary(value) => { binary.append_value(value); (binaries, &mut counts[4]) }
            };
            type_ids.push(tag);
            offsets.push(*count);
            *count = count.checked_add(1).ok_or_else(invalid)?;
        }
        let text = Arc::new(text.finish()) as ArrayRef;
        let keyword = Arc::new(keyword.finish()) as ArrayRef;
        let integer = Arc::new(integer.finish()) as ArrayRef;
        let uuid = Arc::new(uuid.finish()) as ArrayRef;
        let binary = Arc::new(binary.finish()) as ArrayRef;
        let children = fields.iter().map(|(tag, _)| Arc::clone(
            if tag == strings { &text } else if tag == keywords { &keyword } else if tag == integers { &integer } else if tag == uuids { &uuid } else { &binary }
        )).collect();
        Ok(Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(type_ids), Some(ScalarBuffer::from(offsets)), children).map_err(crate::arrow_error)?))
    }

    #[test]
    fn a_dense_arrow_id_union_retains_every_id_kind_in_request_order() {
        let ids = [
            EntityIdRef::Integer(3), EntityIdRef::String("3"), EntityIdRef::Keyword("app/id"),
            EntityIdRef::Uuid([3; 16]), EntityIdRef::String("more"),
        ];
        let array = entity_id_array(ids).unwrap();
        let field = to_field("_id", &entity_id_type()).unwrap();
        let actual = (0..ids.len()).map(|row| read_entity_id(&field, array.as_ref(), row).unwrap()).collect::<Vec<_>>();
        assert_eq!(actual, ids);
    }

    #[test]
    fn rebuilding_arrow_identity_cells_preserves_typed_ids_in_row_order() -> Result<()> {
        use rtdb_storage_encoding::value::Value;

        let uuid = [0xf3; 16];
        let values = [
            Value::Utf8("places/東京".into()),
            Value::Keyword(Keyword::from_name("places/東京")),
            Value::I32(-3),
            Value::Uuid(uuid),
            Value::I32(7),
        ];
        let logical = LogicalType::from_legs(values.iter().map(Value::logical_type));
        let source = to_field("_id", &logical)?;
        let target = to_field("_id", &entity_id_type())?;
        let input = crate::build_array(&logical, &values)?;
        assert!(crate::relayout_arrow_column(Arc::clone(&input), &source, &target).is_err());

        let cells = (0..input.len()).map(|row| read_entity_id(&source, input.as_ref(), row));
        let output = try_entity_id_array(cells.clone())?;
        assert_eq!(output.data_type(), target.data_type());
        let expected = [
            EntityIdRef::String("places/東京"),
            EntityIdRef::Keyword("places/東京"),
            EntityIdRef::Integer(-3),
            EntityIdRef::Uuid(uuid),
            EntityIdRef::Integer(7),
        ];
        assert_eq!(output.len(), expected.len());
        for (row, id) in expected.into_iter().enumerate() {
            assert_eq!(read_entity_id(&target, output.as_ref(), row)?, id);
        }
        let invalid_cell = read_entity_id(&source, input.as_ref(), input.len());
        assert_eq!(try_entity_id_array(cells.chain([invalid_cell])).unwrap_err(), invalid());
        Ok(())
    }

    #[test]
    fn execution_owned_id_reads_distinguish_invalid_values_from_arrow_read_errors() {
        use arrow_array::BooleanArray;

        let field = Field::new("_id", DataType::Boolean, true);
        let values = BooleanArray::from(vec![Some(true), None]);
        let invalid = crate::read_execution_owned_entity_id(&field, &values, 0).unwrap_err();
        assert!(invalid.has_detail(public::INVALID_ENTITY_ID));
        assert_eq!(invalid.code.name, "rtdb.value/invalid-id");
        assert_eq!(crate::read_execution_owned_entity_id(&field, &values, 1).unwrap(), None);

        let out_of_bounds = crate::read_execution_owned_entity_id(&field, &values, 2).unwrap_err();
        assert_eq!(out_of_bounds.code.name, "rtdb/row-index");
        assert!(!out_of_bounds.has_detail(public::INVALID_ENTITY_ID));
    }

    #[test]
    fn entity_ids_borrow_from_sliced_runs_with_raw_and_execution_semantics() {
        use rtdb_storage_encoding::{logical::RunEndWidth, value::Value};

        for value in [Value::U64(u64::MAX), Value::Utf8("東京".into())] {
            let logical = LogicalType::RunEndEncoded {
                width: RunEndWidth::I32, value: Box::new(value.logical_type().maybe()),
            };
            let array = crate::build_array(&logical, &[value.clone(), value, Value::Null]).unwrap();
            let array = array.slice(1, 2);
            let field = to_field("_id", &logical).unwrap();
            let reader = crate::ColumnReader::new(&field).unwrap();
            let expected = reader.read(array.as_ref(), 0).unwrap().entity_id();
            let actual = reader.read_entity_id(array.as_ref(), 0).map(|id| id.unwrap().into_owned());
            assert_eq!(actual, expected);
            let expected = crate::read_execution_value(&field, array.as_ref(), 0).unwrap().entity_id().unwrap();
            let actual = crate::read_execution_entity_id_as(None, &field, array.as_ref(), 0).unwrap().unwrap();
            assert_eq!(actual.into_owned(), expected);
            assert_eq!(reader.read_entity_id(array.as_ref(), 1).unwrap(), None);
        }
    }
}
