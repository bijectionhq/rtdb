use arrow_array::{Array, cast::AsArray};
use arrow_schema::DataType;
use rtdb_columnar::ArrowCell;
use rtdb_plan::access::{self, IdentityArray, IdentityParameters, IdentityRead, IdentityTag, ParameterArray, UuidCell};
use rtdb_storage_encoding::id::EntityId;

use super::ScanParameters;
use super::scan_admission_step::{ArraySource, IdSource, array_source, id_source};

impl IdentityParameters for ScanParameters<'_> {
    fn id(&self, index: usize, cast: bool) -> Option<EntityId> {
        match id_source(self.0.arrow_cell(index), cast) {
            IdSource::Uuid(cell) => arrow_uuid(cell).map(EntityId::Uuid),
            IdSource::Typed(cell) => arrow_parameter_id(cell),
            IdSource::Value { cast_uuid } => access::value_id(self.0.known(index)?, cast_uuid),
        }
    }

    fn array(&self, index: usize) -> Option<IdentityArray<'_, impl Iterator<Item = Option<Option<EntityId>>> + '_>> {
        let binding = self.0.arrow_cell(index).map(|cell| (cell, cell.is_null().ok()));
        match array_source(binding)? {
            ArraySource::Value => access::value_array(self.0.known(index)?),
            ArraySource::Null => Some(ParameterArray::Null),
            ArraySource::Cells(array) => {
                let cells = array.list()?;
                Some(ParameterArray::Cells(cells.len(), cells.map(array_cell_id)))
            }
        }
    }
}

fn array_cell_id(cell: ArrowCell<'_>) -> Option<Option<EntityId>> {
    let cell = cell.physical().ok()?;
    access::array_cell_step(cell.is_null().ok()?, || arrow_parameter_id(cell))
}

fn arrow_uuid(cell: ArrowCell<'_>) -> Option<[u8; 16]> {
    let cell = identity_parameter_cell(cell)?;
    match access::uuid_cell(arrow_identity_read(&cell), true, cell.array.is_null(cell.row)) {
        UuidCell::Bytes => cell
            .array
            .as_fixed_size_binary()
            .value(cell.row)
            .try_into()
            .ok(),
        UuidCell::Parse => match EntityId::uuid(cell.array.as_string::<i32>().value(cell.row)).ok()? {
            EntityId::Uuid(bytes) => Some(bytes),
            _ => None,
        },
        UuidCell::NoUuid => None,
    }
}

fn identity_parameter_cell(cell: ArrowCell<'_>) -> Option<ArrowCell<'_>> {
    if let DataType::RunEndEncoded(_, child) = cell.field.data_type()
        && access::plain_run(
            child.data_type() == &DataType::Utf8,
            cell.field.metadata().len(),
            child.metadata().len(),
        )
    {
        return cell.physical().ok();
    }
    Some(cell)
}

fn arrow_identity_read(cell: &ArrowCell<'_>) -> IdentityRead {
    let tag = match cell.field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY) {
        None => IdentityTag::Plain,
        Some(name) => match rtdb_columnar::ExtensionType::from_name(name) {
            Some(rtdb_columnar::ExtensionType::Uuid) => IdentityTag::Uuid,
            Some(rtdb_columnar::ExtensionType::Keyword) => IdentityTag::Keyword,
            _ => IdentityTag::Other,
        },
    };
    let width = match cell.field.data_type() {
        DataType::FixedSizeBinary(size) => Some(*size),
        _ => None,
    };
    access::identity_read(width, cell.field.data_type() == &DataType::Utf8, tag)
}

fn arrow_parameter_id(cell: ArrowCell<'_>) -> Option<EntityId> {
    let cell = identity_parameter_cell(cell)?;
    if cell.array.is_null(cell.row) {
        return None;
    }
    match arrow_identity_read(&cell) {
        IdentityRead::Uuid => Some(EntityId::Uuid(
            cell.array
                .as_fixed_size_binary()
                .value(cell.row)
                .try_into()
                .ok()?,
        )),
        IdentityRead::Text => Some(EntityId::String(
            cell.array.as_string::<i32>().value(cell.row).to_owned(),
        )),
        IdentityRead::Keyword => Some(EntityId::Keyword(
            rtdb_storage_encoding::id::Keyword::from_name(cell.array.as_string::<i32>().value(cell.row)),
        )),
        IdentityRead::TryInteger => cell.signed_integer().map(EntityId::Integer),
    }
}

#[test]
fn identity_binding_preserves_cast_and_never_falls_back_after_a_validity_error() {
    assert!(matches!(id_source(None::<u8>, true), IdSource::Value { cast_uuid: true }));
    assert!(matches!(id_source(Some(7), false), IdSource::Typed(7)));
    assert!(matches!(id_source(Some(7), true), IdSource::Uuid(7)));
    assert!(matches!(array_source::<u8>(None), Some(ArraySource::Value)));
    assert!(array_source(Some((7, None))).is_none());
    assert!(matches!(array_source(Some((7, Some(true)))), Some(ArraySource::Null)));
    assert!(matches!(array_source(Some((7, Some(false)))), Some(ArraySource::Cells(7))));
}

#[test]
fn keyword_parameter_keeps_its_identity() {
    let field = arrow_schema::Field::new("?_0", DataType::Utf8, false).with_metadata(
        [(
            rtdb_columnar::EXTENSION_NAME_KEY,
            rtdb_columnar::ExtensionType::Keyword.name(),
        )],
    );
    let array = arrow_array::StringArray::from(vec!["solo"]);
    let cell = ArrowCell {
        field: &field,
        array: &array,
        row: 0,
    };
    assert_eq!(arrow_parameter_id(cell), Some(EntityId::Keyword(rtdb_storage_encoding::id::Keyword::from_name("solo"))));
}
