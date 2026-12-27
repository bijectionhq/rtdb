use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::hash::Digest;
use crate::submit::{AddResult, DeleteValidTime, Refusal, RowDeadlineCancelled, RowDeadlineEdited, Write};
use crate::{erase::{held_attachments, held_image, SOURCE_ID}, model::{Row, TableName, ValidTime, Value}};
use rtdb_domain::{typed_tables::{HELD_IMAGE, HOLD_ID}};
use rtdb_value::key_id::GenerationUnit;
use sha2::{Digest as _, Sha256};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod held_account;
mod bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod own_write;

use own_write::{Ended, OwnTable};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod judge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decision_step;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes {
        writes: Vec<Write>,
        bindings: Vec<crate::erase::binding::CarrierBinding>,
        adds: Vec<AddResult>,
        row_deadlines: Vec<RowDeadlineEdited>,
        /// The row deadlines its removals cancelled, in the order of the removals.
        cancelled: Vec<RowDeadlineCancelled>,
        erasures: Vec<[u8; 16]>,
        /// How many copies its erases made in `rtdb.held`. The transaction record keeps it beside the frame, and no answer to
        /// the commit names it.
        retained_copies: u64,
        /// How many versions its erases leave to later records ([`crate::erase::parts`]). The transaction record says so in an
        /// effect, and the frame does not repeat it.
        rows_owed: usize,
        /// How many of the copies in `retained_copies` stand already, in records ahead of this one ([`crate::submit::CopyPresence`]).
        /// The transaction record says so in an effect.
        copies_ahead: u64,
    },
    Refused(Refusal),
}

fn held_copy_columns(
    hold: &crate::submit::Hold,
    source: &crate::submit::UnitVersion,
    image: &Row,
) -> BTreeMap<String, Value> {
    let origin = match i64::try_from(source.origin) {
        Ok(value) => value,
        Err(_) => i64::MAX,
    };
    [
        (HOLD_ID.to_owned(), Value::Id(hold.id.clone())),
        ("source_table".to_owned(), Value::Utf8(source.table.to_string())),
        (SOURCE_ID.to_owned(), Value::Id(image.id.clone())),
        ("source_place".to_owned(), Value::Binary(image.place.clone())),
        ("origin".to_owned(), Value::Int64(origin)),
        (HELD_IMAGE.to_owned(), Value::Binary(held_image(image))),
    ]
    .into()
}

/// The `rtdb.held` copy of `image`, the put of one erased version under `hold`, keyed by the hold, the source row and the version.
/// `source_database` is the writer of a version that the family's evidence brings, and of every version that a preparation
/// copies ahead of the decision. A version of the issuer's own that the decision copies itself names none.
pub fn held_copy(
    hold: &crate::submit::Hold, source: &crate::submit::UnitVersion, image: &Row, closing: &BTreeSet<Vec<u8>>,
    source_database: Option<rtdb_value::coord::DatabaseId>,
) -> Row {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed.v2/held\0");
    for part in [hold.id.as_slice(), source.table.to_string().as_bytes(), &image.place, &image.id] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(image.valid.from.to_be_bytes());
    digest.update(source.version.system_from.0.to_be_bytes());
    digest.update(source.version.version.to_be_bytes());
    digest.update(source.version.ordinal.to_be_bytes());
    if let Some(database) = source_database {
        digest.update(database.0);
    }
    let id: Digest = digest.finalize().into();
    // A generation closed in this decision stays in the source image, while the hold takes custody of the copy.
    let mut units = held_attachments(&hold.id, image);
    units.retain(|unit| held_account::copy_carries(GenerationUnit::from_unit(unit).is_some(), closing.contains(unit)));
    Row {
        id: id.to_vec(),
        place: match &hold.at {
            crate::submit::HoldAt::Place(place) => place.clone(),
            crate::submit::HoldAt::Source => image.place.clone(),
        },
        units,
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: held_copy_columns(hold, source, image),
    }
}

impl OwnTable {
    fn bound_table_named(name: &str) -> Option<Self> {
        match name {
            crate::bound::PARENTS => Some(Self::Parents),
            crate::bound::BLOCKS => Some(Self::Blocks),
            crate::bound::TIMES => Some(Self::Times),
            crate::bound::ENDS => Some(Self::Ends),
            crate::bound::SEEDS => Some(Self::Seeds),
            _ => None,
        }
    }

    fn binding_table_named(name: &str) -> Option<Self> {
        match name {
            crate::erase::binding::LIVE => Some(Self::LiveBindings),
            crate::erase::binding::ATTACHMENTS => Some(Self::Attachments),
            _ => None,
        }
    }

    /// The own table that `table` names, if any.
    pub fn named(table: &TableName) -> Option<Self> {
        let found = Self::bound_table_named(table.name.as_str()).or_else(|| Self::binding_table_named(table.name.as_str()));
        if decision_step::own_table_of_name(table.schema == crate::model::OWN, found.is_some()) { found } else { None }
    }

    pub fn table(self) -> TableName {
        match self {
            Self::Parents => crate::bound::bounds_table().table,
            Self::Blocks => crate::bound::bound_blocks_table().table,
            Self::Times => crate::bound::bound_times_table().table,
            Self::Ends => crate::bound::bound_ends_table().table,
            Self::Seeds => crate::bound::bound_seeds_table().table,
            Self::LiveBindings => crate::erase::binding::table(),
            Self::Attachments => crate::erase::binding::attachment_table(),
        }
    }
}

impl From<crate::bound::LedgerPut> for Write {
    fn from(put: crate::bound::LedgerPut) -> Self {
        let (table, row) = put.into_parts();
        Self::Put { table: table.table(), row }
    }
}

/// What the judge writes for a binding that an operation names. The check of the record compares each with the same binding.
impl crate::erase::binding::BindingRef {
    pub fn put_live(&self, unit: crate::erase::binding::BoundUnit, issued: i64) -> Write {
        Write::Put { table: OwnTable::LiveBindings.table(), row: self.live_row(unit, issued) }
    }

    pub fn put_attachment(&self, descendant: rtdb_value::coord::DatabaseId, issued: i64) -> Write {
        Write::Put { table: OwnTable::Attachments.table(), row: self.attachment_row(descendant, issued) }
    }

    /// The end of the attachment whose place this binding takes.
    pub fn end_attachment(&self) -> Write { Ended::Attachment.write(OwnTable::Attachments.table(), self.attachment_key()) }
}

impl Ended {
    /// The end of the row at `key` over all valid time, which leaves no older version of it to show or to keep. It names no
    /// unit, because no removal by a client asks for it.
    pub fn write(self, table: TableName, key: Vec<u8>) -> Write {
        Write::Delete { table, key, valid: DeleteValidTime::All, units: BTreeSet::new() }
    }
}
