//! Evidence of erases a database may have missed when a relative was disposed.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Why a range can never be read again.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum UnreadableProof {
    /// Logkeeper proved at this Unix time in milliseconds that no key or no copy is left of any segment there. The store of a
    /// keeper that said nothing counts as gone only where the operator signed that it was destroyed.
    Attested { at_ms: u64 },
    /// An operator declared the log lost, and `successor` continues what survived. No keeper says where the lost tail ended.
    DeclaredLost { successor: Uuid },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnreadableRange {
    pub from: u64,
    pub through: u64,
    pub proof: UnreadableProof,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposedUnread {
    pub database: Uuid,
    pub end: u64,
    /// The inclusive ranges that no stored root, sealed pack or opened last segment certified.
    /// This says nothing about whether they could be read. `unreadable` and `not_asked` do.
    pub uncertified: Vec<(u64, u64)>,
    /// The parts of `uncertified` that nobody tried to read, because no relative was left that could miss an erase in them.
    /// They may have been intact.
    pub not_asked: Vec<(u64, u64)>,
    /// The parts of `uncertified` that are proven lost for good. The parts in neither list opened, or were never this log's.
    pub unreadable: Vec<UnreadableRange>,
    /// The head revision compared by the selected drop.
    pub expected_version: u64,
    /// The last erase the database published to its relatives. Its mark is closed, so no later one can follow.
    pub erased_through: Option<u64>,
    /// The last masking record of the log. An unpublished erase stood there if this is past `erased_through`.
    pub last_masking: u64,
    /// Every other member of the fork family that was not itself being disposed.
    pub relatives: BTreeSet<Uuid>,
}

/// An owed erase whose ledger entry was written before the database ended. It holds no plaintext: each value is what a
/// caller can compute from the row or unit that it asked to erase.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedErase {
    pub position: u64,
    /// The erase ids as the caller of each operation got them, or would have, in hex.
    pub erase_ids: Vec<String>,
    /// The row ids (iids) that the erase removed, in hex, by `schema.table`.
    pub rows: BTreeMap<String, BTreeSet<String>>,
    /// The digests of the units that the erase closed (`rtdb_storage_encoding::key_id::KeyId`), in hex.
    pub units: Vec<String>,
    /// The code of the refusal where the entry, or a page of it, cannot be read. The erase stands at `position`, and what is
    /// missing above is unknown.
    pub unread: Option<String>,
}

/// Leaves the row ids and unit digests out: whoever guesses an erased value can confirm it against either, and an incident's
/// text goes to a log that outlives the erase. The record names them.
impl std::fmt::Debug for NamedErase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamedErase").field("position", &self.position).field("erase_ids", &self.erase_ids)
            .field("rows", &self.rows.values().map(std::collections::BTreeSet::len).sum::<usize>())
            .field("units", &self.units.len()).field("unread", &self.unread).finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwedErase {
    pub database: Uuid,
    pub end: u64,
    /// The last erase the database published to its relatives.
    pub erased_through: Option<u64>,
    /// The last masking record of the log. The owed erase stands at or below it, past `erased_through`.
    pub last_masking: u64,
    /// The parts of the log above its newest stored root that are lost for good. Where this is empty, the erase can still be
    /// read in the log until the disposal destroys it.
    ///
    /// An erase that stood there without a ledger entry is not in `named`, and nothing can describe it any more. Its caller
    /// got no answer, except after a declared loss, which may have taken an answered one. An erase id starts with its
    /// position (eight bytes, big-endian), so an id is compared with these ranges.
    pub unreadable: Vec<UnreadableRange>,
    /// The owed erases that the ledger still describes.
    pub named: Vec<NamedErase>,
    /// The code of the refusal that ended the last attempt to publish the erase. After a declared loss nobody could try.
    pub refusal: String,
    /// Every other member of the fork family that was not itself being disposed.
    pub relatives: BTreeSet<Uuid>,
}

#[cfg(test)]
#[test]
fn the_text_of_a_named_erase_shows_no_row_id_and_no_unit_digest() {
    let named = NamedErase {
        position: 5, erase_ids: vec!["0e".into()], rows: BTreeMap::from([("public.docs".into(), BTreeSet::from(["a11ce0".into(), "b0b0".into()]))]),
        units: vec!["d19e57".into()], unread: None,
    };
    assert_eq!(format!("{named:?}"), "NamedErase { position: 5, erase_ids: [\"0e\"], rows: 2, units: 1, unread: None, .. }");
}
