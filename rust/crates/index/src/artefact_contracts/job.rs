use rtdb_format::log::proto::ArtefactScope;
use rtdb_types::{TableRef, object_keys::{ArtefactId, ArtefactOwner, TrieKey}};

/// One version of one definition of an artefact kind over one table.
/// Its version is the id of the transaction that made it, so a snapshot knows every version up to its basis.
/// One that is not `historical` covers the current side alone.
/// With `group_bytes`, a partition group whose members' data files hold at most that many bytes together takes one artefact over all of them, rather than one per member.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArtefactDefinition { pub table: TableRef, pub kind: String, pub id: ArtefactId, pub version: i64, pub historical: bool, pub group_bytes: Option<i64>, pub packed: bool }

/// One artefact to build: over one trie's data file, or over every member's of a partition group.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArtefactJob { pub definition: ArtefactDefinition, pub owner: ArtefactOwner }

impl ArtefactJob {
    /// The tries whose catalog entries record the built artefact, in bucket order.
    pub fn tries(&self) -> Vec<TrieKey> { self.owner.tries() }
    /// The scope the artefact's records carry.
    pub fn scope(&self) -> ArtefactScope { match self.owner { ArtefactOwner::Trie(_) => ArtefactScope::Trie, ArtefactOwner::Group(_) => ArtefactScope::PartGroup, ArtefactOwner::Pack(_) => ArtefactScope::Pack } }
    pub fn first_trie(&self) -> TrieKey { self.tries().swap_remove(0) }
}

/// Where an artefact is built from: its trie's data file already on this node's disk, as compaction has just written it, or the stored object, which the builder fetches.
#[derive(Clone, Copy)]
pub enum ArtefactSource<'a> { Local { data: &'a std::path::Path, size: u64 }, Stored }

impl<'a> ArtefactSource<'a> {
    pub fn local_input(self) -> Option<(u64, impl FnOnce() -> std::io::Result<std::fs::File> + 'a)> {
        match self {
            Self::Local { data, size } => Some((size, move || rtdb_keys::storage::artefact_io::open_file(data))),
            Self::Stored => None,
        }
    }
}

#[cfg(test)]
mod source_tests {
    use super::ArtefactSource;
    use std::{io::Read, path::Path};

    #[test]
    fn a_local_source_supplies_its_recorded_size_and_reader() -> std::io::Result<()> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let source = ArtefactSource::Local { data: &path, size: 37 };
        let (size, open) = source.local_input().unwrap();
        let mut bytes = Vec::new();
        open()?.read_to_end(&mut bytes)?;
        assert_eq!(size, 37);
        assert_eq!(bytes, std::fs::read(path)?);
        assert!(ArtefactSource::Stored.local_input().is_none());
        Ok(())
    }
}
