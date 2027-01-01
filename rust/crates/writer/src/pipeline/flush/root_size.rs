//! Tells an operator how large the sections of a root are, and which of them to act on long before no root can be stored.

#[path = "root_size_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_size_step;

use std::sync::Arc;

use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, RootPage, RootSection, SectionSizes, roots::ROOT_PAGE_BYTES},
    errors::ROOT_PAGE_UNREADABLE,
};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_storage_encoding::object::ObjectRef;
use rtdb_value::error::Result;

use super::WriterCore;
use crate::{incidents::ROOT_PAGE_LARGE_TOTAL, root_sizes::DatabaseRootSizes};

/// A page above it is told with each root, and so are the registers beside the pages. All of it is in the memory of each node
/// that opens the database.
const TOLD_FROM: usize = ROOT_PAGE_BYTES / 8;

/// Passive: whom a writer tells about the size of its roots.
pub(super) struct RootSize {
    database: uuid::Uuid,
    incidents: Arc<dyn IncidentSink>,
    sizes: Arc<DatabaseRootSizes>,
}

impl RootSize {
    pub(super) fn of(database: &WriterCore) -> Self {
        let options = &database.options;
        Self { database: options.database, incidents: Arc::clone(&options.incidents), sizes: Arc::clone(&options.root_sizes) }
    }

    /// Tells of the root that `written` stored from `image` or refused, and gives it back.
    pub(super) fn told(&self, image: &BoundedCatalog, written: Result<(ObjectRef, BoundedCatalog)>) -> Result<(ObjectRef, BoundedCatalog)> {
        let sizes = image.section_sizes();
        let error = written.as_ref().err().map(|error| (error.code == ROOT_PAGE_UNREADABLE, error));
        let refused = root_size_step::unreadable(error).map(|error| format!(
            "{error}. No new root is stored. The database opens from its last root and its log, and it takes writes until its \
             unpublished rows fill their limit."));
        let detail = refused.into_iter().chain(growing(&sizes))
            .chain(beyond_node(&sizes, image.follow_memory())).collect::<Vec<_>>().join(" ");
        self.sizes.set(sizes);
        if root_size_step::raise_incident(detail.len()) {
            tracing::warn!(metric = ROOT_PAGE_LARGE_TOTAL, database = %self.database, %detail, "The root of a database is large");
            self.incidents.record(Incident::new(ROOT_PAGE_LARGE_TOTAL, ROOT_PAGE_UNREADABLE.name, detail).with_database(self.database.to_string()));
        }
        written
    }
}

/// One statement for each large part of a root, with its largest section and what makes that smaller.
fn growing(sizes: &SectionSizes) -> impl Iterator<Item = String> {
    RootPage::ALL.into_iter().filter_map(move |page| {
        let bytes = sizes.on(page);
        let (section, most) = root_size_step::page_notice(bytes, TOLD_FROM, sizes.largest_on(page))?;
        let part = match page {
            RootPage::Schema => format!("The schema pages of the root hold {bytes} bytes in total, which each node that opens the database keeps in memory"),
            RootPage::Statistics => format!("The statistics page of the root holds {bytes} bytes. Above {ROOT_PAGE_BYTES} no root is stored any more"),
            RootPage::Registers => format!("The registers of the root hold {bytes} bytes, which each node that opens the database keeps in memory"),
        };
        Some(format!("{part}. The largest section is {} with {most} bytes. {}", section.name(), remedy(section)))
    })
}

/// The statement for a large root that the node has no room for. A small one passes in silence: it is a full node that
/// refuses it then, and the next root asks again.
fn beyond_node(sizes: &SectionSizes, has_room: bool) -> Option<String> {
    let [schema, statistics, registers] = RootPage::ALL.map(|page| sizes.on(page));
    let bytes = root_size_step::root_bytes(schema, statistics, registers);
    root_size_step::memory_notice(has_room, bytes, TOLD_FROM).then(|| format!(
        "The execution memory of the node has no room for the {bytes} bytes of the root. The database serves on. Once it is closed it \
         opens only on a node with room for them, so give the nodes more memory before the next restart."))
}

fn history_remedy(permanent_part: bool) -> &'static str {
    if permanent_part { "Raise the history floor (RaiseFloor). A part of it stays for good." }
    else { "Raise the history floor (RaiseFloor)." }
}

fn remedy(section: RootSection) -> &'static str {
    match section {
        RootSection::RowAddresses | RootSection::OwnerCounters | RootSection::Erases => history_remedy(section == RootSection::Erases),
        RootSection::TextCounts => "Drop the text indexes of the tables whose rows change most. A raise of the history floor does not help.",
        RootSection::Definitions | RootSection::Tables | RootSection::Statistics => "Drop tables that nobody needs.",
        RootSection::InstantSeries | RootSection::Retention => release_remedy(section == RootSection::Retention),
        RootSection::Globals | RootSection::Other => lasting_remedy(section == RootSection::Globals),
    }
}

fn release_remedy(retention: bool) -> &'static str {
    if retention { "Release pins, holds and forks that nobody needs." }
    else { "Erase units whose samples may go. Nothing else frees a sample, also not its removal or a raise of the history floor." }
}

/// What is said of a section that nothing makes smaller.
fn lasting_remedy(globals: bool) -> &'static str {
    if globals { "Nothing makes it smaller. Set globals less often." }
    else { "Nothing that an operator does makes it smaller. Report it to the developers of RTDB." }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(sizes: impl IntoIterator<Item = (RootSection, usize)>) -> Vec<String> { growing(&SectionSizes::fixture(sizes)).collect() }

    #[test]
    fn a_page_is_told_long_before_it_is_refused() {
        assert!(told([(RootSection::RowAddresses, TOLD_FROM)]).is_empty());
        assert_eq!(told([(RootSection::RowAddresses, TOLD_FROM + 1)]).len(), 1);
        assert_eq!(told([(RootSection::RowAddresses, TOLD_FROM), (RootSection::Definitions, 1)]).len(), 1);
    }

    #[test]
    fn a_large_root_names_the_largest_section_of_each_part_and_what_helps() {
        let told = told([
            (RootSection::RowAddresses, TOLD_FROM), (RootSection::Definitions, TOLD_FROM - 1), (RootSection::TextCounts, 3 * TOLD_FROM),
            (RootSection::Globals, 1),
        ]);
        let [page, registers] = told.as_slice() else { panic!("{told:?}") };
        assert!(page.contains("row_addresses") && page.contains("RaiseFloor") && !page.contains("text_counts"), "{page}");
        assert!(registers.contains("text_counts") && registers.contains("Drop the text indexes"), "{registers}");
    }

    #[test]
    fn only_a_large_root_without_room_on_the_node_is_told() {
        let sizes = |bytes| SectionSizes::fixture([(RootSection::TextCounts, bytes), (RootSection::Definitions, 1)]);
        assert_eq!(beyond_node(&sizes(TOLD_FROM), true), None);
        assert_eq!(beyond_node(&sizes(TOLD_FROM - 1), false), None);
        assert!(beyond_node(&sizes(TOLD_FROM), false).unwrap().contains("more memory before the next restart"));
    }

    #[test]
    fn a_page_full_of_samples_names_the_erase_alone() {
        let told = told([(RootSection::InstantSeries, TOLD_FROM + 1)]);
        let [page] = told.as_slice() else { panic!("{told:?}") };
        assert!(page.contains("instant_series") && page.contains("Erase units") && !page.contains("RaiseFloor"), "{page}");
    }
}
