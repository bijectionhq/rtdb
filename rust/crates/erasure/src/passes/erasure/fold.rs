//! Folds long successor chains on the erase's own path.
//!
//! Each erase of a file ends its chain one link further on, and a reader refuses a chain of more than [`SUCCESSOR_CHAIN`]
//! links. Before an erase adds a link, a chain of [`FOLD_AT`] links or more is folded: the first leaf then names, for each
//! scope whose readers the erase covers, the patch at which those readers end already. No page is written or punctured
//! and no reader ends anywhere else.
//!
//! A reader takes the nearest of the scopes it follows, so on one tree of links its end depends only on those scopes that
//! occur in the tree. All readers whose nearest occurring scope is `s` therefore end where the readers of `s` end, also a
//! fork that is born later. That is why one link for each scope is enough.
//!
//! The first link that a fold replaces stays on the leaf under a scope that nobody follows ([`first_scope`]). Everything
//! behind it stays reachable: collection keeps it, an audit walks it, and the erases that condemned the file stay named.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_catalog::proto::publication;
use rtdb_keys::names::{KeyringId, UnitSeal};
use rtdb_unit_store::lineage;
use rtdb_keys::keyrings::{LeafFold, PrimaryKeyring, Successor};
use rtdb_unit_contract::page_view::PatchPage;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{SUCCESSOR_CHAIN, condemned_by, corrupt, follows, patch::{PatchKind, read_metadata_patch}, plan::Member, sealed_object};
use crate::ErasureStorage;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_step;

use fold_step::{Layer, PageEnd};

/// The chain length at which an erase folds. An erase adds one link, so the rest is reserve for erases of other databases
/// of the family that run at the same time and for a fold that has to wait for a repair.
const FOLD_AT: usize = SUCCESSOR_CHAIN / 2;

type Scope = [u8; 16];
type Leaf = (ObjectKey, u32);

/// The scope under which a leaf keeps the first link of `scope` that a fold replaced. No database has it as its id.
fn first_scope(scope: Scope) -> Scope {
    let digest = rtdb_store::sha256(&[b"rtdb.erase.first-link.v1".as_slice(), &scope].concat());
    fold_step::first_half(&digest)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Link {
    successor: Successor,
    /// Where a reader of the link goes on.
    to: Leaf,
}

#[derive(Default)]
struct Links(BTreeMap<Leaf, Vec<Link>>);

fn nearest<'a>(links: &'a [Link], follows: &[Scope]) -> Option<&'a Link> {
    let (_, at) = fold_step::nearest_at(follows, &scopes_of(links))?;
    links.get(at)
}

fn scopes_of(links: &[Link]) -> Vec<Scope> {
    links.iter().map(|link| link.successor.scope).collect()
}

impl Links {
    fn at(&self, leaf: &Leaf) -> &[Link] { self.0.get(leaf).map_or(&[], Vec::as_slice) }

    /// The links that a reader with `follows` crosses from `from`, refused past the length a reader refuses.
    fn path(&self, from: &Leaf, follows: &[Scope]) -> Result<Vec<&Link>> {
        let mut path: Vec<&Link> = Vec::new();
        while let Some(link) = nearest(self.at(path.last().map_or(from, |link| &link.to)), follows) {
            if fold_step::reaches(path.len(), SUCCESSOR_CHAIN) {
                return Err(corrupt(format!("Page {} of {} links more than {SUCCESSOR_CHAIN} successors", from.1, from.0)));
            }
            path.push(link);
        }
        Ok(path)
    }

    fn end(&self, from: &Leaf, follows: &[Scope]) -> Result<Leaf> {
        Ok(self.path(from, follows)?.last().map_or_else(|| from.clone(), |link| link.to.clone()))
    }

    /// Every scope that occurs, but the ones that only keep a first link.
    fn scopes(&self) -> BTreeSet<Scope> {
        let all: BTreeSet<Scope> = self.0.values().flatten().map(|link| link.successor.scope).collect();
        let kept: BTreeSet<Scope> = all.iter().copied().map(first_scope).collect();
        all.difference(&kept).copied().collect()
    }
}

/// One reader of a leaf: a database, or the readers of one scope.
struct Reader<'a> {
    follows: &'a [Scope],
    /// Whether the fold gives its scope a link of its own.
    installs: bool,
    /// Where it has to end after the fold, and the successor that leads there. None: at the first leaf.
    ends: Option<Link>,
}

/// The successors of `base` after a fold, or `None` where one link for each scope cannot give every reader its end.
fn folded(links: &Links, base: &Leaf, readers: &[Reader<'_>]) -> Result<Option<BTreeSet<Successor>>> {
    let Some(next) = installed_links(links.at(base), readers) else { return Ok(None) };
    for reader in readers {
        if !ends_as_before(links, base, &next, reader)? { return Ok(None); }
    }
    Ok(Some(next.into_iter().map(|link| link.successor).collect()))
}

fn installed_links(direct: &[Link], readers: &[Reader<'_>]) -> Option<Vec<Link>> {
    let mut next = direct.to_vec();
    for reader in readers.iter().filter(|reader| reader.installs) {
        if !install(direct, &mut next, reader) { return None; }
    }
    Some(next)
}

/// Gives the scope of `reader` a link of its own in `next`, where the `direct` ones lead it elsewhere. `false`: it has no scope
/// or no link that leads to its end.
fn install(direct: &[Link], next: &mut Vec<Link>, reader: &Reader<'_>) -> bool {
    let held = nearest(direct, reader.follows).map(|link| &link.to);
    if held == reader.ends.as_ref().map(|link| &link.to) { return true; }
    let (Some(scope), Some(end)) = (reader.follows.first().copied(), &reader.ends) else { return false };
    set_aside(next, scope);
    next.push(Link { successor: Successor { scope, ..end.successor.clone() }, to: end.to.clone() });
    true
}

/// Moves the link of `scope` under the scope that nobody follows, unless a first link is there already.
fn set_aside(next: &mut Vec<Link>, scope: Scope) {
    let Some(at) = fold_step::position_of(&scopes_of(next), &scope) else { return };
    let mut first = next.remove(at);
    first.successor.scope = first_scope(scope);
    if fold_step::position_of(&scopes_of(next), &first.successor.scope).is_none() { next.push(first); }
}

/// Whether `reader` ends where it did, when `base` has the links in `next`.
fn ends_as_before(links: &Links, base: &Leaf, next: &[Link], reader: &Reader<'_>) -> Result<bool> {
    let end = match nearest(next, reader.follows) {
        Some(link) => links.end(&link.to, reader.follows)?,
        None => base.clone(),
    };
    Ok(end == *reader.ends.as_ref().map_or(base, |link| &link.to))
}

/// What a metadata patch puts in the place of the data it was built over.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct DataView {
    data: Option<ObjectKey>,
    overlay: Option<BTreeMap<u32, PatchPage>>,
}

impl DataView {
    /// As a reader follows it (`LineageSuccessors::follow_with`).
    fn then(mut self, next: &Self) -> Self {
        match fold_step::layer_of(next.data.is_some(), next.overlay.is_some()) {
            Layer::Data => Self { data: next.data.clone(), overlay: None },
            Layer::Overlay => {
                self.overlay.clone_from(&next.overlay);
                self
            }
            Layer::Kept => self,
        }
    }
}

/// The links of one file as the key home's primary holds them, each leaf read once.
struct Chains<'a> {
    storage: &'a ErasureStorage,
    keyrings: BTreeMap<ObjectKey, PrimaryKeyring>,
    seals: BTreeMap<ObjectKey, UnitSeal>,
    links: Links,
    views: BTreeMap<String, DataView>,
}

impl<'a> Chains<'a> {
    fn new(storage: &'a ErasureStorage) -> Self {
        Self { storage, keyrings: BTreeMap::new(), seals: BTreeMap::new(), links: Links::default(), views: BTreeMap::new() }
    }

    async fn keyring(&mut self, object: &ObjectKey) -> Result<&PrimaryKeyring> {
        match self.keyrings.entry(object.clone()) {
            Entry::Occupied(held) => Ok(held.into_mut()),
            Entry::Vacant(entry) => {
                let seal = match self.seals.get(object) {
                    Some(seal) => *seal,
                    None => self.storage.units().seal_of(object).await?,
                };
                Ok(entry.insert(self.storage.units().keys().primary_keyring(object, seal).await?))
            }
        }
    }

    async fn load(&mut self, leaf: &Leaf) -> Result<()> {
        if self.links.0.contains_key(leaf) { return Ok(()); }
        let successors: Vec<Successor> = self.keyring(&leaf.0).await?.successors(leaf.1).cloned().collect();
        let mut links = Vec::with_capacity(successors.len());
        for successor in successors {
            let to = match PatchKind::of(&successor.patch)? {
                PatchKind::Pages => (ObjectKey::new(successor.patch.clone())?, successor.page),
                PatchKind::Metadata => self.load_metadata(&successor).await?,
            };
            links.push(Link { successor, to });
        }
        self.links.0.insert(leaf.clone(), links);
        Ok(())
    }

    async fn load_metadata(&mut self, successor: &Successor) -> Result<Leaf> {
        let patch = read_metadata_patch(self.storage.store().as_ref(), successor).await?;
        let (key, seal, _) = sealed_object(patch.file.metadata.as_ref())?
            .ok_or_else(|| corrupt(format!("{} names an unsealed metadata object", successor.patch)))?;
        let data = sealed_object(patch.file.data.as_ref())?.map(|(key, _, _)| key);
        self.seals.insert(key.clone(), seal);
        self.views.insert(successor.patch.clone(), DataView { data, overlay: patch.overlay });
        Ok((key, 0))
    }

    /// Loads what a reader with `follows` crosses, and answers how many links that is.
    async fn load_path(&mut self, from: &Leaf, follows: &[Scope]) -> Result<usize> {
        let mut at = from.clone();
        for crossed in 0..=SUCCESSOR_CHAIN {
            self.load(&at).await?;
            match nearest(self.links.at(&at), follows) {
                Some(link) => at = link.to.clone(),
                None => return Ok(crossed),
            }
        }
        Err(corrupt(format!("Page {} of {} links more than {SUCCESSOR_CHAIN} successors", from.1, from.0)))
    }

    /// The most links that a reader in `due` crosses from `from`, or `longest` where that is more.
    async fn longest_path(&mut self, from: &Leaf, due: &[Vec<Scope>], mut longest: usize) -> Result<usize> {
        for follows in due { longest = fold_step::longer(longest, self.load_path(from, follows).await?); }
        Ok(longest)
    }

    /// The pages of a data object that have a link, and the most links that a reader in `due` crosses from one of them.
    async fn longest_page(
        &mut self, (data, seal, count): &(ObjectKey, UnitSeal, u32), due: &[Vec<Scope>], mut longest: usize,
    ) -> Result<(BTreeSet<u32>, usize)> {
        self.seals.insert(data.clone(), *seal);
        let pages: BTreeSet<u32> = self.keyring(data).await?.object_successors(*count).into_iter().map(|(page, _)| page).collect();
        for &page in &pages { longest = self.longest_path(&(data.clone(), page), due, longest).await?; }
        Ok((pages, longest))
    }

    /// Loads every link behind the `pages` of a data object.
    async fn load_pages(&mut self, (data, _, _): &(ObjectKey, UnitSeal, u32), pages: &BTreeSet<u32>) -> Result<()> {
        for &page in pages { self.load_all(&(data.clone(), page)).await?; }
        Ok(())
    }

    /// Loads every link behind `from`, in any scope.
    async fn load_all(&mut self, from: &Leaf) -> Result<()> {
        let mut seen = BTreeSet::new();
        let mut pending = vec![from.clone()];
        while let Some(leaf) = pending.pop() {
            if !seen.insert(leaf.clone()) { continue; }
            if fold_step::reaches(seen.len(), SUCCESSOR_CHAIN * SUCCESSOR_CHAIN + 1) {
                return Err(corrupt(format!("{} links more than {} successors", from.0, SUCCESSOR_CHAIN * SUCCESSOR_CHAIN)));
            }
            self.load(&leaf).await?;
            pending.extend(self.links.at(&leaf).iter().map(|link| link.to.clone()));
        }
        Ok(())
    }

    fn view(&self, path: &[&Link]) -> DataView {
        path.iter().filter_map(|link| self.views.get(&link.successor.patch)).fold(DataView::default(), DataView::then)
    }
}

/// The scopes that each database of a family follows, itself first.
pub(super) struct Followers {
    /// `None` for a database whose register is spent: it has no descendant and will have none.
    known: BTreeMap<Scope, Option<Vec<Scope>>>,
    members: BTreeSet<Scope>,
}

impl Followers {
    pub(super) fn of(members: &[Member]) -> Self {
        let known: BTreeMap<_, _> = members.iter()
            .map(|member| (member.database.into_bytes(), Some(follows(member.database, &member.chain)))).collect();
        Self { members: known.keys().copied().collect(), known }
    }

    /// The readers whose ends a fold keeps: those of each scope that occurs, and those of each member of the family.
    fn views(&self, scopes: &BTreeSet<Scope>, issuer: &Scope) -> Vec<Views<'_>> {
        self.known.iter()
            .filter(|(scope, _)| fold_step::has_readers(scopes.contains(*scope), self.members.contains(*scope)))
            .filter_map(|(scope, follows)| {
                let follows = follows.as_deref()?;
                Some(Views { follows, covered: follows.contains(issuer), occurs: scopes.contains(scope) })
            }).collect()
    }

    async fn learn(&mut self, store: &UnitStore, scope: Scope) -> Result<()> {
        if self.known.contains_key(&scope) { return Ok(()); }
        let database = Uuid::from_bytes(scope);
        let chain = if lineage::lineage(store, database).await?.is_spent() {
            None
        } else {
            let mut ancestors = Vec::new();
            let mut ancestry = lineage::Ancestry::of(store, database);
            while let Some(inherited) = ancestry.parent().await? { ancestors.push(inherited.birth.database); }
            let chain = lineage::chain_of(store, database, lineage::Descent::unfolded(ancestors)).await?;
            Some(chain.into_iter().map(Uuid::into_bytes).collect())
        };
        self.known.insert(scope, chain);
        Ok(())
    }
}

/// Folds the chains of `file`, a file as a root stores it, where one of the views in `due` is about to outgrow what a
/// reader follows. `issuer` is the database whose erase is about to patch those views.
pub(super) async fn fold_file(
    storage: &ErasureStorage, issuer: Uuid, file: &publication::File, due: &[Vec<Scope>], followers: &mut Followers,
) -> Result<()> {
    let Some((metadata, seal, _)) = sealed_object(file.metadata.as_ref())? else { return Ok(()) };
    let mut chains = Chains::new(storage);
    chains.seals.insert(metadata.clone(), seal);
    let base: Leaf = (metadata, 0);
    let mut longest = chains.longest_path(&base, due, 0).await?;
    let data = sealed_object(file.data.as_ref())?;
    let mut pages = BTreeSet::new();
    if let Some(data) = &data { (pages, longest) = chains.longest_page(data, due, longest).await?; }
    if !fold_step::reaches(longest, FOLD_AT) { return Ok(()); }

    fold_long_chain(storage, issuer, followers, chains, (base, seal), data, pages, longest).await
}

async fn fold_long_chain(
    storage: &ErasureStorage, issuer: Uuid, followers: &mut Followers, mut chains: Chains<'_>, (base, seal): (Leaf, UnitSeal),
    data: Option<(ObjectKey, UnitSeal, u32)>, mut pages: BTreeSet<u32>, longest: usize,
) -> Result<()> {
    chains.load_all(&base).await?;
    if let Some(data) = &data { chains.load_pages(data, &pages).await?; }
    let issuer = issuer.into_bytes();
    let mut scopes = chains.links.scopes();
    scopes.insert(issuer);
    for &scope in &scopes { followers.learn(storage.store().as_ref(), scope).await?; }
    let readers = followers.views(&scopes, &issuer);
    let Some(folds) = fold_links(&mut chains, (&base, seal), data.as_ref(), &mut pages, &readers).await? else {
        // The erase itself repairs the links between the two chains, and a later one folds.
        tracing::warn!(metadata = %base.0, longest, "A long successor chain could not be folded before this erase");
        return Ok(());
    };
    write_folds(storage, folds).await
}

/// Writes the folds, those of one keyring that follow each other as one write.
async fn write_folds(storage: &ErasureStorage, folds: Vec<LeafFold>) -> Result<()> {
    // Data pages first: a reader takes its pages from the metadata, and no metadata is ahead of the pages it names.
    let by_ring = consecutive_rings(folds);
    for (ring, folds) in by_ring { storage.units().keys().fold(ring, &folds).await?; }
    Ok(())
}

fn consecutive_rings(folds: Vec<LeafFold>) -> Vec<(KeyringId, Vec<LeafFold>)> {
    let mut by_ring: Vec<(KeyringId, Vec<LeafFold>)> = Vec::new();
    for fold in folds {
        let ring = fold.seal.ring();
        if let Some((last, group)) = by_ring.last_mut() && *last == ring {
            group.push(fold);
        } else {
            by_ring.push((ring, vec![fold]));
        }
    }
    by_ring
}

/// The readers of one scope, before the fold.
struct Views<'a> {
    follows: &'a [Scope],
    /// Whether the erase covers them.
    covered: bool,
    /// Whether their scope occurs in the links, or is the issuer's.
    occurs: bool,
}

/// The folds of the data pages in `pages` and then of the metadata, or `None` where the pages and the metadata do not
/// agree on a view and only a repair can say which is right.
async fn fold_links(
    chains: &mut Chains<'_>, (base, seal): (&Leaf, UnitSeal), data: Option<&(ObjectKey, UnitSeal, u32)>,
    pages: &mut BTreeSet<u32>, readers: &[Views<'_>],
) -> Result<Option<Vec<LeafFold>>> {
    let Some((views, metadata)) = metadata_ends(chains, base, readers)? else { return Ok(None) };
    let Some(mut folds) = data_folds(chains, data, pages, &views, readers).await? else { return Ok(None) };
    let Some(next) = folded(&chains.links, base, &metadata)? else { return Ok(None) };
    folds.extend(leaf_fold(&chains.links, base, seal, next));
    Ok(Some(folds))
}

fn collect_overlay_pages(views: &[DataView], readers: &[Views<'_>], pages: &mut BTreeSet<u32>) {
    for (view, reader) in views.iter().zip(readers) {
        if fold_step::believes_metadata(reader.covered, view.data.is_some()) {
            pages.extend(view.overlay.iter().flat_map(BTreeMap::keys));
        }
    }
}

async fn data_folds(
    chains: &mut Chains<'_>, data: Option<&(ObjectKey, UnitSeal, u32)>, pages: &mut BTreeSet<u32>,
    views: &[DataView], readers: &[Views<'_>],
) -> Result<Option<Vec<LeafFold>>> {
    let mut folds = Vec::new();
    let Some((data, data_seal, _)) = data else { return Ok(Some(folds)) };
    collect_overlay_pages(views, readers, pages);
    for &page in pages.iter() {
        let first: Leaf = (data.clone(), page);
        let Some(next) = fold_page(chains, &first, views, readers).await? else { return Ok(None) };
        folds.extend(leaf_fold(&chains.links, &first, *data_seal, next));
    }
    Ok(Some(folds))
}

/// What each of `readers` sees through the metadata, and where it ends there. `None` where a last patch says something else than
/// the chain before it.
fn metadata_ends<'a>(
    chains: &Chains<'_>, base: &Leaf, readers: &[Views<'a>],
) -> Result<Option<(Vec<DataView>, Vec<Reader<'a>>)>> {
    let mut views = Vec::with_capacity(readers.len());
    let mut metadata = Vec::with_capacity(readers.len());
    for &Views { follows, covered, occurs } in readers {
        let installs = fold_step::installs(covered, occurs);
        let path = chains.links.path(base, follows)?;
        let view = chains.view(&path);
        // The last patch alone has to say what the whole chain says.
        let agrees = path.last().map(|last| chains.view(&[*last]) == view);
        if !fold_step::consistent_view(installs, agrees) { return Ok(None); }
        metadata.push(Reader { follows, installs, ends: path.last().map(|link| (*link).clone()) });
        views.push(view);
    }
    Ok(Some((views, metadata)))
}

/// The successors of the data page `first` after a fold, or `None` as in [`folded`] and [`page_reader_end`].
async fn fold_page(
    chains: &mut Chains<'_>, first: &Leaf, views: &[DataView], readers: &[Views<'_>],
) -> Result<Option<BTreeSet<Successor>>> {
    chains.load_all(first).await?;
    let mut ends = Vec::with_capacity(readers.len());
    for (view, &Views { follows, covered, occurs }) in views.iter().zip(readers) {
        let PageReader::Ends(end) = page_reader_end(chains, first, view, follows, covered).await? else { return Ok(None) };
        ends.push(Reader { follows, installs: fold_step::installs(covered, occurs), ends: end });
    }
    folded(&chains.links, first, &ends)
}

/// Where one reader of a data page has to end.
enum PageReader {
    /// After this link, or without one at the page itself.
    Ends(Option<Link>),
    /// The page and the metadata do not agree.
    Disagrees,
}

async fn page_reader_end(
    chains: &mut Chains<'_>, first: &Leaf, view: &DataView, follows: &[Scope], covered: bool,
) -> Result<PageReader> {
    let held = chains.links.path(first, follows)?.last().map(|link| (*link).clone());
    let believes = fold_step::believes_metadata(covered, view.data.is_some());
    let named = view.overlay.as_ref().and_then(|overlay| overlay.get(&first.1));
    // A page link that a crash kept back is installed from the metadata, which readers believe.
    match fold_step::page_end(believes && view.overlay.is_some(), named, held) {
        PageEnd::Held(held) => Ok(PageReader::Ends(held)),
        PageEnd::First => Ok(PageReader::Ends(None)),
        PageEnd::Disagrees => Ok(PageReader::Disagrees),
        PageEnd::Named(target) => named_end(chains, target, follows).await,
    }
}

async fn named_end(chains: &mut Chains<'_>, target: &PatchPage, follows: &[Scope]) -> Result<PageReader> {
    let to: Leaf = (target.patch.clone(), target.page);
    chains.load_all(&to).await?;
    if chains.links.end(&to, follows)? != to { return Ok(PageReader::Disagrees); }
    Ok(PageReader::Ends(Some(Link { successor: page_successor(target)?, to })))
}

/// The successor that names `target`. A fold sets its scope.
fn page_successor(target: &PatchPage) -> Result<Successor> {
    let (_, segment) = condemned_by(target.patch.as_str()).ok_or_else(|| corrupt(format!("{} names no erase", target.patch)))?;
    Ok(Successor { patch: target.patch.to_string(), page: target.page, scope: [0; 16], segment })
}

fn leaf_fold(links: &Links, leaf: &Leaf, seal: UnitSeal, next: BTreeSet<Successor>) -> Option<LeafFold> {
    let over: BTreeSet<Successor> = links.at(leaf).iter().map(|link| link.successor.clone()).collect();
    (over != next).then(|| LeafFold { object: leaf.0.clone(), seal, page: leaf.1, over, next })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: Scope = [1; 16];
    const CHILD: Scope = [2; 16];
    const LATER: Scope = [3; 16];

    fn leaf(name: &str) -> Leaf { (ObjectKey::new(name).unwrap(), 0) }

    /// Links `from` to `to` for the readers of `scope`.
    fn link(links: &mut Links, from: &str, scope: Scope, to: &str) {
        links.0.entry(leaf(from)).or_default().push(Link {
            successor: Successor { patch: format!("patch-{to}"), page: 0, scope, segment: 1 }, to: leaf(to),
        });
    }

    fn reader<'a>(links: &Links, follows: &'a [Scope], installs: bool) -> Reader<'a> {
        Reader { follows, installs, ends: links.path(&leaf("m0"), follows).unwrap().last().map(|link| (*link).clone()) }
    }

    /// `links` after a fold of `m0`.
    fn after(links: &Links, next: &BTreeSet<Successor>) -> Links { after_at(links, "m0", next) }

    fn after_at(links: &Links, first: &str, next: &BTreeSet<Successor>) -> Links {
        let mut folded = Links(links.0.clone());
        folded.0.insert(leaf(first), next.iter().map(|successor| Link {
            successor: successor.clone(), to: leaf(successor.patch.strip_prefix("patch-").unwrap()),
        }).collect());
        folded
    }

    /// The parent and the child erase in turn, so each has links that the other does not follow.
    fn in_turn(rounds: u32) -> Links {
        let mut links = Links::default();
        link(&mut links, "m0", PARENT, "p0");
        link(&mut links, "p0", CHILD, "o0");
        for round in 1..rounds {
            link(&mut links, &format!("p{}", round - 1), PARENT, &format!("p{round}"));
            link(&mut links, &format!("o{}", round - 1), PARENT, &format!("c{round}"));
            link(&mut links, &format!("c{round}"), CHILD, &format!("o{round}"));
        }
        links
    }

    #[test]
    fn a_fold_gives_every_reader_its_end_in_one_link_and_keeps_the_first_link() {
        let links = in_turn(16);
        let (parent, child, born_later) = ([PARENT], [CHILD, PARENT], [LATER, CHILD, PARENT]);
        assert!(links.path(&leaf("m0"), &child).unwrap().len() > 16);
        let readers = [reader(&links, &parent, true), reader(&links, &child, true)];
        let next = folded(&links, &leaf("m0"), &readers).unwrap().unwrap();
        let folded_links = after(&links, &next);
        for follows in [&parent[..], &child, &born_later] {
            assert_eq!(folded_links.end(&leaf("m0"), follows).unwrap(), links.end(&leaf("m0"), follows).unwrap());
            assert_eq!(folded_links.path(&leaf("m0"), follows).unwrap().len(), 1);
        }
        assert!(folded_links.at(&leaf("m0")).iter().any(|link| link.successor.scope == first_scope(PARENT) && link.to == leaf("p0")),
            "the first link stays, so everything behind it stays reachable");
        assert_eq!(folded_links.scopes(), BTreeSet::from([PARENT, CHILD]), "a kept link is no scope");
    }

    #[test]
    fn a_childs_fold_leaves_the_parents_readers_and_their_links_alone() {
        let links = in_turn(8);
        let (parent, child) = ([PARENT], [CHILD, PARENT]);
        let readers = [reader(&links, &parent, false), reader(&links, &child, true)];
        let next = folded(&links, &leaf("m0"), &readers).unwrap().unwrap();
        let folded_links = after(&links, &next);
        assert_eq!(folded_links.path(&leaf("m0"), &parent).unwrap().len(), links.path(&leaf("m0"), &parent).unwrap().len());
        assert_eq!(folded_links.path(&leaf("m0"), &child).unwrap().len(), 1);
    }

    #[test]
    fn folding_again_changes_nothing_and_a_later_fold_adds_no_second_first_link() {
        let mut links = Links::default();
        let names: Vec<String> = (0..40).map(|at| format!("m{at}")).collect();
        for pair in names.windows(2).take(20) { link(&mut links, &pair[0], PARENT, &pair[1]); }
        let parent = [PARENT];
        let next = folded(&links, &leaf("m0"), &[reader(&links, &parent, true)]).unwrap().unwrap();
        let mut once = after(&links, &next);
        assert_eq!(folded(&once, &leaf("m0"), &[reader(&once, &parent, true)]).unwrap().unwrap(), next);

        for pair in names.windows(2).skip(20) { link(&mut once, &pair[0], PARENT, &pair[1]); }
        let again = folded(&once, &leaf("m0"), &[reader(&once, &parent, true)]).unwrap().unwrap();
        assert_eq!(again.len(), 2, "one link to the end and the first one");
        assert_eq!(after(&once, &again).end(&leaf("m0"), &parent).unwrap(), leaf("m39"));
    }

    /// The two folds are one write where the data and the metadata share a keyring, and two writes otherwise.
    #[test]
    fn a_crash_between_the_folds_of_the_data_and_of_the_metadata_moves_no_reader_and_the_rest_folds_later() {
        let mut links = in_turn(8);
        for at in 0..20 { link(&mut links, &format!("d{at}"), PARENT, &format!("d{}", at + 1)); }
        let (parent, child, born_later) = ([PARENT], [CHILD, PARENT], [LATER, CHILD, PARENT]);
        let fold = |links: &Links, first: &str| {
            let readers = [&parent[..], &child].map(|follows| Reader {
                follows, installs: true, ends: links.path(&leaf(first), follows).unwrap().last().map(|link| (*link).clone()),
            });
            folded(links, &leaf(first), &readers).unwrap().unwrap()
        };
        let pages = fold(&links, "d0");
        let crashed = after_at(&links, "d0", &pages);
        for follows in [&parent[..], &child, &born_later] {
            for first in ["d0", "m0"] {
                assert_eq!(crashed.end(&leaf(first), follows).unwrap(), links.end(&leaf(first), follows).unwrap());
            }
            assert_eq!(crashed.path(&leaf("d0"), follows).unwrap().len(), 1);
            assert_eq!(crashed.path(&leaf("m0"), follows).unwrap().len(), links.path(&leaf("m0"), follows).unwrap().len());
        }

        assert_eq!(fold(&crashed, "d0"), pages, "the data is not folded twice");
        let whole = after(&crashed, &fold(&crashed, "m0"));
        for follows in [&parent[..], &child, &born_later] {
            for first in ["d0", "m0"] {
                assert_eq!(whole.end(&leaf(first), follows).unwrap(), links.end(&leaf(first), follows).unwrap());
                assert_eq!(whole.path(&leaf(first), follows).unwrap().len(), 1);
            }
        }
    }

    #[test]
    fn a_reader_whose_end_one_link_cannot_give_refuses_the_fold() {
        let links = in_turn(4);
        let (parent, child) = ([PARENT], [CHILD, PARENT]);
        // The child would lose its own versions if only the parent's scope got a link.
        let readers = [reader(&links, &parent, true), Reader { installs: false, ..reader(&links, &child, true) }];
        assert_eq!(folded(&links, &leaf("m0"), &readers).unwrap(), None);
    }

    #[test]
    fn a_chain_past_the_limit_is_refused_as_corrupt() {
        let mut links = Links::default();
        for at in 0..=SUCCESSOR_CHAIN { link(&mut links, &format!("m{at}"), PARENT, &format!("m{}", at + 1)); }
        assert!(links.path(&leaf("m0"), &[PARENT]).is_err());
        assert_eq!(links.path(&leaf("m1"), &[PARENT]).unwrap().len(), SUCCESSOR_CHAIN);
    }
}
