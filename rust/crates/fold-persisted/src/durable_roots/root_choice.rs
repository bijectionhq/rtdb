//! Which of the listed root objects of a database answers a search.
//!
//! The caller lists the objects newest first, reads each one that the search opens, and offers it if it is the object
//! that it looks for. The first one offered answers, unless a later one of the same publication is sealed. An object that
//! does not open is no answer, and it is not absent either: the search keeps the reason, and below it takes only a root
//! whose files are still kept. The Verus area `root_choice` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the register says of a listed root, by its name alone.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Standing {
    /// Pending or published. Collection deletes no file of it.
    Held,
    /// Below a published root. It can start a replay, but its files can be gone.
    Superseded,
    /// An upload that its writer gave up.
    Released,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Standing {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Held <==> holds,
        out is Released <==> !holds && !supplies,
    ))]
    pub(super) fn of(holds: bool, supplies: bool) -> Self {
        if holds { Self::Held } else if supplies { Self::Superseded } else { Self::Released }
    }
}

/// A root that a database owns by record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct OwnedRoot {
    pub(super) through: u64,
    /// The register publishes it. Otherwise only a fork edge keeps it.
    pub(super) registered: bool,
    pub(super) digest: [u8; 32],
}

/// The objects seen so far.
pub(super) struct RootSearch<K, I, E> {
    best: Option<(K, I)>,
    damaged: Option<E>,
}

/// What a search found. The image cannot be taken without a choice about the damage: the older root holds none of the
/// records between the two.
pub(super) struct Found<I, E> {
    image: Option<I>,
    /// Why the newest object that did not open was passed over.
    damaged: Option<E>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a search opens an object. `None` is a birth root, or any root where the database has no register.
pub(super) open spec fn opened(standing: Option<Standing>, damaged: bool) -> bool {
    match standing {
        None | Some(Standing::Held) => true,
        Some(Standing::Superseded) => !damaged,
        Some(Standing::Released) => false,
    }
}

/// Whether a durable point stands on `root` rather than on `other`: at one position a published root comes before one
/// that only a fork edge keeps, which a later publication there superseded.
pub(super) open spec fn outranks(root: OwnedRoot, other: OwnedRoot) -> bool {
    other.through < root.through || other.through == root.through && (root.registered || !other.registered)
}

impl<K, I, E> RootSearch<K, I, E> {
    pub closed spec fn best(&self) -> Option<(K, I)> { self.best }
    pub closed spec fn damage(&self) -> Option<E> { self.damaged }
}

impl<I, E> Found<I, E> {
    pub closed spec fn image(&self) -> Option<I> { self.image }
    pub closed spec fn damage(&self) -> Option<E> { self.damaged }
}

}

/// The root of `owned` that no other one outranks, and the last of several equal ones. No owned root lies above it, so
/// no fork child was born above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> owned@.len() == 0,
    out matches Some(root) ==> owned@.contains(root)
        && forall|i: int| 0 <= i < owned@.len() ==> outranks(root, #[trigger] owned@[i]),
))]
pub(super) fn newest_owned(owned: &[OwnedRoot]) -> Option<OwnedRoot> {
    let mut newest: Option<OwnedRoot> = None;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= owned@.len(),
            newest is None <==> at == 0,
            newest matches Some(root) ==> owned@.contains(root)
                && forall|i: int| 0 <= i < at ==> outranks(root, #[trigger] owned@[i]),
        decreases owned@.len() - at,
    ))]
    while at < owned.len() {
        let root = owned[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(owned@[at as int] == root); }
        let taken = match newest {
            Some(held) => held.through < root.through || held.through == root.through && (root.registered || !held.registered),
            None => true,
        };
        if taken { newest = Some(root); }
        at += 1;
    }
    newest
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K, I, E> RootSearch<K, I, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.best() is None, out.damage() is None))]
    pub(super) fn new() -> Self { Self { best: None, damaged: None } }

    /// The key of the object that answers so far.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.best() { Some(best) => Some(&best.0), None => None },
    ))]
    pub(super) fn best_key(&self) -> Option<&K> {
        match &self.best {
            Some((key, _)) => Some(key),
            None => None,
        }
    }

    /// Whether the next object is read. The name decides before the read: a damaged object of a released root is no base,
    /// so it stops no recovery.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opened(standing, self.damage() is Some)))]
    pub(super) fn opens(&self, standing: Option<Standing>) -> bool {
        match standing {
            None | Some(Standing::Held) => true,
            Some(Standing::Superseded) => self.damaged.is_none(),
            Some(Standing::Released) => false,
        }
    }

    /// Whether a birth root answers only if it is empty. The first published root lets the files of a birth root go, and
    /// an empty birth has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (birth && published && self.damage() is Some)))]
    pub(super) fn needs_empty_birth(&self, birth: bool, published: bool) -> bool {
        birth && published && self.damaged.is_some()
    }

    /// Passes over an object that does not open. The newest reason stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).best() == old(self).best(),
        final(self).damage() == if old(self).damage() is Some { old(self).damage() } else { Some(error) },
    ))]
    pub(super) fn pass_damaged(&mut self, error: E) {
        if self.damaged.is_none() { self.damaged = Some(error); }
    }

    /// Takes an object that the caller looks for. Answers whether the search ends: a sealed object supersedes its unsealed
    /// siblings, and otherwise the first one stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == sealed,
        final(self).damage() == old(self).damage(),
        final(self).best() == if sealed || old(self).best() is None { Some((key, image)) } else { old(self).best() },
    ))]
    pub(super) fn offer(&mut self, key: K, image: I, sealed: bool) -> bool {
        if sealed || self.best.is_none() { self.best = Some((key, image)); }
        sealed
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.damage() == self.damage(),
        out.image() == match self.best() { Some(best) => Some(best.1), None => None },
    ))]
    pub(super) fn found(self) -> Found<I, E> {
        let image = match self.best {
            Some((_, image)) => Some(image),
            None => None,
        };
        Found { image, damaged: self.damaged }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<I, E> Found<I, E> {
    /// The image, whatever was passed over for it. Without one the damage is the answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (self.image(), self.damage()) {
        (Some(image), _) => out == Ok::<Option<I>, E>(Some(image)),
        (None, Some(error)) => out == Err::<Option<I>, E>(error),
        (None, None) => out == Ok::<Option<I>, E>(None),
    }))]
    pub(super) fn any(self) -> Result<Option<I>, E> {
        match self.image {
            Some(image) => Ok(Some(image)),
            None => match self.damaged {
                Some(error) => Err(error),
                None => Ok(None),
            },
        }
    }

    /// The image, only where no newer object was passed over for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self.damage() {
        Some(error) => out == Err::<Option<I>, E>(error),
        None => out == Ok::<Option<I>, E>(self.image()),
    }))]
    pub(super) fn undamaged(self) -> Result<Option<I>, E> {
        match self.damaged {
            Some(error) => Err(error),
            None => Ok(self.image),
        }
    }

    /// The image beside the reason why a newer one was passed over.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.image(), self.damage())))]
    pub(super) fn or_older(self) -> (Option<I>, Option<E>) { (self.image, self.damaged) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn below_a_damaged_object_only_a_held_root_opens() {
        let mut search = RootSearch::<u8, u8, &str>::new();
        assert!(search.opens(Some(Standing::of(false, true))));
        assert!(!search.opens(Some(Standing::of(false, false))));
        assert!(!search.needs_empty_birth(true, true));
        search.pass_damaged("newest");
        search.pass_damaged("older");
        assert!(!search.opens(Some(Standing::of(false, true))));
        assert!(search.opens(Some(Standing::of(true, true))) && search.opens(None));
        assert!(search.needs_empty_birth(true, true) && !search.needs_empty_birth(true, false));
        assert_eq!(search.found().any(), Err("newest"));
    }

    #[test]
    fn the_first_object_answers_unless_a_later_one_is_sealed() {
        let mut search = RootSearch::<u8, u8, &str>::new();
        assert!(!search.offer(3, 30, false));
        assert!(!search.offer(2, 20, false));
        assert_eq!(search.best_key(), Some(&3));
        assert!(search.offer(1, 10, true));
        assert_eq!(search.found().undamaged(), Ok(Some(10)));
    }

    #[test]
    fn an_older_image_is_not_the_whole_of_what_is_stored() {
        let search = || {
            let mut search = RootSearch::<u8, u8, &str>::new();
            search.pass_damaged("newest");
            search.offer(1, 10, false);
            search.found()
        };
        assert_eq!(search().undamaged(), Err("newest"));
        assert_eq!(search().any(), Ok(Some(10)));
        assert_eq!(search().or_older(), (Some(10), Some("newest")));
    }
}
