//! A lineage manifest as it is stored ([`stored::Body`]) and as this crate uses it. Every field is named on both sides, so
//! one that is added is stored too.

#[path = "body_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod body_step;
use body_step as step;

use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use super::{
    Birth, BornOn, ChildChange, ChildEdit, EdgeOwner, ForkEdge, Inherits, Lineage, NamedRoot, Parent, edge_key, membership::Fate,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

fn child_id(name: &str) -> Option<u128> {
    let key = name.as_bytes();
    if !step::key_width(key.len()) { return None; }
    let mut bytes = [0; 16];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = step::key_byte(key, index)?;
    }
    Some(u128::from_be_bytes(bytes))
}

/// The body of the manifest that `write` leaves. `None` for an edge that no [`edge_key`] names, and for the nil write.
pub(super) fn written(write: Uuid, lineage: &Lineage) -> Option<Vec<u8>> {
    let Lineage { born_of, edges, live_children, child_edit, unlinked, unlink_refused, closed, birth } = lineage;
    // The keys are lowercase digits of one length, so their order is the order of the ids.
    let edges = edges.iter().map(|(name, edge)| {
        let child = child_id(name)?;
        let ForkEdge { opened, newest, roots, owner: EdgeOwner::BirthAttempt { attempt, expires_at }, loss } = edge;
        Some(stored::Edge {
            child, opened: *opened,
            newest: newest.map_or(stored::Newest::None, |found| stored::Newest::Root(root(found))),
            roots: roots.iter().copied().map(root).collect(),
            attempt: attempt.as_u128(), expires_at: *expires_at, loss: *loss,
        })
    }).collect::<Option<Vec<_>>>()?;
    stored::Body {
        write: write.as_u128(),
        born_of: born_of.map_or(stored::Origin::None, |born| stored::Origin::Of(parent(born))),
        edges,
        live_children: *live_children,
        child_edit: pending(*child_edit),
        unlinked: *unlinked,
        unlink_refused: unlink_refused.map_or(stored::Refused::None, |unlink| stored::Refused::By(unlink.as_u128())),
        closed: *closed,
        birth: match birth {
            Fate::Open => stored::Fate::Open,
            Fate::Borne => stored::Fate::Borne,
            Fate::Never => stored::Fate::Never,
        },
    }.written()
}

/// The lineage in the body of a manifest, or `None` for bytes that no manifest has.
pub(super) fn read(bytes: &[u8]) -> Option<Lineage> {
    let stored::Body {
        write: _, born_of, edges, live_children, child_edit, unlinked, unlink_refused, closed, birth,
    } = stored::Body::read(bytes)?;
    let edges = edges.into_iter().map(|edge| {
        let stored::Edge { child, opened, newest, roots, attempt, expires_at, loss } = edge;
        (edge_key(Uuid::from_u128(child)), ForkEdge {
            opened,
            newest: match newest {
                stored::Newest::None => None,
                stored::Newest::Root(found) => Some(root_of(found)),
            },
            roots: roots.into_iter().map(root_of).collect(),
            owner: EdgeOwner::BirthAttempt { attempt: Uuid::from_u128(attempt), expires_at },
            loss,
        })
    }).collect();
    Some(Lineage {
        born_of: match born_of {
            stored::Origin::None => None,
            stored::Origin::Of(born) => Some(parent_of(born)),
        },
        edges,
        live_children,
        child_edit: edit_of(child_edit),
        unlinked,
        unlink_refused: match unlink_refused {
            stored::Refused::None => None,
            stored::Refused::By(unlink) => Some(Uuid::from_u128(unlink)),
        },
        closed,
        birth: match birth {
            stored::Fate::Open => Fate::Open,
            stored::Fate::Borne => Fate::Borne,
            stored::Fate::Never => Fate::Never,
        },
    })
}

fn pending(child_edit: Option<ChildEdit>) -> stored::Pending {
    match child_edit {
        None => stored::Pending::None,
        Some(ChildEdit { id, child, change: ChildChange::Link(born) }) =>
            stored::Pending::Link { id: id.as_u128(), child: child.as_u128(), parent: parent(born) },
        Some(ChildEdit { id, child, change: ChildChange::Unlink }) =>
            stored::Pending::Unlink { id: id.as_u128(), child: child.as_u128() },
    }
}

fn edit_of(child_edit: stored::Pending) -> Option<ChildEdit> {
    match child_edit {
        stored::Pending::None => None,
        stored::Pending::Link { id, child, parent } => Some(ChildEdit {
            id: Uuid::from_u128(id), child: Uuid::from_u128(child), change: ChildChange::Link(parent_of(parent)),
        }),
        stored::Pending::Unlink { id, child } => Some(ChildEdit {
            id: Uuid::from_u128(id), child: Uuid::from_u128(child), change: ChildChange::Unlink,
        }),
    }
}

fn root((at, digest): (u64, [u8; 32])) -> stored::Root { stored::Root { at, digest } }

fn root_of(stored::Root { at, digest }: stored::Root) -> (u64, [u8; 32]) { (at, digest) }

fn named(NamedRoot { owner, at, digest }: NamedRoot) -> stored::NamedRoot {
    stored::NamedRoot { owner: owner.as_u128(), at, digest }
}

fn named_of(stored::NamedRoot { owner, at, digest }: stored::NamedRoot) -> NamedRoot {
    NamedRoot { owner: Uuid::from_u128(owner), at, digest }
}

fn time(micros: Option<i64>) -> stored::Time { micros.map_or(stored::Time::None, stored::Time::At) }

fn time_of(time: stored::Time) -> Option<i64> {
    match time {
        stored::Time::None => None,
        stored::Time::At(micros) => Some(micros),
    }
}

fn parent(Parent { database, birth, source_through, t_birth_hi, born_on: BornOn { source, borrowed } }: Parent) -> stored::Parent {
    stored::Parent {
        database: database.as_u128(),
        birth: match birth {
            Birth::Fork { at, as_of } => stored::Birth::Fork { at, as_of: time(as_of) },
            Birth::BitemporalFork { at, as_of, valid_time } => stored::Birth::BitemporalFork { at, as_of: time(as_of), valid_time },
            Birth::DeclaredLoss => stored::Birth::DeclaredLoss,
        },
        source_through,
        t_birth_hi: time(t_birth_hi.map(|Timestamp(micros)| micros)),
        source: match source {
            Inherits::Unstated => stored::Inherits::Unstated,
            Inherits::Nothing => stored::Inherits::Nothing,
            Inherits::Root(root) => stored::Inherits::Root(named(root)),
        },
        borrowed: borrowed.map_or(stored::Borrowed::None, |root| stored::Borrowed::Root(named(root))),
    }
}

fn parent_of(stored::Parent { database, birth, source_through, t_birth_hi, source, borrowed }: stored::Parent) -> Parent {
    Parent {
        database: Uuid::from_u128(database),
        birth: match birth {
            stored::Birth::Fork { at, as_of } => Birth::Fork { at, as_of: time_of(as_of) },
            stored::Birth::BitemporalFork { at, as_of, valid_time } => Birth::BitemporalFork { at, as_of: time_of(as_of), valid_time },
            stored::Birth::DeclaredLoss => Birth::DeclaredLoss,
        },
        source_through,
        t_birth_hi: time_of(t_birth_hi).map(Timestamp),
        born_on: BornOn {
            source: match source {
                stored::Inherits::Unstated => Inherits::Unstated,
                stored::Inherits::Nothing => Inherits::Nothing,
                stored::Inherits::Root(root) => Inherits::Root(named_of(root)),
            },
            borrowed: match borrowed {
                stored::Borrowed::None => None,
                stored::Borrowed::Root(root) => Some(named_of(root)),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WRITE: Uuid = Uuid::from_u128(0x77);

    fn edge(opened: i64, newest: Option<(u64, [u8; 32])>, roots: &[(u64, [u8; 32])], loss: bool) -> ForkEdge {
        ForkEdge {
            opened, newest, roots: roots.to_vec(), loss,
            owner: EdgeOwner::BirthAttempt { attempt: Uuid::from_u128(9), expires_at: i64::MIN },
        }
    }

    fn lineages() -> Vec<Lineage> {
        let root = NamedRoot { owner: Uuid::from_u128(3), at: 11, digest: [4; 32] };
        let parent = |birth, t_birth_hi, source, borrowed| Parent {
            database: Uuid::from_u128(2), birth, source_through: 12, t_birth_hi, born_on: BornOn { source, borrowed },
        };
        let fork = parent(Birth::Fork { at: 7, as_of: None }, None, Inherits::Unstated, None);
        let bitemporal = parent(
            Birth::BitemporalFork { at: 7, as_of: Some(-1), valid_time: i64::MAX }, Some(Timestamp(5)), Inherits::Root(root), Some(root),
        );
        let lost = parent(Birth::DeclaredLoss, None, Inherits::Nothing, None);
        let link = |born| Some(ChildEdit { id: Uuid::from_u128(5), child: Uuid::from_u128(6), change: ChildChange::Link(born) });
        let unlink = Some(ChildEdit { id: Uuid::from_u128(5), child: Uuid::from_u128(6), change: ChildChange::Unlink });
        vec![
            Lineage::default(),
            Lineage { born_of: Some(fork), child_edit: unlink, unlinked: true, birth: Fate::Never, ..Lineage::default() },
            Lineage { born_of: Some(bitemporal), child_edit: link(lost), closed: true, birth: Fate::Borne, ..Lineage::default() },
            Lineage {
                born_of: Some(lost), live_children: u64::MAX, unlink_refused: Some(Uuid::from_u128(8)),
                edges: [
                    (edge_key(Uuid::from_u128(u128::MAX)), edge(1, None, &[], false)),
                    (edge_key(Uuid::from_u128(0xa0)), edge(-1, Some((9, [1; 32])), &[(9, [1; 32]), (8, [2; 32])], true)),
                    (edge_key(Uuid::from_u128(0x9f)), edge(0, None, &[(1, [3; 32])], false)),
                ].into_iter().collect(),
                ..Lineage::default()
            },
        ]
    }

    #[test]
    fn a_manifest_reads_back_and_no_other_length_does() {
        for lineage in lineages() {
            let bytes = written(WRITE, &lineage).unwrap();
            assert_eq!(read(&bytes), Some(lineage));
            assert_eq!(read(&bytes[..bytes.len() - 1]), None);
            assert_eq!(read(&[&bytes[..], &[0]].concat()), None);
        }
    }

    #[test]
    fn an_empty_manifest_has_these_bytes() {
        let bytes = written(WRITE, &Lineage::default()).unwrap();
        // The write, no parent, no edges, no children, no edit, the id is not spent, no refused unlink, open, undecided.
        assert_eq!(bytes, [&0x77_u128.to_be_bytes()[..], &[0], &[0; 8], &[0; 8], &[0, 0, 0, 0, 0]].concat());
        assert_eq!(read(&[&[0; 16][..], &bytes[16..]].concat()), None, "a manifest names its write");
        assert_eq!(written(Uuid::nil(), &Lineage::default()), None);
    }

    #[test]
    fn an_edge_out_of_order_or_named_twice_is_refused() {
        let edges = |ids: [u128; 2]| stored::Body {
            write: 1, born_of: stored::Origin::None,
            edges: ids.into_iter().map(|child| stored::Edge {
                child, opened: 0, newest: stored::Newest::None, roots: Vec::new(), attempt: 1, expires_at: 0, loss: false,
            }).collect(),
            live_children: 0, child_edit: stored::Pending::None, unlinked: false, unlink_refused: stored::Refused::None,
            closed: false, birth: stored::Fate::Open,
        };
        assert!(edges([1, 2]).written().is_some_and(|bytes| read(&bytes).is_some()));
        for ids in [[2, 1], [1, 1]] {
            assert!(edges(ids).written().is_none());
            assert_eq!(read(&rtdb_value::codec::image(&edges(ids))), None);
        }
    }

    #[test]
    fn canonical_edge_keys_preserve_byte_order_and_all_digits() {
        let id = Uuid::from_u128(0x0123456789abcdef_fedcba9876543210);
        let key = edge_key(id);
        assert_eq!(child_id(&key), Some(id.as_u128()));
        assert_eq!(child_id(&key.to_uppercase()), None);
        assert_eq!(child_id(&format!("{key}0")), None);
        assert_eq!(child_id(&key.replace('9', "g")), None);
    }

    #[test]
    fn an_edge_under_a_name_that_is_no_key_is_not_written() {
        for name in ["child", "000000000000000000000000000000A0", "00000000-0000-0000-0000-0000000000a0"] {
            let lineage = Lineage { edges: [(name.to_owned(), edge(0, None, &[], false))].into_iter().collect(), ..Lineage::default() };
            assert_eq!(written(WRITE, &lineage), None, "{name}");
        }
    }
}
