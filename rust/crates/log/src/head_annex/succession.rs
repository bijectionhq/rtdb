//! The successors of an ended head, as its annex holds them.

use rtdb_domain::placement::PoolId;
use rtdb_value::field;
use uuid::Uuid;

use crate::succession::{MAX_SPLIT_SUCCESSORS, SplitChild, Succession, Successor};

const NONE: u8 = 0;
const SPLIT: u8 = 1;
const LOST: u8 = 2;
const LOST_TO: u8 = 3;

/// Whether a head may end with this. A split has between two and [`MAX_SPLIT_SUCCESSORS`] children, each named once.
pub(crate) fn admissible(succession: &Succession) -> bool {
    let Succession::Split { children } = succession else { return true };
    let distinct: std::collections::BTreeSet<Uuid> = children.iter().map(|child| child.successor.db).collect();
    (2..=MAX_SPLIT_SUCCESSORS).contains(&children.len()) && distinct.len() == children.len()
}

/// A name is at most 63 bytes, so its length fits one.
fn put_name(out: &mut Vec<u8>, name: &str) {
    out.push(name.len() as u8);
    out.extend_from_slice(name.as_bytes());
}

fn read_name(input: &mut &[u8]) -> Option<String> {
    let [length] = field::array::<1>(input)?;
    String::from_utf8(field::take(input, usize::from(length))?.to_vec()).ok()
}

fn put_successor(out: &mut Vec<u8>, Successor { pool: PoolId { domain, name }, db }: &Successor) {
    put_name(out, domain.as_str());
    put_name(out, name.as_str());
    out.extend_from_slice(db.as_bytes());
}

fn read_successor(input: &mut &[u8]) -> Option<Successor> {
    let domain = read_name(input)?.try_into().ok()?;
    let name = read_name(input)?.try_into().ok()?;
    Some(Successor { pool: PoolId::new(domain, name), db: Uuid::from_bytes(field::array(input)?) })
}

/// The caller admitted the value, so the count of children fits one byte.
pub(crate) fn put(out: &mut Vec<u8>, succession: Option<&Succession>) {
    match succession {
        None => out.push(NONE),
        Some(Succession::Split { children }) => {
            out.push(SPLIT);
            out.push(children.len() as u8);
            for SplitChild { successor, filter } in children {
                put_successor(out, successor);
                out.extend_from_slice(filter);
            }
        }
        Some(Succession::Lost { successor: None }) => out.push(LOST),
        Some(Succession::Lost { successor: Some(successor) }) => {
            out.push(LOST_TO);
            put_successor(out, successor);
        }
    }
}

pub(crate) fn read(input: &mut &[u8]) -> Option<Option<Succession>> {
    let [kind] = field::array::<1>(input)?;
    let succession = match kind {
        NONE => return Some(None),
        SPLIT => {
            let [count] = field::array::<1>(input)?;
            let mut children = Vec::new();
            for _ in 0..count {
                children.push(SplitChild { successor: read_successor(input)?, filter: field::array(input)? });
            }
            Succession::Split { children }
        }
        LOST => Succession::Lost { successor: None },
        LOST_TO => Succession::Lost { successor: Some(read_successor(input)?) },
        _ => return None,
    };
    admissible(&succession).then_some(Some(succession))
}
