// What a reservation keeps over any sequence of uses, and what a container that grows by its room holds.

use crate::held::{Account, Held};
use crate::room::{pays, Kind, Room};
use vstd::prelude::*;

verus! {

pub enum Use {
    Extend(usize),
    Cover(usize),
    Settle(usize),
    Keep(usize),
    Split(usize),
    Join,
}

/// MEMORY-1: over any uses of two holders on one account, refused ones included, what was taken less what was given back
/// is what they hold, and the account never passes its limit. When both have given back, it shows what it showed before.
fn every_use_keeps_the_account<R, A: Account<R>>(account: A, uses: &[Use]) -> (out: A)
    requires account.taken() <= account.most(),
    ensures out.taken() == account.taken(), out.most() == account.most(),
{
    let ghost start = account;
    let mut account = account;
    let mut one = Held::nothing();
    let mut two = Held::nothing();
    let mut at = 0usize;
    while at < uses.len()
        invariant
            at <= uses@.len(),
            account.most() == start.most(),
            account.taken() <= account.most(),
            account.taken() == start.taken() + one.spec_bytes() + two.spec_bytes(),
        decreases uses@.len() - at,
    {
        match &uses[at] {
            Use::Extend(more) => { let _ = one.extend(*more, &mut account); }
            Use::Cover(bytes) => { let _ = two.cover(*bytes, &mut account); }
            Use::Settle(bytes) => { let _ = one.settle(*bytes, &mut account); }
            Use::Keep(bytes) => { two.keep(*bytes, &mut account); }
            Use::Split(bytes) => {
                if let Some(part) = one.split(*bytes) {
                    let mut part = part;
                    if !two.join(&mut part) { let _ = one.join(&mut part); }
                }
            }
            Use::Join => { let _ = one.join(&mut two); }
        }
        at += 1;
    }
    one.keep(0, &mut account);
    two.keep(0, &mut account);
    account
}

/// MEMORY-2: a split and a join lose nothing.
fn a_part_comes_back_whole(held: Held, bytes: usize) -> (out: Held)
    ensures out.spec_bytes() == held.spec_bytes(),
{
    let mut held = held;
    if let Some(part) = held.split(bytes) {
        let mut part = part;
        let _ = held.join(&mut part);
    }
    held
}

/// MEMORY-3: a container that makes room for each entry before it comes is paid for at every length, by the stated bound of
/// its kind. A refusal leaves it as it was.
fn what_is_held_is_paid_for<R, A: Account<R>>(kind: Kind, count: usize, account: A) -> (out: (usize, Held))
    ensures out.0 <= count, out.1.spec_bytes() >= kind.bound(out.0 as int),
{
    let mut account = account;
    let mut held = Held::nothing();
    let mut room = Room::none();
    let mut len = 0usize;
    proof {
        assert forall|n: int| 0 <= n <= 0 implies held.spec_bytes() >= #[trigger] kind.bound(n) by {
            if let Kind::Vector(entry) = kind { assert(n * entry == 0) by (nonlinear_arith) requires n == 0; }
        }
    }
    while len < count
        invariant len <= count, len <= room.spec_entries(), pays(held, kind, room.spec_entries() as int),
        decreases count - len,
    {
        if room.make(len + 1, 0, kind, &mut held, &mut account).is_err() { break; }
        len += 1;
    }
    (len, held)
}

}
