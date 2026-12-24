// What a reservation keeps over any sequence of uses, that a claim goes back once, and what a container that grows by its room holds.

use crate::held::{Account, Held};
use crate::room::{pays, Kind, Room};
use vstd::prelude::*;

verus! {

pub enum Use {
    Extend(usize),
    Cover(usize),
    Settle(usize),
    Keep(usize),
}

/// MEMORY-1: over any uses of a holder, refused ones included, its account shows what it holds and never passes its limit. When
/// it has given back, its account shows nothing. The account is its own: no other holder makes up for a byte that is missing.
fn every_use_keeps_the_account<R, A: Account<R>>(account: A, uses: &[Use]) -> (out: A)
    requires account.stands(), account.taken() == 0, account.most() >= 0,
    ensures out.stands(), out.taken() == 0, out.most() == account.most(),
{
    let ghost start = account;
    let mut account = account;
    let mut one = Held::nothing();
    let mut at = 0usize;
    while at < uses.len()
        invariant
            at <= uses@.len(),
            account.stands(),
            account.most() == start.most(),
            account.taken() <= account.most(),
            account.taken() == one.spec_bytes(),
        decreases uses@.len() - at,
    {
        match &uses[at] {
            Use::Extend(more) => { let _ = one.extend(*more, &mut account); }
            Use::Cover(bytes) => { let _ = one.cover(*bytes, &mut account); }
            Use::Settle(bytes) => { let _ = one.settle(*bytes, &mut account); }
            Use::Keep(bytes) => { one.keep(*bytes, &mut account); }
        }
        at += 1;
    }
    one.keep(0, &mut account);
    account
}

/// MEMORY-4: what was taken goes back once. A second return of the same bytes has no account that allows it.
fn a_claim_goes_back_once<R, A: Account<R>>(account: A, bytes: usize) -> (out: A)
    requires account.stands(), account.taken() == 0,
    ensures out.stands(), out.taken() == 0,
{
    let mut account = account;
    if account.take(bytes).is_ok() {
        account.give_back(bytes);
    }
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
    requires account.stands(), account.taken() == 0,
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
        invariant
            len <= count, len <= room.spec_entries(), pays(held, kind, room.spec_entries() as int),
            account.stands(), account.taken() == held.spec_bytes(),
        decreases count - len,
    {
        if room.make(len + 1, 0, kind, &mut held, &mut account).is_err() { break; }
        len += 1;
    }
    (len, held)
}

}
