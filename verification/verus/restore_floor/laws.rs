//! Below what no restore goes.

use crate::basis::{Basis, agrees};
use crate::floor_step::{FloorSource, LossBirth, LossRoot, birth_floor, loss_floor, source};
use vstd::prelude::*;

verus! {

/// An authenticated fork birth agrees with replay exactly where the writer can take that floor.
fn fork_floor_agrees_with_replay(inherited: Option<u64>, start: u64, cut: u64) -> (out: bool)
    ensures out,
{
    let floor = birth_floor(true, inherited, cut);
    agrees(Basis::ForkBirth, false, inherited, start, cut) == floor.is_some()
        && !agrees(Basis::DeclaredLoss, false, inherited, start, cut)
}

/// The inherited cut of a loss successor outranks its own log start, even when the two differ.
fn inherited_loss_agrees_with_replay(at: u64, start: u64, cut: u64) -> (out: bool)
    ensures out,
{
    let birth = LossBirth { own: true, succeeds: true, cut: Some(cut) };
    let floor = loss_floor(birth, LossRoot::Inherited(Some(at)));
    agrees(Basis::DeclaredLoss, true, Some(at), start, cut) == floor.is_some()
        && !agrees(Basis::ForkBirth, true, Some(at), start, cut)
}

/// A replacement with an authenticated import and no ancestor can replay exactly its certified start.
fn imported_loss_agrees_with_replay(start: u64, cut: u64) -> (out: bool)
    ensures out,
{
    let birth = LossBirth { own: true, succeeds: true, cut: Some(start) };
    let root = LossRoot::Imported { signed: true, placed: true, owned: true };
    let floor = loss_floor(birth, root);
    let replay = agrees(Basis::DeclaredLoss, true, None, start, cut);
    match floor {
        Some(at) => at == start && replay == (cut == at),
        None => false,
    }
}

/// When no history survived, the writer and replay both start at zero.
fn empty_loss_agrees_with_replay(cut: u64) -> (out: bool)
    ensures out,
{
    let birth = LossBirth { own: true, succeeds: true, cut: None };
    let floor = loss_floor(birth, LossRoot::Unread);
    let replay = agrees(Basis::DeclaredLoss, true, None, 0, cut);
    match floor {
        Some(at) => at == 0 && replay == (cut == at),
        None => false,
    }
}

/// LAW: a history that began on another one always has somebody who tells its floor: the head or a birth record.
fn an_inherited_history_has_a_floor(raised: u64, succeeds_loss: bool, born: bool, unwoken: bool) -> (out: FloorSource)
    requires
        born || succeeds_loss,
    ensures
        !(out is Beginning),
{
    source(raised, succeeds_loss, born, unwoken)
}

/// LAW: the floor of a lost database's successor never lies above the cut that survived, so no floor takes history away that
/// the signed birth kept, and it never says "the beginning" of a history that survived from a later cut.
fn a_loss_floor_is_the_surviving_cut(birth: LossBirth, root: LossRoot) -> (out: Option<u64>)
    requires
        birth.cut is Some,
    ensures
        out matches Some(floor) ==> birth.cut == Some(floor),
{
    loss_floor(birth, root)
}

}
