//! A reader deletes what it keeps of a database that is told as dropped, so only the proof of a drop is told as one.

use super::told_end::{
    AudienceRead, EndKind, EndPlace, EndRead, EndStatement, HeadLook, KeptEnd, LossRead, NameRead, NamedPlace, OwnLook, ReportedKind, RootRead, SignedCause, ToldEnd,
    exit_code, hears_end, own_look, read_end, state_end, told_end,
};
use vstd::prelude::*;

verus! {

/// TOLD-1: without a recorded drop, no name, loss or other End is told as a drop.
fn a_drop_needs_its_proof(end: EndRead, loss: LossRead, name: NameRead)
    requires !(end is Dropped),
{
    let told = told_end(end, false, loss, name);
    assert(!(told is Dropped));
}

/// TOLD-2: a database whose data others carry on is never told as dropped, whatever its name says.
fn data_that_lives_on_is_no_drop(kind: EndKind, loss: LossRead, name: NameRead)
    requires kind != (EndKind::Terminal { named: false }),
{
    let told = told_end(read_end(kind), false, loss, name);
    assert(!(told is Dropped));
}

/// TOLD-3: a dropped head is told as dropped, so no reader keeps the data for ever.
fn a_dropped_head_is_told(kept: bool, loss: LossRead, name: NameRead) {
    let told = told_end(read_end(EndKind::Terminal { named: false }), kept, loss, name);
    assert(told is Dropped);
}

/// TOLD-4: a loss that is declared and not sealed ends nothing.
fn a_pending_loss_waits_for_its_seal(name: NameRead)
    requires !(name is Own), !(name is Successor),
{
    let told = told_end(EndRead::Silent, false, LossRead::Pending, name);
    assert(!(told is Lost));
}

/// TOLD-5: the birth key alone admits nobody. A caller that the birth did not admit, or whose grant does not cover the
/// database, hears nothing, whichever key it names.
fn the_birth_key_alone_admits_nobody(same_birth: bool, audience: AudienceRead, covered: bool)
    requires !(audience is Admits) || !covered,
{
    let heard = hears_end(same_birth, audience, covered);
    assert(!heard);
}

/// TOLD-6: a record that keeps no audience tells its end to nobody.
fn an_unrecorded_audience_hears_nothing(same_birth: bool, covered: bool) {
    let heard = hears_end(same_birth, AudienceRead::Unrecorded, covered);
    assert(!heard);
}

/// TOLD-7: whom the birth admitted still hears the end after disposal.
fn an_admitted_reader_hears_the_end() {
    let heard = hears_end(true, AudienceRead::Admits, true);
    assert(heard);
}

/// TOLD-8: a caller that may not hear of a database gets one answer, whatever stands and whatever could be read.
fn an_unheard_caller_learns_nothing(look: HeadLook, kept: KeptEnd) {
    let stated = state_end(false, look, kept);
    assert(stated is Unknown);
}

/// TOLD-9: nothing is signed of a head that was not read, whatever a record says.
fn a_record_alone_is_not_signed(heard: bool, look: HeadLook, kept: KeptEnd)
    requires !(look is Read),
{
    let stated = state_end(heard, look, kept);
    assert(!(stated is Sign));
}

/// TOLD-10: a drop is signed only of a head whose End is a drop.
fn only_a_dropped_head_is_signed_as_dropped(heard: bool, end: EndRead, kept: KeptEnd)
    requires !(end is Dropped),
{
    let stated = state_end(heard, HeadLook::Read(end), kept);
    assert(!(stated == EndStatement::Sign(SignedCause::Dropped)));
}

/// TOLD-11: where the head and a record contradict each other, nothing is signed and somebody is told.
fn a_contradiction_is_reported(end: EndRead, kind: EndRead, same_facts: bool)
    requires !same_facts || kind != end,
{
    let stated = state_end(true, HeadLook::Read(end), KeptEnd::Recorded { kind, same_facts });
    assert(stated is Disagreement);
}

/// TOLD-12: an end that the head states, and that no record contradicts, is signed for whoever may hear it.
fn a_stated_end_is_signed(kind: EndKind)
    requires kind != (EndKind::Lost { succeeded: false }),
{
    let end = read_end(kind);
    let alone = state_end(true, HeadLook::Read(end), KeptEnd::Unrecorded);
    let kept = state_end(true, HeadLook::Read(end), KeptEnd::Recorded { kind: end, same_facts: true });
    assert(alone is Sign && kept is Sign);
}

/// TOLD-13: a failed read, an unborn id and a silent head cannot authorize deletion.
fn only_an_end_exits_with_zero(root: RootRead<u128, u64, u8>, named: NamedPlace)
    requires !(root matches RootRead::Settled { end, .. } && !(end is Silent)),
{
    let look = own_look(root, named);
    let code = exit_code(&look);
    assert(code != 0);
}

/// TOLD-14: even on a mismatch, the report shows the coordinates and order actually read.
fn an_end_elsewhere_exits_with_another_code(kind: EndKind, at: EndPlace, version: u64, position: u64, order: Option<u64>)
    requires version != at.head_version || position != at.position,
{
    let named = NamedPlace { head_version: Some(version), position: Some(position) };
    let root: RootRead<u128, u64, u8> = RootRead::Settled { at, end: read_end(kind), successor: None, order };
    let look = own_look(root, named);
    let code = exit_code(&look);
    assert(code == 12);
    assert(look matches OwnLook::Ended { at: place, order: shown, .. } && place == at && shown == order);
}

/// TOLD-15: an end at the stated place succeeds, whatever its kind.
fn a_stated_place_is_found(kind: EndKind, at: EndPlace) {
    let named = NamedPlace { head_version: Some(at.head_version), position: Some(at.position) };
    let root: RootRead<u128, u64, u8> = RootRead::Settled { at, end: read_end(kind), successor: None, order: None };
    let look = own_look(root, named);
    let code = exit_code(&look);
    assert(look is Ended && code == 0);
}

fn an_unqualified_look_accepts_any_end_place(kind: EndKind, at: EndPlace) {
    let root: RootRead<u128, u64, u8> = RootRead::Settled { at, end: read_end(kind), successor: None, order: None };
    let look = own_look(root, NamedPlace::default());
    let code = exit_code(&look);
    assert(code == 0);
    assert(look matches OwnLook::Ended { at: place, .. } && place == at);
}

/// TOLD-16: a loss names precisely the successor read from the head, even on a coordinate mismatch.
fn a_loss_preserves_its_successor(at: EndPlace, named: NamedPlace, next: u128) {
    let end = read_end(EndKind::Lost { succeeded: true });
    let root: RootRead<u128, u64, u8> = RootRead::Settled { at, end, successor: Some(next), order: None };
    let look = own_look(root, named);
    assert(look matches OwnLook::Ended { kind: ReportedKind::Lost, successor, .. } && successor == Some(next));
}

}
