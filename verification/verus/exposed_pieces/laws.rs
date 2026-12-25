use crate::exposed::{Beside, Sides, tells};
use vstd::prelude::*;

verus! {

/// Two areas have a piece in common. On one side of it they draw it once, the earlier edge doing so. On both sides of it neither
/// draws it, as their union has it inside.
fn a_common_piece_is_drawn_once(on_left: bool, other_on_left: bool) {
    let (first, second) = (Sides::new(Some(on_left)), Sides::new(Some(other_on_left)));
    let ghost none = Seq::<Beside>::empty();
    assert(tells(first, Some(on_left), none) && tells(second, Some(other_on_left), none));
    let ghost later = Beside { drawn: false, inside_left: Some(other_on_left) };
    let ghost earlier = Beside { drawn: true, inside_left: Some(on_left) };
    let first = first.with(Beside { drawn: false, inside_left: Some(other_on_left) });
    let second = second.with(Beside { drawn: true, inside_left: Some(on_left) });
    assert(tells(first, Some(on_left), none.push(later)) && tells(second, Some(other_on_left), none.push(earlier)));
    assert(none.push(later)[0] == later && none.push(earlier)[0] == earlier);
    let (shown, again) = (first.may_show(), second.may_show());
    assert(shown == (on_left == other_on_left));
    assert(!again);
}

}
