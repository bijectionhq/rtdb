#[path = "../../../rust/crates/tx/src/transact/publication.rs"]
mod publication;

use publication::{publish, receipt_position, refuses, settles};
use vstd::prelude::*;

verus! {

fn accepted_publication_keeps_the_receipt_and_full_effect_order() {
    let capture = |effects: &Vec<u64>| -> (out: Vec<u64>) ensures out@ == effects@ {
        let copied = effects.clone();
        assert(copied@ =~= effects@);
        copied
    };
    let apply = |receipt: &u64, effects: Vec<u64>| -> (out: Result<(), u8>)
        ensures out.is_ok() == (*receipt == 25 && effects@ == seq![3u64, 5u64, 8u64]),
                out matches Err(error) ==> error == 9,
    {
        if *receipt == 25 && effects.len() == 3 && effects[0] == 3 && effects[1] == 5 && effects[2] == 8 {
            assert(effects@ =~= seq![3u64, 5u64, 8u64]);
            Ok(())
        } else {
            Err(9)
        }
    };
    let applied = publish(25u64, vec![3u64, 5, 8], capture, apply);
    assert(applied matches Ok(group) ==> group.receipt == 25 && group.effects@ == seq![3u64, 5u64, 8u64]);
    assert(applied.is_ok());
    let rejected = publish(26u64, vec![3u64, 5, 8], capture, apply);
    assert(rejected matches Err(error) && error == 9);
}

fn terminal_binds_the_original_source_and_checks_the_cutoff() {
    let ordinary = receipt_position(7, false);
    let reserved = receipt_position(7, true);
    let exhausted = receipt_position(u64::MAX, true);
    let good = settles(7, 7, 8, 8, 11, Some(12));
    let wrong = settles(7, 6, 8, 8, 11, Some(12));
    let at_cutoff = settles(7, 7, 8, 8, 12, Some(12));
    let discharged = refuses(7, 7, 9);
    let before_source = refuses(7, 7, 6);
    assert(ordinary == Some(7) && reserved == Some(8) && exhausted.is_none());
    assert(good && !wrong && !at_cutoff && discharged && !before_source);
}

}
