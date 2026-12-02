use crate::publication::publish;
use vstd::prelude::*;

verus! {

pub open spec fn may_observe<State, Error>(applied: Result<State, Error>) -> bool {
    match applied {
        Ok(_) => true,
        Err(_) => false,
    }
}

pub fn publication_verdict_follows_apply<State, Error>(planned: Result<State, Error>) {
    let ghost expected = planned;
    let capture = |_: &Vec<u64>| -> (out: ()) ensures out == () { () };
    let apply = move |_: &u64, _: Vec<u64>| -> (out: Result<State, Error>) ensures out == expected {
        planned
    };
    let publication = publish(1u64, Vec::<u64>::new(), capture, apply);
    assert(publication.is_ok() == may_observe(expected));
}

}
