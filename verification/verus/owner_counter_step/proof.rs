#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/signed_bytes.rs"]
pub mod signed_bytes;

#[path = "../../../rust/crates/fold-persisted/src/history/owner_counters_step.rs"]
mod owner_counters_step;
#[path = "../../../rust/crates/fold-persisted/src/history/owner_counters/step.rs"]
mod step;

use step::{Image, ImageFault, Stored, image_fields};
use vstd::{prelude::*, utf8::encode_utf8};

verus! {

/// M59. Reopening the edit cannot transfer a counter to a different owner or generation.
fn tenure_round_trip(database: [u8; 16], owner: u32, epoch: u64, serving: u32) {
    let fields = step::write_tenure(database, owner, epoch);
    match step::read_tenure(Some(fields)) {
        Ok((id, Some(home), opened)) => {
            assert(id@ == database@ && home == owner && opened == epoch && epoch > 0);
            let serves = owner_counters_step::serves_owner(serving, home);
            assert(serves == (serving == owner));
        },
        Err(step::TenureFault::Missing) => assert(epoch == 0),
        _ => assert(false),
    }
}

fn tenure_canonical(bytes: Vec<u8>, owner: Option<u32>, epoch: u64) {
    let ghost original = bytes@;
    if let Ok((id, Some(home), opened)) = step::read_tenure(Some((bytes, owner, epoch))) {
        let fields = step::write_tenure(id, home, opened);
        assert(fields.0@ == original && fields.1 == owner && fields.2 == epoch && epoch > 0);
    }
}

proof fn same_unit_action(a: step::Action<()>, read: Option<step::Action<()>>)
    requires read == match a {
        step::Action::Retire(()) => Some(step::Action::Retire(())),
        step::Action::Retry { delay_micros, attempt } => Some(step::Action::Retry { delay_micros, attempt }),
        step::Action::Park(cause) => Some(step::Action::Park(cause)),
    },
    ensures read == Some(a),
{
    match a {
        step::Action::Retire(u) => assert(u == ()),
        _ => {},
    }
}

/// M59. A settlement inside the edit retains the complete action and the signed witness.
fn action_round_trip(action: step::Action<()>, lo: i64) {
    let stored = step::write_action(action);
    let fields = step::write_edit(step::Edit::<u8, u8, _>::Settle(stored, lo));
    let edit = step::edit(fields.0, fields.1, fields.2, fields.3);
    match edit {
        Some(step::Edit::Settle(field, witness)) => {
            let read = step::read_action(Some(field));
            proof { same_unit_action(action, read); }
            assert(read == Some(action) && witness == lo);
        },
        _ => { assert(false); },
    }
}

fn action_canonical(field: Option<step::Action<bool>>) {
    let read = step::read_action(field);
    if let Some(action) = read {
        let written = step::write_action(action);
        assert(Some(written) == field);
    } else {
        assert(field == None || field == Some(step::Action::Retire(false)));
    }
}

/// M59 covers the edit envelope, treating the actor, rows and settlement as opaque payloads.
/// An empty batch cannot become a settlement or a successful no-op.
fn edit_round_trip<A, R, S>(decision: step::Edit<A, R, S>) -> (out: Option<step::Edit<A, R, S>>)
    ensures match decision {
        step::Edit::Add(_, rows) => out == if rows@.len() == 0 { None } else { Some(decision) },
        step::Edit::Settle(_, _) => out == Some(decision),
    },
{
    let (actor, rows, settlement, witnessed) = step::write_edit(decision);
    step::edit(actor, rows, settlement, witnessed)
}

fn edit_canonical<A, R, S>(actor: Option<A>, rows: Vec<R>, settlement: Option<S>, witnessed: Option<i64>) {
    let ghost original = (actor, rows@, settlement, witnessed);
    if let Some(decision) = step::edit(actor, rows, settlement, witnessed) {
        let written = step::write_edit(decision);
        assert(written.1@ =~= original.1);
        assert((written.0, written.1@, written.2, written.3) == original);
    }
}

proof fn same_total(a: u128, b: u128)
    requires signed_bytes::bytes(a as i128) == signed_bytes::bytes(b as i128),
    ensures a == b,
{
    signed_bytes::one_number(a as i128, b as i128);
    assert((a as i128) as u128 == a) by (bit_vector);
    assert((b as i128) as u128 == b) by (bit_vector);
}

proof fn same_image(a: Image, b: Image)
    requires image_fields(a) == image_fields(b),
    ensures a == b,
{
    match (a, b) {
        (Image::Pending { amount: x, .. }, Image::Pending { amount: y, .. }) => same_total(x, y),
        (Image::Parked { amount: x, .. }, Image::Parked { amount: y, .. }) => same_total(x, y),
        _ => {},
    }
}

proof fn positive_bytes(amount: u128)
    requires amount > 0,
    ensures signed_bytes::bytes(amount as i128).len() == 16,
        signed_bytes::bytes(amount as i128) != signed_bytes::bytes(0i128),
{
    signed_bytes::sixteen_bytes(amount as i128);
    if signed_bytes::bytes(amount as i128) == signed_bytes::bytes(0i128) { same_total(amount, 0); }
}

/// M59 covers the state and amount together, including the absence of an amount after retirement.
fn image_round_trip(image: &Image, close_at: i64, limit: usize) -> (out: Result<Image, ImageFault>)
    requires match *image {
        Image::Pending { amount, due_micros, attempt } =>
            amount > 0 && due_micros > 0 && (attempt == 0 ==> due_micros == close_at),
        Image::Parked { amount, cause } => amount > 0 && 0 < encode_utf8(cause@).len() <= limit,
        Image::Retired => true,
    },
    ensures out == Ok(*image),
{
    let (bytes, state) = step::write_image(image);
    let read = step::read_image(&bytes, Some(state), close_at, limit);
    proof {
        match *image {
            Image::Pending { amount, .. } => positive_bytes(amount),
            Image::Parked { amount, .. } => positive_bytes(amount),
            Image::Retired => {},
        }
        match read {
            Err(ImageFault::State) => assert(false),
            Err(ImageFault::Total) => assert(false),
            Ok(_) => same_image(*image, read->Ok_0),
        }
    }
    read
}

/// M59. A second add to a planned address sees the first amount at exactly its closing time.
/// Its snapshot reopens with the accumulated total and the original first wake.
fn same_batch_add_reopens_pending(first: u128, delta: u64, closes: i64, requested: i64, limit: usize)
    requires first > 0, closes > 0,
{
    let standing = owner_counters_step::batch_standing(closes, first);
    let prior = step::found(Some(standing), requested);
    assert(prior is Some <==> requested == closes);
    if let Some(amount) = prior {
        assert(amount == first);
        let sum = owner_counters_step::add_amount(amount, delta);
        assert(sum is Some <==> first + delta <= u128::MAX);
        if let Some(total) = sum {
            let (amount, due_micros, attempt) = owner_counters_step::new_pending(total, closes);
            let image = Image::Pending { amount, due_micros, attempt };
            let restored = image_round_trip(&image, closes, limit);
            assert(restored == Ok(Image::Pending { amount: total, due_micros: closes, attempt: 0 }));
            if let Ok(Image::Pending { amount: held, due_micros: due, attempt: tries }) = restored {
                let index = owner_counters_step::noted(Some((held, due, tries)));
                assert(held == first + delta);
                assert(index == (Some(closes), true));
            }
        }
    }
}

fn image_canonical(bytes: &[u8], state: Option<Stored>, close_at: i64, limit: usize) {
    if let Ok(image) = step::read_image(bytes, state, close_at, limit) {
        let (amount, stored) = step::write_image(&image);
        assert(amount@ == bytes@ && Some(stored) == state);
    }
}

/// M59: every positive counter total survives a snapshot, including totals with the high bit set.
fn total_round_trip(total: u128) -> (out: Option<u128>)
    ensures out == if total == 0 { None } else { Some(total) },
{
    let bytes = step::write_total(total);
    let read = step::read_total(&bytes);
    proof {
        assert((total as i128) as u128 == total) by (bit_vector);
        if bytes@ == signed_bytes::bytes(0i128) {
            signed_bytes::one_number(total as i128, 0i128);
        }
        if let Some(value) = read {
            signed_bytes::one_number(total as i128, value as i128);
            assert((value as i128) as u128 == value) by (bit_vector);
        }
    }
    read
}

/// The reader accepts no alternate encoding of an amount.
fn total_canonical(data: &[u8]) {
    if let Some(total) = step::read_total(data) {
        let written = step::write_total(total);
        assert(written@ == data@);
    }
}

}

fn main() {}
