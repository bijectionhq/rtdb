//! Consuming one retained piece supplies exactly one new slot.
//! A repeated claim cannot grow the sequence or displace its last slot.

use crate::derive_w50_step::ownership;
use crate::index_w50_step::staged;
use crate::prefetch_w50_step::shared_slot;
use vstd::prelude::*;

verus! {

proof fn appended_slot_is_last<T>(before: Seq<T>, value: T)
    requires before.len() < usize::MAX,
    ensures
        ownership(Some(Some(value))).0,
        staged(before, ownership(Some(Some(value))).1) == before.push(value),
        shared_slot(false, staged(before, Some(value)).len() as usize) == Some(before.len() as usize),
        shared_slot(true, staged(before, Some(value)).len() as usize) == None,
{
}

proof fn consumed_piece_adds_nothing<T>(before: Seq<T>)
    requires 0 < before.len() <= usize::MAX,
    ensures
        ownership::<T>(Some(None)).0,
        !ownership::<T>(None).0,
        staged(before, ownership::<T>(Some(None)).1) == before,
        shared_slot(false, staged(before, ownership::<T>(Some(None)).1).len() as usize)
            == Some((before.len() - 1) as usize),
{
}

}
