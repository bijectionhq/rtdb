#![allow(unexpected_cfgs)]
#![cfg(kani)]

use rtdb_format::trie::base4_bucket;

#[kani::proof]
fn a_bucket_reads_the_designated_iid_bits() {
    let iid: [u8; 16] = kani::any();
    let depth: usize = kani::any();
    kani::assume(depth < 64);
    let expected = ((u128::from_be_bytes(iid) >> (126 - 2 * depth)) & 3) as u8;
    assert_eq!(base4_bucket(&iid, depth), Some(expected));
}
