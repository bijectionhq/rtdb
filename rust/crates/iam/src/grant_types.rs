//! The role and write grant shared by the register access table and the policy renderer.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

/// The principal classes that touch the registers bucket, one per process role.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Principal {
    Node,
    Worker,
    /// A read follower: it reads what a node reads and writes membership only in its own pool.
    Follower,
    Ingress,
    Control,
}

/// What a principal may write under a class.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Write {
    /// `s3:PutObject` only with `s3:if-none-match = "*"`.
    CreateOnly,
    /// Put and delete; the bucket policy refuses every unconditional put.
    Conditional,
    /// Put subject to the bucket policy and delete under an observed ETag.
    Membership,
    /// Put only over an observed ETag: it neither creates nor deletes.
    Swap,
}
