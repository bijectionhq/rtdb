//! What a storage error leaves open about the write that it ended.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an error says of the write that ended with it.
pub(crate) enum WriteEnd {
    /// The request may have left, and nobody knows its answer.
    Unanswered,
    /// It was never sent, or the other side decided against it.
    Refused,
    /// The file system answered.
    Local { denied: bool },
    /// An anomaly carries the judgement of the layer below.
    Judged { may_have_applied: bool },
    /// An upload failed, and so did its abort.
    Aborted { upload: bool, abort: bool },
}

/// How a failure of the file system is told.
pub(crate) enum LocalFault {
    Denied,
    Unavailable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn open_end(end: WriteEnd) -> bool {
    match end {
        WriteEnd::Unanswered => true,
        WriteEnd::Refused => false,
        WriteEnd::Local { denied } => !denied,
        WriteEnd::Judged { may_have_applied } => may_have_applied,
        WriteEnd::Aborted { upload, abort } => upload || abort,
    }
}
}

/// A system call that was denied did nothing. Any other failure may come after the change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open_end(WriteEnd::Local { denied }),
))]
pub(crate) fn local_is_unknown(denied: bool) -> bool {
    !denied
}

/// The doubt of either half stays with the whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open_end(WriteEnd::Aborted { upload, abort }),
))]
pub(crate) fn either_is_unknown(upload: bool, abort: bool) -> bool {
    upload || abort
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open_end(end),
))]
pub(crate) fn is_unknown(end: WriteEnd) -> bool {
    match end {
        WriteEnd::Unanswered => true,
        WriteEnd::Refused => false,
        WriteEnd::Local { denied } => local_is_unknown(denied),
        WriteEnd::Judged { may_have_applied } => may_have_applied,
        WriteEnd::Aborted { upload, abort } => either_is_unknown(upload, abort),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Denied <==> denied,
        out is Unavailable <==> !denied,
))]
pub(crate) fn local_fault(denied: bool) -> LocalFault {
    if denied { LocalFault::Denied } else { LocalFault::Unavailable }
}

pub(super) enum ObjectFault {
    InvalidKey, MissingObject, InvalidRange, ConflictingObject, ImmutableLength, InvalidInventory, RegisterChanged,
}

pub(super) struct ObjectCodes<C> {
    pub(super) invalid_key: C,
    pub(super) missing_object: C,
    pub(super) invalid_range: C,
    pub(super) immutable_object_conflict: C,
    pub(super) invalid_inventory: C,
    pub(super) conflict: C,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fault is InvalidKey ==> out == codes.invalid_key,
    fault is MissingObject ==> out == codes.missing_object,
    fault is InvalidRange ==> out == codes.invalid_range,
    fault is ConflictingObject ==> out == codes.immutable_object_conflict,
    fault is ImmutableLength ==> out == codes.immutable_object_conflict,
    fault is InvalidInventory ==> out == codes.invalid_inventory,
    fault is RegisterChanged ==> out == codes.conflict,
))]
pub(super) fn object_code<C>(fault: ObjectFault, codes: ObjectCodes<C>) -> C {
    match fault {
        ObjectFault::InvalidKey => codes.invalid_key,
        ObjectFault::MissingObject => codes.missing_object,
        ObjectFault::InvalidRange => codes.invalid_range,
        ObjectFault::ConflictingObject => codes.immutable_object_conflict,
        ObjectFault::ImmutableLength => codes.immutable_object_conflict,
        ObjectFault::InvalidInventory => codes.invalid_inventory,
        ObjectFault::RegisterChanged => codes.conflict,
    }
}

pub(super) enum ProviderFault {
    Closed, Unsupported, ProbeRefused, ForeignUploadToken, Remote, PermissionDenied,
}

pub(super) struct ProviderCodes<C> {
    pub(super) closed: C,
    pub(super) unsupported: C,
    pub(super) probe_refused: C,
    pub(super) foreign_upload_token: C,
    pub(super) remote: C,
    pub(super) permission_denied: C,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fault is Closed ==> out == codes.closed,
    fault is Unsupported ==> out == codes.unsupported,
    fault is ProbeRefused ==> out == codes.probe_refused,
    fault is ForeignUploadToken ==> out == codes.foreign_upload_token,
    fault is Remote ==> out == codes.remote,
    fault is PermissionDenied ==> out == codes.permission_denied,
))]
pub(super) fn provider_code<C>(fault: ProviderFault, codes: ProviderCodes<C>) -> C {
    match fault {
        ProviderFault::Closed => codes.closed,
        ProviderFault::Unsupported => codes.unsupported,
        ProviderFault::ProbeRefused => codes.probe_refused,
        ProviderFault::ForeignUploadToken => codes.foreign_upload_token,
        ProviderFault::Remote => codes.remote,
        ProviderFault::PermissionDenied => codes.permission_denied,
    }
}

pub(super) enum CapacityFault {
    MemoryLimit, MessageTooLarge, IoLaneFull, ReadQueueFull, ReadTransferLimit, Task, Unsent,
}

pub(super) struct CapacityCodes<C> {
    pub(super) memory_limit: C,
    pub(super) message_too_large: C,
    pub(super) io_lane_full: C,
    pub(super) read_queue_full: C,
    pub(super) read_transfer_limit: C,
    pub(super) task: C,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fault is MemoryLimit ==> out == codes.memory_limit,
    fault is MessageTooLarge ==> out == codes.message_too_large,
    fault is IoLaneFull ==> out == codes.io_lane_full,
    fault is ReadQueueFull ==> out == codes.read_queue_full,
    fault is ReadTransferLimit ==> out == codes.read_transfer_limit,
    fault is Task ==> out == codes.task,
    fault is Unsent ==> out == codes.task,
))]
pub(super) fn capacity_code<C>(fault: CapacityFault, codes: CapacityCodes<C>) -> C {
    match fault {
        CapacityFault::MemoryLimit => codes.memory_limit,
        CapacityFault::MessageTooLarge => codes.message_too_large,
        CapacityFault::IoLaneFull => codes.io_lane_full,
        CapacityFault::ReadQueueFull => codes.read_queue_full,
        CapacityFault::ReadTransferLimit => codes.read_transfer_limit,
        CapacityFault::Task => codes.task,
        CapacityFault::Unsent => codes.task,
    }
}

pub(super) enum HomeFault {
    RecoveryNotMounted, KeyHomeInvalid, KeyHomeDamaged, KeyHomeBusy, KeyHomeUnsettled, KeyHomeConflict,
}

pub(super) struct HomeCodes<C> {
    pub(super) invalid: C,
    pub(super) key_home_damaged: C,
    pub(super) key_home_busy: C,
    pub(super) key_home_unsettled: C,
    pub(super) key_home_conflict: C,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fault is RecoveryNotMounted ==> out == codes.invalid,
    fault is KeyHomeInvalid ==> out == codes.invalid,
    fault is KeyHomeDamaged ==> out == codes.key_home_damaged,
    fault is KeyHomeBusy ==> out == codes.key_home_busy,
    fault is KeyHomeUnsettled ==> out == codes.key_home_unsettled,
    fault is KeyHomeConflict ==> out == codes.key_home_conflict,
))]
pub(super) fn home_code<C>(fault: HomeFault, codes: HomeCodes<C>) -> C {
    match fault {
        HomeFault::RecoveryNotMounted => codes.invalid,
        HomeFault::KeyHomeInvalid => codes.invalid,
        HomeFault::KeyHomeDamaged => codes.key_home_damaged,
        HomeFault::KeyHomeBusy => codes.key_home_busy,
        HomeFault::KeyHomeUnsettled => codes.key_home_unsettled,
        HomeFault::KeyHomeConflict => codes.key_home_conflict,
    }
}

pub(super) enum UnitFault {
    CorruptUnit, MalformedUnit, KeyPunctured, UnitKeyMissing, ForeignKeyring, UnsealedKeyFamily, UntaggedUpload,
}

pub(super) struct UnitCodes<C> {
    pub(super) corrupt_unit: C,
    pub(super) malformed_unit: C,
    pub(super) unit_unreadable: C,
    pub(super) unit_key_missing: C,
    pub(super) foreign_keyring: C,
    pub(super) unsealed_key_family: C,
    pub(super) untagged_upload: C,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fault is CorruptUnit ==> out == codes.corrupt_unit,
    fault is MalformedUnit ==> out == codes.malformed_unit,
    fault is KeyPunctured ==> out == codes.unit_unreadable,
    fault is UnitKeyMissing ==> out == codes.unit_key_missing,
    fault is ForeignKeyring ==> out == codes.foreign_keyring,
    fault is UnsealedKeyFamily ==> out == codes.unsealed_key_family,
    fault is UntaggedUpload ==> out == codes.untagged_upload,
))]
pub(super) fn unit_code<C>(fault: UnitFault, codes: UnitCodes<C>) -> C {
    match fault {
        UnitFault::CorruptUnit => codes.corrupt_unit,
        UnitFault::MalformedUnit => codes.malformed_unit,
        UnitFault::KeyPunctured => codes.unit_unreadable,
        UnitFault::UnitKeyMissing => codes.unit_key_missing,
        UnitFault::ForeignKeyring => codes.foreign_keyring,
        UnitFault::UnsealedKeyFamily => codes.unsealed_key_family,
        UnitFault::UntaggedUpload => codes.untagged_upload,
    }
}

pub(super) enum ReadFault {
    KeyLeaseExpired, ErasedUnderView, ReadLeaseExpired, ProviderCutoff, SuccessorMoved, SwapGenerationClosed,
}

pub(super) struct ReadCodes<C> {
    pub(super) read_lease_expired: C,
    pub(super) erased_under_view: C,
    pub(super) closed: C,
    pub(super) successor_moved: C,
    pub(super) swap_generation_closed: C,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fault is KeyLeaseExpired ==> out == codes.read_lease_expired,
    fault is ErasedUnderView ==> out == codes.erased_under_view,
    fault is ReadLeaseExpired ==> out == codes.read_lease_expired,
    fault is ProviderCutoff ==> out == codes.closed,
    fault is SuccessorMoved ==> out == codes.successor_moved,
    fault is SwapGenerationClosed ==> out == codes.swap_generation_closed,
))]
pub(super) fn read_code<C>(fault: ReadFault, codes: ReadCodes<C>) -> C {
    match fault {
        ReadFault::KeyLeaseExpired => codes.read_lease_expired,
        ReadFault::ErasedUnderView => codes.erased_under_view,
        ReadFault::ReadLeaseExpired => codes.read_lease_expired,
        ReadFault::ProviderCutoff => codes.closed,
        ReadFault::SuccessorMoved => codes.successor_moved,
        ReadFault::SwapGenerationClosed => codes.swap_generation_closed,
    }
}

pub(super) enum WriteFacts {
    Judged(bool),
    Aborted(bool, bool),
    Local(bool),
    ObjectFault(ObjectFault),
    ProviderFault(ProviderFault),
    CapacityFault(CapacityFault),
    HomeFault(HomeFault),
    UnitFault(UnitFault),
    ReadFault(ReadFault),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    open_end(out) == match facts {
        WriteFacts::Judged(applied) => applied,
        WriteFacts::Aborted(upload, abort) => upload || abort,
        WriteFacts::Local(denied) => !denied,
        WriteFacts::CapacityFault(f) => f is Task,
        WriteFacts::ProviderFault(f) => f is Remote,
        WriteFacts::HomeFault(f) => f is KeyHomeUnsettled || f is KeyHomeDamaged,
        WriteFacts::ReadFault(_) | WriteFacts::UnitFault(_) | WriteFacts::ObjectFault(_) => false,
    },
))]
pub(super) fn conclusion(facts: WriteFacts) -> WriteEnd {
    match facts {
        WriteFacts::Judged(may_have_applied) => WriteEnd::Judged { may_have_applied },
        WriteFacts::Aborted(upload, abort) => WriteEnd::Aborted { upload, abort },
        WriteFacts::Local(denied) => WriteEnd::Local { denied },
        WriteFacts::CapacityFault(CapacityFault::Task) | WriteFacts::ProviderFault(ProviderFault::Remote)
        | WriteFacts::HomeFault(HomeFault::KeyHomeUnsettled | HomeFault::KeyHomeDamaged) => WriteEnd::Unanswered,
        WriteFacts::CapacityFault(_) | WriteFacts::ProviderFault(_) | WriteFacts::HomeFault(_)
        | WriteFacts::ReadFault(_) | WriteFacts::UnitFault(_) | WriteFacts::ObjectFault(_) => WriteEnd::Refused,
    }
}
