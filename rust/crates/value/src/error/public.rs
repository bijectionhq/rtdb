//! Public refusal codes that refine a family without changing its retry advice or effect.
//! The number is the existing ErrorKind tag.
//! Only a declared code can be materialized from a peer.
//! A producer can supply its own diagnostic name without changing the public identity.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::kind::{
    BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, NotFoundKind,
    UnavailableKind, UnsupportedKind,
};

/// A payload-free protocol code. Its fields are private so there is no unchecked constructor.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct Detail(u8);

#[cfg_attr(verus_keep_ghost, verus_spec(ensures PROTOCOL_VIOLATION == Detail::of_wire(2)))]
pub const PROTOCOL_VIOLATION: Detail = Detail(2);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures TRANSACTION_CHARACTERISTICS_FIXED == Detail::of_wire(3)))]
pub const TRANSACTION_CHARACTERISTICS_FIXED: Detail = Detail(3);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INPUT_OUT_OF_ORDER == Detail::of_wire(5)))]
pub const INPUT_OUT_OF_ORDER: Detail = Detail(5);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INVALID_ENTITY_ID == Detail::of_wire(7)))]
pub const INVALID_ENTITY_ID: Detail = Detail(7);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures UNINDEXED_TX == Detail::of_wire(8)))]
pub const UNINDEXED_TX: Detail = Detail(8);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INVALID_ARG_TEXT == Detail::of_wire(9)))]
pub const INVALID_ARG_TEXT: Detail = Detail(9);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INVALID_ARG_BINARY == Detail::of_wire(10)))]
pub const INVALID_ARG_BINARY: Detail = Detail(10);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures UNKNOWN_BASIS == Detail::of_wire(11)))]
pub const UNKNOWN_BASIS: Detail = Detail(11);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures TABLE == Detail::of_wire(16)))]
pub const TABLE: Detail = Detail(16);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures MISSING_OBJECT == Detail::of_wire(17)))]
pub const MISSING_OBJECT: Detail = Detail(17);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ASSERT_FAILED == Detail::of_wire(24)))]
pub const ASSERT_FAILED: Detail = Detail(24);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PREPARED_QUERY_OUT_OF_DATE == Detail::of_wire(25)))]
pub const PREPARED_QUERY_OUT_OF_DATE: Detail = Detail(25);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures KEY_CONFLICT == Detail::of_wire(27)))]
pub const KEY_CONFLICT: Detail = Detail(27);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures SUSPENDED == Detail::of_wire(28)))]
pub const SUSPENDED: Detail = Detail(28);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures HEAD_MOVED == Detail::of_wire(29)))]
pub const HEAD_MOVED: Detail = Detail(29);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures BASIS_AHEAD == Detail::of_wire(34)))]
pub const BASIS_AHEAD: Detail = Detail(34);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ERASURE_PENDING == Detail::of_wire(35)))]
pub const ERASURE_PENDING: Detail = Detail(35);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures READ_RESTARTS_EXHAUSTED == Detail::of_wire(40)))]
pub const READ_RESTARTS_EXHAUSTED: Detail = Detail(40);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CORRUPT_OBJECT == Detail::of_wire(45)))]
pub const CORRUPT_OBJECT: Detail = Detail(45);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INVALID_PREDICATE == Detail::of_wire(51)))]
pub const INVALID_PREDICATE: Detail = Detail(51);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PIN_CONFLICT == Detail::of_wire(52)))]
pub const PIN_CONFLICT: Detail = Detail(52);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures OUT_OF_WINDOW == Detail::of_wire(53)))]
pub const OUT_OF_WINDOW: Detail = Detail(53);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CUT_RETIRED == Detail::of_wire(55)))]
pub const CUT_RETIRED: Detail = Detail(55);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CUT_UNSEALABLE == Detail::of_wire(56)))]
pub const CUT_UNSEALABLE: Detail = Detail(56);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INCOMPLETE_HISTORY == Detail::of_wire(57)))]
pub const INCOMPLETE_HISTORY: Detail = Detail(57);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures OUT_OF_SCOPE == Detail::of_wire(58)))]
pub const OUT_OF_SCOPE: Detail = Detail(58);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures WRITER_EPOCH_STALE == Detail::of_wire(61)))]
pub const WRITER_EPOCH_STALE: Detail = Detail(61);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures QUARANTINED == Detail::of_wire(62)))]
pub const QUARANTINED: Detail = Detail(62);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NAME_TAKEN == Detail::of_wire(63)))]
pub const NAME_TAKEN: Detail = Detail(63);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures KEY_LOST == Detail::of_wire(68)))]
pub const KEY_LOST: Detail = Detail(68);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures REGRESSED == Detail::of_wire(69)))]
pub const REGRESSED: Detail = Detail(69);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures OUTCOME_UNKNOWN == Detail::of_wire(72)))]
pub const OUTCOME_UNKNOWN: Detail = Detail(72);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NOT_DISPOSED == Detail::of_wire(74)))]
pub const NOT_DISPOSED: Detail = Detail(74);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NOT_ENDED == Detail::of_wire(75)))]
pub const NOT_ENDED: Detail = Detail(75);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NO_HEAD == Detail::of_wire(76)))]
pub const NO_HEAD: Detail = Detail(76);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures LEDGER_OVERTAKEN == Detail::of_wire(78)))]
pub const LEDGER_OVERTAKEN: Detail = Detail(78);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CLOCK_REFUSED == Detail::of_wire(79)))]
pub const CLOCK_REFUSED: Detail = Detail(79);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures SUCCESSOR_MOVED == Detail::of_wire(80)))]
pub const SUCCESSOR_MOVED: Detail = Detail(80);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures LOSS_REFUTED == Detail::of_wire(81)))]
pub const LOSS_REFUTED: Detail = Detail(81);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures STANDING_STATE == Detail::of_wire(82)))]
pub const STANDING_STATE: Detail = Detail(82);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures FLUSH_PRESSURE == Detail::of_wire(83)))]
pub const FLUSH_PRESSURE: Detail = Detail(83);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures LOG_FULL == Detail::of_wire(84)))]
pub const LOG_FULL: Detail = Detail(84);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NEED_READS == Detail::of_wire(85)))]
pub const NEED_READS: Detail = Detail(85);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures UNCERTIFIED_COVERAGE == Detail::of_wire(86)))]
pub const UNCERTIFIED_COVERAGE: Detail = Detail(86);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PARK_UNSETTLED == Detail::of_wire(87)))]
pub const PARK_UNSETTLED: Detail = Detail(87);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures LOG_UNAVAILABLE == Detail::of_wire(88)))]
pub const LOG_UNAVAILABLE: Detail = Detail(88);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures SEGMENT_EXPIRED == Detail::of_wire(89)))]
pub const SEGMENT_EXPIRED: Detail = Detail(89);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PLAIN_COMMITMENT == Detail::of_wire(90)))]
pub const PLAIN_COMMITMENT: Detail = Detail(90);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NON_ERASE_RECORD == Detail::of_wire(91)))]
pub const NON_ERASE_RECORD: Detail = Detail(91);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures DISPOSED_MARK_LOST == Detail::of_wire(92)))]
pub const DISPOSED_MARK_LOST: Detail = Detail(92);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ERASURE_INCIDENT == Detail::of_wire(93)))]
pub const ERASURE_INCIDENT: Detail = Detail(93);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures EXPIRED == Detail::of_wire(96)))]
pub const EXPIRED: Detail = Detail(96);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures SHARD_LATE == Detail::of_wire(98)))]
pub const SHARD_LATE: Detail = Detail(98);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NOT_OWNER == Detail::of_wire(100)))]
pub const NOT_OWNER: Detail = Detail(100);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures GLOBAL_CHANGED == Detail::of_wire(102)))]
pub const GLOBAL_CHANGED: Detail = Detail(102);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures POOL_NOT_EMPTY == Detail::of_wire(121)))]
pub const POOL_NOT_EMPTY: Detail = Detail(121);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures POOL_CLOSED == Detail::of_wire(122)))]
pub const POOL_CLOSED: Detail = Detail(122);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures GRANT_ROOT_ROTATION_STALE == Detail::of_wire(123)))]
pub const GRANT_ROOT_ROTATION_STALE: Detail = Detail(123);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures GRANT_ROOT_ROTATION_NOT_AUTHORIZED == Detail::of_wire(124)))]
pub const GRANT_ROOT_ROTATION_NOT_AUTHORIZED: Detail = Detail(124);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PROTECTED_ROW_UNREADABLE == Detail::of_wire(125)))]
pub const PROTECTED_ROW_UNREADABLE: Detail = Detail(125);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures INVALID_READ_WITNESS == Detail::of_wire(126)))]
pub const INVALID_READ_WITNESS: Detail = Detail(126);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ERASED_AGGREGATE_FIELD == Detail::of_wire(127)))]
pub const ERASED_AGGREGATE_FIELD: Detail = Detail(127);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CAPACITY_EXCEEDED == Detail::of_wire(129)))]
pub const CAPACITY_EXCEEDED: Detail = Detail(129);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CONSTRAINT_ABOVE_WRITER == Detail::of_wire(130)))]
pub const CONSTRAINT_ABOVE_WRITER: Detail = Detail(130);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures GENERATION_ENDED == Detail::of_wire(132)))]
pub const GENERATION_ENDED: Detail = Detail(132);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures STAGING_EXHAUSTED == Detail::of_wire(134)))]
pub const STAGING_EXHAUSTED: Detail = Detail(134);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures DUPLICATE == Detail::of_wire(136)))]
pub const DUPLICATE: Detail = Detail(136);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures UNIT_ERASED_SINCE_DECISION == Detail::of_wire(137)))]
pub const UNIT_ERASED_SINCE_DECISION: Detail = Detail(137);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ERASURE_BEHIND == Detail::of_wire(138)))]
pub const ERASURE_BEHIND: Detail = Detail(138);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ERASE_STAGING_HELD == Detail::of_wire(139)))]
pub const ERASE_STAGING_HELD: Detail = Detail(139);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures GENERATION_BELOW_FLOOR == Detail::of_wire(142)))]
pub const GENERATION_BELOW_FLOOR: Detail = Detail(142);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures SPAN_BUSY == Detail::of_wire(154)))]
pub const SPAN_BUSY: Detail = Detail(154);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures RESERVATION_DISABLED == Detail::of_wire(156)))]
pub const RESERVATION_DISABLED: Detail = Detail(156);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ERASURE_FENCED == Detail::of_wire(157)))]
pub const ERASURE_FENCED: Detail = Detail(157);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures HOLD_GATED == Detail::of_wire(166)))]
pub const HOLD_GATED: Detail = Detail(166);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures MEMBER_IPV4 == Detail::of_wire(167)))]
pub const MEMBER_IPV4: Detail = Detail(167);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures FUSION_IMAGE_CONFLICT == Detail::of_wire(168)))]
pub const FUSION_IMAGE_CONFLICT: Detail = Detail(168);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures RESERVED_COLUMN == Detail::of_wire(173)))]
pub const RESERVED_COLUMN: Detail = Detail(173);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PUBLICATION_WRONG_DATABASE == Detail::of_wire(174)))]
pub const PUBLICATION_WRONG_DATABASE: Detail = Detail(174);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures RETRY_BIRTH_REBOUND == Detail::of_wire(181)))]
pub const RETRY_BIRTH_REBOUND: Detail = Detail(181);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures STALE_WORK_BOUND_LOWERED == Detail::of_wire(183)))]
pub const STALE_WORK_BOUND_LOWERED: Detail = Detail(183);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures FOUNDER_UNDECLARED == Detail::of_wire(184)))]
pub const FOUNDER_UNDECLARED: Detail = Detail(184);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures FOUNDER_AUTHORITY_INTEGRITY == Detail::of_wire(185)))]
pub const FOUNDER_AUTHORITY_INTEGRITY: Detail = Detail(185);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NOT_A_FOUNDER == Detail::of_wire(186)))]
pub const NOT_A_FOUNDER: Detail = Detail(186);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NO_STABLE_ACTOR == Detail::of_wire(188)))]
pub const NO_STABLE_ACTOR: Detail = Detail(188);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures CONFIGURATION_DRIFT == Detail::of_wire(189)))]
pub const CONFIGURATION_DRIFT: Detail = Detail(189);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures FORK_ID_SPENT == Detail::of_wire(196)))]
pub const FORK_ID_SPENT: Detail = Detail(196);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures RESTORE_GIVEN_UP == Detail::of_wire(197)))]
pub const RESTORE_GIVEN_UP: Detail = Detail(197);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures ID_TAKEN == Detail::of_wire(198)))]
pub const ID_TAKEN: Detail = Detail(198);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures BIRTH_ENDED_UNBORN == Detail::of_wire(199)))]
pub const BIRTH_ENDED_UNBORN: Detail = Detail(199);
#[cfg_attr(verus_keep_ghost, verus_spec(ensures NO_BIRTH_POOL == Detail::of_wire(202)))]
pub const NO_BIRTH_POOL: Detail = Detail(202);

#[cfg(verus_keep_ghost)]
verus! {
impl Detail {
    pub closed spec fn wire_number(self) -> u8 { self.0 }
    pub closed spec fn of_wire(n: u8) -> Detail { Detail(n) }

    pub broadcast proof fn of_wire_injective(a: u8, b: u8)
        ensures
            #[trigger] Detail::of_wire(a) == #[trigger] Detail::of_wire(b) ==> a == b,
    {}
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Detail {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.wire_number()))]
    pub const fn number(self) -> u8 {
        self.0
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Detail {
    pub const fn name(self) -> &'static str { self.declaration().0 }

    const fn declaration(self) -> (&'static str, Family) {
        match lookup(self.0) {
            Some(entry) => entry,
            None => unreachable!(),
        }
    }

    pub const fn code(self) -> super::Code { self.named(self.name()) }

    pub const fn named(self, name: &'static str) -> super::Code {
        let kind = family_kind(self.declaration().1);
        super::Code { name, kind, detail: Some(self) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
enum Family { Incorrect, Unsupported, NotFound, Forbidden, Conflict, Busy, Unavailable, Fault }

#[cfg(verus_keep_ghost)]
verus! {
/// The wire number fixes both the canonical spelling and the refusal family.
/// Numbers reserved for payloads have no entry here.
spec fn wire_entry(number: u8) -> Option<(&'static str, Family)> {
    match number {
        2 => Some(("rtdb.error/incorrect-protocol-violation", Family::Incorrect)),
        3 => Some(("rtdb.error/incorrect-transaction-characteristics-fixed", Family::Incorrect)),
        5 => Some(("rtdb.error/incorrect-input-out-of-order", Family::Incorrect)),
        7 => Some(("rtdb.error/incorrect-invalid-entity-id", Family::Incorrect)),
        8 => Some(("rtdb.error/incorrect-unindexed-tx", Family::Incorrect)),
        9 => Some(("rtdb.error/incorrect-invalid-arg-text", Family::Incorrect)),
        10 => Some(("rtdb.error/incorrect-invalid-arg-binary", Family::Incorrect)),
        11 => Some(("rtdb.error/incorrect-unknown-basis", Family::Incorrect)),
        16 => Some(("rtdb.error/not-found-table", Family::NotFound)),
        17 => Some(("rtdb.error/not-found-missing-object", Family::NotFound)),
        24 => Some(("rtdb.error/conflict-assert-failed", Family::Conflict)),
        25 => Some(("rtdb.error/conflict-prepared-query-out-of-date", Family::Conflict)),
        27 => Some(("rtdb.error/conflict-key-conflict", Family::Conflict)),
        28 => Some(("rtdb.error/conflict-suspended", Family::Conflict)),
        29 => Some(("rtdb.error/conflict-head-moved", Family::Conflict)),
        34 => Some(("rtdb.error/busy-basis-ahead", Family::Busy)),
        35 => Some(("rtdb.error/busy-erasure-pending", Family::Busy)),
        40 => Some(("rtdb.error/unavailable-read-restarts-exhausted", Family::Unavailable)),
        45 => Some(("rtdb.error/fault-corrupt-object", Family::Fault)),
        51 => Some(("rtdb.error/incorrect-invalid-predicate", Family::Incorrect)),
        52 => Some(("rtdb.error/incorrect-pin-conflict", Family::Incorrect)),
        53 => Some(("rtdb.error/incorrect-out-of-window", Family::Incorrect)),
        55 => Some(("rtdb.error/not-found-cut-retired", Family::NotFound)),
        56 => Some(("rtdb.error/not-found-cut-unsealable", Family::NotFound)),
        57 => Some(("rtdb.error/not-found-incomplete-history", Family::NotFound)),
        58 => Some(("rtdb.error/forbidden-out-of-scope", Family::Forbidden)),
        61 => Some(("rtdb.error/conflict-writer-epoch-stale", Family::Conflict)),
        62 => Some(("rtdb.error/conflict-quarantined", Family::Conflict)),
        63 => Some(("rtdb.error/conflict-name-taken", Family::Conflict)),
        68 => Some(("rtdb.error/fault-key-lost", Family::Fault)),
        69 => Some(("rtdb.error/fault-regressed", Family::Fault)),
        72 => Some(("rtdb.error/unavailable-outcome-unknown", Family::Unavailable)),
        74 => Some(("rtdb.error/incorrect-not-disposed", Family::Incorrect)),
        75 => Some(("rtdb.error/incorrect-not-ended", Family::Incorrect)),
        76 => Some(("rtdb.error/not-found-no-head", Family::NotFound)),
        78 => Some(("rtdb.error/conflict-ledger-overtaken", Family::Conflict)),
        79 => Some(("rtdb.error/conflict-clock-refused", Family::Conflict)),
        80 => Some(("rtdb.error/conflict-successor-moved", Family::Conflict)),
        81 => Some(("rtdb.error/conflict-loss-refuted", Family::Conflict)),
        82 => Some(("rtdb.error/conflict-standing-state", Family::Conflict)),
        83 => Some(("rtdb.error/busy-flush-pressure", Family::Busy)),
        84 => Some(("rtdb.error/busy-log-full", Family::Busy)),
        85 => Some(("rtdb.error/busy-need-reads", Family::Busy)),
        86 => Some(("rtdb.error/busy-uncertified-coverage", Family::Busy)),
        87 => Some(("rtdb.error/busy-park-unsettled", Family::Busy)),
        88 => Some(("rtdb.error/unavailable-log-unavailable", Family::Unavailable)),
        89 => Some(("rtdb.error/unavailable-segment-expired", Family::Unavailable)),
        90 => Some(("rtdb.error/fault-plain-commitment", Family::Fault)),
        91 => Some(("rtdb.error/fault-non-erase-record", Family::Fault)),
        92 => Some(("rtdb.error/fault-disposed-mark-lost", Family::Fault)),
        93 => Some(("rtdb.error/fault-erasure-incident", Family::Fault)),
        96 => Some(("rtdb.error/conflict-expired", Family::Conflict)),
        98 => Some(("rtdb.error/conflict-shard-late", Family::Conflict)),
        100 => Some(("rtdb.error/forbidden-not-owner", Family::Forbidden)),
        102 => Some(("rtdb/global-changed", Family::Conflict)),
        121 => Some(("rtdb.error/conflict-pool-not-empty", Family::Conflict)),
        122 => Some(("rtdb.error/conflict-pool-closed", Family::Conflict)),
        123 => Some(("rtdb.error/conflict-grant-root-rotation-stale", Family::Conflict)),
        124 => Some(("rtdb.error/forbidden-grant-root-rotation-not-authorized", Family::Forbidden)),
        125 => Some(("rtdb.error/forbidden-protected-row-unreadable", Family::Forbidden)),
        126 => Some(("rtdb.error/incorrect-invalid-read-witness", Family::Incorrect)),
        127 => Some(("rtdb.error/incorrect-erased-aggregate-field", Family::Incorrect)),
        129 => Some(("rtdb.error/conflict-capacity-exceeded", Family::Conflict)),
        130 => Some(("rtdb.error/forbidden-constraint-above-writer", Family::Forbidden)),
        132 => Some(("rtdb.error/conflict-generation-ended", Family::Conflict)),
        134 => Some(("rtdb.error/busy-staging-exhausted", Family::Busy)),
        136 => Some(("rtdb.error/conflict-duplicate", Family::Conflict)),
        137 => Some(("rtdb.error/conflict-unit-erased-since-decision", Family::Conflict)),
        138 => Some(("rtdb.error/busy-erasure-behind", Family::Busy)),
        139 => Some(("rtdb.error/busy-erase-staging-held", Family::Busy)),
        142 => Some(("rtdb.error/conflict-generation-below-floor", Family::Conflict)),
        154 => Some(("rtdb.shard/span-busy", Family::Busy)),
        156 => Some(("rtdb.error/reservation-disabled", Family::Unsupported)),
        157 => Some(("rtdb.error/busy-erasure-fenced", Family::Busy)),
        166 => Some(("rtdb/hold-gated", Family::Conflict)),
        167 => Some(("rtdb.net/member-ipv4", Family::Incorrect)),
        168 => Some(("rtdb.error/conflict-fusion-image", Family::Conflict)),
        173 => Some(("rtdb.error/reserved-column", Family::Incorrect)),
        174 => Some(("rtdb.error/incorrect-publication-wrong-database", Family::Incorrect)),
        181 => Some(("rtdb.error/conflict-retry-birth-rebound", Family::Conflict)),
        183 => Some(("rtdb.error/incorrect-stale-work-bound-lowered", Family::Incorrect)),
        184 => Some(("rtdb.error/not-found-founder-undeclared", Family::NotFound)),
        185 => Some(("rtdb.error/incorrect-founder-authority-integrity", Family::Incorrect)),
        186 => Some(("rtdb.error/incorrect-not-a-founder", Family::Incorrect)),
        188 => Some(("rtdb.auth/no-stable-actor", Family::Forbidden)),
        189 => Some(("rtdb.authz/configuration-drift", Family::Forbidden)),
        196 => Some(("rtdb.error/conflict-fork-id-spent", Family::Conflict)),
        197 => Some(("rtdb.error/conflict-restore-given-up", Family::Conflict)),
        198 => Some(("rtdb.error/forbidden-id-taken", Family::Forbidden)),
        199 => Some(("rtdb.error/conflict-birth-ended-unborn", Family::Conflict)),
        202 => Some(("rtdb.error/busy-no-birth-pool", Family::Busy)),
        _ => None,
    }
}

pub closed spec fn detail_of(number: u8) -> Option<Detail> {
    if wire_entry(number) is Some { Some(Detail(number)) } else { None }
}

spec fn default_kind(family: Family) -> Kind {
    match family {
        Family::Incorrect => Kind::Incorrect(IncorrectKind::Invalid),
        Family::Unsupported => Kind::Unsupported(UnsupportedKind::Unsupported),
        Family::NotFound => Kind::NotFound(NotFoundKind::NotFound),
        Family::Forbidden => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        Family::Conflict => Kind::Conflict(ConflictKind::Conflict),
        Family::Busy => Kind::Busy(BusyKind::Busy),
        Family::Unavailable => Kind::Unavailable(UnavailableKind::Unavailable),
        Family::Fault => Kind::Fault(FaultKind::Internal),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == default_kind(family)))]
const fn family_kind(family: Family) -> Kind {
    match family {
        Family::Incorrect => Kind::Incorrect(IncorrectKind::Invalid),
        Family::Unsupported => Kind::Unsupported(UnsupportedKind::Unsupported),
        Family::NotFound => Kind::NotFound(NotFoundKind::NotFound),
        Family::Forbidden => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        Family::Conflict => Kind::Conflict(ConflictKind::Conflict),
        Family::Busy => Kind::Busy(BusyKind::Busy),
        Family::Unavailable => Kind::Unavailable(UnavailableKind::Unavailable),
        Family::Fault => Kind::Fault(FaultKind::Internal),
    }
}

/// Reject numbers outside the public vocabulary, including tags for payload-bearing kinds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == detail_of(number)))]
pub fn detail(number: u8) -> Option<Detail> {
    match lookup(number) {
        Some(_) => Some(Detail(number)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wire_entry(number)))]
const fn lookup(number: u8) -> Option<(&'static str, Family)> {
    Some(match Detail(number) {
        PROTOCOL_VIOLATION => ("rtdb.error/incorrect-protocol-violation", Family::Incorrect),
        TRANSACTION_CHARACTERISTICS_FIXED => ("rtdb.error/incorrect-transaction-characteristics-fixed", Family::Incorrect),
        INPUT_OUT_OF_ORDER => ("rtdb.error/incorrect-input-out-of-order", Family::Incorrect),
        INVALID_ENTITY_ID => ("rtdb.error/incorrect-invalid-entity-id", Family::Incorrect),
        UNINDEXED_TX => ("rtdb.error/incorrect-unindexed-tx", Family::Incorrect),
        INVALID_ARG_TEXT => ("rtdb.error/incorrect-invalid-arg-text", Family::Incorrect),
        INVALID_ARG_BINARY => ("rtdb.error/incorrect-invalid-arg-binary", Family::Incorrect),
        UNKNOWN_BASIS => ("rtdb.error/incorrect-unknown-basis", Family::Incorrect),
        TABLE => ("rtdb.error/not-found-table", Family::NotFound),
        MISSING_OBJECT => ("rtdb.error/not-found-missing-object", Family::NotFound),
        ASSERT_FAILED => ("rtdb.error/conflict-assert-failed", Family::Conflict),
        PREPARED_QUERY_OUT_OF_DATE => ("rtdb.error/conflict-prepared-query-out-of-date", Family::Conflict),
        KEY_CONFLICT => ("rtdb.error/conflict-key-conflict", Family::Conflict),
        SUSPENDED => ("rtdb.error/conflict-suspended", Family::Conflict),
        HEAD_MOVED => ("rtdb.error/conflict-head-moved", Family::Conflict),
        BASIS_AHEAD => ("rtdb.error/busy-basis-ahead", Family::Busy),
        ERASURE_PENDING => ("rtdb.error/busy-erasure-pending", Family::Busy),
        READ_RESTARTS_EXHAUSTED => ("rtdb.error/unavailable-read-restarts-exhausted", Family::Unavailable),
        CORRUPT_OBJECT => ("rtdb.error/fault-corrupt-object", Family::Fault),
        INVALID_PREDICATE => ("rtdb.error/incorrect-invalid-predicate", Family::Incorrect),
        PIN_CONFLICT => ("rtdb.error/incorrect-pin-conflict", Family::Incorrect),
        OUT_OF_WINDOW => ("rtdb.error/incorrect-out-of-window", Family::Incorrect),
        CUT_RETIRED => ("rtdb.error/not-found-cut-retired", Family::NotFound),
        CUT_UNSEALABLE => ("rtdb.error/not-found-cut-unsealable", Family::NotFound),
        INCOMPLETE_HISTORY => ("rtdb.error/not-found-incomplete-history", Family::NotFound),
        OUT_OF_SCOPE => ("rtdb.error/forbidden-out-of-scope", Family::Forbidden),
        WRITER_EPOCH_STALE => ("rtdb.error/conflict-writer-epoch-stale", Family::Conflict),
        QUARANTINED => ("rtdb.error/conflict-quarantined", Family::Conflict),
        NAME_TAKEN => ("rtdb.error/conflict-name-taken", Family::Conflict),
        KEY_LOST => ("rtdb.error/fault-key-lost", Family::Fault),
        REGRESSED => ("rtdb.error/fault-regressed", Family::Fault),
        OUTCOME_UNKNOWN => ("rtdb.error/unavailable-outcome-unknown", Family::Unavailable),
        NOT_DISPOSED => ("rtdb.error/incorrect-not-disposed", Family::Incorrect),
        NOT_ENDED => ("rtdb.error/incorrect-not-ended", Family::Incorrect),
        NO_HEAD => ("rtdb.error/not-found-no-head", Family::NotFound),
        LEDGER_OVERTAKEN => ("rtdb.error/conflict-ledger-overtaken", Family::Conflict),
        CLOCK_REFUSED => ("rtdb.error/conflict-clock-refused", Family::Conflict),
        SUCCESSOR_MOVED => ("rtdb.error/conflict-successor-moved", Family::Conflict),
        LOSS_REFUTED => ("rtdb.error/conflict-loss-refuted", Family::Conflict),
        STANDING_STATE => ("rtdb.error/conflict-standing-state", Family::Conflict),
        FLUSH_PRESSURE => ("rtdb.error/busy-flush-pressure", Family::Busy),
        LOG_FULL => ("rtdb.error/busy-log-full", Family::Busy),
        NEED_READS => ("rtdb.error/busy-need-reads", Family::Busy),
        UNCERTIFIED_COVERAGE => ("rtdb.error/busy-uncertified-coverage", Family::Busy),
        PARK_UNSETTLED => ("rtdb.error/busy-park-unsettled", Family::Busy),
        LOG_UNAVAILABLE => ("rtdb.error/unavailable-log-unavailable", Family::Unavailable),
        SEGMENT_EXPIRED => ("rtdb.error/unavailable-segment-expired", Family::Unavailable),
        PLAIN_COMMITMENT => ("rtdb.error/fault-plain-commitment", Family::Fault),
        NON_ERASE_RECORD => ("rtdb.error/fault-non-erase-record", Family::Fault),
        DISPOSED_MARK_LOST => ("rtdb.error/fault-disposed-mark-lost", Family::Fault),
        ERASURE_INCIDENT => ("rtdb.error/fault-erasure-incident", Family::Fault),
        EXPIRED => ("rtdb.error/conflict-expired", Family::Conflict),
        SHARD_LATE => ("rtdb.error/conflict-shard-late", Family::Conflict),
        NOT_OWNER => ("rtdb.error/forbidden-not-owner", Family::Forbidden),
        GLOBAL_CHANGED => ("rtdb/global-changed", Family::Conflict),
        POOL_NOT_EMPTY => ("rtdb.error/conflict-pool-not-empty", Family::Conflict),
        POOL_CLOSED => ("rtdb.error/conflict-pool-closed", Family::Conflict),
        GRANT_ROOT_ROTATION_STALE => ("rtdb.error/conflict-grant-root-rotation-stale", Family::Conflict),
        GRANT_ROOT_ROTATION_NOT_AUTHORIZED => ("rtdb.error/forbidden-grant-root-rotation-not-authorized", Family::Forbidden),
        PROTECTED_ROW_UNREADABLE => ("rtdb.error/forbidden-protected-row-unreadable", Family::Forbidden),
        INVALID_READ_WITNESS => ("rtdb.error/incorrect-invalid-read-witness", Family::Incorrect),
        ERASED_AGGREGATE_FIELD => ("rtdb.error/incorrect-erased-aggregate-field", Family::Incorrect),
        CAPACITY_EXCEEDED => ("rtdb.error/conflict-capacity-exceeded", Family::Conflict),
        CONSTRAINT_ABOVE_WRITER => ("rtdb.error/forbidden-constraint-above-writer", Family::Forbidden),
        GENERATION_ENDED => ("rtdb.error/conflict-generation-ended", Family::Conflict),
        STAGING_EXHAUSTED => ("rtdb.error/busy-staging-exhausted", Family::Busy),
        DUPLICATE => ("rtdb.error/conflict-duplicate", Family::Conflict),
        UNIT_ERASED_SINCE_DECISION => ("rtdb.error/conflict-unit-erased-since-decision", Family::Conflict),
        ERASURE_BEHIND => ("rtdb.error/busy-erasure-behind", Family::Busy),
        ERASE_STAGING_HELD => ("rtdb.error/busy-erase-staging-held", Family::Busy),
        GENERATION_BELOW_FLOOR => ("rtdb.error/conflict-generation-below-floor", Family::Conflict),
        SPAN_BUSY => ("rtdb.shard/span-busy", Family::Busy),
        RESERVATION_DISABLED => ("rtdb.error/reservation-disabled", Family::Unsupported),
        ERASURE_FENCED => ("rtdb.error/busy-erasure-fenced", Family::Busy),
        HOLD_GATED => ("rtdb/hold-gated", Family::Conflict),
        MEMBER_IPV4 => ("rtdb.net/member-ipv4", Family::Incorrect),
        FUSION_IMAGE_CONFLICT => ("rtdb.error/conflict-fusion-image", Family::Conflict),
        RESERVED_COLUMN => ("rtdb.error/reserved-column", Family::Incorrect),
        PUBLICATION_WRONG_DATABASE => ("rtdb.error/incorrect-publication-wrong-database", Family::Incorrect),
        RETRY_BIRTH_REBOUND => ("rtdb.error/conflict-retry-birth-rebound", Family::Conflict),
        STALE_WORK_BOUND_LOWERED => ("rtdb.error/incorrect-stale-work-bound-lowered", Family::Incorrect),
        FOUNDER_UNDECLARED => ("rtdb.error/not-found-founder-undeclared", Family::NotFound),
        FOUNDER_AUTHORITY_INTEGRITY => ("rtdb.error/incorrect-founder-authority-integrity", Family::Incorrect),
        NOT_A_FOUNDER => ("rtdb.error/incorrect-not-a-founder", Family::Incorrect),
        NO_STABLE_ACTOR => ("rtdb.auth/no-stable-actor", Family::Forbidden),
        CONFIGURATION_DRIFT => ("rtdb.authz/configuration-drift", Family::Forbidden),
        FORK_ID_SPENT => ("rtdb.error/conflict-fork-id-spent", Family::Conflict),
        RESTORE_GIVEN_UP => ("rtdb.error/conflict-restore-given-up", Family::Conflict),
        ID_TAKEN => ("rtdb.error/forbidden-id-taken", Family::Forbidden),
        BIRTH_ENDED_UNBORN => ("rtdb.error/conflict-birth-ended-unborn", Family::Conflict),
        NO_BIRTH_POOL => ("rtdb.error/busy-no-birth-pool", Family::Busy),
        _ => return None,
    })
}
