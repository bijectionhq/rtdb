use rtdb_value::error::{Code, ConflictKind, Kind, UnavailableKind};

pub const PLAINTEXT_DELIVERY_EXPIRED: Code =
    Code::new("rtdb.storage/plaintext-delivery-expired", Kind::Conflict(ConflictKind::ReadExpired));

pub const ANSWER_EGRESS: Code = Code::new("rtdb.cell/answer-egress", Kind::Unavailable(UnavailableKind::Unavailable));
