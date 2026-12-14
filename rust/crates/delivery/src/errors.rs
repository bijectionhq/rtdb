use rtdb_value::error::{Code, ConflictKind, Kind};

pub const PLAINTEXT_DELIVERY_EXPIRED: Code =
    Code::new("rtdb.storage/plaintext-delivery-expired", Kind::Conflict(ConflictKind::ReadExpired));
