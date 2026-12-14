//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, Kind, UnavailableKind};

pub const ISSUANCE: Code = Code::new(
    "rtdb.identity/issuance",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const KEEPER_PLACEMENT: Code = Code::new(
    "rtdb.identity/keeper-placement",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const PRIVATE_CA: Code = Code::new(
    "rtdb.identity/private-ca",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const PRIVATE_CA_MISSING_CHAIN: Code = Code::new(
    "rtdb.identity/private-ca-missing-chain",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const PRIVATE_CA_MISSING_LEAF: Code = Code::new(
    "rtdb.identity/private-ca-missing-leaf",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const AWS_CREDENTIALS: Code = Code::new(
    "rtdb.identity/aws-credentials",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
