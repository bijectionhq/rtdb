//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind};

pub const AWS_CREDENTIALS: Code = Code::new(
    "rtdb.cloud-identity/aws-credentials",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const AZURE_CREDENTIALS: Code = Code::new(
    "rtdb.cloud-identity/azure-credentials",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const AZURE_TOKEN: Code = Code::new(
    "rtdb.cloud-identity/azure-token",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const GCP_CREDENTIALS: Code = Code::new(
    "rtdb.cloud-identity/gcp-credentials",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const TOKEN_FILE: Code = Code::new(
    "rtdb.cloud-identity/token-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TOKEN_FILE_UNREADABLE: Code = Code::new(
    "rtdb.cloud-identity/token-file-unreadable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
