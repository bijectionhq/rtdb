#![recursion_limit = "256"]

mod config;
mod connection;
mod error;
mod protocol;
mod server;
pub mod sqlstate;
mod wire;
pub use wire::ANOMALY_CODE_FIELD;
mod copy;

pub use config::{CapabilityVerifier, DELEGABLE_PARAMETER, GATEWAY_ANSWER_DEADLINE_KIND, GATEWAY_AWAIT_TOKEN_PARAMETER, GATEWAY_NAMED_PARSE_KIND, GATEWAY_SESSION_STATE_TAG, GATEWAY_SETTINGS_KIND, GATEWAY_SETTINGS_PARAMETER, GATEWAY_SQL_PREPARE_KIND, ServerConfig, VerifiedCapability};
pub use config::CHECKPOINT_STAGE_PARAMETER;
pub use server::{ServerDriver, ServerHandle, ServerStatus};

pub use server::{SERVING_PROBE, SERVING_REPLY, SERVING_STARTUP};
