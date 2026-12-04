//! Arrow IPC framing, buffer ownership and status encoding shared by Flight services.

pub mod error;
mod wire;

pub use wire::{
    BoundParameters, Decoder, Encoder, OwnedSchema, ParameterTypes, add, batch_bound,
    first_query_row, mul, parameter_batch, parameter_ipc, plan_schema, reserve_first_query_row,
    retain, schema_bound, schema_data, schema_message, validate_argument_columns,
};

mod exchange;
pub use exchange::{ExchangeCall, ExchangeOutput, FlightExchange};
