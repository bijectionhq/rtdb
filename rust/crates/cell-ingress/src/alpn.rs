/// ALPN of pgwire over direct TLS (PostgreSQL 17 `sslnegotiation=direct`).
pub const PGWIRE_ALPN: &[u8] = b"postgresql";
/// ALPN of the gRPC listener's HTTP/2, which serves Flight SQL and RTDB's gRPC services.
pub const GRPC_ALPN: &[u8] = b"h2";
