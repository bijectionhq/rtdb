#[path = "../wire/adapter_bindings.rs"]
mod adapter_bindings;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    adapter_bindings::generate(
        &["rtdb.data.v1.proto", "rtdb.peer.family.v1.proto", "rtdb.cell.v1.proto", "rtdb.operator.v1.proto", "rtdb.maintenance.v1.proto"],
        &["data", "cell"],
    )
}
