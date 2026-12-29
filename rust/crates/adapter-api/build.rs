//! One Prost configuration for Data clients and services, including field admission before decode.

const PROTOS: &[&str] = &["peer/floors.proto", "rtdb.v1.proto", "rtdb.peer.v1.proto", "rtdb.admin.v1.proto", "rtdb.operator.v1.proto", "rtdb.maintenance.v1.proto"];

const WIRE_PACKAGES: &[(&str, &str)] = &[
    ("rtdb.session.v1", "::rtdb_wire::session::v1"),
    ("rtdb.peer.v1", "::rtdb_wire::idle_owner::v1"),
    ("rtdb.admin.v1", "::rtdb_wire::admin::v1"),
    ("rtdb.error.v1", "::rtdb_wire::error::v1"),
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::path::Path::new("../../proto");
    let include = [root.to_path_buf(), protoc_bin_vendored::include_path()?];
    let protos = PROTOS.iter().map(|name| root.join(name)).collect::<Vec<_>>();
    let mut config = prost_build::Config::new();
    for (package, module) in WIRE_PACKAGES {
        config.extern_path(format!(".{package}"), *module);
    }
    config.extern_path(".rtdb.v1.Basis", "::rtdb_wire::v1::Basis");
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes([".rtdb.v1.QueryRequest.database_id", ".rtdb.v1.QueryRequest.identity.database_id", ".rtdb.v1.QueryFrame", ".rtdb.v1.ChangesFrame", ".rtdb.v1.TransactRequest", ".rtdb.v1.Receipt.database_id", ".rtdb.v1.tables", ".rtdb.peer.observation.v1", ".rtdb.peer.directory.v1"]);
    config.enable_type_names();
    config.message_attribute(
        ".rtdb.v1.tables.Table",
        r#"#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]"#,
    );
    config.skip_source_info();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    config.file_descriptor_set_path(out.join("adapter-descriptor.bin"));
    let files = config.load_fds(&protos, &include)?;
    for file in &files.file {
        if let Some(name) = file.name.as_deref().filter(|name| !name.starts_with("google/")) {
            println!("cargo:rerun-if-changed={}", root.join(name).display());
        }
    }
    // RetirePoolReply embeds the adapter's Refusal. Its sibling messages are supplied by wire
    // in the same Rust module, and their sizes and descriptors travel with those bindings.
    for file in files.file.iter().filter(|file| file.name() == "operator/messages.proto") {
        for name in file.message_type.iter().map(|message| message.name()).chain(file.enum_type.iter().map(|kind| kind.name())) {
            config.extern_path(format!(".{}.{name}", file.package()), format!("::rtdb_wire::operator::v1::{name}"));
        }
    }
    // The adapter and wire size tables are read together. Wire owns the duration and
    // timestamp types imported by its session schema and the basis shared with database administration.
    let mut adapter = files.clone();
    adapter.file.retain(|file| !matches!(file.name(), "google/protobuf/duration.proto" | "google/protobuf/timestamp.proto" | "v1/basis.proto" | "operator/messages.proto"));
    rtdb_wire_build::write(&adapter, &out, |package| {
        WIRE_PACKAGES.iter().find_map(|(name, module)| (*name == package).then(|| module.to_string()))
            .unwrap_or_else(|| format!("crate::{}", package.trim_start_matches("rtdb.").replace('.', "::")))
    })?;
    config.compile_fds(files)?;
    Ok(())
}
