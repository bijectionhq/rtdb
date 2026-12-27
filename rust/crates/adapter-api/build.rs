//! One Prost configuration for Data clients and services, including field admission before decode.

const PROTOS: &[&str] = &["rtdb.data.v1.proto", "rtdb.cell.v1.proto", "rtdb.operator.v1.proto", "rtdb.maintenance.v1.proto"];
/// The directories of the domain messages that the services import.
const DOMAINS: &[&str] = &["data", "cell"];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::path::Path::new("../../proto");
    let include = [root.to_path_buf(), protoc_bin_vendored::include_path()?];
    let protos = PROTOS.iter().map(|name| root.join(name)).collect::<Vec<_>>();
    let domains = DOMAINS.iter().map(|name| root.join(name)).collect::<Vec<_>>();
    for path in protos.iter().chain(&domains) {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let mut config = prost_build::Config::new();
    println!("cargo:rerun-if-changed=../../proto/rtdb.admission.v1.proto");
    config.extern_path(".rtdb.admission.v1", "::rtdb_wire::admission::v1");
    println!("cargo:rerun-if-changed=../../proto/rtdb.disposal.v1.proto");
    config.extern_path(".rtdb.disposal.v1", "::rtdb_wire::disposal::v1");
    println!("cargo:rerun-if-changed=../../proto/rtdb.session.v1.proto");
    config.extern_path(".rtdb.session.v1", "::rtdb_wire::session::v1");
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes([".rtdb.data", ".rtdb.cell"]);
    config.enable_type_names();
    config.skip_source_info();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    config.file_descriptor_set_path(out.join("adapter-descriptor.bin"));
    let files = config.load_fds(&protos, &include)?;
    // The adapter and wire size tables are read together. Wire owns the well-known
    // types imported by its session schema.
    let mut adapter = files.clone();
    adapter.file.retain(|file| file.package() != "google.protobuf");
    rtdb_wire_build::write(&adapter, &out, |package| match package {
        "rtdb.admission.v1" => "::rtdb_wire::admission::v1".to_owned(),
        "rtdb.disposal.v1" => "::rtdb_wire::disposal::v1".to_owned(),
        "rtdb.session.v1" => "::rtdb_wire::session::v1".to_owned(),
        package => format!("crate::{}", package.trim_start_matches("rtdb.").replace('.', "::")),
    })?;
    config.compile_fds(files)?;
    Ok(())
}
