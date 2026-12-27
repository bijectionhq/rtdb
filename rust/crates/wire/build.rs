mod message_sizes;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../../proto";
    let include = [
        std::path::PathBuf::from(root),
        protoc_bin_vendored::include_path()?,
    ];
    let core_protos = [
        "../../proto/rtdb.admission.v1.proto",
        "../../proto/rtdb.disposal.v1.proto",
        "../../proto/rtdb.error.v1.proto",
        "../../proto/rtdb.session.v1.proto",
        "../../proto/rtdb.gateway.v1.proto",
        "../../proto/rtdb.v1.proto",
        "../../proto/rtdb.admin.v1.proto",
        "../../proto/rtdb.peer.v1.proto",
    ];
    for proto in &core_protos {
        println!("cargo:rerun-if-changed={proto}");
    }

    let mut core_config = prost_build::Config::new();
    core_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    core_config.enable_type_names();
    core_config.type_name_domain(["."], "type.googleapis.com");
    // A native reply frame carries an Arrow IPC message that keeps its memory charge until the frame is encoded.
    core_config.bytes([".rtdb.v1.QueryFrame", ".rtdb.v1.ChangesFrame"]);
    core_config.skip_source_info();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    core_config.file_descriptor_set_path(out.join("core-descriptor.bin"));
    let files = core_config.load_fds(&core_protos, &include)?;
    message_sizes::write(&files, &out, |package| match package {
        "google.protobuf" => "::prost_types".to_owned(),
        "rtdb.peer.v1" => "crate::idle_owner::v1".to_owned(),
        package => format!("crate::{}", package.trim_start_matches("rtdb.").replace('.', "::")),
    })?;
    core_config.compile_fds(files)?;

    let birth_proto = "../history/proto/birth.proto";
    println!("cargo:rerun-if-changed={birth_proto}");
    let mut birth_config = prost_build::Config::new();
    birth_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    birth_config.compile_protos(&[birth_proto], &["../history/proto"])?;

    Ok(())
}
