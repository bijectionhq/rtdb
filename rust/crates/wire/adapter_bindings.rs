//! One Prost configuration for Data clients and services, including field admission before decode.
#[path = "message_sizes.rs"]
mod message_sizes;

pub fn generate(protos: &[&str], domains: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let root = std::path::Path::new("../../proto");
    let include = [root.to_path_buf(), protoc_bin_vendored::include_path()?];
    let protos = protos.iter().map(|name| root.join(name)).collect::<Vec<_>>();
    let domains = domains.iter().map(|name| root.join(name)).collect::<Vec<_>>();
    for path in protos.iter().chain(&domains) {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let mut config = prost_build::Config::new();
    println!("cargo:rerun-if-changed=../../proto/rtdb.admission.v1.proto");
    config.extern_path(".rtdb.admission.v1", "::rtdb_wire::admission::v1");
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes([".rtdb.data", ".rtdb.cell"]);
    config.enable_type_names();
    // Its handwritten Debug hides the hold.
    config.skip_debug([".rtdb.data.v1.HeldLosses.Loss"]);
    config.skip_source_info();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    config.file_descriptor_set_path(out.join("adapter-descriptor.bin"));
    let files = config.load_fds(&protos, &include)?;
    message_sizes::write(&files, &out, |package| match package {
        "rtdb.admission.v1" => "::rtdb_wire::admission::v1".to_owned(),
        package => format!("crate::{}", package.trim_start_matches("rtdb.").replace('.', "::")),
    })?;
    config.compile_fds(files)?;
    Ok(())
}
