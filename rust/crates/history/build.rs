use std::{collections::BTreeMap, env, fmt::Write, fs, path::PathBuf};

use prost::Message;
use prost_types::{FileDescriptorProto, FileDescriptorSet};
use sha2::{Digest, Sha256};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    let families = [
        ("ENTRY", "entry.proto", "Entry"),
        ("ADMISSION", "admission.proto", "SchemaAdmitted"),
        ("BIRTH", "birth.proto", "Birth"),
        ("FORK_CATALOG", "fork_entry.proto", "ForkCatalog"),
        ("FORK_FILTER_OPENING", "fork_entry.proto", "ForkFilterOpening"),
        ("FORK_PINNED", "lineage.proto", "ForkPinned"),
        ("FORK_RELEASED", "lineage.proto", "ForkReleased"),
        ("FORK_MATERIALIZED", "lineage.proto", "ForkMaterialized"),
        ("RESTORED", "lineage.proto", "Restored"),
        ("RESTORE_CAUSE", "restore_cause.proto", "RestoreCause"),
    ];
    let paths = ["entry.proto", "admission.proto", "birth.proto", "fork_entry.proto", "lineage.proto", "restore_cause.proto"]
        .map(|file| PathBuf::from("proto").join(file));
    let descriptors = config.load_fds(&paths, &["proto"])?;
    let mut schemas = String::new();
    for (symbol, path, message) in families {
        let mut files = BTreeMap::new();
        include_dependencies(&descriptors, path, &mut files)?;
        let file = &files[path];
        let message = file.message_type.iter().find(|ty| ty.name() == message).ok_or("family message is absent")?;
        let name = format!("{}.{}", file.package(), message.name());
        let canonical = FileDescriptorSet { file: files.into_values().collect() };
        let id: [u8; 32] = Sha256::digest(canonical.encode_to_vec()).into();
        writeln!(schemas, "pub const {symbol}_NAME: &str = {name:?};")?;
        writeln!(schemas, "pub const {symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
    }
    fs::write(PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?).join("schemas.rs"), schemas)?;
    config.compile_fds(descriptors)?;
    Ok(())
}

fn include_dependencies<'a>(
    descriptors: &'a FileDescriptorSet,
    path: &'a str,
    files: &mut BTreeMap<&'a str, FileDescriptorProto>,
) -> Result<(), &'static str> {
    if files.contains_key(path) {
        return Ok(());
    }
    let file = descriptors.file.iter().find(|file| file.name() == path).ok_or("family descriptor is absent")?;
    let mut canonical = file.clone();
    canonical.source_code_info = None;
    files.insert(path, canonical);
    for dependency in &file.dependency {
        include_dependencies(descriptors, dependency, files)?;
    }
    Ok(())
}
