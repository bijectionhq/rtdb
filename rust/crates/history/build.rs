use std::{env, fs, path::PathBuf};

use prost::Message;
use sha2::{Digest, Sha256};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    let descriptors = config.load_fds(&["proto/entry.proto"], &["proto"])?;
    let file = descriptors.file.iter().find(|file| file.name() == "entry.proto").ok_or("entry.proto is absent")?;
    let entry = file.message_type.iter().find(|message| message.name() == "Entry").ok_or("Entry is absent")?;
    let name = format!("{}.{}", file.package(), entry.name());
    let mut canonical = descriptors.clone();
    for file in &mut canonical.file {
        file.source_code_info = None;
    }
    canonical.file.sort_by(|left, right| left.name.cmp(&right.name));
    let id = Sha256::digest(canonical.encode_to_vec());
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?).join("schemas.rs"),
        format!("const ENTRY_NAME: &str = {name:?};\nconst ENTRY_ID: rtdb_format::schema::SchemaId = rtdb_format::schema::SchemaId({id:?});\n", id = id.as_slice()),
    )?;
    config.compile_fds(descriptors)?;
    Ok(())
}
