use std::{collections::BTreeSet, env, fmt::Write, fs, path::PathBuf, process::Command};

use sha2::{Digest, Sha256};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    let out = PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    println!("cargo:rerun-if-changed=proto");
    let families = [
        ("ENTRY", "entry.proto", "Entry"),
        ("ADMISSION", "admission.proto", "SchemaAdmitted"),
        ("BIRTH", "birth.proto", "Birth"),
        ("FORK_MATERIALIZED", "controls.proto", "ForkMaterialized"),
        ("RESTORED", "controls.proto", "Restored"),
    ];
    let mut schemas = String::new();
    let mut files = BTreeSet::new();
    for (symbol, path, message) in families {
        // Each history file is self-contained. Request one descriptor without source locations.
        let descriptor = out.join(format!("{path}.bin"));
        if files.insert(path) && !Command::new(&protoc).arg("--proto_path=proto")
            .arg("--descriptor_set_out").arg(&descriptor).arg(PathBuf::from("proto").join(path)).status()?.success()
        {
            return Err(format!("cannot describe {path}").into());
        }
        let canonical = fs::read(descriptor)?;
        let name = format!("rtdb.history.{message}");
        #[cfg(feature = "proto-tests")]
        check_descriptor(&canonical, message)?;
        let id: [u8; 32] = Sha256::digest(canonical).into();
        writeln!(schemas, "pub const {symbol}_NAME: &str = {name:?};")?;
        writeln!(schemas, "pub const {symbol}_ID: rtdb_storage_encoding::schema::SchemaId = rtdb_storage_encoding::schema::SchemaId({id:?});")?;
    }
    fs::write(out.join("schemas.rs"), schemas)?;
    #[cfg(feature = "proto-tests")]
    {
        let paths: Vec<_> = files.into_iter().map(|file| PathBuf::from("proto").join(file)).collect();
        let mut config = prost_build::Config::new();
        config.protoc_executable(protoc);
        let descriptors = config.load_fds(&paths, &["proto"])?;
        config.compile_fds(descriptors)?;
    }
    Ok(())
}

#[cfg(feature = "proto-tests")]
fn check_descriptor(bytes: &[u8], message: &str) -> Result<(), Box<dyn std::error::Error>> {
    use prost::Message;
    let descriptors = prost_types::FileDescriptorSet::decode(bytes)?;
    let [file] = descriptors.file.as_slice() else { return Err("expected one history descriptor".into()) };
    if !file.dependency.is_empty() || file.package() != "rtdb.history" || !file.message_type.iter().any(|ty| ty.name() == message)
        || file.source_code_info.is_some() || descriptors.encode_to_vec() != bytes
    {
        return Err(format!("noncanonical history descriptor for {message}").into());
    }
    Ok(())
}
