//! Writes the size of every message that Prost generates, for the check that charges a message before it is decoded
//! (`rtdb_adapter_api::evidence::retired_wire`). Each build script that generates wire messages includes this file.

use std::{collections::BTreeMap, error::Error, fmt::Write as _, path::Path};

use prost_build::Module;
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorSet, field_descriptor_proto::Type};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Writes `message-sizes.rs` into `out`: the constant `MESSAGE_SIZES`, each type name with the size of its Rust type. `module`
/// answers the Rust module of a package.
pub fn write(files: &FileDescriptorSet, out: &Path, module: impl Fn(&str) -> String) -> Result<()> {
    let mut types = BTreeMap::new();
    let mut entries = Vec::new();
    for file in &files.file {
        for message in &file.message_type {
            collect(&format!(".{}", file.package()), &module(file.package()), message, &mut types, &mut entries)?;
        }
    }
    let entries = entries.into_iter().map(|(name, entry)| {
        let part = |number| entry.field.iter().find(|field| field.number() == number).ok_or("A map entry has a key and a value");
        Ok((name, format!("({}, {})", rust_type(part(1)?, &types)?, rust_type(part(2)?, &types)?)))
    }).collect::<Result<Vec<_>>>()?;
    types.extend(entries);
    let mut table = String::from("/// The type name of each message, and its size without what it points to.\npub const MESSAGE_SIZES: &[(&str, usize)] = &[\n");
    for (name, path) in &types {
        writeln!(table, "    ({name:?}, ::core::mem::size_of::<{path}>()),")?;
    }
    table.push_str("];\n");
    std::fs::write(out.join("message-sizes.rs"), table)?;
    Ok(())
}

/// Takes the Rust path of `message` and of the messages in it. The entry of a map has no type of its own.
fn collect<'a>(
    parent: &str, module: &str, message: &'a DescriptorProto, types: &mut BTreeMap<String, String>,
    entries: &mut Vec<(String, &'a DescriptorProto)>,
) -> Result<()> {
    let own = message.name();
    let name = format!("{parent}.{own}");
    if message.options.as_ref().is_some_and(|options| options.map_entry()) {
        entries.push((name, message));
        return Ok(());
    }
    // Prost would give another name to the type.
    if own.contains('_') || own.as_bytes().windows(2).any(|pair| pair.iter().all(u8::is_ascii_uppercase)) {
        return Err(format!("The message {name} is not named in upper camel case").into());
    }
    let nested = Module::from_protobuf_package_name(own);
    for inner in &message.nested_type {
        collect(&name, &format!("{module}::{nested}"), inner, types, entries)?;
    }
    let path = if name == ".google.protobuf.Empty" { "()".to_owned() } else { format!("{module}::{own}") };
    types.insert(name, path);
    Ok(())
}

fn rust_type(field: &FieldDescriptorProto, types: &BTreeMap<String, String>) -> Result<String> {
    Ok(match field.r#type() {
        Type::Message => return types.get(field.type_name()).cloned()
            .ok_or_else(|| format!("The message {} has no Rust type", field.type_name()).into()),
        Type::Group => return Err("A group has no Rust type".into()),
        Type::String => "::std::string::String",
        // As large as the vector that a package may choose instead.
        Type::Bytes => "::bytes::Bytes",
        Type::Double => "f64",
        Type::Float => "f32",
        Type::Int64 | Type::Sint64 | Type::Sfixed64 => "i64",
        Type::Uint64 | Type::Fixed64 => "u64",
        Type::Int32 | Type::Sint32 | Type::Sfixed32 | Type::Enum => "i32",
        Type::Uint32 | Type::Fixed32 => "u32",
        Type::Bool => "bool",
    }.to_owned())
}
