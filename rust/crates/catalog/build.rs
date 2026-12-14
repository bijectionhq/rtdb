fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    println!("cargo:rerun-if-changed=../format/proto/trie.proto");
    config.extern_path(".rtdb.format.trie", "::rtdb_format::trie::proto");
    config.compile_protos(&["proto/publication.proto"], &["proto", "../format/proto"])?;
    Ok(())
}
