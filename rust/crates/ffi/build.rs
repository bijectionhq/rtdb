fn main() {
    // A program finds the library beside itself, wherever the package was unpacked.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo::rustc-link-arg-cdylib=-Wl,-install_name,@rpath/librtdb_embedded.dylib");
    }
}
