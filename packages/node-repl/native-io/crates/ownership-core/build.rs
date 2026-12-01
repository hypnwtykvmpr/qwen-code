fn main() {
    // The target triple is only known to the build script; the runtime
    // handshake reports it so a mismatched artifact is diagnosable.
    let target = std::env::var("TARGET").unwrap_or_default();
    println!("cargo:rustc-env=OWNERSHIP_TARGET_TRIPLE={target}");
    println!("cargo:rerun-if-changed=build.rs");
}
