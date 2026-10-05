#[path = "build_support/version.rs"]
mod version;

fn main() {
    let root = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    for file in [
        "VERSION",
        "Cargo.toml",
        ".release.json",
        "build_support/version.rs",
    ] {
        println!("cargo:rerun-if-changed={}", root.join(file).display());
    }
    if version::has_git_marker(&root) {
        for path in version::git_watch_paths(&root) {
            println!("cargo:rerun-if-changed={}", path.display());
        }
        // A missing sentinel intentionally checks Git on every Cargo invocation:
        // HEAD/index alone cannot detect new untracked files. Do not recursively
        // watch the project directory (target/node_modules can be very large).
        println!(
            "cargo:rerun-if-changed={}",
            out.join("identity-refresh-missing").display()
        );
    }
    let version =
        std::fs::read_to_string(root.join("VERSION")).expect("read authoritative VERSION");
    let version = version.trim();
    assert_eq!(
        version,
        std::env::var("CARGO_PKG_VERSION").unwrap(),
        "Cargo package version must match VERSION"
    );
    let identity = version::read_identity(&root, version).expect("read build identity");
    let generated = format!(
        "pub const BUILD_INFO: BuildInfo = BuildInfo {{ version: {:?}, commit: {:?}, dirty: {:?} }};\n",
        identity.version, identity.commit, identity.dirty,
    );
    let destination = out.join("build_info.rs");
    if std::fs::read(&destination).ok().as_deref() != Some(generated.as_bytes()) {
        std::fs::write(destination, generated).expect("write frozen build identity");
    }
}
