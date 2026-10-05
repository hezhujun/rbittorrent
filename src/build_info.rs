//! Identity frozen by build.rs; version queries never read runtime Git state.
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BuildInfo {
    pub version: &'static str,
    pub commit: Option<&'static str>,
    pub dirty: Option<bool>,
}

include!(concat!(env!("OUT_DIR"), "/build_info.rs"));

/// Handle standalone version flags before any runtime or service initialization.
/// Other argument combinations continue through each application's existing parser.
pub fn print_version_if_requested(program: &str) -> bool {
    let mut arguments = std::env::args_os().skip(1);
    let Some(flag) = arguments.next() else {
        return false;
    };
    if arguments.next().is_some() {
        return false;
    }
    if flag == "--version-json" {
        println!(
            "{}",
            serde_json::to_string(&BUILD_INFO).expect("serialize build info")
        );
    } else if flag == "--version" || flag == "-V" {
        let commit = BUILD_INFO.commit.unwrap_or("unknown");
        let status = match BUILD_INFO.dirty {
            Some(true) => "dirty",
            Some(false) => "clean",
            None => "unknown",
        };
        println!("{program} {} ({commit}, {status})", BUILD_INFO.version);
    } else {
        return false;
    }
    true
}
