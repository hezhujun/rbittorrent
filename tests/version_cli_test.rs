use std::process::Command;

#[test]
fn both_binaries_report_frozen_identity_without_initialization_or_writes() {
    let expected = serde_json::to_value(rbittorrent::build_info::BUILD_INFO).unwrap();
    assert_eq!(expected.as_object().unwrap().len(), 3);
    for (binary, name) in [
        (env!("CARGO_BIN_EXE_rbittorrent"), "rbittorrent"),
        (
            env!("CARGO_BIN_EXE_rbittorrent-service"),
            "rbittorrent-service",
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        for flag in ["--version-json", "--version", "-V"] {
            let output = Command::new(binary)
                .arg(flag)
                .current_dir(directory.path())
                .env("RBITTORRENT_SERVICE_PASSWORD", "not-written")
                .env("GIT_DIR", directory.path().join("unavailable"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{name} {flag}: {:?}",
                output.stderr
            );
            assert!(
                output.stderr.is_empty(),
                "version query initialized logging"
            );
            if flag == "--version-json" {
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
                    expected
                );
            } else {
                assert!(
                    String::from_utf8(output.stdout)
                        .unwrap()
                        .starts_with(&format!(
                            "{name} {} (",
                            rbittorrent::build_info::BUILD_INFO.version
                        ))
                );
            }
            assert_eq!(
                std::fs::read_dir(directory.path()).unwrap().count(),
                0,
                "version query wrote service/CLI state"
            );
        }
    }
}
