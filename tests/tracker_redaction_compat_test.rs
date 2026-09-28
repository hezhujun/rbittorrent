// Exercise the public paths that existed before extracting the redaction policy.
use rbittorrent::tracker::tracker_manager::{redact_tracker_error_text, redact_tracker_url};

#[test]
fn tracker_labels_keep_public_path_and_fixed_output() {
    for (input, expected) in [
        ("not a URL", "<invalid tracker URL>"),
        ("mailto:secret@example.com", "mailto://<unknown host>"),
        (
            "https://user:pass@tracker.example:443/private/key?q=secret#fragment",
            "https://tracker.example",
        ),
        (
            "http://127.0.0.1:8080/announce?passkey=secret",
            "http://127.0.0.1:8080",
        ),
        (
            "udp://[2001:db8::1]:6969/announce?token=secret",
            "udp://[2001:db8::1]:6969",
        ),
        (
            "wss://tracker.example:8443/private/key",
            "wss://tracker.example:8443",
        ),
    ] {
        assert_eq!(redact_tracker_url(input), expected);
    }
}

#[test]
fn tracker_error_keeps_public_path_and_fixed_diagnostic() {
    let tracker = "https://user%2Fname:pass%2Fword@tracker.example/key%2Fvalue/announce?token=query%2Fvalue#fragment-value";
    let error = format!(
        "request to {tracker} failed: user/name pass%2Fword key/value query%2Fvalue fragment-value; quota expired"
    );
    assert_eq!(
        redact_tracker_error_text(&error, tracker),
        "request to https://tracker.example failed: <redacted> <redacted> <redacted> <redacted> <redacted>; quota expired"
    );
}
