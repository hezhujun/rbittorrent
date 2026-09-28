//! Tracker labels and error text safe for display and diagnostics.

use std::collections::HashSet;

use url::Url;

const MIN_TRACKER_SECRET_TOKEN_CHARS: usize = 6;

pub fn redact_tracker_url(tracker: &str) -> String {
    let Ok(url) = Url::parse(tracker) else {
        return "<invalid tracker URL>".to_owned();
    };
    let Some(host) = url.host() else {
        return format!("{}://<unknown host>", url.scheme());
    };
    let host = match host {
        url::Host::Domain(host) => host.to_owned(),
        url::Host::Ipv4(host) => host.to_string(),
        url::Host::Ipv6(host) => format!("[{host}]"),
    };
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

pub fn redact_tracker_error_text(error: &str, tracker: &str) -> String {
    let label = redact_tracker_url(tracker);
    let mut redacted = error.replace(tracker, &label);
    if let Ok(url) = Url::parse(tracker) {
        for secret in tracker_secret_tokens(&url) {
            redacted = redacted.replace(&secret, "<redacted>");
        }
        for encoded in url.path_segments().into_iter().flatten() {
            let decoded = urlencoding::decode(encoded)
                .map(|decoded| decoded.into_owned())
                .unwrap_or_else(|_| encoded.to_owned());
            let safe_route = [
                "announce", "scrape", "tracker", "private", "public", "api", "team", "route",
            ]
            .iter()
            .any(|known| decoded.eq_ignore_ascii_case(known));
            if !decoded.is_empty() && !safe_route {
                redacted = redacted.replace(encoded, "<redacted>");
                redacted = redacted.replace(&decoded, "<redacted>");
            }
        }
    }
    redacted
}

fn tracker_secret_tokens(url: &Url) -> Vec<String> {
    let mut secrets = HashSet::new();
    if !url.username().is_empty() {
        insert_tracker_secret(&mut secrets, url.username(), false);
    }
    if let Some(password) = url.password() {
        insert_tracker_secret(&mut secrets, password, false);
    }
    if let Some(segments) = url.path_segments() {
        for segment in segments {
            insert_tracker_secret(&mut secrets, segment, true);
        }
    }
    if let Some(query) = url.query() {
        for pair in query.split('&') {
            let value = pair.split_once('=').map_or(pair, |(_, value)| value);
            insert_tracker_secret(&mut secrets, value, false);
        }
    }
    if let Some(fragment) = url.fragment() {
        insert_tracker_secret(&mut secrets, fragment, false);
    }

    let mut secrets = secrets.into_iter().collect::<Vec<_>>();
    secrets.sort_unstable_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets
}

fn insert_tracker_secret(secrets: &mut HashSet<String>, encoded: &str, path_segment: bool) {
    if encoded.is_empty() {
        return;
    }
    let decoded = urlencoding::decode(encoded)
        .map(|decoded| decoded.into_owned())
        .unwrap_or_else(|_| encoded.to_owned());
    if path_segment
        && (decoded.chars().count() < MIN_TRACKER_SECRET_TOKEN_CHARS
            || common_tracker_path_segment(&decoded))
    {
        return;
    }
    secrets.insert(encoded.to_owned());
    secrets.insert(decoded);
}

fn common_tracker_path_segment(segment: &str) -> bool {
    ["announce", "scrape", "tracker", "private", "public"]
        .iter()
        .any(|known| segment.eq_ignore_ascii_case(known))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_log_label_omits_credentials_path_query_and_fragment() {
        let label = redact_tracker_url(
            "https://alice:password@tracker.example:8443/private/passkey/announce?token=secret#fragment",
        );

        assert_eq!(label, "https://tracker.example:8443");
        for secret in [
            "alice", "password", "private", "passkey", "announce", "token", "secret", "fragment",
        ] {
            assert!(!label.contains(secret));
        }
    }

    #[test]
    fn tracker_error_redaction_keeps_diagnostic_reason() {
        let tracker =
            "https://alice:password@tracker.example/private/passkey?token=very-secret#fragment";
        let error =
            redact_tracker_error_text(&format!("timed out while contacting {tracker}"), tracker);

        assert!(error.contains("timed out"));
        assert!(error.contains("https://tracker.example"));
        for secret in ["alice", "password", "private", "passkey", "very-secret"] {
            assert!(!error.contains(secret));
        }
    }

    #[test]
    fn tracker_error_redaction_removes_structured_secret_tokens_only() {
        let tracker = "https://alice%2Bops:password%2Fvalue@tracker.example/api/team/passkey%2Fdecoded/announce?token=query%2Fdecoded#private-fragment";
        let diagnostic = "authorization failed during announce because quota expired";
        let secrets = [
            "alice%2Bops",
            "alice+ops",
            "password%2Fvalue",
            "password/value",
            "passkey%2Fdecoded",
            "passkey/decoded",
            "query%2Fdecoded",
            "query/decoded",
            "private-fragment",
        ];

        for secret in secrets {
            let error = redact_tracker_error_text(&format!("{diagnostic}: {secret}"), tracker);

            assert!(
                error.contains(diagnostic),
                "lost diagnostic text in {error}"
            );
            assert!(!error.contains(secret), "leaked {secret} in {error}");
        }

        let short_route_words =
            redact_tracker_error_text("api team announce tracker scrape compact failed", tracker);
        assert_eq!(
            short_route_words,
            "api team announce tracker scrape compact failed"
        );
    }

    #[test]
    fn tracker_error_redaction_removes_short_credentials_query_and_fragment_values() {
        let tracker = "https://u7:p8@tracker.example/api/route/announce?k=q9#f0";
        let diagnostic = "authorization failed while contacting the endpoint";

        for secret in ["u7", "p8", "q9", "f0"] {
            let error = redact_tracker_error_text(&format!("{diagnostic}: {secret}"), tracker);

            assert!(
                error.contains(diagnostic),
                "lost diagnostic text in {error}"
            );
            assert!(!error.contains(secret), "leaked {secret} in {error}");
        }

        assert_eq!(
            redact_tracker_error_text("api route announce failed", tracker),
            "api route announce failed"
        );
    }

    #[test]
    fn tracker_error_redaction_removes_short_path_passkeys() {
        let diagnostic = "authorization failed during announce because quota expired";

        for passkey in ["a1", "xy"] {
            let tracker = format!("https://tracker.example/{passkey}/announce");
            let error = redact_tracker_error_text(
                &format!("{diagnostic}: {passkey} at {tracker}"),
                &tracker,
            );

            assert!(
                error.contains(diagnostic),
                "lost diagnostic text in {error}"
            );
            assert!(error.contains("https://tracker.example"));
            assert!(
                !error.contains(passkey),
                "leaked short passkey {passkey} in {error}"
            );
        }
    }
}
