use std::collections::HashSet;
use std::future::Future;
use std::net::IpAddr;

use hickory_resolver::TokioResolver;
use hickory_resolver::proto::rr::{Name, RData};

const SERVICE_PREFIX: &str = "_bittorrent-tracker._tcp.";
const CACHE_PREFIX: &str = "bittorrent-tracker.";

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SrvTarget {
    pub priority: u16,
    pub weight: u16,
    pub port: u16,
    pub target: String,
}

pub trait LocalTrackerResolver {
    fn reverse_lookup(
        &self,
        external_ip: IpAddr,
    ) -> impl Future<Output = Result<Vec<String>, String>> + Send;

    fn srv_lookup(
        &self,
        query: &str,
    ) -> impl Future<Output = Result<Vec<SrvTarget>, String>> + Send;

    fn ip_lookup(&self, query: &str) -> impl Future<Output = Result<Vec<IpAddr>, String>> + Send;
}

pub struct HickoryLocalTrackerResolver {
    resolver: TokioResolver,
}

impl HickoryLocalTrackerResolver {
    pub fn from_system_config() -> Result<Self, String> {
        Ok(Self {
            resolver: TokioResolver::builder_tokio()
                .map_err(|error| error.to_string())?
                .build()
                .map_err(|error| error.to_string())?,
        })
    }
}

impl LocalTrackerResolver for HickoryLocalTrackerResolver {
    async fn reverse_lookup(&self, external_ip: IpAddr) -> Result<Vec<String>, String> {
        let lookup = self
            .resolver
            .reverse_lookup(Name::from(external_ip))
            .await
            .map_err(|error| error.to_string())?;
        Ok(lookup
            .answers()
            .iter()
            .filter_map(|record| match &record.data {
                RData::PTR(ptr) => Some(ptr.0.to_utf8()),
                _ => None,
            })
            .collect())
    }

    async fn srv_lookup(&self, query: &str) -> Result<Vec<SrvTarget>, String> {
        let lookup = self
            .resolver
            .srv_lookup(query)
            .await
            .map_err(|error| error.to_string())?;
        Ok(lookup
            .answers()
            .iter()
            .filter_map(|record| match &record.data {
                RData::SRV(srv) => Some(SrvTarget {
                    priority: srv.priority,
                    weight: srv.weight,
                    port: srv.port,
                    target: srv.target.to_utf8(),
                }),
                _ => None,
            })
            .collect())
    }

    async fn ip_lookup(&self, query: &str) -> Result<Vec<IpAddr>, String> {
        let lookup = self
            .resolver
            .lookup_ip(query)
            .await
            .map_err(|error| error.to_string())?;
        Ok(lookup.iter().collect())
    }
}

pub async fn discover_local_trackers<R: LocalTrackerResolver>(
    resolver: &R,
    external_ip: IpAddr,
) -> Result<Vec<String>, String> {
    if !is_public_unicast(external_ip) {
        return Err("BEP 22 requires a public unicast external IP".to_owned());
    }
    let reverse_names = resolver.reverse_lookup(external_ip).await?;
    let mut trackers = Vec::new();
    let mut seen = HashSet::new();
    for reverse_name in &reverse_names {
        let Ok(query_names) = srv_query_names(reverse_name) else {
            continue;
        };
        for query in query_names {
            let Ok(mut targets) = resolver.srv_lookup(&query).await else {
                continue;
            };
            targets.retain(|target| {
                target.port != 0 && !target.target.trim_end_matches('.').is_empty()
            });
            if targets.is_empty() {
                continue;
            }
            targets.sort_by_key(|target| (target.priority, std::cmp::Reverse(target.weight)));
            for target in targets {
                let host = target.target.trim_end_matches('.').to_ascii_lowercase();
                if validate_reverse_name(&host).is_ok() {
                    let tracker = format!("http://{host}:{}/announce", target.port);
                    if seen.insert(tracker.clone()) {
                        trackers.push(tracker);
                    }
                }
            }
            break;
        }
    }
    if !trackers.is_empty() {
        return Ok(trackers);
    }

    for reverse_name in reverse_names {
        let Ok(query_names) = cache_query_names(&reverse_name) else {
            continue;
        };
        for query in query_names {
            match resolver.ip_lookup(&query).await {
                Ok(addresses) if !addresses.is_empty() => {
                    let host = query.trim_end_matches('.').to_ascii_lowercase();
                    return Ok(vec![format!("http://{host}/announce")]);
                }
                _ => continue,
            }
        }
    }
    Ok(Vec::new())
}

fn is_public_unicast(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let octets = ip.octets();
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_broadcast()
                && !ip.is_documentation()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && !(octets[0] == 100 && (64..=127).contains(&octets[1]))
        }
        IpAddr::V6(ip) => {
            let segments = ip.segments();
            !ip.is_loopback()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_unique_local()
                && !ip.is_unicast_link_local()
                && !(segments[0] == 0x2001 && segments[1] == 0x0db8)
        }
    }
}

/// Builds the BEP 22 SRV lookup sequence from a reverse-DNS hostname.
///
/// The most specific name is tried first. Each miss removes one label, while
/// ordinary top-level domains are never queried. Two-letter country-code
/// domains remain eligible, as explicitly allowed by BEP 22.
pub fn srv_query_names(reverse_name: &str) -> Result<Vec<String>, &'static str> {
    iterative_query_names(reverse_name, SERVICE_PREFIX)
}

/// Builds the BEP 25 A/AAAA lookup sequence from a reverse-DNS hostname.
pub fn cache_query_names(reverse_name: &str) -> Result<Vec<String>, &'static str> {
    iterative_query_names(reverse_name, CACHE_PREFIX)
}

fn iterative_query_names(reverse_name: &str, prefix: &str) -> Result<Vec<String>, &'static str> {
    let normalized = reverse_name
        .trim()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    validate_reverse_name(&normalized)?;

    let labels = normalized.split('.').collect::<Vec<_>>();
    let mut queries = Vec::new();
    for start in 0..labels.len() {
        let remaining = &labels[start..];
        if remaining.len() == 1 && remaining[0].len() != 2 {
            break;
        }
        queries.push(format!("{prefix}{}.", remaining.join(".")));
    }
    Ok(queries)
}

fn validate_reverse_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > 253 || name.parse::<IpAddr>().is_ok() {
        return Err("reverse DNS result must be a hostname");
    }
    if name.split('.').count() < 2 {
        return Err("reverse DNS result must contain at least two labels");
    }
    for label in name.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err("reverse DNS result contains an invalid label");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct MockResolver {
        reverse_names: Vec<String>,
        srv_answers: std::collections::HashMap<String, Vec<SrvTarget>>,
        ip_answers: std::collections::HashMap<String, Vec<IpAddr>>,
        queries: std::sync::Mutex<Vec<String>>,
        ip_queries: std::sync::Mutex<Vec<String>>,
    }

    impl LocalTrackerResolver for MockResolver {
        async fn reverse_lookup(&self, _external_ip: IpAddr) -> Result<Vec<String>, String> {
            Ok(self.reverse_names.clone())
        }

        async fn srv_lookup(&self, query: &str) -> Result<Vec<SrvTarget>, String> {
            self.queries.lock().unwrap().push(query.to_owned());
            self.srv_answers
                .get(query)
                .cloned()
                .ok_or_else(|| "not found".to_owned())
        }

        async fn ip_lookup(&self, query: &str) -> Result<Vec<IpAddr>, String> {
            self.ip_queries.lock().unwrap().push(query.to_owned());
            self.ip_answers
                .get(query)
                .cloned()
                .ok_or_else(|| "not found".to_owned())
        }
    }

    #[test]
    fn bep22_queries_each_parent_until_a_generic_top_level_domain() {
        assert_eq!(
            srv_query_names("adsl-69-107-0-14.dsl.pltn13.PACBELL.net.").unwrap(),
            vec![
                "_bittorrent-tracker._tcp.adsl-69-107-0-14.dsl.pltn13.pacbell.net.",
                "_bittorrent-tracker._tcp.dsl.pltn13.pacbell.net.",
                "_bittorrent-tracker._tcp.pltn13.pacbell.net.",
                "_bittorrent-tracker._tcp.pacbell.net.",
            ]
        );
    }

    #[test]
    fn bep22_allows_a_country_code_domain_but_rejects_untrusted_ptr_shapes() {
        assert_eq!(
            srv_query_names("host.access.example.co.uk").unwrap(),
            vec![
                "_bittorrent-tracker._tcp.host.access.example.co.uk.",
                "_bittorrent-tracker._tcp.access.example.co.uk.",
                "_bittorrent-tracker._tcp.example.co.uk.",
                "_bittorrent-tracker._tcp.co.uk.",
                "_bittorrent-tracker._tcp.uk.",
            ]
        );
        for invalid in ["", "localhost", "192.0.2.1", "bad..example", "-bad.example"] {
            assert!(srv_query_names(invalid).is_err(), "accepted {invalid:?}");
        }
    }

    #[test]
    fn bep25_queries_prefixed_hostnames_with_the_same_parent_boundary() {
        assert_eq!(
            cache_query_names("adsl-69-107-0-14.dsl.pltn13.pacbell.net.").unwrap(),
            vec![
                "bittorrent-tracker.adsl-69-107-0-14.dsl.pltn13.pacbell.net.",
                "bittorrent-tracker.dsl.pltn13.pacbell.net.",
                "bittorrent-tracker.pltn13.pacbell.net.",
                "bittorrent-tracker.pacbell.net.",
            ]
        );
        assert!(cache_query_names("192.0.2.1").is_err());
        assert!(cache_query_names("invalid..example.net").is_err());
    }

    #[tokio::test]
    async fn bep22_discovery_stops_at_first_srv_answer_and_builds_tracker_urls() {
        let answer_name = "_bittorrent-tracker._tcp.example.net.".to_owned();
        let resolver = MockResolver {
            reverse_names: vec!["host.access.example.net.".to_owned()],
            srv_answers: std::collections::HashMap::from([(
                answer_name.clone(),
                vec![
                    SrvTarget {
                        priority: 10,
                        weight: 1,
                        port: 8080,
                        target: "SECOND.example.net.".to_owned(),
                    },
                    SrvTarget {
                        priority: 5,
                        weight: 0,
                        port: 6969,
                        target: "tracker.example.net.".to_owned(),
                    },
                    SrvTarget {
                        priority: 0,
                        weight: 0,
                        port: 0,
                        target: "invalid.example.net.".to_owned(),
                    },
                ],
            )]),
            queries: std::sync::Mutex::new(Vec::new()),
            ..Default::default()
        };

        assert_eq!(
            discover_local_trackers(&resolver, "8.8.8.8".parse().unwrap())
                .await
                .unwrap(),
            vec![
                "http://tracker.example.net:6969/announce",
                "http://second.example.net:8080/announce",
            ]
        );
        assert_eq!(
            *resolver.queries.lock().unwrap(),
            vec![
                "_bittorrent-tracker._tcp.host.access.example.net.",
                "_bittorrent-tracker._tcp.access.example.net.",
                answer_name.as_str(),
            ]
        );
        assert!(resolver.ip_queries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn bep25_falls_back_to_first_resolvable_cache_tracker_hostname() {
        let hit = "bittorrent-tracker.example.net.".to_owned();
        let resolver = MockResolver {
            reverse_names: vec!["host.access.example.net.".to_owned()],
            ip_answers: std::collections::HashMap::from([(
                hit.clone(),
                vec![
                    "192.0.2.20".parse().unwrap(),
                    "2001:db8::20".parse().unwrap(),
                ],
            )]),
            ..Default::default()
        };

        assert_eq!(
            discover_local_trackers(&resolver, "8.8.8.8".parse().unwrap())
                .await
                .unwrap(),
            vec!["http://bittorrent-tracker.example.net/announce"]
        );
        assert_eq!(
            *resolver.ip_queries.lock().unwrap(),
            vec![
                "bittorrent-tracker.host.access.example.net.",
                "bittorrent-tracker.access.example.net.",
                hit.as_str(),
            ]
        );
    }

    #[tokio::test]
    async fn bep22_rejects_non_public_external_addresses_before_dns() {
        for address in [
            "127.0.0.1",
            "10.0.0.1",
            "100.64.0.1",
            "192.0.2.1",
            "::1",
            "fd00::1",
        ] {
            let resolver = MockResolver {
                reverse_names: vec!["host.example.net".to_owned()],
                ..Default::default()
            };
            assert!(
                discover_local_trackers(&resolver, address.parse().unwrap())
                    .await
                    .is_err()
            );
            assert!(resolver.queries.lock().unwrap().is_empty());
        }
    }
}
