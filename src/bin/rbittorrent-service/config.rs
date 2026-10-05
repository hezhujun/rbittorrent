use rbittorrent::dht::bootstrap::{DhtBootstrapHost, default_dht_bootstrap_hosts};
use std::net::{SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};

pub(crate) const USAGE: &str = "usage: rbittorrent-service [--listen <IP:port>] [--download-directory <PATH>] [--auth-password <PASSWORD>] [--enable-discovery] [--dht-listen <IPv4:port>] [--dht-bootstrap <host:port>]\n       rbittorrent-service --version | -V | --version-json";

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct ServiceConfig {
    pub(crate) enable_discovery: bool,
    pub(crate) dht_listen: SocketAddrV4,
    pub(crate) dht_bootstrap: Vec<DhtBootstrapHost>,
    pub(crate) listen: SocketAddr,
    pub(crate) download_directory: PathBuf,
    pub(crate) auth_password: Option<String>,
}

pub(crate) fn parse_arguments(
    mut arguments: impl Iterator<Item = String>,
    current_directory: &Path,
) -> Result<ServiceConfig, String> {
    let mut listen = "127.0.0.1:3000".parse::<SocketAddr>().unwrap();
    let mut download_directory = current_directory.join("download");
    let mut dht_listen = "0.0.0.0:0".parse().unwrap();
    let mut dht_seen = false;
    let mut dht_bootstrap = Vec::new();
    let mut listen_seen = false;
    let mut enable_discovery = false;
    let mut download_directory_seen = false;
    let mut auth_password = std::env::var("RBITTORRENT_SERVICE_PASSWORD").ok();
    let mut auth_password_seen = false;

    while let Some(flag) = arguments.next() {
        match flag.as_str() {
            "--enable-discovery" if !enable_discovery => enable_discovery = true,
            "--dht-listen" if !dht_seen => {
                dht_listen = arguments
                    .next()
                    .ok_or(USAGE)?
                    .parse()
                    .map_err(|_| "DHT listen must be IPv4:port")?;
                dht_seen = true;
            }
            "--dht-bootstrap" => {
                let value = arguments.next().ok_or(USAGE)?;
                let (host, port) = value.rsplit_once(':').ok_or(USAGE)?;
                dht_bootstrap.push(
                    DhtBootstrapHost::new(host, port.parse().map_err(|_| USAGE)?)
                        .map_err(str::to_owned)?,
                );
            }
            "--listen" if !listen_seen => {
                listen = arguments
                    .next()
                    .ok_or(USAGE)?
                    .parse()
                    .map_err(|_| "--listen must be an IP address and port".to_owned())?;
                listen_seen = true;
            }
            "--download-directory" if !download_directory_seen => {
                download_directory = PathBuf::from(arguments.next().ok_or(USAGE)?);
                if download_directory.as_os_str().is_empty() {
                    return Err("--download-directory must not be empty".to_owned());
                }
                download_directory_seen = true;
            }
            "--auth-password" if !auth_password_seen => {
                let password = arguments.next().ok_or(USAGE)?;
                if password.is_empty() {
                    return Err("--auth-password must not be empty".to_owned());
                }
                auth_password = Some(password);
                auth_password_seen = true;
            }
            "--listen" => return Err("--listen may only be specified once".to_owned()),
            "--download-directory" => {
                return Err("--download-directory may only be specified once".to_owned());
            }
            "--auth-password" => {
                return Err("--auth-password may only be specified once".to_owned());
            }
            _ => return Err(USAGE.to_owned()),
        }
    }
    if !listen.ip().is_loopback() && auth_password.is_none() {
        return Err(
            "--listen must use a loopback IP unless authentication is configured".to_owned(),
        );
    }

    Ok(ServiceConfig {
        enable_discovery,
        dht_listen,
        dht_bootstrap: if dht_bootstrap.is_empty() {
            default_dht_bootstrap_hosts()
        } else {
            dht_bootstrap
        },
        listen,
        download_directory,
        auth_password,
    })
}

pub(crate) async fn prepare_download_directory(path: &Path) -> std::io::Result<PathBuf> {
    tokio::fs::create_dir_all(path).await?;
    let absolute = tokio::fs::canonicalize(path).await?;
    if !tokio::fs::metadata(&absolute).await?.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "download path is not a directory",
        ));
    }
    Ok(absolute)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(arguments: &[&str]) -> Result<ServiceConfig, String> {
        parse_arguments(
            arguments.iter().map(|value| (*value).to_owned()),
            Path::new("/work"),
        )
    }

    #[test]
    fn defaults_to_loopback_and_working_directory_download_folder() {
        assert_eq!(
            parse(&[]).unwrap(),
            ServiceConfig {
                enable_discovery: false,
                dht_listen: "0.0.0.0:0".parse().unwrap(),
                dht_bootstrap: default_dht_bootstrap_hosts(),
                listen: "127.0.0.1:3000".parse().unwrap(),
                download_directory: PathBuf::from("/work/download"),
                auth_password: None,
            }
        );
    }

    #[test]
    fn accepts_explicit_loopback_address_and_download_directory() {
        assert_eq!(
            parse(&["--listen", "[::1]:4100", "--download-directory", "/data"]).unwrap(),
            ServiceConfig {
                enable_discovery: false,
                dht_listen: "0.0.0.0:0".parse().unwrap(),
                dht_bootstrap: default_dht_bootstrap_hosts(),
                listen: "[::1]:4100".parse().unwrap(),
                download_directory: PathBuf::from("/data"),
                auth_password: None,
            }
        );
    }

    #[test]
    fn rejects_non_loopback_missing_and_duplicate_values() {
        assert!(
            parse(&["--listen", "0.0.0.0:3000"])
                .unwrap_err()
                .contains("authentication")
        );
        assert_eq!(
            parse(&["--listen", "0.0.0.0:3000", "--auth-password", "secret"])
                .unwrap()
                .auth_password,
            Some("secret".to_owned())
        );
        assert_eq!(parse(&["--listen"]).unwrap_err(), USAGE);
        assert!(
            parse(&["--download-directory", "one", "--download-directory", "two"])
                .unwrap_err()
                .contains("only be specified once")
        );
        assert!(
            parse(&["--download-directory", ""])
                .unwrap_err()
                .contains("must not be empty")
        );
        assert!(
            parse(&["--auth-password", "one", "--auth-password", "two"])
                .unwrap_err()
                .contains("only be specified once")
        );
        assert!(
            parse(&["--auth-password", ""])
                .unwrap_err()
                .contains("must not be empty")
        );
    }

    #[test]
    fn configures_dht_separately_from_loopback_http() {
        let config = parse(&[
            "--dht-listen",
            "0.0.0.0:6881",
            "--dht-bootstrap",
            "127.0.0.1:9000",
        ])
        .unwrap();
        assert_eq!(config.dht_listen.port(), 6881);
        assert!(!config.enable_discovery);
        assert!(parse(&["--enable-discovery"]).unwrap().enable_discovery);
        assert!(parse(&["--enable-discovery", "--enable-discovery"]).is_err());
        assert_eq!(
            config.dht_bootstrap,
            vec![DhtBootstrapHost::new("127.0.0.1", 9000).unwrap()]
        );
        assert!(config.listen.ip().is_loopback());
        assert!(parse(&["--dht-listen", "[::]:6881"]).is_err());
        assert!(parse(&["--dht-listen", "0.0.0.0:1", "--dht-listen", "0.0.0.0:2"]).is_err());
        assert!(parse(&["--dht-bootstrap", "127.0.0.1:0"]).is_err());
    }

    #[tokio::test]
    async fn prepares_missing_download_directory_as_an_absolute_directory() {
        let root = tempfile::tempdir().unwrap();
        let requested = root.path().join("nested/downloads");

        let prepared = prepare_download_directory(&requested).await.unwrap();

        assert!(prepared.is_absolute());
        assert!(prepared.is_dir());
        assert_eq!(prepared, requested.canonicalize().unwrap());
    }

    #[tokio::test]
    async fn rejects_download_path_that_is_a_file() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("download");
        tokio::fs::write(&file, b"not a directory").await.unwrap();

        assert!(prepare_download_directory(&file).await.is_err());
    }
}
