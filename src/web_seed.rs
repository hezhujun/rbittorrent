use std::error::Error;

use crate::bencode::BencodeValue;

pub fn parse_web_seed_urls(encoded_metainfo: &[u8]) -> Result<Vec<String>, Box<dyn Error>> {
    let BencodeValue::Dict(mut metainfo) = BencodeValue::decode(encoded_metainfo)? else {
        return Err("metainfo must be a dictionary".into());
    };
    let Some(value) = metainfo.remove(b"url-list".as_slice()) else {
        return Ok(Vec::new());
    };
    let urls = match value {
        BencodeValue::String(url) => vec![url],
        BencodeValue::List(urls) => urls
            .into_iter()
            .map(|url| match url {
                BencodeValue::String(url) => Ok(url),
                _ => Err("each url-list entry must be a byte string"),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err("url-list must be a byte string or list".into()),
    };

    urls.into_iter().try_fold(Vec::new(), |mut supported, url| {
        let url = String::from_utf8(url)?;
        let parsed = url::Url::parse(&url)?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Ok(supported);
        }
        validate_web_seed_url(&parsed)?;
        supported.push(url);
        Ok(supported)
    })
}

fn validate_web_seed_url(url: &url::Url) -> Result<(), Box<dyn Error>> {
    if url.host().is_none() {
        return Err("web seed URL must contain a host".into());
    }
    if url.fragment().is_some() {
        return Err("web seed URL must not contain a fragment".into());
    }
    Ok(())
}

pub fn build_web_seed_file_url(
    base_url: &str,
    torrent_name: &str,
    file_path: &[String],
    multi_file: bool,
) -> Result<url::Url, Box<dyn Error>> {
    let mut url = url::Url::parse(base_url)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("web seed URL must use http or https".into());
    }
    validate_web_seed_url(&url)?;

    if !multi_file && !base_url.ends_with('/') {
        if !file_path.is_empty() {
            return Err("single-file web seed must not have a file path".into());
        }
        return Ok(url);
    }

    let mut segments = url
        .path_segments_mut()
        .map_err(|_| "web seed URL cannot be a base URL")?;
    segments.pop_if_empty().push(torrent_name);
    for component in file_path {
        segments.push(component);
    }
    drop(segments);
    Ok(url)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::bittorrent_value::BittorrentValue;

    use super::*;

    #[test]
    fn metadata_accepts_single_or_list_and_ignores_unsupported_protocols() {
        let single = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::Bytes(b"https://seed.example/file.bin".to_vec()),
        )])))
        .encode();
        assert_eq!(
            parse_web_seed_urls(&single).unwrap(),
            ["https://seed.example/file.bin"]
        );

        let list = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::List(vec![
                BittorrentValue::String("ftp://seed.example/file.bin".to_owned()),
                BittorrentValue::String("http://seed.example/file.bin".to_owned()),
            ]),
        )])))
        .encode();
        assert_eq!(
            parse_web_seed_urls(&list).unwrap(),
            ["http://seed.example/file.bin"]
        );
    }

    #[test]
    fn metadata_rejects_wrong_shapes_and_invalid_http_urls() {
        let wrong_shape = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::Integer(1),
        )])))
        .encode();
        assert!(parse_web_seed_urls(&wrong_shape).is_err());

        let fragment = BencodeValue::from(BittorrentValue::Dict(BTreeMap::from([(
            "url-list".to_owned(),
            BittorrentValue::String("https://seed.example/file#part".to_owned()),
        )])))
        .encode();
        assert_eq!(
            parse_web_seed_urls(&fragment).unwrap_err().to_string(),
            "web seed URL must not contain a fragment"
        );
    }

    #[test]
    fn single_file_url_uses_complete_url_or_appends_name_to_directory() {
        assert_eq!(
            build_web_seed_file_url(
                "https://seed.example/download/file.bin?token=one",
                "ignored.bin",
                &[],
                false,
            )
            .unwrap()
            .as_str(),
            "https://seed.example/download/file.bin?token=one"
        );
        assert_eq!(
            build_web_seed_file_url(
                "https://seed.example/download/",
                "space name.bin",
                &[],
                false,
            )
            .unwrap()
            .as_str(),
            "https://seed.example/download/space%20name.bin"
        );
    }

    #[test]
    fn multi_file_url_appends_torrent_name_and_file_path() {
        assert_eq!(
            build_web_seed_file_url(
                "https://seed.example/pub/",
                "release",
                &["docs".to_owned(), "read me.txt".to_owned()],
                true,
            )
            .unwrap()
            .as_str(),
            "https://seed.example/pub/release/docs/read%20me.txt"
        );
    }
}
