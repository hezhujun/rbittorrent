use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct CollectorOptions {
    pub dht_sniff: bool,
    pub metadata_fetch: bool,
    pub lsd: bool,
    pub pex: bool,
    pub public_tracker: bool,
    pub max_metadata_bytes: usize,
    pub metadata_storage_bytes: Option<u64>,
    /// Legacy API field; the store normalizes retention to two days.
    pub failed_retention_days: Option<u32>,
}

impl Default for CollectorOptions {
    fn default() -> Self {
        Self {
            dht_sniff: false,
            metadata_fetch: false,
            lsd: false,
            pex: false,
            public_tracker: false,
            max_metadata_bytes: 4 * 1024 * 1024,
            metadata_storage_bytes: None,
            failed_retention_days: Some(2),
        }
    }
}

impl CollectorOptions {
    pub fn validate(&self) -> Result<(), String> {
        if self.max_metadata_bytes == 0 || self.max_metadata_bytes > 256 * 1024 * 1024 {
            return Err("maxMetadataBytes must be between 1 and 268435456".into());
        }
        if self
            .metadata_storage_bytes
            .is_some_and(|n| n == 0 || n > 9_007_199_254_740_991)
        {
            return Err("metadataStorageBytes must be a positive safe integer or null".into());
        }
        if self.failed_retention_days == Some(0) {
            return Err("failedRetentionDays must be positive or null".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_options_never_enable_a_source() {
        assert_eq!(
            serde_json::from_str::<CollectorOptions>("{}").unwrap(),
            CollectorOptions::default()
        );
        assert!(serde_json::from_str::<CollectorOptions>(r#"{"dhtSniff":"true"}"#).is_err());
        assert!(serde_json::from_str::<CollectorOptions>(r#"{"unknown":true}"#).is_err());
    }
    #[test]
    fn storage_is_unlimited_by_default_and_invalid_limits_are_rejected() {
        let mut options = CollectorOptions::default();
        assert_eq!(options.metadata_storage_bytes, None);
        assert_eq!(options.failed_retention_days, Some(2));
        assert!(options.validate().is_ok());
        options.max_metadata_bytes = 0;
        assert!(options.validate().is_err());
        options.max_metadata_bytes = 8 * 1024 * 1024;
        options.metadata_storage_bytes = Some(0);
        assert!(options.validate().is_err());
    }
}
