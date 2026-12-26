use serde::{Deserialize, Serialize};

use crate::infrastructure::config::WriteJson;
use crate::json_field_bool;
use crate::json_field_int;

// ============================================================
// Auto Manage
// ============================================================

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct AutoManageConfig {
    pub auto_manage_interval: Option<i64>,
    pub auto_manage_startup: Option<i64>,
    pub auto_manage_prefer_seeds: Option<bool>,
    pub dont_count_slow_torrents: Option<bool>,
    pub share_ratio_limit: Option<f64>,
    pub seed_time_ratio_limit: Option<f64>,
    pub seed_time_limit: Option<i64>,
}

impl WriteJson for AutoManageConfig {
    fn write_json(&self, map: &mut serde_json::Map<String, serde_json::Value>) {
        json_field_int!(map, self, auto_manage_interval);
        json_field_int!(map, self, auto_manage_startup);
        json_field_bool!(map, self, auto_manage_prefer_seeds);
        json_field_bool!(map, self, dont_count_slow_torrents);
        if let Some(val) = self.share_ratio_limit {
            map.insert(
                "share_ratio_limit".to_string(),
                serde_json::Value::Number(
                    serde_json::Number::from_f64(val).unwrap_or(serde_json::Number::from(0)),
                ),
            );
        }
        if let Some(val) = self.seed_time_ratio_limit {
            map.insert(
                "seed_time_ratio_limit".to_string(),
                serde_json::Value::Number(
                    serde_json::Number::from_f64(val).unwrap_or(serde_json::Number::from(0)),
                ),
            );
        }
        json_field_int!(map, self, seed_time_limit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use serde_json::Value;

    #[test]
    fn write_json_emits_configured_fields_with_their_libtorrent_names() {
        let mut map = serde_json::Map::new();
        AutoManageConfig {
            auto_manage_interval: Some(5),
            auto_manage_startup: Some(10),
            auto_manage_prefer_seeds: Some(false),
            dont_count_slow_torrents: Some(false),
            share_ratio_limit: Some(1.5),
            seed_time_ratio_limit: Some(2.5),
            seed_time_limit: Some(3600),
        }
        .write_json(&mut map);

        assert_eq!(
            Value::Object(map),
            json!({
                "auto_manage_interval": 5,
                "auto_manage_startup": 10,
                "auto_manage_prefer_seeds": false,
                "dont_count_slow_torrents": false,
                "share_ratio_limit": 1.5,
                "seed_time_ratio_limit": 2.5,
                "seed_time_limit": 3600,
            })
        );
    }

    #[test]
    fn write_json_omits_unset_fields() {
        let mut map = serde_json::Map::new();
        AutoManageConfig::default().write_json(&mut map);
        assert!(
            map.is_empty(),
            "unset fields must stay off the wire: {map:?}"
        );
    }

    #[test]
    fn non_finite_ratio_limits_fall_back_to_a_serializable_number() {
        let mut map = serde_json::Map::new();
        AutoManageConfig {
            share_ratio_limit: Some(f64::NAN),
            seed_time_ratio_limit: Some(f64::INFINITY),
            ..AutoManageConfig::default()
        }
        .write_json(&mut map);

        let serialized = Value::Object(map).to_string();
        assert!(
            serialized.contains("\"share_ratio_limit\":0"),
            "a NaN ratio must not break JSON: {serialized}"
        );
        assert!(
            serialized.contains("\"seed_time_ratio_limit\":0"),
            "an infinite ratio must not break JSON: {serialized}"
        );
    }
}
