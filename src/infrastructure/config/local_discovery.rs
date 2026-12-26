use serde::{Deserialize, Serialize};

use crate::infrastructure::config::WriteJson;

// ============================================================
// Local Discovery
// ============================================================

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct LocalDiscoveryConfig {
    pub lsd_enabled: Option<bool>,
    pub upnp_enabled: Option<bool>,
    pub natpmp_enabled: Option<bool>,
}

impl WriteJson for LocalDiscoveryConfig {
    fn write_json(&self, map: &mut serde_json::Map<String, serde_json::Value>) {
        if let Some(val) = self.lsd_enabled {
            map.insert("enable_lsd".to_string(), serde_json::Value::Bool(val));
        }
        if let Some(val) = self.upnp_enabled {
            map.insert("enable_upnp".to_string(), serde_json::Value::Bool(val));
        }
        if let Some(val) = self.natpmp_enabled {
            map.insert("enable_natpmp".to_string(), serde_json::Value::Bool(val));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use serde_json::Value;

    #[test]
    fn write_json_maps_each_toggle_to_its_libtorrent_key() {
        let mut map = serde_json::Map::new();
        LocalDiscoveryConfig {
            lsd_enabled: Some(true),
            upnp_enabled: Some(false),
            natpmp_enabled: Some(true),
        }
        .write_json(&mut map);

        // Explicit `false` must still reach libtorrent: dropping it would let
        // the upstream default re-enable a discovery transport.
        assert_eq!(
            Value::Object(map),
            json!({
                "enable_lsd": true,
                "enable_upnp": false,
                "enable_natpmp": true,
            })
        );
    }

    #[test]
    fn write_json_omits_unset_toggles() {
        let mut map = serde_json::Map::new();
        LocalDiscoveryConfig::default().write_json(&mut map);
        assert!(
            map.is_empty(),
            "unset toggles must stay off the wire: {map:?}"
        );
    }
}
