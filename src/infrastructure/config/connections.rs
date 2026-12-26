use serde::{Deserialize, Serialize};

use crate::infrastructure::config::WriteJson;
use crate::json_field_bool;
use crate::json_field_int;
use crate::json_field_str;

// ============================================================
// Connections
// ============================================================

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ConnectionsConfig {
    pub listen_interfaces: Option<String>,
    pub outgoing_interfaces: Option<String>,
    pub max_connections: Option<i64>,
    pub max_uploads: Option<i64>,
    pub listen_queue_size: Option<i64>,
    pub connection_speed: Option<i64>,
    pub smooth_connects: Option<bool>,
    pub allow_multiple_connections_per_ip: Option<bool>,
    pub max_peerlist_size: Option<i64>,
    pub max_paused_peerlist_size: Option<i64>,
    pub min_reconnect_time: Option<i64>,
    pub peer_connect_timeout: Option<i64>,
}

impl ConnectionsConfig {
    /// Validate the numeric fields that are semantically bounded:
    ///
    /// - `max_connections` / `max_uploads`: must be positive and fit the
    ///   libtorrent FFI boundary (`i32`), which truncates via
    ///   `static_cast<int>` in `libtorrent_wrapper.cpp`.
    /// - `max_uploads` is never applied by the wrapper (silently ignored for
    ///   libtorrent 2.0), but validating it keeps the TOML contract honest.
    /// - Remaining connections fields (`listen_queue_size`,
    ///   `connection_speed`, `max_peerlist_size`, `min_reconnect_time`,
    ///   `peer_connect_timeout`) are intentionally left to libtorrent
    ///   clamp/default semantics.
    pub(crate) fn validate(&self) -> Result<(), String> {
        check_positive_i32("max_connections", self.max_connections)?;
        check_positive_i32("max_uploads", self.max_uploads)?;
        Ok(())
    }
}

/// A connections count must be `1..=i32::MAX`: zero/negative is invalid and
/// anything above `i32::MAX` would be truncated at the FFI boundary.
fn check_positive_i32(name: &str, value: Option<i64>) -> Result<(), String> {
    match value {
        Some(v) if v < 1 => Err(format!("[connections] {} must be >= 1, got {}", name, v)),
        Some(v) if v > i32::MAX as i64 => Err(format!(
            "[connections] {} must be <= {}, got {}",
            name,
            i32::MAX,
            v
        )),
        _ => Ok(()),
    }
}

impl WriteJson for ConnectionsConfig {
    fn write_json(&self, map: &mut serde_json::Map<String, serde_json::Value>) {
        json_field_str!(map, self, listen_interfaces);
        json_field_str!(map, self, outgoing_interfaces);
        json_field_int!(map, self, max_connections);
        json_field_int!(map, self, max_uploads);
        json_field_int!(map, self, listen_queue_size);
        json_field_int!(map, self, connection_speed);
        json_field_bool!(map, self, smooth_connects);
        json_field_bool!(map, self, allow_multiple_connections_per_ip);
        json_field_int!(map, self, max_peerlist_size);
        json_field_int!(map, self, max_paused_peerlist_size);
        json_field_int!(map, self, min_reconnect_time);
        json_field_int!(map, self, peer_connect_timeout);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use serde_json::Value;

    #[test]
    fn validate_accepts_counts_within_the_ffi_range() {
        assert!(ConnectionsConfig::default().validate().is_ok());
        assert!(ConnectionsConfig {
            max_connections: Some(i64::from(i32::MAX)),
            max_uploads: Some(i64::from(i32::MAX)),
            ..ConnectionsConfig::default()
        }
        .validate()
        .is_ok());
    }

    #[test]
    fn validate_rejects_non_positive_counts() {
        let err = ConnectionsConfig {
            max_connections: Some(0),
            ..ConnectionsConfig::default()
        }
        .validate()
        .expect_err("max_connections = 0 must be rejected");
        assert_eq!(err, "[connections] max_connections must be >= 1, got 0");
    }

    #[test]
    fn validate_rejects_counts_above_i32_max() {
        let over = i64::from(i32::MAX) + 1;
        let err = ConnectionsConfig {
            max_connections: Some(over),
            ..ConnectionsConfig::default()
        }
        .validate()
        .expect_err("a count above the FFI int range must be rejected");
        assert_eq!(
            err,
            format!(
                "[connections] max_connections must be <= {}, got {}",
                i32::MAX,
                over
            )
        );

        let err = ConnectionsConfig {
            max_uploads: Some(over),
            ..ConnectionsConfig::default()
        }
        .validate()
        .expect_err("max_uploads above the FFI int range must be rejected");
        assert!(
            err.starts_with("[connections] max_uploads must be <= 2147483647"),
            "error must name the rejected key and bound: {err}"
        );
    }

    #[test]
    fn write_json_emits_configured_fields_and_omits_unset_or_empty_ones() {
        let mut map = serde_json::Map::new();
        ConnectionsConfig {
            listen_interfaces: Some("0.0.0.0:6881".to_string()),
            outgoing_interfaces: Some(String::new()),
            max_connections: Some(200),
            max_uploads: Some(20),
            listen_queue_size: Some(5),
            connection_speed: Some(10),
            smooth_connects: Some(false),
            allow_multiple_connections_per_ip: Some(false),
            max_peerlist_size: Some(1000),
            max_paused_peerlist_size: Some(100),
            min_reconnect_time: Some(60),
            peer_connect_timeout: Some(15),
        }
        .write_json(&mut map);

        assert_eq!(
            Value::Object(map),
            json!({
                "listen_interfaces": "0.0.0.0:6881",
                "max_connections": 200,
                "max_uploads": 20,
                "listen_queue_size": 5,
                "connection_speed": 10,
                "smooth_connects": false,
                "allow_multiple_connections_per_ip": false,
                "max_peerlist_size": 1000,
                "max_paused_peerlist_size": 100,
                "min_reconnect_time": 60,
                "peer_connect_timeout": 15,
            })
        );
    }

    #[test]
    fn write_json_keeps_default_connections_empty() {
        let mut map = serde_json::Map::new();
        ConnectionsConfig::default().write_json(&mut map);
        assert!(
            map.is_empty(),
            "unset fields must stay off the wire: {map:?}"
        );
    }
}
