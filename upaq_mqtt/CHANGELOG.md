# Changelog

## 1.2.0-beta.1

- Beta combining multi-sensor support, optional `PUBLISH_INTERVAL`, and Home Assistant add-on packaging.
- Add-on configuration exposes `publish_interval`; `0` preserves publish-on-every-change behavior.

## 1.1.0

- Initial Home Assistant add-on release, matching bridge v1.1.0
  (multiple-sensor support).
- MQTT broker auto-detection via Home Assistant service discovery (Mosquitto
  add-on), with manual override options for external brokers.
