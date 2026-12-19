# Changelog

## 1.2.0

- Combines multi-sensor support, optional `PUBLISH_INTERVAL`, and Home Assistant add-on packaging.
- Add-on configuration exposes `publish_interval`; `0` preserves publish-on-every-change behavior.
- Thanks to [Lammerink](https://github.com/Lammerink) for the add-on packaging (#5) and [szeremeta1](https://github.com/szeremeta1) for the publish interval (#7).

## 1.1.0

- Initial Home Assistant add-on release, matching bridge v1.1.0
  (multiple-sensor support).
- MQTT broker auto-detection via Home Assistant service discovery (Mosquitto
  add-on), with manual override options for external brokers.
