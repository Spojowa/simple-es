# Changelog

## Unreleased

First version.

### Compatibility

Until 1.0, a minor version may change the Kotlin API; this file says how to adapt. These promises hold from the first
release on:

- **Stored events stay readable** by every later version.
- **Tables are upgraded automatically** from any earlier release. Changes keep instances of the previous release working, so
  that rolling deployments are possible.
- Names of metrics, properties and Actuator actions only change in a minor version, not in a patch.

The HTTP API behind the administration interface is internal and can change at any time.
