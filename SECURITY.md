# Security Policy

AevDB is an experimental database prototype and must not be used for sensitive or production data. The distributed cluster runtime is especially not production-hardened: its peer transport uses a shared HMAC key for message integrity but does not encrypt traffic, authenticate per-node identities, or rotate keys automatically. Do not expose cluster peer ports to untrusted networks.

## Reporting a vulnerability

Do not publish credentials, exploit details, or sensitive user data in a public issue.

Use GitHub's private vulnerability reporting feature for this repository when it is enabled. If private reporting is unavailable, contact the repository maintainer through a private GitHub communication channel and provide a concise description and reproduction context.

## Current security limitations

- The embedded database currently has no encryption-at-rest feature.
- The WAL checksum detects accidental corruption; it does not authenticate records.
- A lock file prevents ordinary concurrent opens but can remain stale after a process crash.
- There is no network server or authentication layer in the initial embedded release.
- Input limits and parser hardening require further review before production use.

Security claims must be updated only after implementation and verification.
