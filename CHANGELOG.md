# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Idempotency-Key middleware for net/http on Redis: atomic Lua claim with lock expiry, stored-response replay with TTL, 422 for a changed request, 409 with Retry-After or bounded waiting for in-flight duplicates, and a configurable fail-open or fail-closed policy.
- Initial project structure from the factory utility template.
