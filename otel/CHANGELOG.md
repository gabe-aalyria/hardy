# Changelog

All notable changes to `hardy-otel` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this crate adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- Traces are no longer exported to the default endpoint (`http://localhost:4317`): a build with the `instrument` feature exports spans only when `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set. Logs and metrics still fall back to the default endpoint. A deployment that relied on the default for traces sets one of the two variables.

### Fixed
- Spans are recorded for export only when `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set, and never from the transport crates (`h2`, `tonic`, `tower`, `hyper_util`, `reqwest`) or the exporters, which the log and console output already left out. The span layer had no filter, so it enabled and recorded h2's and tonic's per-frame trace spans on every gRPC connection whatever the log level, about a sixth of a busy BPA's CPU with no collector configured.

## [0.2.0]

### Changed
- Raised the minimum supported Rust version (MSRV) from 1.87 to 1.95 — the reason this release is a minor rather than a patch bump.

### Fixed
- Suppress OTEL flush/shutdown warning logs when no OTLP exporter endpoint is configured, eliminating spurious warnings in deployments that run without OpenTelemetry.

Releases before this version predate this changelog; see the git history for details.
