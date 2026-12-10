# Roadmap

This document outlines the high-level capability direction for Hello World Starter Kit (HWSK) `infra/service-controller`.

> **Note on Priorities and Scheduling:** The Hello World Starter Kit is developed in support of U.S. Government reference architecture objectives. Engineering priorities, scope, and sequencing are adjusted continuously based on Government direction and adopter feedback. The themes below reflect general architectural direction rather than committed release dates or fixed feature schedules.

## Staying Updated Across Releases

To track concrete changes to `infra/service-controller` as they are released:

- **Changelog:** Review [`CHANGELOG.md`](CHANGELOG.md) for version-by-version additions, changes, and fixes.
- **Releases:** Check the [`infra/service-controller` Releases](https://gitlab.com/open-arsenal/ams-gra/hello-world-sk/infra/service-controller/-/releases) page for tagged release notes and downloadable runtime and developer kit bundles.
- **Issues & Feedback:** Browse or open issues on the [`infra/service-controller` Issue Tracker](https://gitlab.com/open-arsenal/ams-gra/hello-world-sk/infra/service-controller/-/issues) to follow active work or propose controller enhancements.

---

## Near-Term

- **Outbound OWP Health & Lifecycle Publication:** Publishing aggregated controller and per-service lifecycle and health status over the Open Mission Systems (OMS) WebSocket Protocol (OWP) interface using Universal Command and Control Interface (UCI) `SubsystemStatus` messages.
- **Runtime Fault Detection & Health Rollup:** Expanding adapter-level fault classification, probe staleness handling, and dependency-degraded status rollups within the controller health engine.
- **Lifecycle Reconciliation & Adapter Hardening:** Refining startup and shutdown supervision, process and container handle recovery, and resource enforcement across supported runtime adapters.

## Far-Term

- **Inbound UCI Lifecycle & State Command Handling:** Accepting authorized UCI subsystem state commands over OMS/OWP to trigger coordinated controller and service state transitions.
- **Built-In Test (BIT) Orchestration & Reporting:** Coordinating on-demand and periodic Built-In Test (BIT) execution across managed services and reporting aggregated UCI `SubsystemBIT_Status` results.
- **Extended Runtime Supervision & Diagnostics:** Evaluating additional restart and recovery policies, finer-grained health probe mechanisms, and diagnostic telemetry export for managed workloads.
