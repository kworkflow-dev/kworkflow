# Changelog

## [0.22.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.21.0...v0.22.0) (2026-12-18)


### ⚠ BREAKING CHANGES

* The Go module is github.com/kworkflow-dev/kworkflow. The image is ghcr.io/kworkflow-dev/kworkflow and the chart is oci://ghcr.io/kworkflow-dev/charts/kworkflow. The chart's app.kubernetes.io/name label is kworkflow, so helm upgrade from the old chart fails on the Deployment selectors. The --temporal-namespace and --event-token-audience defaults are kworkflow. The chart sets them with temporal.namespace and server.eventTokenAudience. The authoring server accepts only the audience kworkflow-authoring. Alerts are named Kworkflow* instead of KagentWorkflows*.

### Features

* **chart:** set the Temporal namespace and the event token audience ([#43](https://github.com/kworkflow-dev/kworkflow/issues/43)) ([c95ed29](https://github.com/kworkflow-dev/kworkflow/commit/c95ed2952d77a618289d69ce7d2d3e81a9f972d0))


### Miscellaneous Chores

* rename the product to kworkflow ([#41](https://github.com/kworkflow-dev/kworkflow/issues/41)) ([45d0343](https://github.com/kworkflow-dev/kworkflow/commit/45d0343bc46e7e29e99eb5750810d2fe503951da))

## Changelog
