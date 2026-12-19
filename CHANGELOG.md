# Changelog

## [0.23.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.22.0...v0.23.0) (2026-12-19)


### Features

* **kagent:** support kagent 1.1 ([7a67130](https://github.com/kworkflow-dev/kworkflow/commit/7a67130db3afaa36b445ecd62b2adfc70c424117))
* **kagent:** support kagent 1.1 ([c697db1](https://github.com/kworkflow-dev/kworkflow/commit/c697db18d36207f1db765e96931b20157b69c21a))


### Bug Fixes

* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 4c0e0b0 ([#49](https://github.com/kworkflow-dev/kworkflow/issues/49)) ([cc29d6d](https://github.com/kworkflow-dev/kworkflow/commit/cc29d6d00672d8135a168033c077cd347ada6220))
* **deps:** update module cel.dev/cel-go to v0.33.5 ([#56](https://github.com/kworkflow-dev/kworkflow/issues/56)) ([1f14e70](https://github.com/kworkflow-dev/kworkflow/commit/1f14e7038fb4fce87417e9c03a93ee074193cd6c))
* **deps:** update module github.com/nats-io/nats-server/v2 to v2.15.4 ([#59](https://github.com/kworkflow-dev/kworkflow/issues/59)) ([279beed](https://github.com/kworkflow-dev/kworkflow/commit/279beed1d15b57e196be42039496bfc49fbfccf7))
* **deps:** update temporal ([#60](https://github.com/kworkflow-dev/kworkflow/issues/60)) ([38f5dc6](https://github.com/kworkflow-dev/kworkflow/commit/38f5dc60f5da638d87a3942a2459676b30b96f64))
* **engine:** retry the step when kagent keeps refusing an answer ([21b8298](https://github.com/kworkflow-dev/kworkflow/commit/21b8298136af2a248728fbac63991ac6cafe810a))
* **kagent:** read an unknown kagent reason as unknown unless the task is gone ([27688c2](https://github.com/kworkflow-dev/kworkflow/commit/27688c2f6196e9834cb5fb83b2bcc7c53929a67a))

## [0.22.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.21.0...v0.22.0) (2026-12-18)


### ⚠ BREAKING CHANGES

* The Go module is github.com/kworkflow-dev/kworkflow. The image is ghcr.io/kworkflow-dev/kworkflow and the chart is oci://ghcr.io/kworkflow-dev/charts/kworkflow. The chart's app.kubernetes.io/name label is kworkflow, so helm upgrade from the old chart fails on the Deployment selectors. The --temporal-namespace and --event-token-audience defaults are kworkflow. The chart sets them with temporal.namespace and server.eventTokenAudience. The authoring server accepts only the audience kworkflow-authoring. Alerts are named Kworkflow* instead of KagentWorkflows*.

### Features

* **chart:** set the Temporal namespace and the event token audience ([#43](https://github.com/kworkflow-dev/kworkflow/issues/43)) ([c95ed29](https://github.com/kworkflow-dev/kworkflow/commit/c95ed2952d77a618289d69ce7d2d3e81a9f972d0))


### Miscellaneous Chores

* rename the product to kworkflow ([#41](https://github.com/kworkflow-dev/kworkflow/issues/41)) ([45d0343](https://github.com/kworkflow-dev/kworkflow/commit/45d0343bc46e7e29e99eb5750810d2fe503951da))

## Changelog
