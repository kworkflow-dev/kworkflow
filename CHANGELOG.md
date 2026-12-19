# Changelog

## [0.24.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.23.0...v0.24.0) (2026-12-19)


### Features

* **api:** stages and transitions in a Workflow ([130ec08](https://github.com/kworkflow-dev/kworkflow/commit/130ec087ab42785649b422f7eb6067046b3defe4))
* **engine:** continue an agent's conversation across stage visits ([60837a5](https://github.com/kworkflow-dev/kworkflow/commit/60837a559e8029ab29d64f6ef5dad61afc1de48d))
* **engine:** continue an agent's conversation across stage visits ([8c09908](https://github.com/kworkflow-dev/kworkflow/commit/8c099080b5a42c36dc1c95b1448487df7ef433bc))
* **engine:** run workflow stages ([7b4cfef](https://github.com/kworkflow-dev/kworkflow/commit/7b4cfef4340b7a07c7c1ede6e791cf73eb492061))
* **engine:** run workflow stages ([a946a01](https://github.com/kworkflow-dev/kworkflow/commit/a946a0152427eb97735ac8ab7726ca500b2599dd)), refs [#66](https://github.com/kworkflow-dev/kworkflow/issues/66)


### Bug Fixes

* **compiler:** tighten the stage graph rules from review ([1c34345](https://github.com/kworkflow-dev/kworkflow/commit/1c343457d134b70ee79107e92ff1c8dad2c1ed96))
* **engine:** don't resend a busy continuation during cleanup ([6156470](https://github.com/kworkflow-dev/kworkflow/commit/6156470ec64e81d2fce6d4004aeac025ad2c1a2b))
* **engine:** give each visit of a stage wait its own subscriber name ([3c7b5fa](https://github.com/kworkflow-dev/kworkflow/commit/3c7b5fa4677970025dae8dc1462f5e34b11b8484))
* **engine:** keep a stage's session across skips and failures, and retry in a fresh one ([3a0dd4b](https://github.com/kworkflow-dev/kworkflow/commit/3a0dd4b13deda3396cf3e5fec7f7e8e5446fd667))
* **engine:** reset inner results each visit and key consumed events per wait ([893a66f](https://github.com/kworkflow-dev/kworkflow/commit/893a66f7d4a01d3ccdcd349aee539a76d99b337c))
* **examples:** map every CI conclusion and ignore runs that haven't finished ([855409e](https://github.com/kworkflow-dev/kworkflow/commit/855409eb567259d8859961d809384b02090f2c05))
* **examples:** wait on the named CI workflow, read an explicit verdict, and skip work at the loop cap ([7cdf02c](https://github.com/kworkflow-dev/kworkflow/commit/7cdf02c94fd7e2ff70ae1d84a500827a0247e42c))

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
