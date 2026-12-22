# Changelog

## [0.26.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.25.0...v0.26.0) (2026-12-21)


### Features

* **api:** let allowedStarters name agents, and record an agent initiator ([2c16dac](https://github.com/kworkflow-dev/kworkflow/commit/2c16dac466d2a7e93012b07945ebfce4d48ef753))
* **authoring:** add the startRun and sendToRun tools ([414bc14](https://github.com/kworkflow-dev/kworkflow/commit/414bc14f8a378632420373f45b90aa398e007dda))
* **authoring:** let an agent start and message runs through MCP ([8de726e](https://github.com/kworkflow-dev/kworkflow/commit/8de726e36c7f64c3dca6be228b40d2625a3925fc))
* **chart:** add quickstart.enabled for a one-command trial install ([72361e0](https://github.com/kworkflow-dev/kworkflow/commit/72361e04103da0ea401df390ef95d40639fbba44))
* **chart:** add quickstart.enabled for a one-command trial install ([087034e](https://github.com/kworkflow-dev/kworkflow/commit/087034ea27ab17d5ef20b5dd66e85adf1ae8fefa))
* **inbox:** accept ServiceAccount tokens and let a bridge answer as a person ([d6db9ac](https://github.com/kworkflow-dev/kworkflow/commit/d6db9ac1ee1bbc2d490b47da0c8f04b39d7cf051))
* **inbox:** accept ServiceAccount tokens and let a bridge answer as a person ([268c8d9](https://github.com/kworkflow-dev/kworkflow/commit/268c8d9c3c08bc80e783b74ab5551e1c76b42699))
* **inbox:** start a run by API, as a verified person ([84bece4](https://github.com/kworkflow-dev/kworkflow/commit/84bece4daec551b8f2a1538663ef46772a31522e))
* **inbox:** start a run by API, as a verified person ([9250465](https://github.com/kworkflow-dev/kworkflow/commit/9250465ec82f3ad6da2c8429993c29639ce7d356))


### Bug Fixes

* **authoring:** keep the ownership refusal for an agent that holds one object of a watch ([5a3bc8a](https://github.com/kworkflow-dev/kworkflow/commit/5a3bc8a8887550bf2180e98ecee229aa666dce22))
* **authoring:** match main on escaped namespaces, renew agent IDs, true refusal ([ca85bac](https://github.com/kworkflow-dev/kworkflow/commit/ca85bac5deef77b7dc16c91b4df292686607a1ca))
* **authoring:** one refusal for a missing name and another author's ([c28fd28](https://github.com/kworkflow-dev/kworkflow/commit/c28fd28e150a09f382b806b2b19ce4f4db44de86))
* **authoring:** one refusal for a missing name and another author's ([1d90505](https://github.com/kworkflow-dev/kworkflow/commit/1d9050511be2715267363b29fa66382d350735a8))
* **authoring:** tell an agent nothing about a run or Workflow outside its scope ([93f1159](https://github.com/kworkflow-dev/kworkflow/commit/93f1159c680baab2525af980087944567d5195f4))
* **authoring:** word the run tools' refusal so it is true in every case ([e63a73e](https://github.com/kworkflow-dev/kworkflow/commit/e63a73e44aa562ad38b73cbbdf19e4c49a6ba8ee))
* **chart:** check stages in the authoring admission policy ([4270b42](https://github.com/kworkflow-dev/kworkflow/commit/4270b42270703b618c83467da9c0d4d712631d79))
* **chart:** check stages in the authoring admission policy ([efe149e](https://github.com/kworkflow-dev/kworkflow/commit/efe149e8178fc98a74450e83144c372e7cbe7723))
* **chart:** keep the quickstart working across key changes and Temporal restarts ([df982d3](https://github.com/kworkflow-dev/kworkflow/commit/df982d3c8b8a40f3008971d21025d2cfdcd27066))
* **inbox:** check impersonation against kworkflow's own resource, so the grant can't be used on the cluster ([579bedf](https://github.com/kworkflow-dev/kworkflow/commit/579bedf1d0a03f0765c5ba5c8920f6ae1f95a310))
* **inbox:** check impersonation in a group no CRD shares, and refuse system names ([71ae204](https://github.com/kworkflow-dev/kworkflow/commit/71ae20450642f3e0ec2704d15dc2a31a9a6d0c25))
* **inbox:** refuse unlisted Workflows first and decode the start body strictly ([7874774](https://github.com/kworkflow-dev/kworkflow/commit/7874774536e6f1028650d7c1b3b8d5025d667e16))

## [0.25.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.24.0...v0.25.0) (2026-12-20)


### Features

* **inbox:** a run's status and current stage ([4aeeef4](https://github.com/kworkflow-dev/kworkflow/commit/4aeeef4eed612228930a536dc4ae09ddbdc8d719))
* **inbox:** a run's status and current stage ([6d82bac](https://github.com/kworkflow-dev/kworkflow/commit/6d82bacbd7ad3663354a7b88ddb9850e13e422af))
* **inbox:** send a message to a run, delivered at the agent's next visit ([eaf6295](https://github.com/kworkflow-dev/kworkflow/commit/eaf62957c5d49dbce65c1a024d5837499b892916))
* **inbox:** send a message to a run, delivered at the agent's next visit ([621c4f0](https://github.com/kworkflow-dev/kworkflow/commit/621c4f0507dcac23a92e669e5c6ad93d55b00b45))


### Bug Fixes

* **engine:** check sizes where values are made, so no oversized value hangs a run ([36eebb9](https://github.com/kworkflow-dev/kworkflow/commit/36eebb9a0eae52f35fe54d38291061c479eb209c))
* **engine:** fail a step or run whose output is too large, instead of hanging ([ba56256](https://github.com/kworkflow-dev/kworkflow/commit/ba56256d58560854c5473e059c28881126a90bed))
* **engine:** fail a step or run whose output is too large, instead of hanging ([c5aaab5](https://github.com/kworkflow-dev/kworkflow/commit/c5aaab5870ea6c23f63ab39c4d36a81abf00a437)), refs [#77](https://github.com/kworkflow-dev/kworkflow/issues/77)
* **inbox:** bound a run's task listing by the same 10 seconds ([37083c2](https://github.com/kworkflow-dev/kworkflow/commit/37083c21e65a84bf30592c1425d156e9ae5b936b))
* **inbox:** refuse a response whose encoded size could wedge its task ([e7f4b5b](https://github.com/kworkflow-dev/kworkflow/commit/e7f4b5b4652fa6a6f3c6bb29250101acf36c57ff))
* **inbox:** show a run only what the caller could already see ([d223f3c](https://github.com/kworkflow-dev/kworkflow/commit/d223f3cefeb7af2e87f057441920e332ee0fe69b))
* **inbox:** trust only a verified starter and cap what messages cost a run ([4574d6c](https://github.com/kworkflow-dev/kworkflow/commit/4574d6c576e75bb914f1545d1f7a9c4b14ec5bd4))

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
