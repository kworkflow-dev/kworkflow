# Changelog

## [0.21.0](https://github.com/jayaras/kagent-workflows/compare/v0.20.1...v0.21.0) (2026-12-16)


### ⚠ BREAKING CHANGES

* **api:** the API group is now kworkflow.dev. Install the new CRDs, reapply every Workflow, WorkflowTrigger and EventSource under apiVersion kworkflow.dev/v1alpha1, and rename each kworkflows.dev/ label and annotation, such as kworkflows.dev/event-sources on a Secret, to kworkflow.dev/. Deleting the old CRDs deletes the objects under them.

### Bug Fixes

* **gateway:** dead-letter an event past the accept deadline at maxDeliver ([#446](https://github.com/jayaras/kagent-workflows/issues/446)) ([ff4cf38](https://github.com/jayaras/kagent-workflows/commit/ff4cf38acdf08f4c26385cdf9a514893fe6fb681))


### Code Refactoring

* **api:** move the API group to kworkflow.dev ([#448](https://github.com/jayaras/kagent-workflows/issues/448)) ([e760da8](https://github.com/jayaras/kagent-workflows/commit/e760da878783e13d6d73d0498c87bb014289d68b))

## [0.20.1](https://github.com/jayaras/kagent-workflows/compare/v0.20.0...v0.20.1) (2026-12-15)


### Bug Fixes

* **authoring:** create a free name, and send the read UID with every update and delete ([cfddd4a](https://github.com/jayaras/kagent-workflows/commit/cfddd4a19329b5314a475262da7ef6d5fbe07b79))
* **authoring:** hand over and check the read UID before the dry run ([df2f78d](https://github.com/jayaras/kagent-workflows/commit/df2f78de69e1f98701e8a4c01aa6a83d90bee740))
* **authoring:** keep an object its author's when another agent writes the name between the check and the write ([42868cd](https://github.com/jayaras/kagent-workflows/commit/42868cdaca55922492b667134432df249a9ca92e))
* **authoring:** keep an object its author's when another agent writes the name between the check and the write ([5583806](https://github.com/jayaras/kagent-workflows/commit/5583806a3dca3c976c2bfcba71b0244b43c142c1)), refs [#393](https://github.com/jayaras/kagent-workflows/issues/393)
* **authoring:** retry the field hand-over when another write lands first ([a5fdfa9](https://github.com/jayaras/kagent-workflows/commit/a5fdfa93acca133a944a5e215288e19d79bd06f2))
* **gateway:** check for a kept answer again before a merged review spends the budget ([633792a](https://github.com/jayaras/kagent-workflows/commit/633792ae867a452f63da2d1937bd8d225942df20))
* **gateway:** check the Secret cache again inside the merged read ([3baf11c](https://github.com/jayaras/kagent-workflows/commit/3baf11c3d3baff45082490778b5f914a6e812609))
* **gateway:** count a shutdown as an outage, and say when MaxAge cuts the hour short ([23f426e](https://github.com/jayaras/kagent-workflows/commit/23f426e365e8f2ce6ba5de1dab00d66ca5b1e483))
* **gateway:** dead-letter at maxDeliver when the stream info can't be read ([6ff9cb7](https://github.com/jayaras/kagent-workflows/commit/6ff9cb76f0b09dcd51813e0d30cef1b38a51586d))
* **gateway:** keep a missing or unshared Secret's answer, and raise the review budget ([c3b09e4](https://github.com/jayaras/kagent-workflows/commit/c3b09e4fd98958f14bafd087cd3cecbb6e85f349))
* **gateway:** keep outage events through shutdown, API server errors and a short MaxAge ([30a37c1](https://github.com/jayaras/kagent-workflows/commit/30a37c1f2777e6514aa73c9ec672b18531b3d85b))
* **gateway:** keep stream events through a Temporal outage instead of dead-lettering them ([8f08621](https://github.com/jayaras/kagent-workflows/commit/8f086212fb3b049eebdd786b2be5aa9fbe705c47))
* **gateway:** keep stream events through a Temporal outage instead of dead-lettering them ([a3aac17](https://github.com/jayaras/kagent-workflows/commit/a3aac17f8a4fc1e2810c18f1e95ea8b7dc0061d6)), refs [#392](https://github.com/jayaras/kagent-workflows/issues/392)
* **gateway:** merge concurrent Secret reads and reviews, and keep read errors for 1 second ([9e65440](https://github.com/jayaras/kagent-workflows/commit/9e6544051219a42b782319630eb29c478b3435ba))
* **gateway:** put reviews for new tokens behind one budget ([eb34848](https://github.com/jayaras/kagent-workflows/commit/eb34848cf80cbd509e7b3dd072781ccc0797b259))
* **gateway:** retry only outages for an hour, timed from the retries, not the record ([54c3b69](https://github.com/jayaras/kagent-workflows/commit/54c3b69cf678b7cecbe0b33ab51d5686abfd5017))
* **gateway:** stop refused senders from spending API calls ([0599a36](https://github.com/jayaras/kagent-workflows/commit/0599a36119ecefe841b5bbb12de6c6f9871a18d6))
* **gateway:** stop refused senders from spending API calls ([ee3841b](https://github.com/jayaras/kagent-workflows/commit/ee3841b66b239e90e30a36cb0d5df06138672dde)), refs [#391](https://github.com/jayaras/kagent-workflows/issues/391)
* **inbox:** bound GET /v1/runs to running runs and the last day's finished runs ([888b711](https://github.com/jayaras/kagent-workflows/commit/888b71113f896086f0dee05889d90c079105759b))
* **inbox:** list running runs and recently finished runs, and keep the runs query small ([360f9e3](https://github.com/jayaras/kagent-workflows/commit/360f9e366f3ff5d5746ee5ecd0b0ae49116e98a3))
* **inbox:** query runs per group of 50 namespaces, and say when the list is cut off ([404e512](https://github.com/jayaras/kagent-workflows/commit/404e51291239f119eabf54f84de664851f87f492))
* **inbox:** read one page of the last day's runs for GET /v1/runs ([c4fc045](https://github.com/jayaras/kagent-workflows/commit/c4fc045eb7b8801950ce3c01065e993c92bc06b7))

## [0.20.0](https://github.com/jayaras/kagent-workflows/compare/v0.19.0...v0.20.0) (2026-12-14)


### ⚠ BREAKING CHANGES

* **authoring:** an approval open at the upgrade is not carried over. The trigger stays suspended and the agent applies it again. Outside the chart, start the worker with --namespace set to the authoring namespace. The chart refuses authoring.enabled without worker.enabled. See "Approvals on the worker" in docs/operations.md.

### Features

* **chart:** a Temporal client certificate per process ([876de14](https://github.com/jayaras/kagent-workflows/commit/876de14e2d02240082086a26cc6c649745badeed))
* **chart:** a Temporal client certificate per process ([72d4404](https://github.com/jayaras/kagent-workflows/commit/72d4404188a4fc2d7f2cdfde97b10168dd779954))
* **chart:** an Envoy proxy that lets only the worker poll Temporal ([a06b467](https://github.com/jayaras/kagent-workflows/commit/a06b4670bd406b4fa8f4cf713118410f5ac9c80b))
* **chart:** an Envoy proxy that lets only the worker poll Temporal ([74700d8](https://github.com/jayaras/kagent-workflows/commit/74700d816ef4ce2f1c62ce3429e31b3aad943061)), closes [#295](https://github.com/jayaras/kagent-workflows/issues/295)
* **examples:** research a question on the web with Playwright MCP ([5dbfd59](https://github.com/jayaras/kagent-workflows/commit/5dbfd592a4c47bd9d7f59c05120e896f1c858edb))
* **examples:** research a question on the web with Playwright MCP ([f6a0c73](https://github.com/jayaras/kagent-workflows/commit/f6a0c73b3e866925f105c1caa572c19eb2ff7e82))


### Bug Fixes

* **authoring:** bound storage reads in the upgrade close and report the newest approval outcome ([f94ede4](https://github.com/jayaras/kagent-workflows/commit/f94ede4dea1aec8593e7ae9b06e7977bec55ac92))
* **authoring:** close approvals on taken-over triggers and report failed ones ([a051cb7](https://github.com/jayaras/kagent-workflows/commit/a051cb7a8b5d257f7ca3f4b66f52b1456affab69))
* **authoring:** close retired approvals safely and fail refused ones at once ([52d27d5](https://github.com/jayaras/kagent-workflows/commit/52d27d5b36e8d9df3482ad144e5a2768b21b9e58))
* **authoring:** close retired approvals until none remain, and require the policy ([83c4c10](https://github.com/jayaras/kagent-workflows/commit/83c4c10323316cde132dc9338868f69ead7b4834))
* **authoring:** only terminate retired approvals, and date a decision by when it was made ([dedb6ec](https://github.com/jayaras/kagent-workflows/commit/dedb6ece2cecdda5ad69974ffaf04d1d263c8618))
* **authoring:** read stored approval requests and report the newest outcome ([4688f7c](https://github.com/jayaras/kagent-workflows/commit/4688f7c0f0443487c580ed33c258cd3627859f1d))
* **authoring:** run approvals on the worker ([7c45144](https://github.com/jayaras/kagent-workflows/commit/7c451449e675827c5b57d6df4da24646545d0396))
* **chart:** gate per-process certificates on clientSecrets and move trustDomain ([2c0b799](https://github.com/jayaras/kagent-workflows/commit/2c0b7994b07c9a1e960ce50d5110d606cb34d6c8))
* **chart:** make the Temporal proxy an allow list, and document it ([b6859e6](https://github.com/jayaras/kagent-workflows/commit/b6859e662a6767cd0ae951826593619c05d2a632))
* **ci:** give the dev server WAL and no fsync on its database file ([517c09b](https://github.com/jayaras/kagent-workflows/commit/517c09ba17a2482f316023771b8c7834f82afa71))
* **ci:** give the dev server WAL and no fsync on its database file ([0bb70d5](https://github.com/jayaras/kagent-workflows/commit/0bb70d503336f7a4db3731433ba6566418df3c25))
* **ci:** run govulncheck before the tests and build with Go 1.27.5 ([5750485](https://github.com/jayaras/kagent-workflows/commit/5750485e08911208ade0799da1d58632d906d8a5))
* **ci:** run govulncheck before the tests and build with Go 1.27.5 ([cc12d4a](https://github.com/jayaras/kagent-workflows/commit/cc12d4a134dbe78f62be0b3eedb8643089dcfafb))
* **examples:** keep the web research browser off loopback ([4c54e1b](https://github.com/jayaras/kagent-workflows/commit/4c54e1b6e4877b0404aeacad270e5b5015c52c67))
* **examples:** match web research URLs as ASCII only ([89fab98](https://github.com/jayaras/kagent-workflows/commit/89fab98d51d2dbb0d6c78a12fb6c196f6667391d))
* **examples:** put agentgateway in front of the web research browser ([7086c9e](https://github.com/jayaras/kagent-workflows/commit/7086c9e282886c0ff0d74bd261c7c8f7e5329827))
* **gateway:** answer /readyz from recorded state and name the API server's error ([b3b3289](https://github.com/jayaras/kagent-workflows/commit/b3b328920a1a7e2820eaca475250382428b5c3b5))
* **gateway:** bound discovery so the trigger load stops, and refuse tenancy without namespaces ([a4c3b16](https://github.com/jayaras/kagent-workflows/commit/a4c3b16e3b351935e59278b3be41c6a553e53cdd))
* **gateway:** load the trigger cache at start and report not ready until it has ([7909848](https://github.com/jayaras/kagent-workflows/commit/7909848591ea33fc0b86a01cb4c5fd5ae79bc84d))
* **gateway:** load the trigger cache at start and report not ready until it has ([f0822fc](https://github.com/jayaras/kagent-workflows/commit/f0822fc4b38d0da40f5fa1e45f02b633794ff739)), closes [#381](https://github.com/jayaras/kagent-workflows/issues/381)

## [0.19.0](https://github.com/jayaras/kagent-workflows/compare/v0.18.0...v0.19.0) (2026-12-09)


### Features

* **chart:** add a Grafana dashboard for the event gateway ([e6a87f0](https://github.com/jayaras/kagent-workflows/commit/e6a87f05626eb76a890834c319d608a2d80125ee))


### Bug Fixes

* **engine:** keep a lane's memory of an event while its retry waits behind a fired timer ([7ce9f9e](https://github.com/jayaras/kagent-workflows/commit/7ce9f9e8277e8073d09a82221f2fec77ab025643))
* **engine:** keep a lane's memory of an event while its retry waits behind a fired timer ([5332804](https://github.com/jayaras/kagent-workflows/commit/53328044294f51cfa83401897379534a8f72ffbc)), closes [#364](https://github.com/jayaras/kagent-workflows/issues/364)


### Performance Improvements

* **engine:** start an event's runs from one copy of the event and each Workflow ([7eae961](https://github.com/jayaras/kagent-workflows/commit/7eae961a2518c29b4c61217ed6bbca7da732776f))

## [0.18.0](https://github.com/jayaras/kagent-workflows/compare/v0.17.0...v0.18.0) (2026-12-09)


### Features

* **examples:** let the pr-review agent read whole files ([abcf3e8](https://github.com/jayaras/kagent-workflows/commit/abcf3e8c0a91e2ba7d125b9b7ae136b2808525d8))
* **examples:** let the pr-review agent read whole files ([ffa36c1](https://github.com/jayaras/kagent-workflows/commit/ffa36c199456c0bca13715def2a07e9fb7c30b29))
* **examples:** publish the agentevals scorer image ([713db02](https://github.com/jayaras/kagent-workflows/commit/713db0292831461e7e6092e782d02e5c5a5d8493))
* **examples:** publish the agentevals scorer image ([bf5d04e](https://github.com/jayaras/kagent-workflows/commit/bf5d04ee08b070253bfc2157df0dd8361ecabd56))


### Bug Fixes

* **authoring:** restore two tested promises and name their tests ([b39ac73](https://github.com/jayaras/kagent-workflows/commit/b39ac73bf5b914e2e49c67244cf4c086736936d2))
* **chart:** cite the test that proves the authoring policy matches unlabelled writes ([3173048](https://github.com/jayaras/kagent-workflows/commit/31730482c10389c159d6ee44f6676a51b4a51d50))
* **ci:** ask ghcr for the scorer's release tag instead of listing versions ([3fd3bbd](https://github.com/jayaras/kagent-workflows/commit/3fd3bbd2f19634badc1402d5e4f2fc67608c6b32))
* **ci:** count adding or dropping a version's v as an edit, not a bump ([9494f86](https://github.com/jayaras/kagent-workflows/commit/9494f86dfdb181d76bbdb95dceb6bd67b84d58a0))
* **ci:** count an approval against the diff key current when it was submitted ([f51ab2d](https://github.com/jayaras/kagent-workflows/commit/f51ab2df57351d68bbea7c151ca7143166c65b7f))
* **ci:** count an approval only if its commit's diff key never changed by then ([ba5286f](https://github.com/jayaras/kagent-workflows/commit/ba5286fbe96e39f0783e87bc7be67e86b96b11ac))
* **ci:** count an approval only when its commit's diff key matches the PR's ([260a5f6](https://github.com/jayaras/kagent-workflows/commit/260a5f6594197463ac2a145a5e1f08f85495588a))
* **ci:** harden would-merge against stale runs, deleted accounts and forged statuses ([f82d014](https://github.com/jayaras/kagent-workflows/commit/f82d014f49a7921b3c2d32772258cf85ec5962b1))
* **ci:** keep a review or label edit from cancelling a push's refire ([fb7b2d6](https://github.com/jayaras/kagent-workflows/commit/fb7b2d65fd204b608cd2da49728d2ec8cffe14a8))
* **ci:** keep renames and look-alike version changes from lowering a PR's class ([3e9f783](https://github.com/jayaras/kagent-workflows/commit/3e9f7831e50ccefb04d6b8ee556b5aaf4bbf11e1))
* **ci:** keep the first diff key recorded on a commit ([f06afab](https://github.com/jayaras/kagent-workflows/commit/f06afab3730933d5ccb2ec14b9e13f6307407c5c))
* **ci:** look the scorer tag up in the package's versions before scanning it ([249720a](https://github.com/jayaras/kagent-workflows/commit/249720a89a7f208232f705ab408ee720ce9e81aa))
* **ci:** make the diff key see moved changes, binary files and huge PRs ([a1101ba](https://github.com/jayaras/kagent-workflows/commit/a1101bab3c5b2e0278d6e3700d521ba9c4eb3752))
* **ci:** record the diff key only in runs that may re-add the depth label ([29f6874](https://github.com/jayaras/kagent-workflows/commit/29f6874da9872fbaea301d95a14cb946d9e5bd4c))
* **ci:** record the diff key only on a PR that isn't a draft ([e2e622d](https://github.com/jayaras/kagent-workflows/commit/e2e622de04f2692248a03b6ddd921b8b90151955))
* **ci:** refire on Renovate's new versions and keep risk floor runs from overlapping ([60c9397](https://github.com/jayaras/kagent-workflows/commit/60c9397c5cd68d683051173de86ecef6969df16b))
* **ci:** refire only when a push changes the diff, and keep risk floor runs from overlapping ([449742a](https://github.com/jayaras/kagent-workflows/commit/449742ade1fcd8bc2b1fb2ecf6f58eb97e098820))
* **ci:** refire only when a push changes the diff, judged by the diff itself ([08b2e72](https://github.com/jayaras/kagent-workflows/commit/08b2e725bacb844526492225a5225aa38844e88a))
* **ci:** still re-add the depth label when a rebase lands during an open or ready run ([a3886ce](https://github.com/jayaras/kagent-workflows/commit/a3886ce60e80b61e9abadb1dbde4619a391b805d))
* **ci:** time pushes from the classifier's status, not the commit date ([f547be8](https://github.com/jayaras/kagent-workflows/commit/f547be8dcb7a1cb655889dc4429fbfc1bb44000a))
* **controller:** name the tests that prove the schedule comments ([a82b707](https://github.com/jayaras/kagent-workflows/commit/a82b70745a61309562e99520c881dc656b230132))
* **core:** cite tests that fail when the promise breaks ([6c06ef9](https://github.com/jayaras/kagent-workflows/commit/6c06ef9c35190a9ebefc11abe9ef4089a3710a14))
* **engine:** audit a person's decision when the run is cancelled before the audit finishes ([591a9f7](https://github.com/jayaras/kagent-workflows/commit/591a9f738238eea5573dc139242e7121bf439a5c))
* **engine:** audit a person's decision when the run is cancelled before the audit finishes ([9bb3169](https://github.com/jayaras/kagent-workflows/commit/9bb3169ac351c1df11e9ad9ddb9070806288ddd8)), closes [#365](https://github.com/jayaras/kagent-workflows/issues/365)
* **engine:** gate the blank-message check and fail a blank message with data ([e4c6998](https://github.com/jayaras/kagent-workflows/commit/e4c6998495968429c7ce8c759ae641f71992a16b)), closes [#358](https://github.com/jayaras/kagent-workflows/issues/358)
* **expr:** bound the compiled-expression cache by an estimate of its heap ([0d50148](https://github.com/jayaras/kagent-workflows/commit/0d50148ade05f7d81244fc47138a879ece2322fb))
* **expr:** copy a cache key cut from a template ([31142a9](https://github.com/jayaras/kagent-workflows/commit/31142a9988ad7ff20195e4268def35989d24816b))
* **expr:** count the source copy a cached expression keeps ([4c78be4](https://github.com/jayaras/kagent-workflows/commit/4c78be4aa82b398060772b45af2299dafb819ed1))
* **expr:** start no evaluation after its deadline ([e7980b6](https://github.com/jayaras/kagent-workflows/commit/e7980b66f7240d1d43c2cea75915ba9d235e75fc))
* **gateway:** charge an overrun and answer 503 when the request ends ([d0710b6](https://github.com/jayaras/kagent-workflows/commit/d0710b656f8b940ebeeb577cedb557fe94cff690))
* **gateway:** charge only expression time to a trigger's share ([0784dd4](https://github.com/jayaras/kagent-workflows/commit/0784dd4594299df46240ec5ffc204e451eeffd14))
* **gateway:** charge only expression time to a trigger's share ([2a423e3](https://github.com/jayaras/kagent-workflows/commit/2a423e30e40c4eef1d2ad13fd72d2b06b8158af5))
* **gateway:** give suspended pinned triggers no share of an event's time ([f12df10](https://github.com/jayaras/kagent-workflows/commit/f12df10dd0ffa31bf907e14c1aaa0d8523fb4c42))
* **gateway:** list pinned triggers once per event and run only the pinned Workflow ([fd99570](https://github.com/jayaras/kagent-workflows/commit/fd99570dd4ad236e036b4765b8913d36f0fed0ba))
* **gateway:** stop matching once the request's time is gone ([4b5730f](https://github.com/jayaras/kagent-workflows/commit/4b5730f8272a1f830f8cc636a43e23d3b8599bc2))
* **kagent:** keep two parts for kagent Harness agents and refuse a blank opening ([7c9efca](https://github.com/jayaras/kagent-workflows/commit/7c9efcad7de3f93cbc188948ad3ec6befd2a483f))
* **kagent:** refuse an opening with a blank message ([8071ac5](https://github.com/jayaras/kagent-workflows/commit/8071ac57d0628df8e143188d52f0dbd51fcce27c))
* **kagent:** send an agent step's data in the message's one text part ([8172e57](https://github.com/jayaras/kagent-workflows/commit/8172e5706aae002e9c3a9e57ff7202bf2ea74a7c)), closes [#358](https://github.com/jayaras/kagent-workflows/issues/358)
* **kagent:** send an opening the agent's Harness accepts ([e3ca596](https://github.com/jayaras/kagent-workflows/commit/e3ca596b74182839e088f3f7b4eb8b0bd9f8e843))


### Performance Improvements

* **expr:** compile each expression text once ([8768364](https://github.com/jayaras/kagent-workflows/commit/876836489ed68d44183d03c2a6c9845d26887eae))
* **gateway:** cache compiled CEL and read triggers from an informer ([3706780](https://github.com/jayaras/kagent-workflows/commit/3706780c85b235d22acbc2bf62276e98779a2126))
* **gateway:** read triggers and Workflows from an informer cache ([2be518a](https://github.com/jayaras/kagent-workflows/commit/2be518aa5c649f5eb08d44412c122433c3e352be))
* **gateway:** start the trigger informers at the first read ([b58b3e7](https://github.com/jayaras/kagent-workflows/commit/b58b3e7bd5fe0defa0f993a27dbf49055519432a))

## [0.17.0](https://github.com/jayaras/kagent-workflows/compare/v0.16.0...v0.17.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* **engine:** the server needs --response-signing-key (RESPONSE_SIGNING_KEY_FILE) and the worker needs --response-keys-dir (RESPONSE_KEYS_DIR). The chart needs the Secret named by responseSigning.secret (default response-signing) with key.pem, and responseSigning.publicKeys. See "Response signing" in docs/operations.md.

### Features

* **examples:** gate agentevals regression runs on the scorer's verdict event ([6ee8f23](https://github.com/jayaras/kagent-workflows/commit/6ee8f2389461144ff8fa0228816692f3287814a8))
* **examples:** scheduled agent regression evals with agentevals ([99f4385](https://github.com/jayaras/kagent-workflows/commit/99f43855d6016ac28064fd9a90091a7b16103803))
* **examples:** scheduled agent regression evals with agentevals ([fe1e8a0](https://github.com/jayaras/kagent-workflows/commit/fe1e8a0614d626a7a885e9563b433b55f300d3bf)), closes [#298](https://github.com/jayaras/kagent-workflows/issues/298)
* **skills:** add review-rules, a diff checklist from pstack's unslop and deslop ([404dfac](https://github.com/jayaras/kagent-workflows/commit/404dfaca99e2ecd51e83705d68330cebfce5f871))
* **skills:** add review-rules, a diff checklist from pstack's unslop and deslop ([1a0bae7](https://github.com/jayaras/kagent-workflows/commit/1a0bae73d260d15727d4fe266a41e9cb25e8a6cc))
* **worker:** give each agent message its own trace, linked to the run's ([c1ec103](https://github.com/jayaras/kagent-workflows/commit/c1ec103f8fae6c081e7288931ef189f1e52fae30))
* **worker:** give each agent message its own trace, linked to the run's ([e15416d](https://github.com/jayaras/kagent-workflows/commit/e15416dfbdead7d6efb0539565c26decbf9acee8)), closes [#297](https://github.com/jayaras/kagent-workflows/issues/297)


### Bug Fixes

* **chart:** start the datasource variables on Grafana's default ([6a861d3](https://github.com/jayaras/kagent-workflows/commit/6a861d3e049aea6fd3fd6cbe63aa5c149b8914f5))
* **chart:** use Grafana datasource variables and neutral examples ([2296233](https://github.com/jayaras/kagent-workflows/commit/2296233c885068dd18435cf67a9b70be53e9e785))
* **chart:** use Grafana datasource variables and neutral examples ([9a41299](https://github.com/jayaras/kagent-workflows/commit/9a4129946ff729c822624df723d52a77a1478c5d))
* **engine:** accept only task responses the inbox signed ([3103452](https://github.com/jayaras/kagent-workflows/commit/3103452b09c984c39e69c108a5f5fcc3e59646f2)), closes [#290](https://github.com/jayaras/kagent-workflows/issues/290)
* **engine:** refuse a response key file the worker can't read ([1153c8a](https://github.com/jayaras/kagent-workflows/commit/1153c8a2965182a1a388c63326a84663137cae96))
* **examples:** alert on-call when the regression run's agent fails or asks a question ([67398b8](https://github.com/jayaras/kagent-workflows/commit/67398b88653d7c1543b881bee9bfbe7f292d9d5e))
* **examples:** check each agentevals score against the gate's threshold ([2887a7d](https://github.com/jayaras/kagent-workflows/commit/2887a7d763ae97b90ff17b972222ed1e0f98e965))
* **hack:** build skill images from git's index and refuse symlinks ([f0f3f5c](https://github.com/jayaras/kagent-workflows/commit/f0f3f5c1cc23046f598abdf688a1f808bf732f02))
* **kagent:** mark the agent trace failed whenever a send fails ([d7de2c2](https://github.com/jayaras/kagent-workflows/commit/d7de2c27405f7afc9c0528ec55f5f3e382d9aaee))
* **kagent:** return the agent's whole final reply, not its last chunk ([9841192](https://github.com/jayaras/kagent-workflows/commit/98411921b20bfe350f2820ad519874893e6be94c))
* **kagent:** return the agent's whole final reply, not its last chunk ([e71f976](https://github.com/jayaras/kagent-workflows/commit/e71f976341a2a0a087f7c80b6c787b843fa2dea4))
* **kagent:** skip a whitespace-only trailing artifact in FinalText ([6e671d8](https://github.com/jayaras/kagent-workflows/commit/6e671d81f7f483576d73cf53272c7712869859fb))

## [0.16.0](https://github.com/jayaras/kagent-workflows/compare/v0.15.0...v0.16.0) (2026-12-04)


### ⚠ BREAKING CHANGES

* **chart:** authoring.policy.assignees.users and .groups default to empty, so with authoring.policy.enabled an authored Workflow can set no humanPolicies until the operator lists the users and groups it may name. An existing authored Workflow with humanPolicies is refused on its next write.
* **gateway:** a webhook or direct source with a secretRef answers every delivery 503 until its Secret's kworkflows.dev/event-sources annotation lists the source. Annotate each such Secret before upgrading. With server.credentialsPolicy on, the default, only someone who may get a source's Secret may create or update a webhook or direct source that names it, so give whoever applies such sources get on those Secrets, or turn the policy off.
* **inbox:** with excludeInitiator, GitHub and Kubernetes runs need an account claim or token accounts for that system, and runs from genericHMAC, alertmanager, shared-token, NATS and Kafka sources fail the step with InitiatorUnmapped. A responder with no account in the initiator's system is refused. The SeparationOfDutiesUnenforced reason is now InitiatorUnmapped.
* **inbox:** every OIDC group now gets the oidc: prefix unless server.oidc.groupsPrefix is set. Add the prefix to OIDC groups in approval policies, server.codecAccess, authoring.approvers.groups and RBAC bindings, or set groupsPrefix to "-" to keep the old names.
* **gateway:** for github webhook sources, event.id is now the SHA-256 of the body in hex, not the X-GitHub-Delivery header. A delivery with no X-GitHub-Event header, or whose body doesn't fit the event the header names, gets 400 and starts nothing. Deliveries with identical bodies are one event and start one run.
* **inbox:** the inbox refuses an OIDC token whose username or any group starts with system: after prefixes are added. A deployment whose issuer sends such a group with an empty server.oidc.groupsPrefix gets 401s. Set groupsPrefix, such as "oidc:", and add it to every group named in RBAC bindings, approval policies and server.codecAccess.
* **gateway:** a nats or kafka source with a credentialsRef doesn't start until its Secret's kworkflows.dev/event-sources annotation lists the source, and its Ready condition says SecretNotShared. With server.credentialsPolicy on, the default, only someone who may get that Secret may create or update the source. ([#260](https://github.com/jayaras/kagent-workflows/pull/260))
* **inbox:** with usernameClaim email, the inbox refuses a token whose email_verified claim is present and not true. With any other usernameClaim, every OIDC username now starts with `<issuer>#`. Update approval-policy users, server.codecAccess.users and RBAC subjects, or set server.oidc.usernamePrefix to "-" to keep the old names. ([#261](https://github.com/jayaras/kagent-workflows/pull/261))
* **gateway:** genericHMAC sources now verify [Standard Webhooks](https://www.standardwebhooks.com/) signatures. A sender must send webhook-id, webhook-timestamp and webhook-signature, signed over id.timestamp.body, within five minutes of the server's clock, and a delivery signed the old way is refused. event.type and run.initiator now come from the body's type and initiator fields, and the X-Event-Type, X-Event-Initiator and X-Event-Id headers are ignored. ([#262](https://github.com/jayaras/kagent-workflows/pull/262))
* **worker:** an agent step fails with AgentForwardsToken, without a retry, when the agent's templates, subagents or Harness reach a RemoteMCPServer or ModelConfig that sets tokenPassthrough. Turn tokenPassthrough off on those objects, or don't call that agent from a workflow. ([#264](https://github.com/jayaras/kagent-workflows/pull/264))
* **controller:** scheduled run IDs change from `sched<i>-<time>` to `sched<key>-<time>`, and the first reconcile after the upgrade deletes and recreates every schedule. A trigger with two schedule sources that share an at, or a cron and time zone, stops compiling. An at that fired before the upgrade reads Fired=False with reason Missed. ([#252](https://github.com/jayaras/kagent-workflows/pull/252))

### Features

* **chart:** refuse EventSources that log in with a Secret the writer can't read ([224213b](https://github.com/jayaras/kagent-workflows/commit/224213b1ab91db04184cd7127aa8df6be1ae67c5))
* **controller:** report when excludeInitiator can't be enforced ([bca6c18](https://github.com/jayaras/kagent-workflows/commit/bca6c1816ab14b4e489c1d9a5a706ac45a8af8bc))
* **controller:** report when excludeInitiator can't be enforced ([66cb806](https://github.com/jayaras/kagent-workflows/commit/66cb8065c7607d5ea393fd3d602ab8451ac08423)), closes [#208](https://github.com/jayaras/kagent-workflows/issues/208)
* **engine:** expose run.initiatorSystem to workflow expressions ([829cba6](https://github.com/jayaras/kagent-workflows/commit/829cba689173c0396a4ccff920e11d3e93f4766c))
* **engine:** expose run.initiatorSystem to workflow expressions ([82018c5](https://github.com/jayaras/kagent-workflows/commit/82018c50ee975d26225d0ec648a994a9305cfad5))
* **inbox:** match excludeInitiator by each person's account in the initiator's system ([e359216](https://github.com/jayaras/kagent-workflows/commit/e359216f7955cb8d1d66386d27849d4458fd5dba))
* **inbox:** prefix OIDC groups with oidc: by default ([4845558](https://github.com/jayaras/kagent-workflows/commit/48455585e83830a39c9bb9e24bc5876a14a172c7))
* **temporal:** connect to Temporal over TLS with client certificates ([58ce32c](https://github.com/jayaras/kagent-workflows/commit/58ce32c09b1f63033485cc91f64a64e7fbbfa277))
* **temporal:** connect to Temporal over TLS with client certificates ([4a34894](https://github.com/jayaras/kagent-workflows/commit/4a3489445a48ea210eecd7d8395f0789eddf1b6c)), closes [#276](https://github.com/jayaras/kagent-workflows/issues/276)


### Bug Fixes

* **authoring:** let direct mode read servers and models in other namespaces ([f6fc5c8](https://github.com/jayaras/kagent-workflows/commit/f6fc5c8fea8c3622c2b4840e2fcd0807ae2dfe89))
* **authoring:** refuse a spec too long to show its approver in full ([2d3ce0d](https://github.com/jayaras/kagent-workflows/commit/2d3ce0dcb07959768e2d1f75f1fc9b41e4e56d26))
* **authoring:** show the pinned specs in a trigger approval ([0a04bb3](https://github.com/jayaras/kagent-workflows/commit/0a04bb34f7f671c57bcb8df045acc91a1ed9cf4e))
* **authoring:** show the pinned specs in a trigger approval ([6c0fe73](https://github.com/jayaras/kagent-workflows/commit/6c0fe737b7f104efcf431e8729cf0c70c2f7a0b9)), closes [#278](https://github.com/jayaras/kagent-workflows/issues/278)
* **chart:** admit an EventSource with no spec under the credentials policy ([0a7ecad](https://github.com/jayaras/kagent-workflows/commit/0a7ecad4284064d82f821d48c5ae33e2f5a4925d))
* **chart:** hold an authored trigger to its namesake Workflow, and accept null assignees ([d8583d0](https://github.com/jayaras/kagent-workflows/commit/d8583d0f5f87bb3eda7de99ced042594794dd2dd))
* **chart:** keep the Worker Controller's Temporal TLS in step with the pods ([ec25e63](https://github.com/jayaras/kagent-workflows/commit/ec25e6317b6e6a089d78b1fb3288b40407614675))
* **chart:** limit an authored Workflow's approvers and the authoring server's deletes ([085e2ca](https://github.com/jayaras/kagent-workflows/commit/085e2caa8171b81acbcc561d265b3708db9e9c78))
* **controller:** flag alertmanager sources, and never let the check block scheduling ([1a1c365](https://github.com/jayaras/kagent-workflows/commit/1a1c365f48b73eaa790d3925606fbed452835109)), closes [#208](https://github.com/jayaras/kagent-workflows/issues/208)
* **controller:** key schedule IDs by when the source fires ([3e280f0](https://github.com/jayaras/kagent-workflows/commit/3e280f076f70e4fc48fe0916bd289ec168a5975e))
* **controller:** key schedule IDs by when the source fires ([4da081a](https://github.com/jayaras/kagent-workflows/commit/4da081af49cb94637f7d3e69206f2a16abb91b07)), closes [#247](https://github.com/jayaras/kagent-workflows/issues/247)
* **controller:** mark Fired Unknown when an edit's schedules go unchecked ([8412b76](https://github.com/jayaras/kagent-workflows/commit/8412b76c3a9f674796cd5e215871c65877ffaa68)), closes [#247](https://github.com/jayaras/kagent-workflows/issues/247)
* **e2e:** check for a disposable cluster before starting any binary ([365297a](https://github.com/jayaras/kagent-workflows/commit/365297a00571dacc1f7e38c156d5d3ac4980c0db))
* **e2e:** check for a disposable cluster before starting any binary ([3e7353c](https://github.com/jayaras/kagent-workflows/commit/3e7353c156d89f3971aaaea3d6300b062ed7a7ac)), closes [#287](https://github.com/jayaras/kagent-workflows/issues/287)
* **engine:** evict the soonest-expiring event from a full mailbox ([4b6a318](https://github.com/jayaras/kagent-workflows/commit/4b6a318dcf7bb12c9b3398cf31648248d6bff5e3))
* **engine:** evict the soonest-expiring event from a full mailbox ([616478a](https://github.com/jayaras/kagent-workflows/commit/616478aaf55553280f0188252e62f80a17280391)), closes [#248](https://github.com/jayaras/kagent-workflows/issues/248)
* **engine:** keep a lane's cancel across continue-as-new ([2ea8159](https://github.com/jayaras/kagent-workflows/commit/2ea81590c2fc4c4951dce37acd2c2d371a1afb0b))
* **engine:** keep a lane's cancel across continue-as-new ([0b82d73](https://github.com/jayaras/kagent-workflows/commit/0b82d735017fe89539981e285eec0c97557e6dc3)), closes [#249](https://github.com/jayaras/kagent-workflows/issues/249)
* **gateway:** accept a credentials annotation split over lines ([816d850](https://github.com/jayaras/kagent-workflows/commit/816d850d9db0a97c964b1e903e70e727e5c7f38c))
* **gateway:** fail a genericHMAC whsec_ key that does not decode ([1959f34](https://github.com/jayaras/kagent-workflows/commit/1959f34b9e0445a3baf5fab8162f900249450f5c))
* **gateway:** identify a GitHub event by its signed body and check its type ([4bd93a3](https://github.com/jayaras/kagent-workflows/commit/4bd93a35d0468df51aae68e09b08837380277c9b)), closes [#265](https://github.com/jayaras/kagent-workflows/issues/265)
* **gateway:** name the test behind the credentials check ([a18c176](https://github.com/jayaras/kagent-workflows/commit/a18c176b4bd2eb485004d2ec8abaa3ede602b746))
* **gateway:** patch a copy of the source when reporting Ready ([9d9409a](https://github.com/jayaras/kagent-workflows/commit/9d9409a9d0783506b499c3b66123ddfd53bb6eea))
* **gateway:** restart a recreated source and clear Ready when none is needed ([4301b11](https://github.com/jayaras/kagent-workflows/commit/4301b11d40b741c11fd0147723909aa5aaf58214))
* **gateway:** send a Secret's keys only for EventSources it names ([17579e0](https://github.com/jayaras/kagent-workflows/commit/17579e083125ad0e188c50ea5198fe4c1c8da563))
* **gateway:** sign the genericHMAC event's ID, type and initiator ([9a93c34](https://github.com/jayaras/kagent-workflows/commit/9a93c34124f7e25708b2d7f701a46f5aa4ad09e9))
* **gateway:** sign the genericHMAC event's ID, type and initiator ([fd3b559](https://github.com/jayaras/kagent-workflows/commit/fd3b559db36a59da3cffa29de7a873796786fb53)), closes [#207](https://github.com/jayaras/kagent-workflows/issues/207)
* **gateway:** use a credentials Secret only for EventSources it names ([d721742](https://github.com/jayaras/kagent-workflows/commit/d7217428eaa503d5bf000a690beb940488033bc6))
* **gateway:** use a secretRef Secret only when it is shared with the source ([f503e49](https://github.com/jayaras/kagent-workflows/commit/f503e4901cafce15349c7209e56d0fda69937d8d)), closes [#274](https://github.com/jayaras/kagent-workflows/issues/274)
* **inbox:** check email_verified and prefix OIDC usernames as the API server does ([dd84c51](https://github.com/jayaras/kagent-workflows/commit/dd84c511d9b3e196193569c6e2bcaafd7a5a242f))
* **inbox:** check email_verified and prefix OIDC usernames as the API server does ([57e948c](https://github.com/jayaras/kagent-workflows/commit/57e948cb3dec976ef9eec04be73493546cb7c75e)), closes [#209](https://github.com/jayaras/kagent-workflows/issues/209)
* **inbox:** close the fail-open paths in excludeInitiator ([6ee158d](https://github.com/jayaras/kagent-workflows/commit/6ee158d8d0ed919140f009c92175a59ee9773d5d))
* **inbox:** refuse an OIDC token that names a system: user or group ([102281b](https://github.com/jayaras/kagent-workflows/commit/102281bc43f4aeebc83dc4ff704106b1108fa7eb))
* **inbox:** refuse an OIDC token that names a system: user or group ([8e0faa8](https://github.com/jayaras/kagent-workflows/commit/8e0faa8d592fde878c54169e124d1468ffdac827)), closes [#268](https://github.com/jayaras/kagent-workflows/issues/268)
* **inbox:** show deeply nested arguments as JSON, and count the spec as the approver reads it ([c2ca48c](https://github.com/jayaras/kagent-workflows/commit/c2ca48c1a8cb6fe9bb0f167eefb8d86345cf1f8f))
* **worker:** refuse an agent whose model would get our token ([1e6d396](https://github.com/jayaras/kagent-workflows/commit/1e6d3960c1826e4e8b2059fc920a794f90cd717d))
* **worker:** refuse to call an agent that would forward our token ([d1d2291](https://github.com/jayaras/kagent-workflows/commit/d1d229188db25194e47a4fbf84e7ca7b7f9ab609))
* **worker:** refuse to call an agent that would forward our token ([548733e](https://github.com/jayaras/kagent-workflows/commit/548733ee867ef08fc3f10b3aaa40304b12f015bc)), closes [#210](https://github.com/jayaras/kagent-workflows/issues/210)
* **worker:** return an error naming the flag when there is no kube config ([08e5150](https://github.com/jayaras/kagent-workflows/commit/08e5150095301bf5578d1d45c86b9fc78d362b25))
* **worker:** wait until kagent runs the agent's current spec ([3aab76e](https://github.com/jayaras/kagent-workflows/commit/3aab76eef1c989061e4d9af7a8c92c7b4e3d45ae))


### Documentation

* **inbox:** say an empty groupsPrefix lets the issuer name any non-system group the cluster binds ([2433bd9](https://github.com/jayaras/kagent-workflows/commit/2433bd9108edea42e3069007166e960fabc1c60c))

## [0.15.0](https://github.com/jayaras/kagent-workflows/compare/v0.14.0...v0.15.0) (2026-12-02)


### Upgrade notes

* **gateway:** run IDs now include the EventSource ([#243](https://github.com/jayaras/kagent-workflows/pull/243)). An event first delivered before the upgrade gets a new run ID if it is redelivered after the upgrade. A redelivery after its `evt/` dispatch record has aged out, while the run it started is still open, starts a second run. On a trigger with a `replace` lane the second run cancels the first, and on a `queue` lane it waits behind it. This happens once, for events in flight during the upgrade.


### Features

* **chart:** chart concurrency lanes and alert on an abandoned event ([#240](https://github.com/jayaras/kagent-workflows/pull/240))


### Bug Fixes

* **authoring:** run agent-written Workflows only at the version a person approved ([#231](https://github.com/jayaras/kagent-workflows/pull/231)), closes [#222](https://github.com/jayaras/kagent-workflows/issues/222)
* **controller:** count `Fired` only for a fire of the current `at` on the source's own schedule ([#244](https://github.com/jayaras/kagent-workflows/pull/244)), refs [#226](https://github.com/jayaras/kagent-workflows/issues/226)
* **engine:** cancel the task behind an opening whose replies were lost ([#232](https://github.com/jayaras/kagent-workflows/pull/232)), closes [#225](https://github.com/jayaras/kagent-workflows/issues/225)
* **engine:** keep each buffered event for its own retention ([#245](https://github.com/jayaras/kagent-workflows/pull/245)), refs [#226](https://github.com/jayaras/kagent-workflows/issues/226)
* **gateway:** include the event source in the run ID, so two sources of one trigger no longer collide ([#243](https://github.com/jayaras/kagent-workflows/pull/243)), refs [#226](https://github.com/jayaras/kagent-workflows/issues/226)

## [0.14.0](https://github.com/jayaras/kagent-workflows/compare/v0.13.0...v0.14.0) (2026-12-01)


### Features

* **api:** add concurrency to WorkflowTrigger ([52cfd2d](https://github.com/jayaras/kagent-workflows/commit/52cfd2da54432b7f4ccc90e0305dca1290628180))
* **engine:** run the events of one concurrency key through a lane ([788f0c5](https://github.com/jayaras/kagent-workflows/commit/788f0c52bea604aab07f9e88d16f33c36f3fcdff))
* **gateway:** evaluate a trigger's concurrency key and route its run to a lane ([d6c2432](https://github.com/jayaras/kagent-workflows/commit/d6c2432b657732bd1f028a62ae9bafe50b006f3f))
* **inbox:** stamp when a human task response arrives ([03e1e11](https://github.com/jayaras/kagent-workflows/commit/03e1e11a2aa00a421f8e63908b2b4dca68b57f7c)), closes [#223](https://github.com/jayaras/kagent-workflows/issues/223)
* run events with the same concurrency key one at a time ([098a572](https://github.com/jayaras/kagent-workflows/commit/098a572367d8029e793702f4599a3d3b8aa63ad7))


### Bug Fixes

* **compiler:** derive a valid default concurrency group from any trigger name ([5424ec6](https://github.com/jayaras/kagent-workflows/commit/5424ec6cfebb5f15b731049ec595cf011c46dd4b))
* **engine:** back off when a lane's cancel keeps failing ([d6835ca](https://github.com/jayaras/kagent-workflows/commit/d6835ca534ed84ee8bccdc5f0c29cdd3616e4b6e)), closes [#220](https://github.com/jayaras/kagent-workflows/issues/220)
* **engine:** bound answer delivery by time spent trying ([52dcd01](https://github.com/jayaras/kagent-workflows/commit/52dcd014d5dd7db4899c0c2934bf6a0ed1e0019e)), closes [#224](https://github.com/jayaras/kagent-workflows/issues/224)
* **engine:** check a lane's run on time however often events arrive ([e457475](https://github.com/jayaras/kagent-workflows/commit/e457475651759702f4841f27ab5660ecc4eb5e05))
* **engine:** confirm a run's close with Temporal before the lane starts the next ([65215db](https://github.com/jayaras/kagent-workflows/commit/65215db1929ee12c1123e348e5018cd28477bade))
* **engine:** decide a late human task response by when the inbox got it ([22421fc](https://github.com/jayaras/kagent-workflows/commit/22421fcca95d48c2607fe860078fcd30974da5e7)), closes [#223](https://github.com/jayaras/kagent-workflows/issues/223)
* **engine:** drop a redelivered event the lane already decided on ([3c2de7b](https://github.com/jayaras/kagent-workflows/commit/3c2de7b5becd279e65d897bdf9a41c33d8a348e5))
* **engine:** end each answer delivery attempt before Temporal times it out ([3627d14](https://github.com/jayaras/kagent-workflows/commit/3627d14d8107c33eb6fbec026bd536c9789920f1))
* **engine:** free a key at once when a redelivered run has already closed ([577b29f](https://github.com/jayaras/kagent-workflows/commit/577b29f2ce83b72bd241120a1f0271a4683f49e2))
* **engine:** give an event a day of starts from its first start, and cancel a replaced run once a check finds it ([e803ccc](https://github.com/jayaras/kagent-workflows/commit/e803cccb202c8dc19c16d4125eaefd1b740a281a)), closes [#220](https://github.com/jayaras/kagent-workflows/issues/220)
* **engine:** hold a lane's key on what Temporal shows of the run, not on the start's reply ([15e2985](https://github.com/jayaras/kagent-workflows/commit/15e2985346aeb5781f508b0a4ba94c122cda82ea))
* **engine:** judge a human task response by when the inbox got it ([37c6251](https://github.com/jayaras/kagent-workflows/commit/37c625191485027f031aa617ba208204f7a5c3b7))
* **engine:** keep a decision through a worker outage ([b6fdfc6](https://github.com/jayaras/kagent-workflows/commit/b6fdfc661548df35caac70519cd2cf7f3a505d7e))
* **engine:** keep a decision through a worker outage ([db1e177](https://github.com/jayaras/kagent-workflows/commit/db1e1777c93388c12b9178b52bfd7316c9e01a36)), closes [#224](https://github.com/jayaras/kagent-workflows/issues/224)
* **engine:** keep a human task open for a grace after its deadline ([4ad090c](https://github.com/jayaras/kagent-workflows/commit/4ad090cf3bd1056f63a1bd13095d89081198fc85)), closes [#223](https://github.com/jayaras/kagent-workflows/issues/223)
* **engine:** keep a lane's memory until its retry window ends, cancelled or busy ([33c5d11](https://github.com/jayaras/kagent-workflows/commit/33c5d11bf1fe64bbed3e02788031d6b6d76b0529)), closes [#220](https://github.com/jayaras/kagent-workflows/issues/220)
* **engine:** keep an idle lane open for StartRun's retry window ([9f450fd](https://github.com/jayaras/kagent-workflows/commit/9f450fd92859abe9181f2a69755c3c6f18545fed))
* **engine:** keep cancelling a replaced run after a later event ([daf71a8](https://github.com/jayaras/kagent-workflows/commit/daf71a8e2fd40f778cb15783c4688e3d64482c24))
* **engine:** keep the running run a duplicate after Seen evicts it ([0836b9b](https://github.com/jayaras/kagent-workflows/commit/0836b9b7d085302f4fa8072a59b45831438d557b))
* **engine:** let the run tell its lane it closed instead of polling from an activity ([456f722](https://github.com/jayaras/kagent-workflows/commit/456f722dd8ad7f81273267b0c48e20d8f0167dae))
* **engine:** record answer delivery time on a stopping worker and test the hung path for real ([e0050ea](https://github.com/jayaras/kagent-workflows/commit/e0050ea0e00154e01eb1b0ca37f05f4c923a7db9)), closes [#224](https://github.com/jayaras/kagent-workflows/issues/224)
* **engine:** refuse a human task response at or after the deadline ([fe5c91f](https://github.com/jayaras/kagent-workflows/commit/fe5c91faf7b966450b3c9faad12f0a96b2447990)), closes [#223](https://github.com/jayaras/kagent-workflows/issues/223)
* **engine:** route a keyed target to its lane from StartRun, not EventDispatch ([949ecaa](https://github.com/jayaras/kagent-workflows/commit/949ecaaabea0192598100b8c33051b1542414d4d))
* **engine:** start an event again when its unanswered start never landed ([742ef5b](https://github.com/jayaras/kagent-workflows/commit/742ef5bca92ce978c5b9ad28ed444f7a7ee36b16)), closes [#220](https://github.com/jayaras/kagent-workflows/issues/220)
* **inbox:** say a not-found task may not exist ([d3d8d61](https://github.com/jayaras/kagent-workflows/commit/d3d8d6187ebccefd7815e1499c98f03f39faac65))
* **inbox:** say only what a not-found task tells us ([352c4e2](https://github.com/jayaras/kagent-workflows/commit/352c4e2cdc23a2a903aa8e3d9ba64ff74664e663))
* **inbox:** say why a task is closed when a response reaches it ([8c632b2](https://github.com/jayaras/kagent-workflows/commit/8c632b216c881e254eb9fd34fcd77d653186b0e6))


### Reverts

* **engine:** drop the response grace and keep the inbox-received promise ([1f922c9](https://github.com/jayaras/kagent-workflows/commit/1f922c9fb0f28b41b1308b2fc8920978321d27fa)), closes [#223](https://github.com/jayaras/kagent-workflows/issues/223)

## [0.13.0](https://github.com/jayaras/kagent-workflows/compare/v0.12.0...v0.13.0) (2026-11-29)


### Features

* **gateway:** add an alertmanager webhook profile ([dac7a4c](https://github.com/jayaras/kagent-workflows/commit/dac7a4ce964423e3920c642c3387164874d88c59))
* **gateway:** add an alertmanager webhook profile ([979b8aa](https://github.com/jayaras/kagent-workflows/commit/979b8aa7e372e320ebebcfb5a0f5f833b93a7752))


### Bug Fixes

* **gateway:** count only alerts in the group's status in the Alertmanager event ID ([0b08f46](https://github.com/jayaras/kagent-workflows/commit/0b08f469565a50f5507bdd88ea5516b4531fcbca))

## [0.12.0](https://github.com/jayaras/kagent-workflows/compare/v0.11.3...v0.12.0) (2026-11-25)


### Features

* **expr:** CEL extension libraries behind a closed allowlist, one budget per evaluation ([8ce03bf](https://github.com/jayaras/kagent-workflows/commit/8ce03bf029823fc0bc3b3850fa4174bc9ddc6379))


### Bug Fixes

* **gateway:** log correlation key skips with the request context ([0b6416d](https://github.com/jayaras/kagent-workflows/commit/0b6416de238712f054065766fad80ade790dba7f))

## [0.11.3](https://github.com/jayaras/kagent-workflows/compare/v0.11.2...v0.11.3) (2026-11-25)


### Bug Fixes

* **deps:** go-jose v4.1.6 and x/net v0.62.0 for two HIGH CVEs ([ba1931e](https://github.com/jayaras/kagent-workflows/commit/ba1931e8e0c1f191085d2222a29b8c5fe0fbf323))
* **deps:** go-jose v4.1.6 and x/net v0.62.0 for two HIGH CVEs ([b1ac9eb](https://github.com/jayaras/kagent-workflows/commit/b1ac9eb4da23d4b62d56229abf0dda295d5ee9d0))
* sign off only in the main checkout, and list the new CI checks ([53f7484](https://github.com/jayaras/kagent-workflows/commit/53f7484334f12309177ad24a9236c90f13bd9c9d))

## [0.11.2](https://github.com/jayaras/kagent-workflows/compare/v0.11.1...v0.11.2) (2026-11-20)


### Bug Fixes

* **controller:** don't report a finalizer add on a trigger already deleted ([a8bd61e](https://github.com/jayaras/kagent-workflows/commit/a8bd61e04d1f791ac78c5c1c6f6945d544b137af))
* **controller:** don't report a stale finalizer removal of a deleted trigger ([4743788](https://github.com/jayaras/kagent-workflows/commit/4743788db298af63f4ab57f16122bdbbf9ea854b))
* **controller:** don't report finalizer-write conflicts as reconcile errors ([7965968](https://github.com/jayaras/kagent-workflows/commit/7965968fac8147dc2e4f542336eb0121acfc45c9))
* **controller:** don't report finalizer-write conflicts as reconcile errors ([0643652](https://github.com/jayaras/kagent-workflows/commit/0643652645939fd92b8495cea31a1ca4d5739d59)), closes [#177](https://github.com/jayaras/kagent-workflows/issues/177)
* **controller:** treat NotFound on our own writes like a conflict ([89af576](https://github.com/jayaras/kagent-workflows/commit/89af576250cb9e4def1c52208651fbef67904db6))
* **gateway:** bound nats.go's no-pull stall with a 2s heartbeat ([ff5dd5c](https://github.com/jayaras/kagent-workflows/commit/ff5dd5cc213047bf063f010adfa6586f00e22ed6))
* **gateway:** bound the first Secret read and refuse creds without a user JWT ([e5658ce](https://github.com/jayaras/kagent-workflows/commit/e5658ce87b8738d7883c453fe418d1a6fa342681))
* **gateway:** keep a NATS connection through a password change ([4d629c1](https://github.com/jayaras/kagent-workflows/commit/4d629c1470c194c5bd9d143d811e7f1863f463ce))
* **gateway:** log in to NATS with the last credentials when the Secret can't be read ([3a3bc79](https://github.com/jayaras/kagent-workflows/commit/3a3bc79dc2360b9c8e28f995219f597dacec3b64))
* **gateway:** restart the JetStream Consume after missed heartbeats ([f33a030](https://github.com/jayaras/kagent-workflows/commit/f33a030c027ff382e0f4ab2989d0d0ea690c91ae))
* **gateway:** restart the JetStream Consume once a long stall ends ([286ca1e](https://github.com/jayaras/kagent-workflows/commit/286ca1ec709e5e3ea9dd08b0b72764fe8e428b3a))

## [0.11.1](https://github.com/jayaras/kagent-workflows/compare/v0.11.0...v0.11.1) (2026-11-20)


### Bug Fixes

* **gateway:** drain and restart the JetStream Consume after each reconnect ([a99ff01](https://github.com/jayaras/kagent-workflows/commit/a99ff01a48cad3457dcad4bc3830b8c1edb1bf99))
* **gateway:** recheck the connection after nats.go reports it connected ([6748a9a](https://github.com/jayaras/kagent-workflows/commit/6748a9a84e471371f21d9f42073cbf104a53ec86))
* **gateway:** wait for the reconnect before starting the next JetStream Consume ([fca2692](https://github.com/jayaras/kagent-workflows/commit/fca2692f29dd0b346d44b95832589f7f6531ebc7))

## [0.11.0](https://github.com/jayaras/kagent-workflows/compare/v0.10.1...v0.11.0) (2026-11-19)


### Features

* size and scale the worker for many open human tasks ([178249b](https://github.com/jayaras/kagent-workflows/commit/178249b35e55fb5deadb1c748d15cf334c9b6fa5))


### Bug Fixes

* **controller:** don't report status-write conflicts as reconcile errors ([76de555](https://github.com/jayaras/kagent-workflows/commit/76de555dfaa4c6d68af84e7c3488639042e1ae7c))
* **controller:** patch status so cache lag doesn't conflict ([33abb2d](https://github.com/jayaras/kagent-workflows/commit/33abb2df09d32e5ae46207941e05f2783c642509)), closes [#174](https://github.com/jayaras/kagent-workflows/issues/174)
* **controller:** route controller-runtime logs to slog ([a44e8e2](https://github.com/jayaras/kagent-workflows/commit/a44e8e2d412fc2ed2cd696e9e468072ef08c05d1))
* **controller:** route controller-runtime logs to slog ([96f0771](https://github.com/jayaras/kagent-workflows/commit/96f0771333d2c3ef609453e78ef868602371960d))
* **controller:** update status again and drop its conflicts quietly ([f7684e8](https://github.com/jayaras/kagent-workflows/commit/f7684e8612886e429e85132d767a66fd16fa539b))
* name logr's attributes as ours, and test a reconcile error end to end ([d328e1c](https://github.com/jayaras/kagent-workflows/commit/d328e1c4d369cb3db8097c750ce5fdffabe3e498))

## [0.10.1](https://github.com/jayaras/kagent-workflows/compare/v0.10.0...v0.10.1) (2026-11-18)


### Bug Fixes

* address review of the e2e port change ([e893971](https://github.com/jayaras/kagent-workflows/commit/e89397132a37439561f15db86f1412bb6faa2294))
* address review of the lint change ([de77a4d](https://github.com/jayaras/kagent-workflows/commit/de77a4de57e67519103a6954444e0a95c1a8dd48))
* **chart:** roll the controller with no surge instead of Recreate ([cf68401](https://github.com/jayaras/kagent-workflows/commit/cf68401a7ba3acce60aab398e3f64a6d5b60f4b5))
* **chart:** roll the controller with no surge instead of Recreate ([f6ebb9c](https://github.com/jayaras/kagent-workflows/commit/f6ebb9cf49d44d1fcaa92b480e169559a5f588d5))
* **chart:** stop the old controller before starting a new one ([0541cbe](https://github.com/jayaras/kagent-workflows/commit/0541cbecfa1e3d77e6fcf254e934949138a42d0f))
* **controller:** remove --leader-elect, and never run two controllers at once ([cb6107a](https://github.com/jayaras/kagent-workflows/commit/cb6107a5546d9a8cfa17fac0d8adb618bdbdaddd))
* **controller:** remove --leader-elect, which exited at startup ([113e034](https://github.com/jayaras/kagent-workflows/commit/113e034276175384519a287985d520c5044b9759))
* **controller:** return status update conflicts as errors ([f04dd61](https://github.com/jayaras/kagent-workflows/commit/f04dd61a7f2c593dda1782301af38ba0f8538a9f))
* log the address each listener bound, after binding it ([5ee0ba5](https://github.com/jayaras/kagent-workflows/commit/5ee0ba56d2c964d65e8c900416ae1ff858e7cc60))

## [0.10.0](https://github.com/jayaras/kagent-workflows/compare/v0.9.0...v0.10.0) (2026-11-18)


### Features

* **inbox:** watch the tokens file instead of rereading it per request ([93f1d14](https://github.com/jayaras/kagent-workflows/commit/93f1d148a7d20f58f5b5abb119fa6f56f83ed10b))
* **inbox:** watch the tokens file instead of rereading it per request ([9ee533b](https://github.com/jayaras/kagent-workflows/commit/9ee533b70551facea525e5afd3ca4d39bc85aa28))


### Bug Fixes

* **authoring:** follow subagent bindings and keep refusals past a read error ([5e1377e](https://github.com/jayaras/kagent-workflows/commit/5e1377ea994584b2def07d9e38204736de42bfea))
* **authoring:** refuse a reminder notifier whose agent has approval-gated tools ([189777f](https://github.com/jayaras/kagent-workflows/commit/189777fb787c1f86dac3d2a20d973e375cd83650))
* **authoring:** refuse a reminder notifier whose agent has approval-gated tools ([32a7350](https://github.com/jayaras/kagent-workflows/commit/32a7350a92784dc16f44ae031c324cd82be4f5e4))
* **chart:** stop setting SESSION_IDLE_BUDGET on the worker ([abcdcd8](https://github.com/jayaras/kagent-workflows/commit/abcdcd8ddc387b2c11179e32aa081744574da55d))
* **chart:** trim tool hosts in the admission policy, as the server now does ([34160b0](https://github.com/jayaras/kagent-workflows/commit/34160b05496f42a37934d4973306109a713983dd))
* **gateway:** cap a JetStream consumer's unacked messages at the pulled batch ([1ddf0a5](https://github.com/jayaras/kagent-workflows/commit/1ddf0a5a8409b6a42dca1d07b440ecf129d9fccf))
* **gateway:** pull JetStream messages one at a time instead of capping unacked ([6ab2224](https://github.com/jayaras/kagent-workflows/commit/6ab222459fafe9b5a411f731b7ea09478724b10e))
* **gateway:** size the JetStream ack deadline for a whole batch ([c38b645](https://github.com/jayaras/kagent-workflows/commit/c38b645b6d311122d56b2acb1a2d027bff7e1f19))
* **httpx:** send Retry-After with every 503 ([167aa42](https://github.com/jayaras/kagent-workflows/commit/167aa4279d7fb126cf9494141fb6bca7512cb0d5))
* **inbox:** drop expired namespace access answers ([4f57986](https://github.com/jayaras/kagent-workflows/commit/4f5798671e830d3a548590cc9ea254e623a9037c))
* **inbox:** reread the tokens file on every request ([1e8e4d2](https://github.com/jayaras/kagent-workflows/commit/1e8e4d209a7c0d2c86f632fae1aa0c7f83548798))
* **inbox:** reread the tokens file on every request ([bae5fd7](https://github.com/jayaras/kagent-workflows/commit/bae5fd780356abf9351a9d940fb2fd24ff9d44ed)), closes [#94](https://github.com/jayaras/kagent-workflows/issues/94)
* **inbox:** settle before reloading the tokens file, and retry a failed load ([2b1357f](https://github.com/jayaras/kagent-workflows/commit/2b1357f550d0bd09e2a6d103ccd914451bfc8a0b))
* **inbox:** settle before reloading the tokens file, and retry a failed load ([d0dd2b1](https://github.com/jayaras/kagent-workflows/commit/d0dd2b132bc962a27b9d85eb2e3f2b33907088a8))
* **kagent:** mint invoker tokens per namespace ([0751ffd](https://github.com/jayaras/kagent-workflows/commit/0751ffd923df5ef6584e65e5029dd088262a953e))
* resolve [#120](https://github.com/jayaras/kagent-workflows/issues/120)'s possible bugs and inconsistencies ([c9f5f39](https://github.com/jayaras/kagent-workflows/commit/c9f5f39861bb9d55b9a6e8b648da5bddde20a515))
* **server:** refuse --tenancy without --event-namespaces ([eb8796c](https://github.com/jayaras/kagent-workflows/commit/eb8796cab5d5368d7ec0f09144b46519026b897e))
* tenancy follow-ups for per-namespace minting and explicit tenant namespaces ([6eca2dc](https://github.com/jayaras/kagent-workflows/commit/6eca2dc1a84f191b1bbd06a56267ac800d680802))
* trim comma-separated flags, and cap invoker token reuse at the requested hour ([f0d31a2](https://github.com/jayaras/kagent-workflows/commit/f0d31a27da489fee53bc96070f745ed80faf9308))

## [0.9.0](https://github.com/jayaras/kagent-workflows/compare/v0.8.0...v0.9.0) (2026-11-16)


### Features

* **engine:** remind a human task's assignees through a notifier agent ([93f297d](https://github.com/jayaras/kagent-workflows/commit/93f297d83d56f8ef1dde7de8607fac8f221b5dc6))
* **engine:** remind a human task's assignees through a notifier agent ([3d2f12d](https://github.com/jayaras/kagent-workflows/commit/3d2f12de973dda2674ee758d5c2ddee939eaa7fb))

## [0.8.0](https://github.com/jayaras/kagent-workflows/compare/v0.7.0...v0.8.0) (2026-11-14)


### Features

* **authoring:** land an allowlisted change live with authoring.autoApprove ([992a01d](https://github.com/jayaras/kagent-workflows/commit/992a01d1368d0c90a1b29607bcacf2cd0584de14))
* **authoring:** land an allowlisted change live with authoring.autoApprove ([2a87234](https://github.com/jayaras/kagent-workflows/commit/2a87234d55442743124ec68045b01be01d3aa610)), closes [#135](https://github.com/jayaras/kagent-workflows/issues/135)
* **authoring:** let an agent read the runs of the workflows it authored ([42576b3](https://github.com/jayaras/kagent-workflows/commit/42576b36a700adb555bae44a4378c95040279396))
* **authoring:** let an agent read the runs of the workflows it authored ([ef27d2e](https://github.com/jayaras/kagent-workflows/commit/ef27d2e0ae0e2cd99dfefca1bc7512384695530e)), closes [#136](https://github.com/jayaras/kagent-workflows/issues/136)
* **schedule:** one-shot schedules with at, and run.scheduledTime ([2de6719](https://github.com/jayaras/kagent-workflows/commit/2de67199912a24cb7b8a34738e43d23739ff962e))
* **schedule:** one-shot schedules with at, and run.scheduledTime ([efc7b05](https://github.com/jayaras/kagent-workflows/commit/efc7b05a1a86919575b7445c8b4b78571a446d6e)), closes [#75](https://github.com/jayaras/kagent-workflows/issues/75)

## [0.7.0](https://github.com/jayaras/kagent-workflows/compare/v0.6.1...v0.7.0) (2026-11-13)


### Features

* call each namespace's agents as that namespace's invoker ([9cb4058](https://github.com/jayaras/kagent-workflows/commit/9cb40582ac33cedd3b8a19fa1a749491395d0e56))
* call each namespace's agents as that namespace's invoker ([e91c66f](https://github.com/jayaras/kagent-workflows/commit/e91c66fb7b7ba3f8e2f2c7d7452dea10b1d33752))
* **chart:** run the worker as a Temporal Worker Controller WorkerDeployment ([bfae0a4](https://github.com/jayaras/kagent-workflows/commit/bfae0a4b406bfd100c1f588d1d5ff1842a5b7a10))
* encrypt Temporal payloads, and decrypt them for Temporal's UI ([e56d6ce](https://github.com/jayaras/kagent-workflows/commit/e56d6ce068b5b4969d6be0d0dabe864c4d73510d))
* encrypt Temporal payloads, and decrypt them for Temporal's UI ([6f052a1](https://github.com/jayaras/kagent-workflows/commit/6f052a1fd0361e619c3d5f718d70da0e2f10b5af))
* **gateway:** consume Kafka topics as event sources ([bd6acc6](https://github.com/jayaras/kagent-workflows/commit/bd6acc67eef6f8bca9ed22449c3d62c1f5dad1b1))
* **gateway:** consume Kafka topics as event sources ([d2bc9e0](https://github.com/jayaras/kagent-workflows/commit/d2bc9e07b58bb789bfb3c87ce5b1453d0146caa9))
* **gateway:** let Kubernetes identities send to a direct source ([af872ee](https://github.com/jayaras/kagent-workflows/commit/af872eeffc015dc82c9025f98af90a2c5cee9662))
* **gateway:** let Kubernetes identities send to a direct source ([ca96d8c](https://github.com/jayaras/kagent-workflows/commit/ca96d8c52e1d549d5bc31ba5ac8df9a794c47706))
* **inbox:** accept OIDC ID tokens, and list each tenant's runs only to its people ([295cf51](https://github.com/jayaras/kagent-workflows/commit/295cf51f60e179b142309651b7b27b7ba7ceff95))
* **inbox:** accept OIDC ID tokens, and list each tenant's runs only to its people ([66695de](https://github.com/jayaras/kagent-workflows/commit/66695deb46b71ef5000045d8ab3fd47ca2a8ec6b))
* **worker:** log whether the worker runs versioned ([7cb6c08](https://github.com/jayaras/kagent-workflows/commit/7cb6c0858c764640c4e0fe909102257a36939362))
* **worker:** opt into Worker Versioning when the controller names a version ([ff34ebf](https://github.com/jayaras/kagent-workflows/commit/ff34ebf7c2f7038faa17bbf4c7bde80e9e40c020))
* **worker:** Worker Versioning, an optional WorkerDeployment, and the upgrade e2e ([d1e04fc](https://github.com/jayaras/kagent-workflows/commit/d1e04fcc9a69ca00e6299bca8d71a2670451bb5d))


### Bug Fixes

* **api:** omit unset durations when an object is written out ([34771b0](https://github.com/jayaras/kagent-workflows/commit/34771b08e986ca5282a02866a97fed33da2f48ed))
* **api:** omit unset durations when an object is written out ([3113c69](https://github.com/jayaras/kagent-workflows/commit/3113c69e02fcb30fd8ea4149f8d87d052b3e4088))
* **chart:** check nested steps and wait sources in the authoring policy ([c77fda9](https://github.com/jayaras/kagent-workflows/commit/c77fda9add104fbc467932a139bf0782e73ddd46))
* **chart:** check nested steps and wait sources in the authoring policy ([764413f](https://github.com/jayaras/kagent-workflows/commit/764413f6b297923e537c4b8d5ef17c26974aa0e8))
* **cmd:** refuse a typed environment value that does not parse ([e2b4b98](https://github.com/jayaras/kagent-workflows/commit/e2b4b981369a6f5dd1f5de33db5f4ee242ff422c))
* **cmd:** refuse a typed environment value that does not parse ([5a9bdff](https://github.com/jayaras/kagent-workflows/commit/5a9bdff02f1651b317f634dba36a8370655817d6))
* **encryption:** close the codec endpoint's storage access and gate who may decrypt ([3c845a8](https://github.com/jayaras/kagent-workflows/commit/3c845a830ef8e5191c67b06fef022e044e1e5850))
* **encryption:** refuse an empty current, log refused codec calls, serve only POST ([b2aec91](https://github.com/jayaras/kagent-workflows/commit/b2aec91ffb819626e0e32c4802dd354823f891f8))
* **engine:** time out a step whose question arrives after its deadline ([9ea3c08](https://github.com/jayaras/kagent-workflows/commit/9ea3c089ef07d3bf3d0dde791dfa44475bc75a28))
* **engine:** time out a step whose question arrives after its deadline ([36ad2ba](https://github.com/jayaras/kagent-workflows/commit/36ad2ba3dfb4776cb1c7603d532e79cfc7b295fa))
* **examples:** drop the notification tag from the Home Assistant package ([af35be4](https://github.com/jayaras/kagent-workflows/commit/af35be407c70e4b71f6498497d98cebb384ad55b))
* **examples:** drop the notification tag from the Home Assistant package ([4aedee1](https://github.com/jayaras/kagent-workflows/commit/4aedee14cbfdc9f197e06686480c1f9afabef58f))
* **gateway:** read committed Kafka records only, and refuse a missing topic ([09b2b5c](https://github.com/jayaras/kagent-workflows/commit/09b2b5cf36f95301fe9d94547ff4667158da146c))
* **gateway:** refuse a TokenReview that does not name the event audience ([29ab53e](https://github.com/jayaras/kagent-workflows/commit/29ab53e82c6b1526011bfcd4e3bcfdaaca661805))
* **gateway:** refuse a TokenReview that does not name the event audience ([e775673](https://github.com/jayaras/kagent-workflows/commit/e7756738cfd58305940bfbc4cbcc8de8b776c8ef))
* **httpx:** read only Bearer tokens, case-insensitively; correct stale docs ([a00cbf0](https://github.com/jayaras/kagent-workflows/commit/a00cbf02780016f78a2cb46068e2d7ea7be5fac9))
* **httpx:** read only Bearer tokens, case-insensitively; correct stale docs ([6a20a1c](https://github.com/jayaras/kagent-workflows/commit/6a20a1c49d015e817e5238c314b1a4f979cb2de7))
* **load:** use nearest-rank percentiles and stop an endless park ([efac2a3](https://github.com/jayaras/kagent-workflows/commit/efac2a3ed38dd5c235a6130fa4fe351023ed7ecf))
* **skill:** document Kubernetes callers of direct sources, check Required against the CRDs ([b4dc0cf](https://github.com/jayaras/kagent-workflows/commit/b4dc0cfb1940970fe8ca1c471eba1a4ff3135b96))
* **skill:** document Kubernetes callers of direct sources, check Required against the CRDs ([8b0cee3](https://github.com/jayaras/kagent-workflows/commit/8b0cee3319caffcb957fd4a9d3962337a1d04446))

## [0.6.1](https://github.com/jayaras/kagent-workflows/compare/v0.6.0...v0.6.1) (2026-11-12)


### Bug Fixes

* **authoring:** check proposals against the CRD schema before landing them ([f34f245](https://github.com/jayaras/kagent-workflows/commit/f34f245aac9ac2b29bdb9abcca77c0d8980059c1))
* **authoring:** check proposals against the CRD schema before landing them ([df64a4a](https://github.com/jayaras/kagent-workflows/commit/df64a4af836947edd07551ff4df118eee64017eb))

## [0.6.0](https://github.com/jayaras/kagent-workflows/compare/v0.5.1...v0.6.0) (2026-11-12)


### Features

* name the task in human-task notifications, and set the webhook from the chart ([1bc31b2](https://github.com/jayaras/kagent-workflows/commit/1bc31b27e52351518eadc787627b79cc0d905e01))
* name the task in human-task notifications, and set the webhook from the chart ([8f263d9](https://github.com/jayaras/kagent-workflows/commit/8f263d9ca84d7f845c52204eb948504668c59ee3))

## [0.5.1](https://github.com/jayaras/kagent-workflows/compare/v0.5.0...v0.5.1) (2026-11-12)


### Bug Fixes

* **engine:** cancel an agent task opened while its step was being cancelled ([16e9920](https://github.com/jayaras/kagent-workflows/commit/16e99206467ed340121183c6bed7fd97f6bb9b0c))
* **engine:** cancel an agent task opened while its step was being cancelled ([ce0d8e5](https://github.com/jayaras/kagent-workflows/commit/ce0d8e54c87cb5ceb1d5713d4f4260a963e8ba53))

## [0.5.0](https://github.com/jayaras/kagent-workflows/compare/v0.4.1...v0.5.0) (2026-11-12)


### Features

* **chart:** switches to turn off the controller, worker and server ([f260dcd](https://github.com/jayaras/kagent-workflows/commit/f260dcd593b4bd37670bbf9262c43e049f24715b))
* **chart:** switches to turn off the controller, worker and server ([b24969d](https://github.com/jayaras/kagent-workflows/commit/b24969d019626c46d413887dd9e794303779d8f9))

## [0.4.1](https://github.com/jayaras/kagent-workflows/compare/v0.4.0...v0.4.1) (2026-11-12)


### Bug Fixes

* **authoring:** refuse a step with no policy when its agent needs tool approvals ([7a4a29a](https://github.com/jayaras/kagent-workflows/commit/7a4a29ad6c300d27c0d5dacdac02c6a6ab0586f9))
* **authoring:** refuse a step with no policy when its agent needs tool approvals ([45113c0](https://github.com/jayaras/kagent-workflows/commit/45113c00201256f2fcf821922d62ccf1e14dd021)), closes [#73](https://github.com/jayaras/kagent-workflows/issues/73)
* **examples:** give agent-facing MCP URLs their full cluster.local name ([a2d01ae](https://github.com/jayaras/kagent-workflows/commit/a2d01ae5aa47676ea4e44832bbf5495536e51588))
* **examples:** give agent-facing MCP URLs their full cluster.local name ([35dc1f8](https://github.com/jayaras/kagent-workflows/commit/35dc1f88df953758ba7cfbeaf5a87cf9a9df85cc))

## [0.4.0](https://github.com/jayaras/kagent-workflows/compare/v0.3.1...v0.4.0) (2026-11-11)


### Features

* **authoring:** applyTool and proposeTool for agent-authored RemoteMCPServers ([4f86b46](https://github.com/jayaras/kagent-workflows/commit/4f86b468660e3950796450f64ab0796cb7de8e18))
* **authoring:** applyTool and proposeTool for agent-authored RemoteMCPServers ([67df029](https://github.com/jayaras/kagent-workflows/commit/67df0293bda605fb00a4990acacbbbbde5c4bbbb))
* **authoring:** GitOps mode that proposes watches as pull requests ([f28ce9f](https://github.com/jayaras/kagent-workflows/commit/f28ce9fed72678784923ff9397bf504428aa28ed))
* **authoring:** GitOps mode that proposes watches as pull requests ([061be88](https://github.com/jayaras/kagent-workflows/commit/061be88737d4d599224c2a67a329835a9477bf0f))
* **chart:** run GitOps authoring as its own Deployment ([31d493a](https://github.com/jayaras/kagent-workflows/commit/31d493a590704d4d3235a357677dab1010b9bc12))
* make the session idle budget a setting each run pins ([42f7af9](https://github.com/jayaras/kagent-workflows/commit/42f7af91746ff717e8d5911c6f9e9845499677bc)), closes [#40](https://github.com/jayaras/kagent-workflows/issues/40)
* **observability:** log failed runs, alert on overdue waits, add a failed-run runbook ([8049039](https://github.com/jayaras/kagent-workflows/commit/8049039a473eaf4638e26257ee3f34dfdf42c387))


### Bug Fixes

* **authoring:** keep GitOps proposals inside the directory and clean up withdrawn ones ([df4d3f3](https://github.com/jayaras/kagent-workflows/commit/df4d3f354e6eba240ed5452e0c3411b61152e58b))
* **authoring:** refuse headers and URL userinfo on authored tools ([4480f19](https://github.com/jayaras/kagent-workflows/commit/4480f19a6aa8d7b880bca9d0957531cd0e74b9ba))
* **chart:** refuse both authoring modes in one release, and require a protected target branch ([8d43b59](https://github.com/jayaras/kagent-workflows/commit/8d43b595c052c85060a7ed3b99cbc554ad79cc0c))
* **deps:** build with Go 1.27.4 for GO-2026-6859 ([04fef8e](https://github.com/jayaras/kagent-workflows/commit/04fef8e1146d997c6b92f7423c86087a01649cd2))
* **engine:** close an agent step's human task before the step times out ([6d136a8](https://github.com/jayaras/kagent-workflows/commit/6d136a8f8be5ee1939c1c2321ee2129910642c87))
* pin a session idle budget per run and close tool approvals before the step times out ([2bd7c43](https://github.com/jayaras/kagent-workflows/commit/2bd7c439a601495d74ef6ce88612757ac9a6f297))

## [0.3.1](https://github.com/jayaras/kagent-workflows/compare/v0.3.0...v0.3.1) (2026-11-10)


### Bug Fixes

* **kagent:** send a step's data as a labelled text part ([9779213](https://github.com/jayaras/kagent-workflows/commit/977921303bd3564c9f09db4a471e2b5256e137f8))
* **kagent:** send a step's data as a labelled text part ([323dd05](https://github.com/jayaras/kagent-workflows/commit/323dd05291f5e67e6ba2e4a6010b736130639c0e))

## [0.3.0](https://github.com/jayaras/kagent-workflows/compare/v0.2.0...v0.3.0) (2026-11-10)


### Features

* **api:** add the parallel and forEach steps to the Workflow CRD ([1451038](https://github.com/jayaras/kagent-workflows/commit/14510382365739b1f9694e65df559b226ab285a7))
* **api:** parallel and forEach steps in the CRD, IR and compiler ([6fc9e14](https://github.com/jayaras/kagent-workflows/commit/6fc9e1420e1e3695d3f2c951e94c8cb955736413))
* cap a forEach at 200 items, from the measured events per item ([2696b4d](https://github.com/jayaras/kagent-workflows/commit/2696b4dc4d1f4f35fd7864e01ded35dccd078a5e))
* **compiler:** scope rules, unique names and item for parallel and forEach ([13dbb70](https://github.com/jayaras/kagent-workflows/commit/13dbb7056ed712c11945e5ad428027617df1fa33))
* **engine:** run parallel and forEach steps ([3c61662](https://github.com/jayaras/kagent-workflows/commit/3c6166283aac96bc11d378fdc85273696a5d0553))
* **engine:** run parallel and forEach steps within their limits ([51c2b21](https://github.com/jayaras/kagent-workflows/commit/51c2b21eb504872c68a48d0c6afda48b4b106436))
* **engine:** wait for events inside a forEach or parallel ([8409e2e](https://github.com/jayaras/kagent-workflows/commit/8409e2ef3340d17fb830544ab631d5001489eb22))
* **engine:** wait for events inside a forEach or parallel ([eabb260](https://github.com/jayaras/kagent-workflows/commit/eabb2601b2c2a479c4a51d1b125efda5f0bab781))
* show the forEach item on human tasks and cap the worker's activities ([1f808ec](https://github.com/jayaras/kagent-workflows/commit/1f808eca44847542bef99309672b1159fddb87fb))


### Bug Fixes

* **compiler:** reject a forEach concurrency outside 1 to 50 ([a0384b5](https://github.com/jayaras/kagent-workflows/commit/a0384b5544737d80b79d1d9b36acffcc8179c94e))
* **engine:** a failed Subscribe lets the next wait on its key subscribe ([8d36fb2](https://github.com/jayaras/kagent-workflows/commit/8d36fb25837adc78e7b93992fce607da9da09fa4))
* **engine:** harden parallel and forEach before they ship ([e0d2753](https://github.com/jayaras/kagent-workflows/commit/e0d27538af15acbe9a01c4c29d624c7241df04d4))
* **engine:** start no queued item after a fan-out is cancelled ([37f3ddf](https://github.com/jayaras/kagent-workflows/commit/37f3ddf655c3510521ae8d819017affea78d254d))
* **engine:** subscribe once per mailbox however many waits share its key ([054b90c](https://github.com/jayaras/kagent-workflows/commit/054b90c2f0977b80dd27429599f7acf89077a458))

## [0.2.0](https://github.com/jayaras/kagent-workflows/compare/v0.1.0...v0.2.0) (2026-11-10)


### Features

* **api:** add the waitEvent step and EventSource correlation ([3983395](https://github.com/jayaras/kagent-workflows/commit/3983395b2e81f8ffa32428bc96d8d867f51b24e2))
* **api:** waitEvent step and EventSource correlation ([a6f08d5](https://github.com/jayaras/kagent-workflows/commit/a6f08d51b2e28be9ac8cd2bf6a1f28f9a1eae29e))
* **controller:** check each wait's EventSource and correlation key ([a894cb7](https://github.com/jayaras/kagent-workflows/commit/a894cb7d6a0ce8da95f51b5f39c7b67ca8e7eb47))
* **engine:** add EventMailbox_v1 and deliver events to it ([82b0302](https://github.com/jayaras/kagent-workflows/commit/82b0302a46774182686f07b02b4c20eadcfb3471))
* **engine:** cap the mailbox buffer at 100 events and 1 MB ([eb13dde](https://github.com/jayaras/kagent-workflows/commit/eb13ddee89b72cf1a355f65ebdc19569a5b2834e))
* **engine:** EventMailbox_v1 and the waitEvent step ([ad92355](https://github.com/jayaras/kagent-workflows/commit/ad92355088d52ee2c6f82ec5bd746c96b0f74466))
* **engine:** run waitEvent steps in WorkflowRun ([ed9d05f](https://github.com/jayaras/kagent-workflows/commit/ed9d05f6e284bdb06bb2629ca467b9b2925b867f))
* **examples:** pull request review that waits for GitHub Actions ([38437c2](https://github.com/jayaras/kagent-workflows/commit/38437c2769bdd96e6354beab00c84129f63b738d))
* **examples:** wait for GitHub Actions in the pull request review demo ([e247216](https://github.com/jayaras/kagent-workflows/commit/e2472163810c98b35de7ffad6b33465194e09bcb))
* **gateway:** deliver correlated events to mailboxes ([32de3b8](https://github.com/jayaras/kagent-workflows/commit/32de3b88bf84b725e34b334efbbd07b5cb037661))
* keep large payloads out of history with Temporal external storage ([d7409ec](https://github.com/jayaras/kagent-workflows/commit/d7409ecb9062380e34ffabbc74a89af5c7f62b04))
* keep large payloads out of history with Temporal external storage ([2b5e02f](https://github.com/jayaras/kagent-workflows/commit/2b5e02f97447928079198756c75efaeb6e5c8949))
* **metrics:** count open and overdue waits, and document waitEvent ([023bd20](https://github.com/jayaras/kagent-workflows/commit/023bd207e31ee11889f3d7df2983192f9e06a652))
* waitEvent reference check, wait gauges and the race test ([26b8738](https://github.com/jayaras/kagent-workflows/commit/26b8738d52ec7efe2f70e6f16d92c0f1fb1b5102))


### Bug Fixes

* **api:** accept a correlation retention of 0s ([7df8eb8](https://github.com/jayaras/kagent-workflows/commit/7df8eb8fbc1d619dc072183d61e0ca6e8e198666))
* **controller:** report a wait whose correlation key does not compile ([68c0eb6](https://github.com/jayaras/kagent-workflows/commit/68c0eb61a7154cfcd4bf65b9755738392aac735a))
* **engine:** keep a subscription alive while Subscribe retries ([1016705](https://github.com/jayaras/kagent-workflows/commit/10167059d41d0746bdd664b63f5ae73d737108e3))
* **gateway:** carry the event once per dispatch and cap key values at 10 ([2b2a1c7](https://github.com/jayaras/kagent-workflows/commit/2b2a1c7bc108c7f471d581db4523356f5e84dae9))
* **wait-event:** bound untrusted events and check correlation keys ([782cb5b](https://github.com/jayaras/kagent-workflows/commit/782cb5b6e11bc3af8d68af57ef2a44a7a94f01cf))

## 0.1.0 (2026-11-09)


### ⚠ BREAKING CHANGES

* **chart:** set server.namespaces instead of server.secretNamespaces.
* **api:** schedule source on WorkflowTrigger
* **expr:** one condition dialect, one template matcher, JSON for maps
* **ir:** step kind discriminator and policies inlined at compile time
* **api:** typed enums, CRD-owned shape rules, and agent.policy
* **engine:** retry an agent step only when another session could succeed
* **engine:** AwaitTask returns a typed outcome and fails unservable tasks itself

### Features

* **api:** a NATS JetStream EventSource ([2d8386e](https://github.com/jayaras/kagent-workflows/commit/2d8386e62662505f6d266cbb31e242d23a673d09))
* **api:** schedule source on WorkflowTrigger ([6101aa7](https://github.com/jayaras/kagent-workflows/commit/6101aa7d5f7a0dbecd959f246e258eeff61ea000))
* **authoring:** MCP server that lets agents apply workflows under a human gate ([f514a62](https://github.com/jayaras/kagent-workflows/commit/f514a62851acc5ac7d15a2d5bab0ad359a46bafa))
* **authoring:** parse, stamp and compile a watch ([5d9b6c5](https://github.com/jayaras/kagent-workflows/commit/5d9b6c504e31120d5c1fc575c5bcb18845eadf84))
* **authoring:** serve the MCP tools and gate each trigger behind an approval ([059667a](https://github.com/jayaras/kagent-workflows/commit/059667a4548201c59af5f012f1554b6196efa244))
* **chart:** a Helm chart for the three processes ([d3f79ed](https://github.com/jayaras/kagent-workflows/commit/d3f79ed7f3a04c2d938bee41352aa2ee0f3326d0))
* **chart:** add the authoring Deployment, its Role and an admission policy ([574d72d](https://github.com/jayaras/kagent-workflows/commit/574d72daae8527c783f1bf29aad982a0217809ab))
* **chart:** install kagent-workflows with a Helm chart ([1d1dde6](https://github.com/jayaras/kagent-workflows/commit/1d1dde67f1c18740a142bfdc9bab91f6a7d7b2f4))
* **chart:** rename server.secretNamespaces to server.namespaces ([17c8fa8](https://github.com/jayaras/kagent-workflows/commit/17c8fa8c03633919ae1caa69c934878202055a9b))
* **cmd:** log why the process stopped ([558ee34](https://github.com/jayaras/kagent-workflows/commit/558ee34559a8632553805bac4569f854ab3a4159))
* **compiler:** compile WorkflowTriggers and report a Compiled condition ([6e536c0](https://github.com/jayaras/kagent-workflows/commit/6e536c0ab6b84c3452fb9c6f53769550639f70f3))
* **controller:** reconcile Temporal Schedules for schedule sources ([95e1976](https://github.com/jayaras/kagent-workflows/commit/95e19764f86a0960e109ca3b1bf851a89311a163))
* **controller:** record the schedule IDs a trigger holds in its status ([3346522](https://github.com/jayaras/kagent-workflows/commit/3346522e1ea56866d2450a1df8423efb7ce09945))
* **engine:** human tasks carry search attributes and a memo ([a3eaf66](https://github.com/jayaras/kagent-workflows/commit/a3eaf66fc2c2f41fdf270d7783d90dba0f62081a))
* **engine:** run, step, human-task and kagent-call metrics ([ab37819](https://github.com/jayaras/kagent-workflows/commit/ab378198f8787c918c7181a6625f4a6c41fb86b5))
* **gateway,inbox:** event, response and open-task metrics ([84e12e7](https://github.com/jayaras/kagent-workflows/commit/84e12e7df1c0b046a924de0d8c9b6d153543204d))
* **gateway:** consume JetStream sources with explicit acks ([77cc272](https://github.com/jayaras/kagent-workflows/commit/77cc2720a255cb14c95c72c4f51c2a744b803c63))
* **gateway:** ignore schedule sources when matching events ([3277b06](https://github.com/jayaras/kagent-workflows/commit/3277b06ab43d9ca62c6637643c7432538f2b2c3a))
* **inbox:** count overdue human tasks ([56b12f4](https://github.com/jayaras/kagent-workflows/commit/56b12f4ae008133fe87253f3e6905ad4b6f00e13))
* **inbox:** list tasks with one query ([d62268f](https://github.com/jayaras/kagent-workflows/commit/d62268fb1839cc7d21c66bef67711ffa206742a6))
* **inbox:** list tasks with one query on search attributes ([3079423](https://github.com/jayaras/kagent-workflows/commit/3079423572b37d55d2bf4887b2fa973f782e85b4))
* **kagent:** generate the AgentIdentityService message types ([b2db6ff](https://github.com/jayaras/kagent-workflows/commit/b2db6ff5dc0f994b0f62c7fd8c4f1d8c5d1182df))
* **logs:** source locations and Temporal-tagged activity logs ([2660824](https://github.com/jayaras/kagent-workflows/commit/26608249143abfea67eb453ec5297a5cc329c22a))
* metrics endpoints and correlated logs ([f7b5782](https://github.com/jayaras/kagent-workflows/commit/f7b5782af246f7db863f45e23058662a830e7880))
* **metrics:** one metrics and health endpoint per process ([3365d3b](https://github.com/jayaras/kagent-workflows/commit/3365d3b791eb9ff92d66e487c3da4556e30c39e0))
* NATS JetStream event source ([b2190cf](https://github.com/jayaras/kagent-workflows/commit/b2190cfe977861eb7325416e3923b6e23070f2ee))
* **skills:** authoring skill for Workflow, WorkflowTrigger and EventSource ([e98fd58](https://github.com/jayaras/kagent-workflows/commit/e98fd5858bd848613c3ba3e2aa775e47db6f4897))
* **skills:** authoring skill for Workflow, WorkflowTrigger and EventSource ([3ee019c](https://github.com/jayaras/kagent-workflows/commit/3ee019c4bc4aa009f4f83f37fc1b1c723306be30))
* **tracing:** export spans when an OTLP endpoint is set ([fa2dd01](https://github.com/jayaras/kagent-workflows/commit/fa2dd015ed6fad53414d25d4b0692b1bc3c43676))
* **tracing:** one trace from event to kagent call ([4420c2f](https://github.com/jayaras/kagent-workflows/commit/4420c2f2d538488417e9da7acf76e52806a8ec1a))
* **tracing:** spans for HTTP in and out ([dcf741b](https://github.com/jayaras/kagent-workflows/commit/dcf741be06a12732b5b7fe923334e52af7b18a94))


### Bug Fixes

* **chart:** name a maintainer for chart-testing ([a0ed071](https://github.com/jayaras/kagent-workflows/commit/a0ed07198dcb290a72a54840dddbc29c4d0cbf93))
* **chart:** select alerts and dashboards by the pods' name label ([164230a](https://github.com/jayaras/kagent-workflows/commit/164230a02cbb62d446c464fc22c8565c9971c09d))
* **engine:** a null agent reply gives empty data ([7dc7ff1](https://github.com/jayaras/kagent-workflows/commit/7dc7ff1cb544157d7c8a7ff92ff018f2cf245e48))
* **engine:** a step's output.data is always a map ([dd3eed2](https://github.com/jayaras/kagent-workflows/commit/dd3eed20e9f4afef96aebb6a356a0a5ce0545cc8))
* **engine:** bound the cancel of a locked session ([a28a951](https://github.com/jayaras/kagent-workflows/commit/a28a95130ccdbc5d870901d7cf32e7366acf4097))
* **engine:** keep the decision while a session is locked ([82d0ed5](https://github.com/jayaras/kagent-workflows/commit/82d0ed5d4aa9cf14acb893939ab1c16d7a180d20))
* **engine:** mark the poll retry as benign ([1cde2c6](https://github.com/jayaras/kagent-workflows/commit/1cde2c6965e7f2d9de99f8563e4981c41a9f04cf))
* **engine:** mark the poll retry as benign ([6b90e95](https://github.com/jayaras/kagent-workflows/commit/6b90e958631f44fa73ab385b728e9809789c69c5))
* **engine:** read JSON the agent wrapped in a code fence ([4f1c495](https://github.com/jayaras/kagent-workflows/commit/4f1c495bfdd3e622bde622805a72ee784aeed374))
* fenced JSON replies and a safe example output ([5ea3738](https://github.com/jayaras/kagent-workflows/commit/5ea3738d3026786e2bedd7f8d2fa8956b73f7c2a))
* **gateway:** keep the source labels on a webhook failure after lookup ([a1ec8c7](https://github.com/jayaras/kagent-workflows/commit/a1ec8c76ce254a8899bba7114dd5119fd4f5ce6a))
* **inbox:** list runs without ORDER BY ([da5eae7](https://github.com/jayaras/kagent-workflows/commit/da5eae7e47df5fa408ce55e294e82b1092e885b0))
* **inbox:** read every page of executions ([0523f00](https://github.com/jayaras/kagent-workflows/commit/0523f0033f56809ef60c053c00d395da2651433f))
* **kagent:** tell a locked session from an ended task ([27e60e8](https://github.com/jayaras/kagent-workflows/commit/27e60e8c17bb9e8a23418f5e7c6c55af5b762435))
* keep the human's decision while a kagent session is locked ([8d65d60](https://github.com/jayaras/kagent-workflows/commit/8d65d606340c1b616aec1c05781f5ff55399ea3a))
* **metricstest:** Value sums every matching series ([19f9c82](https://github.com/jayaras/kagent-workflows/commit/19f9c8211444b38456849fa999f976df2f09d15f))
* **skills:** correct the skill where it disagreed with the engine and gateway ([c3985ca](https://github.com/jayaras/kagent-workflows/commit/c3985ca27efcd761ca7edb3310ee6483e70736de))


### Code Refactoring

* **api:** typed enums, CRD-owned shape rules, and agent.policy ([a5e059b](https://github.com/jayaras/kagent-workflows/commit/a5e059b694544e58cf23b450544f68170a266e5a))
* **engine:** AwaitTask returns a typed outcome and fails unservable tasks itself ([e279bd3](https://github.com/jayaras/kagent-workflows/commit/e279bd3354c72fe4fcb89057433fd88f6b774c66))
* **engine:** retry an agent step only when another session could succeed ([f11be1d](https://github.com/jayaras/kagent-workflows/commit/f11be1df7e1158ecd8a1687bd1960179ad364253))
* **expr:** one condition dialect, one template matcher, JSON for maps ([9c04c42](https://github.com/jayaras/kagent-workflows/commit/9c04c4287e8f1f5ef1de20ef5fafafba17a00c8d))
* **ir:** step kind discriminator and policies inlined at compile time ([f6c0230](https://github.com/jayaras/kagent-workflows/commit/f6c023090ee78435c97a491aa63c25d6248a2793))
