# Changelog

## [0.27.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.26.0...v0.27.0) (2026-12-22)


### ⚠ BREAKING CHANGES

* **compiler:** a stage may have at most 50 transitions in next. The API server and the compiler refuse a stage with more, which compiled before.
* **compiler:** the stage history budget counts 40 events for each attempt that an agent step's retry.maxAttempts allows, where it counted 40 per visit. A graph that compiled before may now fail. A forEach stage whose agent step sets retry.maxAttempts of 2 or more always fails, because one visit counts 200 items of 2 attempts at 40 events each, 16,000 events in all.

### Features

* **engine:** run a conversation with an agent as a workflow ([0a22168](https://github.com/kworkflow-dev/kworkflow/commit/0a22168c00988af7d654ee5438566bade30adc0b))
* **engine:** run a conversation with an agent as a workflow ([19674c0](https://github.com/kworkflow-dev/kworkflow/commit/19674c086c1dfb689af68f9eacb1d76049642141)), refs [#129](https://github.com/kworkflow-dev/kworkflow/issues/129)
* **slack:** add a Slack bridge with a thread per run ([103369f](https://github.com/kworkflow-dev/kworkflow/commit/103369fe543b19cfdefa83a0b70995b73879623b))
* **slack:** add a Slack bridge with a thread per run ([38e0397](https://github.com/kworkflow-dev/kworkflow/commit/38e0397be823436de2e44708b40b10e2b8940ed8))
* **slack:** trace polls and Slack events into the inbox ([c8183fe](https://github.com/kworkflow-dev/kworkflow/commit/c8183fec255caba5e99db631847d659860e78d38))


### Bug Fixes

* **authoring:** check a GitOps file against the CRD schema ([87ee7ae](https://github.com/kworkflow-dev/kworkflow/commit/87ee7ae68bc71bcdf80132ddebbc6a0cc9e485b2))
* **authoring:** close a tool approval withdrawn during CheckNamespace and wait for an old worker's write ([d036ed8](https://github.com/kworkflow-dev/kworkflow/commit/d036ed8dd2c06658b0ab26947f262553d5835a37))
* **authoring:** close a withdrawn tool approval at once and fall back for old workers ([21761ab](https://github.com/kworkflow-dev/kworkflow/commit/21761abf42a9d38e930a19158ff2941ab1e9841c))
* **authoring:** close the open approval before an apply writes the trigger ([676165b](https://github.com/kworkflow-dev/kworkflow/commit/676165b2770929c72c502f98c562d019f5f61ac3))
* **authoring:** close the open approval before an apply writes the trigger ([8af5f37](https://github.com/kworkflow-dev/kworkflow/commit/8af5f37f804e44ada0520466fe7750b0403ec619)), refs [#146](https://github.com/kworkflow-dev/kworkflow/issues/146)
* **authoring:** count a trigger whose approval waits against maxTriggersPerAgent ([51705d5](https://github.com/kworkflow-dev/kworkflow/commit/51705d51c6311eeb2d4d756b1ff50084f1d297e1))
* **authoring:** count an agent's live triggers one apply at a time ([cca7969](https://github.com/kworkflow-dev/kworkflow/commit/cca7969d8fc1c1610871d28baace1d19260c2198))
* **authoring:** count an agent's live triggers one apply at a time ([195cc4a](https://github.com/kworkflow-dev/kworkflow/commit/195cc4a68f931fb74c355ad020a73ebc223a61a9)), refs [#15](https://github.com/kworkflow-dev/kworkflow/issues/15)
* **authoring:** hold senders and starters to the policy's assignees ([aa53774](https://github.com/kworkflow-dev/kworkflow/commit/aa53774ddcb3c3ee907f04fffe15cca00c502859))
* **authoring:** hold senders and starters to the policy's assignees ([8073209](https://github.com/kworkflow-dev/kworkflow/commit/80732095885cad45d2ae28c8a603493fbd8085ed)), refs [#108](https://github.com/kworkflow-dev/kworkflow/issues/108)
* **authoring:** wait instead of terminating when an old worker's write can't be ruled out ([a005f17](https://github.com/kworkflow-dev/kworkflow/commit/a005f1711e04fb3eadcf1bdd651de8de0cffc347))
* **authoring:** withdraw a tool approval before deleteTool or applyTool acts ([016c0dd](https://github.com/kworkflow-dev/kworkflow/commit/016c0dd02751ab809b79f44f9a0e615f45aab29f))
* **authoring:** withdraw a tool approval before deleteTool or applyTool acts ([a6b20e6](https://github.com/kworkflow-dev/kworkflow/commit/a6b20e6ba669ef5afb5a0c12feb65297ca9552aa)), refs [#145](https://github.com/kworkflow-dev/kworkflow/issues/145)
* **chart:** a scrape gap no longer fires the drop alerts, and panels show a first drop ([d4eb1a7](https://github.com/kworkflow-dev/kworkflow/commit/d4eb1a70c60eaeb6d49879431e8a2b56bbd411d3))
* **chart:** grant get and update on the controller's Lease only ([0bd9198](https://github.com/kworkflow-dev/kworkflow/commit/0bd91981d3387d24e0045ce0bb62f5f98544cdce)), refs [#141](https://github.com/kworkflow-dev/kworkflow/issues/141)
* **chart:** render a percent sign in an assignee's name as written ([5984fe4](https://github.com/kworkflow-dev/kworkflow/commit/5984fe4bb7ae0aafd4894db955316171edb36438))
* **chart:** say which restarts the drop alerts miss, and keep the lane panel on increase() ([4d0e6a7](https://github.com/kworkflow-dev/kworkflow/commit/4d0e6a72bcd95dba63fb726a57d39eff883215f1))
* **chart:** the drop panels look back a day for a new series, like the alerts ([6bb36ca](https://github.com/kworkflow-dev/kworkflow/commit/6bb36cac4214d83f2726619f6d21cecc32151d91))
* **chart:** the lane alert and panel survive a new pod on an old pod's IP ([4e800bf](https://github.com/kworkflow-dev/kworkflow/commit/4e800bf8181c073cd3c91883961942ef77184673))
* **chart:** the lane alert fires for a new series without up ([f63433b](https://github.com/kworkflow-dev/kworkflow/commit/f63433b7d3d638b109645bcade37779287f60d8c))
* **compiler:** cap a stage's next at 50 transitions ([179318d](https://github.com/kworkflow-dev/kworkflow/commit/179318d769dfba39191da415b224b41e458bad11))
* **compiler:** check the history budget and next before the graph ([9f35367](https://github.com/kworkflow-dev/kworkflow/commit/9f353676f55be5f319566af992e3a14a12caca62))
* **compiler:** count each agent attempt in the stage history budget ([66516d2](https://github.com/kworkflow-dev/kworkflow/commit/66516d28f5f91b738e410ddadb7899abecb7cba9)), refs [#110](https://github.com/kworkflow-dev/kworkflow/issues/110)
* **compiler:** count each parallel branch in the history budget ([52bbc31](https://github.com/kworkflow-dev/kworkflow/commit/52bbc31a537be944bf800f10e6309aca7b4245ff))
* **compiler:** drop the retry.maxAttempts maximum ([3eb8531](https://github.com/kworkflow-dev/kworkflow/commit/3eb85313014511487a6c54d1b5ec26ce36110eb9))
* **compiler:** name the test behind the maxAttempts overflow clamp ([1f630ae](https://github.com/kworkflow-dev/kworkflow/commit/1f630aeb2e50fb4d044885f1d6b01c470cf7fc76))
* **compiler:** refuse a maxVisits out of range in the budget ([1a442b1](https://github.com/kworkflow-dev/kworkflow/commit/1a442b13dd9b7b662250b23d761c06e821c0cc92))
* **compiler:** refuse more stages than the history budget admits ([a45d1dc](https://github.com/kworkflow-dev/kworkflow/commit/a45d1dc686ddc76494b1a2887f7feae3a529ba1b)), refs [#109](https://github.com/kworkflow-dev/kworkflow/issues/109)
* **controller:** a one-shot that fired no longer reads Missed ([8435c8b](https://github.com/kworkflow-dev/kworkflow/commit/8435c8b4c575caf8ae7f79559a0e6c505d2a6693))
* **controller:** a one-shot that fired no longer reads Missed ([3a6952d](https://github.com/kworkflow-dev/kworkflow/commit/3a6952d2d8c8252ace80564a508e9f77ee5c6936)), refs [#142](https://github.com/kworkflow-dev/kworkflow/issues/142)
* **controller:** elect one controller, and write status before every Temporal call ([d4ec90e](https://github.com/kworkflow-dev/kworkflow/commit/d4ec90ec83d42db1b64903ef343c7415c479304c))
* **controller:** elect one controller, and write status before Temporal ([22e55ae](https://github.com/kworkflow-dev/kworkflow/commit/22e55aeebbcd06001dab0c53692c61c32217ea9f)), refs [#141](https://github.com/kworkflow-dev/kworkflow/issues/141)
* **controller:** name the Lease after the release ([d571aba](https://github.com/kworkflow-dev/kworkflow/commit/d571aba6d776a367f5bb2eb1ffcd954d276723a6))
* **controller:** read the Workflow from the API server before a schedule call ([2e8ca45](https://github.com/kworkflow-dev/kworkflow/commit/2e8ca4570ef151a30c9b2928ca6b0906e1dd7de3))
* **controller:** report a failed Workflow read and still honor suspend ([63ce808](https://github.com/kworkflow-dev/kworkflow/commit/63ce808568c84d13897a0a7aba8780de910b9618))
* **controller:** retry a failed Workflow read instead of pausing ([56403e1](https://github.com/kworkflow-dev/kworkflow/commit/56403e12a95c7bb93335f4b34245ed103bbfaeca))
* **controller:** retry a plain-text 404 and bound status writes on failed reads ([13fd8bc](https://github.com/kworkflow-dev/kworkflow/commit/13fd8bcc0115bfd05d8163c010a21d58d3d1c586))
* **controller:** write status before every Temporal call ([864d148](https://github.com/kworkflow-dev/kworkflow/commit/864d148b72eff0e19bb2d678e581d27238d09be0)), refs [#141](https://github.com/kworkflow-dev/kworkflow/issues/141)
* **deps:** update aws-sdk-go-v2 monorepo ([84aa56d](https://github.com/kworkflow-dev/kworkflow/commit/84aa56d3e9079577a53b24754f56fbd00fa904ca))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 69d417b ([09929a1](https://github.com/kworkflow-dev/kworkflow/commit/09929a18e9e587bc1b55ecbc6178b3875dc33a77))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 69d417b ([219e18b](https://github.com/kworkflow-dev/kworkflow/commit/219e18b0ccdeef4f897fa32463ca6a741780b538))
* **engine:** a cancelled joined wait ends at once ([1f9489a](https://github.com/kworkflow-dev/kworkflow/commit/1f9489a9e593269e32b75985179ca7f20aba4b35))
* **engine:** a joined wait subscribes when the Subscribe it joined fails ([56f56f5](https://github.com/kworkflow-dev/kworkflow/commit/56f56f55f63b7f823601b0e2849289e9a23d20e7))
* **engine:** a joined wait subscribes when the Subscribe it joined fails ([fdb66ab](https://github.com/kworkflow-dev/kworkflow/commit/fdb66abbb4b6b1ee0dff2385bbbe0083efc39ee9))
* **engine:** bound a forEach's early subscribes by its timeout, and resubscribe once ([09f9156](https://github.com/kworkflow-dev/kworkflow/commit/09f9156c6c0db00485cb8219503c01974f1d9618))
* **engine:** count only a stage revisit's own results against the limit ([bd8a30d](https://github.com/kworkflow-dev/kworkflow/commit/bd8a30d449401d396e9458a1977af52f6fcba429))
* **engine:** count only a stage revisit's own results against the limit ([e405443](https://github.com/kworkflow-dev/kworkflow/commit/e405443aeb60f3ca79d55d419d86a3cea1e85250)), refs [#135](https://github.com/kworkflow-dev/kworkflow/issues/135)
* **engine:** export kw_dispatch_dropped_total at 0 so a restart's drop fires ([007c5b8](https://github.com/kworkflow-dev/kworkflow/commit/007c5b842e3b39878d0ddf27fff9e68b5fea6d73))
* **engine:** log and count each start or delivery a dispatch drops ([bb76570](https://github.com/kworkflow-dev/kworkflow/commit/bb7657027957360d5e7071e99181980fea761f9d))
* **engine:** log and count each start or delivery a dispatch drops ([d39b12b](https://github.com/kworkflow-dev/kworkflow/commit/d39b12b3a8cc9479076090254c19b6d40cb68a16))
* **engine:** pin an opening's identity and parts before its first attempt ([8429ef2](https://github.com/kworkflow-dev/kworkflow/commit/8429ef23ec53b74514ccd9be96fc3cdbf13d3db0))
* **engine:** pin an opening's identity and parts before its first attempt ([0784428](https://github.com/kworkflow-dev/kworkflow/commit/07844285d36d12772175d1c15e10cf7a09b8b7b1))
* **engine:** refuse a conversation message that names no inbox sender ([46e5567](https://github.com/kworkflow-dev/kworkflow/commit/46e5567cb4248efe3d767fc907b84821be1bbdb8)), refs [#129](https://github.com/kworkflow-dev/kworkflow/issues/129)
* **engine:** run a retried conversation message once across continue-as-new ([2b80323](https://github.com/kworkflow-dev/kworkflow/commit/2b80323cab04f5eab50e345dfdb3ba45c88ff37c)), refs [#129](https://github.com/kworkflow-dev/kworkflow/issues/129)
* **engine:** send the parts the agent takes now, and resend kagent's on a refusal ([f091633](https://github.com/kworkflow-dev/kworkflow/commit/f0916337a6a73f3ad4ccdf6e45751aa191f1c517))
* **gateway:** bound the shutdown wait for NATS settles to acceptTimeout ([3b386f3](https://github.com/kworkflow-dev/kworkflow/commit/3b386f325038785a12da9174160d733b36432e7f)), refs [#137](https://github.com/kworkflow-dev/kworkflow/issues/137)
* **gateway:** count a start canceled by a shutdown as an outage ([2be8746](https://github.com/kworkflow-dev/kworkflow/commit/2be874657a6da75258e47dc5f0d49ccf8bd80e02))
* **gateway:** count a start canceled by a shutdown as an outage ([c7d700c](https://github.com/kworkflow-dev/kworkflow/commit/c7d700cc25b1d08719e895509fda06c9c05a2fd0)), refs [#134](https://github.com/kworkflow-dev/kworkflow/issues/134)
* **gateway:** count Temporal throttling as an outage ([2fb4078](https://github.com/kworkflow-dev/kworkflow/commit/2fb40785af661bd8f1af958707d8c5ca4d480573))
* **gateway:** count Temporal throttling as an outage ([699d582](https://github.com/kworkflow-dev/kworkflow/commit/699d582cd92fffd5604a9b74dec661e13f271d91)), refs [#28](https://github.com/kworkflow-dev/kworkflow/issues/28)
* **gateway:** wait for each stopped consumer's settle before Run returns ([3aab4d6](https://github.com/kworkflow-dev/kworkflow/commit/3aab4d64753be2b4b128d5c675768e144eaac292))
* **gateway:** wait for each stopped consumer's settle before Run returns ([1018373](https://github.com/kworkflow-dev/kworkflow/commit/10183737e6dabaf6612da8ce2d7110bae39de0cc)), refs [#137](https://github.com/kworkflow-dev/kworkflow/issues/137)
* **slack:** attribute a click's note correctly, and read runs that their own channel's list left out ([e93f8e2](https://github.com/kworkflow-dev/kworkflow/commit/e93f8e2c27e69343bd8d94d942530e9a11ae1741))
* **slack:** forget closed threads on time, retry refused notes, and note inbox decisions ([d07a07e](https://github.com/kworkflow-dev/kworkflow/commit/d07a07e93d6905730482843cc19b0476ecde59cf))
* **slack:** keep a thread through a read miss, post notes after close, and say a task is no longer open ([e66d4ba](https://github.com/kworkflow-dev/kworkflow/commit/e66d4badde16e6506fa418bd0fbf790a50621e24))
* **slack:** map every action to the user's own workspace, and post each decision once ([624c047](https://github.com/kworkflow-dev/kworkflow/commit/624c047dc3e706c692530992fc98ffb8a6bf52ab))
* **slack:** note a click on a task whose post failed, and bound Slack calls ([7268afa](https://github.com/kworkflow-dev/kworkflow/commit/7268afa568e34f7afd3351d119262bdfd2a1db77))
* **slack:** note a task clicked before its post returns or while its run closes ([bb9ad18](https://github.com/kworkflow-dev/kworkflow/commit/bb9ad1895b2183355fecedcd8219645cd0f3e308))
* **slack:** post tasks of runs that started before the bridge, once ([7521f74](https://github.com/kworkflow-dev/kworkflow/commit/7521f74ba41d743d24dbc2179c26018a79fd2ee8))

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
