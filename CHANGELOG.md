# Changelog

## [0.39.0-alpha.18](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.17...v0.39.0-alpha.18) (2027-01-02)


### Bug Fixes

* **engine:** count a new version of a document when only an indent changes ([8ac3298](https://github.com/kworkflow-dev/kworkflow/commit/8ac3298d92bd1637dfc9227c7532f6bd07d30069))
* **engine:** count a new version of a document when only an indent changes ([3bd58e3](https://github.com/kworkflow-dev/kworkflow/commit/3bd58e35468164912acdd8024fdbe9d271575498)), refs [#509](https://github.com/kworkflow-dev/kworkflow/issues/509)

## [0.39.0-alpha.17](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.16...v0.39.0-alpha.17) (2027-01-02)


### Features

* **api:** let a Workflow declare its inputs ([3a992f9](https://github.com/kworkflow-dev/kworkflow/commit/3a992f9ca773f2d8835f24a7e62cf27fb089e87c))
* **slack:** start a run from a button under the bot's newest reply ([f8cdfa6](https://github.com/kworkflow-dev/kworkflow/commit/f8cdfa6c940ecbc6e95a48fe14cc418738e122ee))
* **slack:** start a run from a button under the bot's newest reply ([c4b59bc](https://github.com/kworkflow-dev/kworkflow/commit/c4b59bcbbb1676d98f3c37b5b44a61282276d883))


### Bug Fixes

* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 7f1884f ([a808911](https://github.com/kworkflow-dev/kworkflow/commit/a8089114dcc271e3d4fe3f2630603803bbb8ea92))

## [0.39.0-alpha.16](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.15...v0.39.0-alpha.16) (2027-01-02)


### ⚠ BREAKING CHANGES

* **chat:** a run's thread changes a message that it didn't change before, and has a new timer. Threads that are open must finish or be cancelled before the upgrade.
* **engine:** A question that is open during the upgrade loses its answer, so let open runs finish or cancel them first.
* **slack:** rename connectByEmail to connect in a hand-made bridge config. The chart writes it.
* **people:** the source, externalID, displayName and members of a Group move into spec.scim, and a Group can't change between users and scim. The new CRD prunes the old fields, and an old Group keeps the name that the push needs, so the push fails until it is deleted. Upgrade in this order: save the Groups that you wrote by hand, upgrade the CRDs and the chart, delete all Groups once, apply the saved ones again in the new shape (users, or spec.scim), and start a sync at the identity provider. From the CRD upgrade until then nobody has these groups, and open approvals that need them can time out.
* **chat:** also for runs without a channel: the opener of a run that somebody asked for in a thread reads the run before it tells the thread, and reads it every 5 seconds while the run hasn't loaded its Workflow. Until the opener tells, that thread holds people's messages, and on a slow read it may ask the opener what it chose. An asked thread that is open at the upgrade, above all one whose Workflow hasn't loaded, must finish or be cancelled first.
* **chat:** the opener of a run that somebody asked for in a thread now reads the run before it tells the thread. Openers of such runs that are open at the upgrade must finish or be cancelled first. chat_asked_opener_v1 is recorded again; the other 10 histories replay unchanged.

### Features

* **api:** let a Workflow show an asked run in a channel of its own ([452a27e](https://github.com/kworkflow-dev/kworkflow/commit/452a27e989b6c8cac00fb44ba2425a788f9c0709))
* **api:** let a Workflow show an asked run in a channel of its own ([0f90215](https://github.com/kworkflow-dev/kworkflow/commit/0f902153c96b431795646e91499b7a09d9b5887c))
* **chart:** let the server add one Slack account for a link ([48ed8dd](https://github.com/kworkflow-dev/kworkflow/commit/48ed8dd7e83b2cde3617afd187ed5c75687997c9))
* **chat:** show an asked run in a channel of its own ([d413f73](https://github.com/kworkflow-dev/kworkflow/commit/d413f73315164261250548f286fa444084c8d690))
* **chat:** show an asked run in a channel of its own ([e59e474](https://github.com/kworkflow-dev/kworkflow/commit/e59e4741cdedb2c69c3405f60065514669de031f))
* **chat:** show in my newest message how the work goes ([68e6694](https://github.com/kworkflow-dev/kworkflow/commit/68e66946c949c3f18f9b8df672585d54f2040656))
* **chat:** show in my newest message how the work goes ([821b18d](https://github.com/kworkflow-dev/kworkflow/commit/821b18d7ee975a17f392a35c3f15dd7208752833))
* **chat:** tell the asking thread when somebody archives a run's channel ([a30d673](https://github.com/kworkflow-dev/kworkflow/commit/a30d673670ddafa3feeac7579e7f14c0517a6af4))
* **chat:** tell the asking thread when somebody archives a run's channel ([601020c](https://github.com/kworkflow-dev/kworkflow/commit/601020c4d95c0f65a3d7fc6789fece35dd486d2d))
* **inbox:** ask whether both accounts are you ([f7451e0](https://github.com/kworkflow-dev/kworkflow/commit/f7451e0b70f1490d51c27dd4e5b2df78d2331ae1))
* **inbox:** connect a Slack account from a link on the page ([dcfb4a4](https://github.com/kworkflow-dev/kworkflow/commit/dcfb4a4843ef860ef82d9ba886e14f1ae89f919a))
* **people:** a Group can list people by name ([f0b1790](https://github.com/kworkflow-dev/kworkflow/commit/f0b1790ffa6553b9f0958511c6bf67918a3689cf))
* **server:** connect a Slack account with a signed link ([22c9926](https://github.com/kworkflow-dev/kworkflow/commit/22c9926d2f9ec3a59dbaf3d40192d3b24b4fb23c))
* **server:** connect a Slack account with a signed link ([b6e7dfc](https://github.com/kworkflow-dev/kworkflow/commit/b6e7dfcae0687d5fd15d8231c9559e646a61a006))
* **slack:** a button that connects your Slack account ([ffbd2e8](https://github.com/kworkflow-dev/kworkflow/commit/ffbd2e847df138dcecff3a52e21dd50835ed2ee8))
* **slackbridge:** know who asked for a run, and link to a channel ([aa7594b](https://github.com/kworkflow-dev/kworkflow/commit/aa7594b62796b78ee687bbce5721611e1108a6ca))
* **slack:** give a run the conversation it was asked for in ([7657673](https://github.com/kworkflow-dev/kworkflow/commit/7657673cb71625f3eabbdc6ea25f6ac334edde9d))
* **slack:** give a run the conversation it was asked for in ([86b9757](https://github.com/kworkflow-dev/kworkflow/commit/86b9757e4bd47bd1a604baed133f61a275707a68))


### Bug Fixes

* **authoring:** leave the escaping of a tree's path to go-github ([cfba325](https://github.com/kworkflow-dev/kworkflow/commit/cfba325c4bd6e0c2ca48f47642e5d7fe4ca99944))
* **chart:** don't fire KworkflowRunsStuck on one replay failure ([e27e7bb](https://github.com/kworkflow-dev/kworkflow/commit/e27e7bbfc8b948cd9bdc22a117081c5de75f2211))
* **chart:** wait 30 minutes before KworkflowRunsStuck fires ([6d84123](https://github.com/kworkflow-dev/kworkflow/commit/6d8412357086859c26456a56f453559cc5fcbdd0))
* **chart:** wait 30 minutes before KworkflowRunsStuck fires ([953453f](https://github.com/kworkflow-dev/kworkflow/commit/953453f9aa88331c4ff5acfc51b1b3c9396ef07c))
* **chart:** warn about editable addresses and refuse a link address without a host ([95e8bc4](https://github.com/kworkflow-dev/kworkflow/commit/95e8bc43004f7f2c6f446b7533434d1b3a0cbae4))
* **chat:** say here in place of this thread, for a channel of its own ([891a0d8](https://github.com/kworkflow-dev/kworkflow/commit/891a0d87b0e3f9774861e92068f4947c7314ab8e))
* **chat:** say here in place of this thread, for a channel of its own ([add2124](https://github.com/kworkflow-dev/kworkflow/commit/add21245ec620b7dc2df98d3fd34970cb34c2a02))
* **chat:** tell both threads of a run's end, and count a run without a channel ([41902cd](https://github.com/kworkflow-dev/kworkflow/commit/41902cdcb209be0faa98db5f5d3897408a026cec))
* **chat:** tell how to stop by a reply, and name another thread or channel ([f5ad6a4](https://github.com/kworkflow-dev/kworkflow/commit/f5ad6a4a9869d76a26b5f765f6417ff84fdbf198))
* **chat:** tell nothing of an archive once the run ended ([8a5ce15](https://github.com/kworkflow-dev/kworkflow/commit/8a5ce1523e3f682210e59c14418ad032c272d08b))
* **deps:** update aws-sdk-go-v2 monorepo ([4b63841](https://github.com/kworkflow-dev/kworkflow/commit/4b638412946dfefd47173e18c348b808899c5d68))
* **deps:** update aws-sdk-go-v2 monorepo ([c44747a](https://github.com/kworkflow-dev/kworkflow/commit/c44747a5e96d9caed0db2b36f68f556c2eca20a7))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 21a899d ([97c3697](https://github.com/kworkflow-dev/kworkflow/commit/97c369790afcfa6a93658fb6e6204f609177b770))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 21a899d ([f654ff8](https://github.com/kworkflow-dev/kworkflow/commit/f654ff87216482f48d3d1fffac1720085acb8d9b))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to b6f40ec ([fa91de3](https://github.com/kworkflow-dev/kworkflow/commit/fa91de3270acfa2a976ae0e5c71b9984538281f1))
* **deps:** update module charm.land/bubbletea/v2 to v2.5.0 ([7b7af91](https://github.com/kworkflow-dev/kworkflow/commit/7b7af91407afeee16fcf368d4f0e32f0603edadb))
* **deps:** update module charm.land/bubbletea/v2 to v2.5.0 ([b15dd98](https://github.com/kworkflow-dev/kworkflow/commit/b15dd983c6946afa66d5195c8dce3bbb16ccf655))
* **deps:** update module github.com/charmbracelet/x/ansi to v0.12.4 ([c748b6b](https://github.com/kworkflow-dev/kworkflow/commit/c748b6b5fe06b0d5a238e6c34070b9a99a89aea9))
* **deps:** update module github.com/google/go-github/v93 to v94 ([b34bab3](https://github.com/kworkflow-dev/kworkflow/commit/b34bab32a66b3982e89754ff3925619656102a48))
* **deps:** update module github.com/google/go-github/v93 to v94 ([d6a19b0](https://github.com/kworkflow-dev/kworkflow/commit/d6a19b0952952ee9c67b330694236db2ee0dcab5))
* **deps:** update module github.com/rs/cors to v1.12.0 ([c6b6cbf](https://github.com/kworkflow-dev/kworkflow/commit/c6b6cbf09447e3dd9e0738837039cb3a1692cec3))
* **deps:** update module github.com/rs/cors to v1.12.0 ([298e56e](https://github.com/kworkflow-dev/kworkflow/commit/298e56ec33c090fd8e9524d72e20f2f50a1eb279))
* **engine:** fail a request with no ID at once again ([4929dd9](https://github.com/kworkflow-dev/kworkflow/commit/4929dd9e3de33748ba1f770ddcb1ab6c6832e7d3))
* **engine:** key pending requests by the pause message ID ([f0b1049](https://github.com/kworkflow-dev/kworkflow/commit/f0b104942c74170b22f59de2883d10a37baf4613))
* **engine:** key pending requests by the pause message ID ([b12d4d3](https://github.com/kworkflow-dev/kworkflow/commit/b12d4d38aa6bfb39cfa1726f4e749e20be8f4f9a))
* **gateway:** read data_base64 in a structured CloudEvent ([c0ea21e](https://github.com/kworkflow-dev/kworkflow/commit/c0ea21e9bf95d647194a92e4a51616cf5ece8b98))
* **gateway:** read data_base64 in a structured CloudEvent ([094b9a2](https://github.com/kworkflow-dev/kworkflow/commit/094b9a232364a657a8bb859125630dbae9196e9e))
* **gateway:** refuse data_base64 bytes that are not UTF-8 ([b4ac8b7](https://github.com/kworkflow-dev/kworkflow/commit/b4ac8b7993367ea3128b6c670bdf6d367d5fc897))
* **inbox:** don't say that no record lists the person beside the link card ([42c6343](https://github.com/kworkflow-dev/kworkflow/commit/42c6343a1794d2f8a506207bfb2926cc5c6bb0e6))
* **inbox:** say how to switch accounts, and keep the link card right in token mode ([d276a97](https://github.com/kworkflow-dev/kworkflow/commit/d276a97ab62f4872aa18959972c8d31bbe2829d1))
* **inbox:** show the reader's own sign-in, and leave no dead end on the link card ([d19de45](https://github.com/kworkflow-dev/kworkflow/commit/d19de45072bcebf2609a53af8aad234d48490330))
* **server:** refuse a SCIM filter, and keep queries out of traces ([ff8ee78](https://github.com/kworkflow-dev/kworkflow/commit/ff8ee78b164dc6f9d8bdf1b725ec3baab5a4a15e))
* **server:** refuse a SCIM filter, and keep queries out of traces ([06b43bd](https://github.com/kworkflow-dev/kworkflow/commit/06b43bd28d13e3c77430d49d8c65761f37c51476))
* **server:** settle the link's outcomes, log a refused write, and test the e2e path ([961fc4c](https://github.com/kworkflow-dev/kworkflow/commit/961fc4cd252b3354f923b446bf80a1692557c05d))
* **slackbridge:** link only to a channel whose whole ID is Slack's ([5a98121](https://github.com/kworkflow-dev/kworkflow/commit/5a98121fc3a03644f954ffc0e063036838f22a0f))
* **slack:** drop the untested case for a server without the route ([db9a955](https://github.com/kworkflow-dev/kworkflow/commit/db9a955ba286b51fda8eba937937ddecd5be1b23))
* **slack:** say nothing started only on the first try that read nothing ([3a967d5](https://github.com/kworkflow-dev/kworkflow/commit/3a967d5ce2705e271e174acc8015e0743aed068d))
* **slack:** say to try again when the try failed, and test the button everywhere ([19abbfc](https://github.com/kworkflow-dev/kworkflow/commit/19abbfc2eda7200a24e8f2aabe0a6ae6819de75a))
* **slack:** say to write the phrase where a command would lose the thread ([8745f3f](https://github.com/kworkflow-dev/kworkflow/commit/8745f3f2f47e46c42395e66a254718f96ef3f416))
* **slack:** tell a person at once when a run can't read its thread ([fe2d3f9](https://github.com/kworkflow-dev/kworkflow/commit/fe2d3f98a703db1cc40c5157ec4696bebe97d4e3))

## [0.39.0-alpha.15](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.14...v0.39.0-alpha.15) (2027-01-01)


### ⚠ BREAKING CHANGES

* **server:** with SCIM on and "Sync groups" on at Pocket ID, a sync deletes each Group of the push's source that Pocket ID doesn't have, including one written by hand with that source and the right name. Write hand-made Groups under a source that no push uses before you turn group sync on. The server needs create, patch and delete on groups, which the chart's Role gives, so upgrade the chart with the server.
* **people:** the server needs the new Group CRD and the right to list and watch groups, so apply the CRDs and upgrade the chart together. Without the CRD it stops at start and says to apply it. Without the right it runs, isn't ready, and refuses everyone with 503. A source can't be oidc or kubeadm, which 0.39.0-alpha.14 accepted. A server or chart with one as people.scim.source refuses to start or render, and the API server refuses a new Person with one. A Person that has one keeps working. To change it, delete the Person and create another.

### Features

* **chart:** say when the identity provider's push stops ([fa89b3e](https://github.com/kworkflow-dev/kworkflow/commit/fa89b3eda2fb810a651af2cef65774438966f685))
* **chart:** say when the push of people stops ([bbdf285](https://github.com/kworkflow-dev/kworkflow/commit/bbdf285d2a501a6e7e98c920e4b66e84e014fdef))
* **chat:** open a code channel in Slack ([1152552](https://github.com/kworkflow-dev/kworkflow/commit/115255201baf4c0746f897550f9f30d319f0ee12))
* **chat:** open a code channel in Slack ([fae947c](https://github.com/kworkflow-dev/kworkflow/commit/fae947c609d522c9dee021e6842fe60124633fd3))
* **chat:** read and write a whole channel ([47131ed](https://github.com/kworkflow-dev/kworkflow/commit/47131ed91cd4a97c6c7e2e0a06d3fdfb09a260fb))
* **people:** groups as objects ([08b0bd9](https://github.com/kworkflow-dev/kworkflow/commit/08b0bd9f60b2937881cf122dc511339b059cbdf2))
* **server:** take groups from SCIM ([5ffe046](https://github.com/kworkflow-dev/kworkflow/commit/5ffe04665a89551b9fc2f287bca9f31da67a0189))
* **slack:** connect a pushed person's Slack account by address ([6971387](https://github.com/kworkflow-dev/kworkflow/commit/6971387057d3bc469c35eb1a39edf38f4736024c))
* **slack:** connect a pushed person's Slack account by address ([ebe50f8](https://github.com/kworkflow-dev/kworkflow/commit/ebe50f8310d94d3ee80cbd6c3f77fac073e2f5ba))


### Bug Fixes

* **chart:** keep releases apart and say what the push alert misses ([bfb59d6](https://github.com/kworkflow-dev/kworkflow/commit/bfb59d69db6a6e4b73ef8bbf71706c8974922fb9))
* **server:** delete a group whose PUT the server won't store ([13515a1](https://github.com/kworkflow-dev/kworkflow/commit/13515a1ec85a4304944aa34419219d7cadd1a8ff))
* **server:** free the name of a group that is being deleted ([ce64b8b](https://github.com/kworkflow-dev/kworkflow/commit/ce64b8b120ae45c3a926a851874df07d953d4ff9))
* **slackbridge:** read one page of a whole channel for an agent's context ([617af93](https://github.com/kworkflow-dev/kworkflow/commit/617af9327f15949fa9531edc6f264192bcddfdfd))
* **slackbridge:** try again when Slack's answer names no channel ([fb00604](https://github.com/kworkflow-dev/kworkflow/commit/fb00604415e8b6333cf691ab0d406b538b289ac4))
* **slack:** give the server its own time and make the try tests wait for every caller ([86f78df](https://github.com/kworkflow-dev/kworkflow/commit/86f78dfb5e951a0ba13a2eeb05ea474fa520200f))
* **slack:** settle the review of connect by address ([02f286c](https://github.com/kworkflow-dev/kworkflow/commit/02f286cc0d57798426143c0201717cf5d3df926b))

## [0.39.0-alpha.14](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.13...v0.39.0-alpha.14) (2027-01-01)


### ⚠ BREAKING CHANGES

* **server:** none for released versions. This follows the unreleased SCIM push.
* **slack:** open Slack threads must finish or be cancelled before the upgrade.
* **chat:** open Slack threads must finish or be cancelled before the upgrade.
* **chat:** open runs and open Slack threads must finish or be cancelled before the upgrade.
* **engine:** an open run with an approval that shows a document, in which a message already ended it and it asked again, must finish or be cancelled before the upgrade. Such an approval now keeps its task ID, so that run no longer replays. A new run can't go on with a worker of the old version during a rolling upgrade.
* **slackbridge:** open runs with a `show` wait (since v0.39.0-alpha.7) must finish or be cancelled before the upgrade.

### Features

* **chat:** answer a question about a plan as one person would ([7ed2b6a](https://github.com/kworkflow-dev/kworkflow/commit/7ed2b6a316ad50d6b5cd0642e5fa98420cbe4c64))
* **chat:** answer a question about a plan as one person would ([8a8b893](https://github.com/kworkflow-dev/kworkflow/commit/8a8b8936e88f2f94dbcef7435f985b1f7ff5d7cb))
* **chat:** give a chat place a home channel that the server decides ([736e617](https://github.com/kworkflow-dev/kworkflow/commit/736e6176cf091d2e8b05f2afdb55ebd75518ce57))
* **chat:** give a chat place a home channel that the server decides ([0c3a20f](https://github.com/kworkflow-dev/kworkflow/commit/0c3a20f6469c0a39117ffb02fd3363e91346a074))
* **chat:** show a comment that comes late as a message of its own ([538c575](https://github.com/kworkflow-dev/kworkflow/commit/538c575c95b008a71b1f08f7098562628a65b7a2))
* **chat:** show a comment that comes late as a message of its own ([356579b](https://github.com/kworkflow-dev/kworkflow/commit/356579b90786e4a13315abf645b2fda5b7b34c08))
* **engine:** give a step's result a name and versions ([d0b8f06](https://github.com/kworkflow-dev/kworkflow/commit/d0b8f06166ba37184fd9c93385b5e88db00eaa80))
* **engine:** give an agent step a document with versions ([53870e0](https://github.com/kworkflow-dev/kworkflow/commit/53870e085f8a14354f436a1aa1ea2709c76ac9a5))
* **engine:** keep an approval open while I answer a question about it ([64a5197](https://github.com/kworkflow-dev/kworkflow/commit/64a519758b3b892399c7a9e11fb3d064aef3445a))
* **engine:** keep an approval open while I answer a question about it ([937349a](https://github.com/kworkflow-dev/kworkflow/commit/937349a5e76b930bd5bea21986821055e747701a))
* **inbox:** accept ID tokens for more than one client ([e08a661](https://github.com/kworkflow-dev/kworkflow/commit/e08a6610683c93a2b3b565e502f9006da6895de4))
* **inbox:** page GET /v1/runs with a cursor ([d8a6a61](https://github.com/kworkflow-dev/kworkflow/commit/d8a6a614ca4b178548a86471cfce1420b4fc60c3))
* **inbox:** page through GET /v1/runs with a cursor ([8fd64b6](https://github.com/kworkflow-dev/kworkflow/commit/8fd64b67547a49a4c3a9f28d5fd66c2d7997de4f))
* **inbox:** show a plan's versions at its approval ([7e6b3ac](https://github.com/kworkflow-dev/kworkflow/commit/7e6b3ac4d5d3caa0eec8f0b17c181ad7617d36a2))
* **inbox:** show a run's documents and the version an approval shows ([bbca0c8](https://github.com/kworkflow-dev/kworkflow/commit/bbca0c876bb83612798cb6f2fc29757e589d8591))
* **kw:** answer tasks ([44da4d9](https://github.com/kworkflow-dev/kworkflow/commit/44da4d9ba757d0a42e60d98b53e6efd80a6cef7d))
* **kw:** answer tasks ([5a68778](https://github.com/kworkflow-dev/kworkflow/commit/5a68778d2e5b6506facd36795e9e90576dc8249c))
* **kw:** show tasks and runs in a terminal ([040735b](https://github.com/kworkflow-dev/kworkflow/commit/040735bf30d2e2a680bd46b56bdbdd38b0e8210b))
* **kw:** show tasks and runs in a terminal ([fff902c](https://github.com/kworkflow-dev/kworkflow/commit/fff902c058cd0aa0e662c17f886b585d6d4fb6e4))
* **kw:** sign in with a code at the OIDC provider ([03e96e0](https://github.com/kworkflow-dev/kworkflow/commit/03e96e0d4bdfbbbc207e2006b02269dafe9fbb71))
* **kw:** sign in with a code at the OIDC provider ([8f1b787](https://github.com/kworkflow-dev/kworkflow/commit/8f1b78781fc1ef776f40c37873c8d193c55c1fc7))
* **people:** a record can come from an identity provider ([4aef5b0](https://github.com/kworkflow-dev/kworkflow/commit/4aef5b05b92919045126e9ce4f261baacd23b0cb))
* **people:** a record can come from an identity provider ([f770433](https://github.com/kworkflow-dev/kworkflow/commit/f7704331a29479c828b080e82a29f8fa19fb3735))
* **server:** take people from an identity provider with SCIM ([583c4ff](https://github.com/kworkflow-dev/kworkflow/commit/583c4ff7e8153ef158663cdfd3a244682944a97c))
* **server:** take people from SCIM ([7943637](https://github.com/kworkflow-dev/kworkflow/commit/79436373462b649c2069c92dfe38ab80ff61e7aa))
* **slackbridge:** give a reviewer's comment a message of its own ([43b7a5e](https://github.com/kworkflow-dev/kworkflow/commit/43b7a5eea0c02432a41082ec0e92b6eb1c5ef2c2))
* **slack:** show an agent's work in the run's thread ([7d0463a](https://github.com/kworkflow-dev/kworkflow/commit/7d0463a9c588a810741814db419e6eea627b0139))
* **slack:** tell a writer who may not write about it in private ([a3bae24](https://github.com/kworkflow-dev/kworkflow/commit/a3bae245445a68827d45416de1294d4889ba9587))
* **slack:** tell a writer who may not write about it in private ([9e012c1](https://github.com/kworkflow-dev/kworkflow/commit/9e012c18cd70f3d015506d529de7db288b6576bb))


### Bug Fixes

* **chart:** scope pod selectors by release instance ([804b7d8](https://github.com/kworkflow-dev/kworkflow/commit/804b7d80702d924b965ac3ea66fb76c037b66ddd))
* **chart:** scope pod selectors by release instance ([08b5b50](https://github.com/kworkflow-dev/kworkflow/commit/08b5b50defcafd9146853ca62c616f69ab4121e1))
* **chat:** clear the status in one place and shorten a work look ([46c9bad](https://github.com/kworkflow-dev/kworkflow/commit/46c9bad529ed8f3d0cf1e77ff7deb53f7cd3bf33))
* **chat:** give each agent its own minute for work messages ([3b69b07](https://github.com/kworkflow-dev/kworkflow/commit/3b69b075c57d8078e3f5c1c1062738858b5d5e48))
* **chat:** keep the work of an agent up with it, and hide more ([f9b890e](https://github.com/kworkflow-dev/kworkflow/commit/f9b890e86b1b02f412e7f364a5585e61397f1040))
* **chat:** look for agents of a step with parts at each look ([6f88f29](https://github.com/kworkflow-dev/kworkflow/commit/6f88f2929ff4cdfef3d65fcc4868681d025bf331))
* **chat:** show agents that start together and tell tasks apart by agent ([e14d2df](https://github.com/kworkflow-dev/kworkflow/commit/e14d2df65fc9d56296b1677adca772f0f885efc7))
* **chat:** show every agent that works beside another one ([d48b21b](https://github.com/kworkflow-dev/kworkflow/commit/d48b21b38bbc3e4d917c52f290dc010c68b1d0cf))
* **compiler:** decide from the syntax tree whether a document is read ([e2ce386](https://github.com/kworkflow-dev/kworkflow/commit/e2ce386e9a4f9533147c0f0735c2ad3ac448a6ec))
* **engine:** let a document's text read its own document ([6e3ea9a](https://github.com/kworkflow-dev/kworkflow/commit/6e3ea9aec4d322f8b43399bdc48dceaf3b0d2b7f))
* **engine:** make the approver and the coder read one plan ([d493754](https://github.com/kworkflow-dev/kworkflow/commit/d493754572466c630042e427d49039cbeea2bb9c))
* **example:** a plan in prose is taken only before the first version ([3fb73e2](https://github.com/kworkflow-dev/kworkflow/commit/3fb73e256e37c3158b8c55e4df5750a17ded6e0d))
* **example:** keep the plan safe from answers and never code without one ([ab07c1b](https://github.com/kworkflow-dev/kworkflow/commit/ab07c1b1b1b01402575ea1ef51bd8b28772227ec))
* **inbox:** keep the Show more button on during the page's own refresh ([2c9407a](https://github.com/kworkflow-dev/kworkflow/commit/2c9407af35919232e0bf7f3c6c76be281190f617))
* **inbox:** let a person read the version they approve, and keep the documents answer small ([fa41b01](https://github.com/kworkflow-dev/kworkflow/commit/fa41b01ae6af8fcc8fc3057965ce60061dead6e3))
* **inbox:** match a document's name raw, fit narrow screens, test what the answer drops ([c8748aa](https://github.com/kworkflow-dev/kworkflow/commit/c8748aa09de3d5702b6910ea333651fa0a53ffc2))
* **inbox:** one path for Show more, bound the cursor's cutoff ([26363c3](https://github.com/kworkflow-dev/kworkflow/commit/26363c30f5a60bbe3b7b7a0f100bee67188f5762))
* **inbox:** render the chart without the list of other clients ([2114518](https://github.com/kworkflow-dev/kworkflow/commit/21145189d0f957ec683fb3fbb0e2d1d0460754e3))
* **inbox:** say a message came first, only to who may answer ([76f0a90](https://github.com/kworkflow-dev/kworkflow/commit/76f0a90b4f340762d10fd48dd822fc40689958a0))
* **inbox:** show the document's version once and list no documents as [] ([2df1f4d](https://github.com/kworkflow-dev/kworkflow/commit/2df1f4dd03e4746ffcf5b68f0fb3dadb7318a8b9))
* **inbox:** tell a click that lost to a message why ([2a4d7ec](https://github.com/kworkflow-dev/kworkflow/commit/2a4d7ec6f3678c1b3c08f44acbef283569e3ed51))
* **inbox:** tell a click that lost to a message why ([ee132f7](https://github.com/kworkflow-dev/kworkflow/commit/ee132f797e838666045761c9ca4288dd558b7267))
* **kw:** approve only what the person read and meant ([881d524](https://github.com/kworkflow-dev/kworkflow/commit/881d524cc2e0b142be37bd664e13fbadaf72cfc2))
* **kw:** don't show the refresh token when a renewal fails ([22afcd6](https://github.com/kworkflow-dev/kworkflow/commit/22afcd6a15432c22e5d49ad4fdf4e7c45bdcad6a))
* **kw:** keep a provider's redirect address out of errors ([964a2fc](https://github.com/kworkflow-dev/kworkflow/commit/964a2fc6e268d2a508efb59b3153c21e1267b644))
* **kw:** keep one sign-in for each provider and client ([e8754ac](https://github.com/kworkflow-dev/kworkflow/commit/e8754ac63b9677dbb6020a583ab175a5c4951a88))
* **kw:** keep saying that an unconfirmed message may have arrived ([4bd6669](https://github.com/kworkflow-dev/kworkflow/commit/4bd666975cd6f56631f6acb285aa9f9ef3945274))
* **kw:** keep the place in a task when its deadline changes ([b782a8f](https://github.com/kworkflow-dev/kworkflow/commit/b782a8f1d768c204fb1f3d5c120304ffbd24e17d))
* **kw:** keep the sign-in at the provider and say what to do ([5ee9fdf](https://github.com/kworkflow-dev/kworkflow/commit/5ee9fdf8e43284c4e77dc17dc952d20bd15bd517))
* **kw:** know a task that opened again ([a6c4f96](https://github.com/kworkflow-dev/kworkflow/commit/a6c4f96c2d0a586ef2d285d2d3b806efee88e980))
* **kw:** know a task that opened again ([63f12aa](https://github.com/kworkflow-dev/kworkflow/commit/63f12aac8c2d5ad216325303f264ea53878db0a1))
* **kw:** say when the provider refuses kw's client ([70ea115](https://github.com/kworkflow-dev/kworkflow/commit/70ea1156b3c65272494397ccf4ab3628be87659c))
* **kw:** take only Esc once a task changed ([66f94c2](https://github.com/kworkflow-dev/kworkflow/commit/66f94c20747e18ce5889264b9d42704a011f6add))
* **kw:** warn before every message that closes an approval ([ead59df](https://github.com/kworkflow-dev/kworkflow/commit/ead59df2ccb27d6875eaa92e2674453e50c077bd))
* **mask:** a quote after a name opens a value only when one follows ([1bd3603](https://github.com/kworkflow-dev/kworkflow/commit/1bd3603ff5f57c994c73c9911e68caaaf3b3be6d))
* **mask:** hide a cookie header with escaped quotes ([3170128](https://github.com/kworkflow-dev/kworkflow/commit/317012878ab6f741bac6a2cd02005a46eed1db99))
* **server:** keep a disable coming and decide again after a conflict ([10a2c7e](https://github.com/kworkflow-dev/kworkflow/commit/10a2c7ed9236601f99ea130230693cc87b1272b2))
* **server:** start when the inbox's OIDC issuer is down ([b259029](https://github.com/kworkflow-dev/kworkflow/commit/b259029228a8f979d75e572d74acf43cda0f2e3f))
* **server:** write a pushed person with a merge patch and let access be taken away ([ab2b090](https://github.com/kworkflow-dev/kworkflow/commit/ab2b09006fe9da85ecb88acd1c693054a114dbf3))
* **slackbridge:** keep a comment's post to one message and its promises true ([515af84](https://github.com/kworkflow-dev/kworkflow/commit/515af84e05c53588fa2b3ea6aaeddb696d7990a8))

## [0.39.0-alpha.13](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.12...v0.39.0-alpha.13) (2026-12-30)


### ⚠ BREAKING CHANGES

* **slackbridge:** the bridge doesn't start with a --slack-config that has people. The chart leaves it out. Without the chart, delete people from the config.
* **inbox:** a Slack account acts only when a Person record lists it. slack.people names nobody any more, and the chart refuses an entry whose account or groups people.records doesn't repeat. A caller that acts by Impersonate-User needs a Person record for that name, and Impersonate-Group counts only for a channel's reader. Upgrade to v0.39.0-alpha.12 first, write the records there, and check them with /kw whoami. Without the chart, grant the bridge impersonate on chataccounts named slack, and on readers and readergroups, before the upgrade. Without chataccounts the server answers 403 to each chat event for the bot.
* **slackbridge:** The metrics kw_slack_loop_progress_timestamp_seconds, kw_slack_run_answers_total, kw_slack_conversation_replies_total and kw_slack_conversation_messages_total are gone from the docs, and so are the alert KworkflowSlackLoopStalled and the dashboard stat "Last progress". The bridge has emitted none of them since the server kept the threads. kw_slack_gave_up_total has only the kinds event and private_note. A message that a bridge before 0.39.0-alpha.10 left unanswered stays unanswered until someone mentions the bot again.

### Features

* **inbox:** act for a person only through their record ([6833758](https://github.com/kworkflow-dev/kworkflow/commit/68337583df9f43376e54a2e0b4afc2b17cc19b34))


### Bug Fixes

* **authoring:** cache GitOps list and skip undecodable files ([50aef74](https://github.com/kworkflow-dev/kworkflow/commit/50aef7447ec0b4d503255db524b48af4c447f8ca))
* **authoring:** cache GitOps list and skip undecodable files ([6ef8b49](https://github.com/kworkflow-dev/kworkflow/commit/6ef8b49efc8ace064aa169a4cbaca1a381aee4b1))
* **authoring:** escape tree refs and never cache symlinks ([7a05452](https://github.com/kworkflow-dev/kworkflow/commit/7a054524907265bbdcee9dc16d3b63be6b09ddf3))
* **authoring:** list GitOps shelves with one tree call each ([1657d81](https://github.com/kworkflow-dev/kworkflow/commit/1657d818d957d0e15d8ddf86fc8d46a189bc73dc))
* **authoring:** sort shelf prefixes with slices, not sort ([f57ef76](https://github.com/kworkflow-dev/kworkflow/commit/f57ef76479647451e0db382e510862f509112188))
* **slackbridge:** log the missing grant whoever is refused first ([13ba40c](https://github.com/kworkflow-dev/kworkflow/commit/13ba40c4caf0b8905eea7904e6ea4d37e2cf3a01))
* **slackbridge:** log the missing grant whoever is refused first ([203cc72](https://github.com/kworkflow-dev/kworkflow/commit/203cc729a5005d1cd7734d7570d39e6d98da3fb4))


### Code Refactoring

* **slackbridge:** delete the threads that the bridge kept ([b7e1a5c](https://github.com/kworkflow-dev/kworkflow/commit/b7e1a5c05ebc69ee9db1f4fced49d3aeb3a41eab))
* **slackbridge:** drop slack.people from the bridge ([b67e255](https://github.com/kworkflow-dev/kworkflow/commit/b67e255b4143daf6bc2495e8d0706c1e0912a9d1))

## [0.39.0-alpha.12](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.11...v0.39.0-alpha.12) (2026-12-30)


### Features

* **inbox:** give a channel's reader a grant for reading ([bfc3be6](https://github.com/kworkflow-dev/kworkflow/commit/bfc3be60a8ebe638c8608eeb745662f28c6d8bac))
* **inbox:** give a channel's reader a grant for reading ([c869093](https://github.com/kworkflow-dev/kworkflow/commit/c8690936ba40f54245459b8d695d2dcb504ae7a3))
* **slackbridge:** name people from their records for an agent ([03ae76b](https://github.com/kworkflow-dev/kworkflow/commit/03ae76baf6913aed0f9e16627f1829a6da762ecf))
* **slackbridge:** name people from their records for an agent ([f2b0125](https://github.com/kworkflow-dev/kworkflow/commit/f2b012534f96801a26d8c316e1d3dca6a5376d0d))


### Bug Fixes

* **chart:** grant the Slack bridge no person when the values name none ([0000d9b](https://github.com/kworkflow-dev/kworkflow/commit/0000d9b17301bd4a628ba154d3e709543813ca37))
* **chart:** grant the Slack bridge no person when the values name none ([b968aa1](https://github.com/kworkflow-dev/kworkflow/commit/b968aa1724e0f81ce73a4a18a02dd9f7a7419ffd))
* **slackbridge:** ask only about those who wrote what an agent reads ([7275b53](https://github.com/kworkflow-dev/kworkflow/commit/7275b538956cfb37ff262e66d50fd5a501f4c205))

## [0.39.0-alpha.11](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.10...v0.39.0-alpha.11) (2026-12-30)


### ⚠ BREAKING CHANGES

* **slack:** a chat thread can stop when one of its approvals ends while the workers are being upgraded, and an old worker decides on a read of the run that a new worker made. The workers then log a NonDeterminismError for the thread's workflow. Terminate that workflow. Upgrade while no approval is open to avoid it.
* **inbox:** The server refuses to start with an --oidc-issuer that holds # or ?. An answer with an ID token now carries the person's sign-in, even with no Person records, and an older worker refuses such an answer. Upgrade the workers before the server, and roll the server back before the workers. A run that was open before the upgrade doesn't know its starter's sign-in.
* **people:** when the API server is away for more than 5 minutes, the inbox answers 503 to everyone, with a static token too, and nobody can act in Slack until it is back. Before, the server went on with its last copy of the Person records.
* **controller:** the controller needs --people-namespace and a Role to list and watch people there, and exits when the API server doesn't serve the Person kind. With the chart, apply the new CRDs before the upgrade, because Helm never upgrades them. The chart does the rest. Without the chart, apply the CRDs, then the Role, and then start the new controller with the flag. An older controller doesn't know the flag. Alertmanager routes that match every label of KworkflowWatchFailing must take the new label container. When every record with a GitHub ID conflicts with another or lists two IDs, a run from GitHub with an excludeInitiator task now fails at once with InitiatorUnmapped. Before, its task opened and nobody could answer it.
* **engine:** 0.39.0-alpha.10 and older stored no accounts, and no release has InitiatorID. A run of an unreleased build that recorded it compares GitHub logins and not IDs after the upgrade. A person who started a run can no longer answer a task of that run that excludes the starter, also under another name, when the run and the person share an account. This doesn't cover a run that was open before the upgrade. During the rollout it doesn't cover a task that an old worker opened or an answer that an old server took. It also doesn't cover a run and an answer that share no account, such as a run from the web page and an answer from Slack without a GitHub ID on both. For those, suspend the person's record, wait until their runs have ended or cancel them, and then replace it. An account header that names github, githubID or kubernetes now gets 400. An old worker refuses a new server's answer that has a chat account. Upgrade the workers before the server, and roll the server back before the workers.
* **slackbridge:** Upgrade the server before the Slack bridge. Until both are new, a person with a record and no entry in slack.people can't use Slack, as before. A call with Kworkflow-Account and no name, for an account that no record lists, gets 403 with Kworkflow-Reason no_record. A caller whose token is a person's used to act as itself there. A person under a new name can approve a run that they started under the old one. So suspend the record before you replace it with one that has another user, or delete it and add a slack.people entry under another name. Then wait until the person's runs have ended, or cancel them, and make the change.
* **inbox:** Do these before the upgrade. For a person in slack.people whose Slack account a Person record lists, the two must give the same user. Write the record with the user that slack.people already gives. The person's open runs know them by that name, so don't change slack.people to fit a record. Where the two differ, the server refuses the person in Slack with the reason names_differ and logs "person refused" with account, person and bridge_name. The record's groups apply, and the groups in slack.people count for nothing, so move a group that only slack.people has into the record. Give each record one GitHub ID. The server refuses a person in Slack whose record lists two, and logs "person refused" with the reason "the Person lists more than one github account". The server refuses in Slack a person whose record has the condition Conflict, which two records with one account get, or NameMismatch, and a user that two records have. "kubectl get people -o yaml" shows the conditions. The API server refuses a Slack ID in a record that isn't <team ID>/<user ID>, such as T0123/U0456. It checks a stored record only when the record changes, so look over the Slack IDs of your records once. A bridge outside the chart needs impersonate on chataccounts named slack in inbox.kworkflow.dev, or the inbox answers it 403 for every person. The chart grants it. The grant covers every workspace. Once a record that isn't suspended lists a GitHub ID, a run from GitHub with an excludeInitiator task opens the task and no longer fails with InitiatorUnmapped. People whose record lists a GitHub ID answer it in Slack. A person who signs in can't answer it until their token or claim has githubID. A channel's reader lists such tasks, so Slack shows them. The server takes no events from a broker until it has listed the Person records. A server that may not list them logs "the event consumers wait for the Person records" at WARN and isn't ready. GET /v1/admitted answers with the person and no longer with an empty object.
* **slackbridge:** a new worker can't replay a thread that got a refused person's message from a new server while an old worker ran, and an old worker can't replay an open thread that got one since the upgrade. The chart replaces server and worker in one release, so no order avoids it. After the upgrade or a rollback, terminate each ChatThread_v1 workflow that shows [TMPRL1100], and mention the bot in its thread to go on. This replaces the footer of 9fb73afb, which asked for an order.
* **slackbridge:** upgrade the workers before the server. A thread that is open, gets a refused person's message from a new server while an old worker runs, and is still open on a new worker fails its replay there. Reset or terminate such a thread. This holds since 67480398.
* **chart:** the chart needs Kubernetes 1.30 or later. Its defaults request 110m CPU and 320Mi more memory. Two servers can take a nats source's messages out of order. Set server.replicas, worker.replicas and controller.replicas to 1 to keep one of each.
* **people:** apply the new CRDs before the upgrade. The server exits with "apply the new CRDs" when the API server doesn't serve the Person kind. The server needs --people-namespace and a Role on people there, both of which the chart sets. The inbox answers 503 until the server has listed the records, so the server needs the Kubernetes API server after it starts. A token file that names a user or group starting with system:, kworkflow: or machine: no longer loads. Open runs are not affected.
* **chat:** open Slack threads must finish or be cancelled before the upgrade or a rollback. Let each open ChatThread_v1 workflow end, or terminate it. Open runs replay and go on.

### Features

* **api:** let a Person list an oidc account ([8b89482](https://github.com/kworkflow-dev/kworkflow/commit/8b894820e6723a86ebe6e6b66d7844d3c2b28920))
* **api:** let a Person list an oidc account ([bef88ca](https://github.com/kworkflow-dev/kworkflow/commit/bef88ca85ac34c6f6320436032db86d14e840d25))
* **chart:** run two servers, workers and controllers ([ef3bf2f](https://github.com/kworkflow-dev/kworkflow/commit/ef3bf2f6896c63b7e55288acfb3cd169163dfc79))
* **chart:** run two servers, workers and controllers ([2a9de3d](https://github.com/kworkflow-dev/kworkflow/commit/2a9de3d4861d31a14f491ee230cc693aaf1f2cf2))
* **chart:** run two Slack bridges in webhook mode ([b46b9db](https://github.com/kworkflow-dev/kworkflow/commit/b46b9db002064850c48875955826f44a2d29a69e))
* **chart:** run two Slack bridges in webhook mode ([3676960](https://github.com/kworkflow-dev/kworkflow/commit/3676960a629d1a84ca5780c9c64555838354856d))
* **chat:** leave messages between people in a run's thread alone ([285e9e0](https://github.com/kworkflow-dev/kworkflow/commit/285e9e0de63b60facc3c4d1131c995095f4c9e6a))
* **chat:** tell a refused person why ([24f8d63](https://github.com/kworkflow-dev/kworkflow/commit/24f8d632e6e013bfe6d8e3173c9aaa0befa4e83d))
* **chat:** tell a refused person why ([5b153f9](https://github.com/kworkflow-dev/kworkflow/commit/5b153f977e6cfd12b0aec41abfc0344ec3ac28d7))
* **controller:** count Person records in the check on excludeInitiator ([8830ac7](https://github.com/kworkflow-dev/kworkflow/commit/8830ac7c8e5155506a9729d361f30fc824ac7b39))
* **inbox:** log a bad account in tokens.json ([794802a](https://github.com/kworkflow-dev/kworkflow/commit/794802aeda3404a8c62821cf3030722024e7e70a))
* **inbox:** make a sign-in the person of the record that lists it ([4411c50](https://github.com/kworkflow-dev/kworkflow/commit/4411c505f4c72c22ebb2bf01d35a5cc6b6b6cd8d))
* **inbox:** make a sign-in the person of the record that lists it ([c840f16](https://github.com/kworkflow-dev/kworkflow/commit/c840f1603a8b87a9f9cccf8a9448159bc1592d85))
* **inbox:** sign in to the page behind a login proxy ([eb2a218](https://github.com/kworkflow-dev/kworkflow/commit/eb2a2185937ca2de3ec055058b19be7ed95b8a9b))
* **inbox:** sign in to the page behind a login proxy ([c065f6e](https://github.com/kworkflow-dev/kworkflow/commit/c065f6e802ccf93685adebf4e9a8878b9b7bdd9d))
* **inbox:** take a person in Slack from the record of their account ([5615d75](https://github.com/kworkflow-dev/kworkflow/commit/5615d75bfdcaf428fdef30287716603c34d712d7))
* **inbox:** tell a caller the sign-in that a record would list ([daa3a94](https://github.com/kworkflow-dev/kworkflow/commit/daa3a9496953402e06e8eeee775c6b86c00e46bf))
* know a GitHub person by their numeric ID ([116da36](https://github.com/kworkflow-dev/kworkflow/commit/116da369bb0f0fbb6516a751267cb216945b7d51))
* know a GitHub person by their numeric ID ([db70895](https://github.com/kworkflow-dev/kworkflow/commit/db70895e319deece2a44d92a87edf4a16ecdb6b8))
* **people:** add the Person record and refuse a suspended person ([736c9b1](https://github.com/kworkflow-dev/kworkflow/commit/736c9b16c10aa393e030e6ecbfe6ba3ae8717c8c))
* **people:** let nobody act on a copy of the records older than 5 minutes ([aba3def](https://github.com/kworkflow-dev/kworkflow/commit/aba3def54f7bdf7a6c657bfac5ab50a56c7ec167))
* **slackbridge:** let a Person record alone be enough in Slack ([96a1f0a](https://github.com/kworkflow-dev/kworkflow/commit/96a1f0a49bcea49e5f811cea74f4cde025a7dbd0))
* **slack:** take Slack's HTTP requests in webhook mode ([9f6ffb9](https://github.com/kworkflow-dev/kworkflow/commit/9f6ffb905c10021f34b205a06c6e2cc3edc4deb1))
* **slack:** take Slack's HTTP requests in webhook mode ([e0c4652](https://github.com/kworkflow-dev/kworkflow/commit/e0c4652dac6959645fb1108c2985e32fe6d649fb))


### Bug Fixes

* **chart:** end the Slack warning once the signing secret is back ([97ced90](https://github.com/kworkflow-dev/kworkflow/commit/97ced908849d80dc43a303baa05db53cb67418c6))
* **chart:** let no outsider fire a critical Slack alert ([f7fa99f](https://github.com/kworkflow-dev/kworkflow/commit/f7fa99fc6e6a879b9139e2cffd180faaa5fe0b6e))
* **chart:** refuse a bad replicas value and say what counts per pod ([7c62cbe](https://github.com/kworkflow-dev/kworkflow/commit/7c62cbebd9c31438022139bb086013a940626085))
* **chart:** refuse a replicas value that is too large ([3e3904c](https://github.com/kworkflow-dev/kworkflow/commit/3e3904cfc9490c17f64c8b6cae97d7e47ae0a931))
* **chart:** take at most 999999 replicas ([ad419cb](https://github.com/kworkflow-dev/kworkflow/commit/ad419cbec12736013cc3cb82471e23ecfe6430a9))
* **chat:** don't tell a refused person that nothing was kept ([74545f5](https://github.com/kworkflow-dev/kworkflow/commit/74545f55253afe3fa78bad2b493e51e336616e1a))
* **chat:** take nothing from a message whose writer the server refuses ([6748039](https://github.com/kworkflow-dev/kworkflow/commit/674803984773b30528de5e286c5a721b878a1069))
* **chat:** tell a refused person that a message wasn't kept ([5ed09fe](https://github.com/kworkflow-dev/kworkflow/commit/5ed09fe8be53383136f6ab7be32a672c280bdb03))
* **deps:** update aws-sdk-go-v2 monorepo ([de040a8](https://github.com/kworkflow-dev/kworkflow/commit/de040a84df923f435c254be193749ff0fb0cb569))
* **deps:** update module golang.org/x/tools to v0.54.0 ([45a3d26](https://github.com/kworkflow-dev/kworkflow/commit/45a3d26d8f68f8e84ec67fb220e367635f25010e))
* **deps:** update module golang.org/x/tools to v0.54.0 ([05b21ca](https://github.com/kworkflow-dev/kworkflow/commit/05b21ca1e31a5ead7f44def0596e9fe506bb502c))
* **engine:** keep an unlisted step's reply out of the run's report ([18d6712](https://github.com/kworkflow-dev/kworkflow/commit/18d6712f8020c94e13e82026beaaae76319cb129))
* **engine:** know a run's starter by their accounts ([9c9bdbb](https://github.com/kworkflow-dev/kworkflow/commit/9c9bdbbbd95d5e6f07d44add7752275b6266b1a6))
* **engine:** report on the reply to the message that sent the run back ([a576038](https://github.com/kworkflow-dev/kworkflow/commit/a5760382b6e6b3c10f2f15206a4b57bd410e676c))
* **engine:** report on the reply to the message that sent the run back ([2db42ec](https://github.com/kworkflow-dev/kworkflow/commit/2db42ec9338a0db35bb75d2bf59b98a11a89bd81))
* **engine:** show the prose in a reply that stands in for a report ([1724675](https://github.com/kworkflow-dev/kworkflow/commit/1724675a52b7381599f7bedb502aa952b14215cc))
* **gateway:** give broken triggers no share of the expression time ([cc7e5df](https://github.com/kworkflow-dev/kworkflow/commit/cc7e5df1cc9a6c0fb1298c919827157abbc3fe1f))
* **gateway:** give broken triggers no share of the expression time ([1e862e8](https://github.com/kworkflow-dev/kworkflow/commit/1e862e8bf7f3714b9b45cb02db0606402819a8e0))
* give a GitHub ID its own key beside the login ([9c90800](https://github.com/kworkflow-dev/kworkflow/commit/9c908009e7260a6035b979c6d7a043153f6247d2))
* **inbox:** give up after 20 seconds when no worker answers ([ed44325](https://github.com/kworkflow-dev/kworkflow/commit/ed4432540b5b863cfe76421be1c061a620a474c3))
* **inbox:** give up after 20 seconds when no worker answers ([c5505c9](https://github.com/kworkflow-dev/kworkflow/commit/c5505c9c2e408130b55418c83680f8ea5383c34c))
* **inbox:** refuse a request that another site makes ([088ab3a](https://github.com/kworkflow-dev/kworkflow/commit/088ab3a3cd024b8ee40d4d4e6647c0f4dae84412))
* **inbox:** refuse a request that another site makes ([bdbb334](https://github.com/kworkflow-dev/kworkflow/commit/bdbb334ed55374123c8c158cfcd28f1b77cb8280))
* **inbox:** say that something may go through only when it was sent ([7be2513](https://github.com/kworkflow-dev/kworkflow/commit/7be251328bbf8be33908fe749faa438c436ca4c6))
* **metrics:** count a workflow task once when it runs again ([dfa575d](https://github.com/kworkflow-dev/kworkflow/commit/dfa575dc2ea175a03812c2433f8887c875acba2e))
* **metrics:** count a workflow task once when it runs again ([e0b1471](https://github.com/kworkflow-dev/kworkflow/commit/e0b147199b2bd0b743af615455e57ed87d2c221b))
* **metrics:** keep the counts of a throttled workflow task ([9fa050c](https://github.com/kworkflow-dev/kworkflow/commit/9fa050c95ff344a8b45ce865833cb2c9be0ad4ac))
* **people:** answer the third review, but for the thread's own read ([0284145](https://github.com/kworkflow-dev/kworkflow/commit/028414591830b062e95eeb5236b89f174983569e))
* **people:** answer the two reviews of the Person record ([49fdf42](https://github.com/kworkflow-dev/kworkflow/commit/49fdf420a4066570db853525371f0b910de879dd))
* **slack:** bound what unsigned requests cost a bridge in webhook mode ([6d71103](https://github.com/kworkflow-dev/kworkflow/commit/6d711032e52fa9874618b28208bb340ccb791a1b))
* **slackbridge:** let every 200 of the inbox mark nothing, whatever its body ([0388f3c](https://github.com/kworkflow-dev/kworkflow/commit/0388f3cdc0cd415bda01fc0da877142936acacd2))
* **slackbridge:** mark a message only when the inbox refuses its writer as a person ([9fb73af](https://github.com/kworkflow-dev/kworkflow/commit/9fb73afbbe62f411360051fa7933a9c464a03918))
* **slackbridge:** read again after a 408, and say what an upgrade does to open threads ([996218f](https://github.com/kworkflow-dev/kworkflow/commit/996218fadbb16b6cc0d577706e8522b71b462a12))
* **slackbridge:** tell a suspended person to ask an operator when they click Stop ([6150d37](https://github.com/kworkflow-dev/kworkflow/commit/6150d3727012ac7673a1ced41778197a27be0a64))
* **slackbridge:** tell a suspended person to ask an operator when they click Stop ([39a5367](https://github.com/kworkflow-dev/kworkflow/commit/39a53677016e75c5b2c7a53b4ae70e29a42738ac))
* **slack:** keep an approval's buttons until its run says how it ended ([285b6e2](https://github.com/kworkflow-dev/kworkflow/commit/285b6e250949eacd5b7dea52396bcc6702a81201))
* **slack:** start a body's three seconds before its first read ([ae45f1b](https://github.com/kworkflow-dev/kworkflow/commit/ae45f1b8a38a51533e00b72268fbe8117661e325))
* **worker:** log that a stopping worker waits, and name what it can lose ([b87d6d1](https://github.com/kworkflow-dev/kworkflow/commit/b87d6d1e9f24f900a793178f2fa01266bf49d861))
* **worker:** log the stop with its context ([644bd4d](https://github.com/kworkflow-dev/kworkflow/commit/644bd4df063c52b0b59b6be05b9d936eeddc93e1))
* **worker:** wait for the calls that a stopping worker has out ([2a494ce](https://github.com/kworkflow-dev/kworkflow/commit/2a494ced5be2454426e022c0e743c261e4d3eac5))
* **worker:** wait for the calls that a stopping worker has out ([05779f7](https://github.com/kworkflow-dev/kworkflow/commit/05779f728cf74e3d09ad7d0c7c9e01b85a9e39b6))
* **worker:** write the log key as at_most ([b5bb1d1](https://github.com/kworkflow-dev/kworkflow/commit/b5bb1d13f35ccf39b2cb646257e211adf1211767))

## [0.39.0-alpha.10](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.9...v0.39.0-alpha.10) (2026-12-28)


### Features

* **engine:** say in a wait's row what the run waits for now ([4bd91a5](https://github.com/kworkflow-dev/kworkflow/commit/4bd91a54775f1a58dc24fc3435247f128bb29d31))


### Bug Fixes

* **engine:** show no "Your turn" while a wait's now fails ([911bf35](https://github.com/kworkflow-dev/kworkflow/commit/911bf3561e09ca9fbff7b46cd2705ca6e9b7a578))
* **examples:** count a new run of a check in place of the one it replaces ([2667fcd](https://github.com/kworkflow-dev/kworkflow/commit/2667fcd91712e84beee3779d3977ce8502a36c77))
* **examples:** tell two GitHub workflows of the same name apart ([a8a6bf1](https://github.com/kworkflow-dev/kworkflow/commit/a8a6bf118416719221fecfbf1f4e74084c77644e))

## [0.39.0-alpha.9](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.8...v0.39.0-alpha.9) (2026-12-28)


### ⚠ BREAKING CHANGES

* **chart:** the chart refuses quickstart.enabled with worker.versioning.enabled.
* **chat:** let open ChatThread_v1 workflows end, or terminate them, before the upgrade or a rollback. Open runs replay and go on.
* an open EventMailbox_v1 that dropped a run too early and then got an event can't replay. Terminate it.
* **chat:** let open ChatThread_v1 workflows end, or terminate them, before the upgrade or a rollback. Open runs replay and go on.
* **chat:** let open ChatThread_v1 workflows end, or terminate them, before the upgrade or a rollback. Open runs replay and go on.
* **chat:** let open ChatThread_v1 workflows end, or terminate them, before the upgrade or a rollback. Open runs replay and go on.

### Features

* **chat:** show that the bot works, and since when ([f6a9b94](https://github.com/kworkflow-dev/kworkflow/commit/f6a9b94cebd324156b25729eefe87f9717a72c7f))
* **chat:** show that the bot works, and since when ([d39435f](https://github.com/kworkflow-dev/kworkflow/commit/d39435f61d0734143363155ac65ab1ee54638a84))


### Bug Fixes

* **chart:** admit only the chart's pods to the quickstart Temporal ([8878872](https://github.com/kworkflow-dev/kworkflow/commit/887887207160f28f3167ff0d7542b6a1170058dd))
* **chart:** refuse quickstart.enabled with worker.versioning.enabled ([79c8063](https://github.com/kworkflow-dev/kworkflow/commit/79c8063e907f91f422e4404a141f3680e1156619))
* **chat:** have the thread alone decide what has :eyes: ([73d58c1](https://github.com/kworkflow-dev/kworkflow/commit/73d58c16a89645da4f624bc1e044d9468a2b991b))
* **chat:** leave the date out of a time that is under 12 hours old ([39671f6](https://github.com/kworkflow-dev/kworkflow/commit/39671f6c3c6aa86b1d4d08de31c3f6afef7caee1))
* **chat:** set :eyes: right after a long outage ([c856801](https://github.com/kworkflow-dev/kworkflow/commit/c8568011eb7418911876b6f9a8b481e45f81cfbf))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 17d82d8 ([ee47a61](https://github.com/kworkflow-dev/kworkflow/commit/ee47a61268bdfaee874134818d085431858bc53f))
* **engine:** a repeated Subscribe keeps the later Until ([5feb642](https://github.com/kworkflow-dev/kworkflow/commit/5feb6423996864c60d5b266636a340f5fbc96d8f))
* **engine:** a repeated Subscribe keeps the later Until ([703cf7a](https://github.com/kworkflow-dev/kworkflow/commit/703cf7a234956c7d39da4dfe1c7333af57743d24)), refs [#168](https://github.com/kworkflow-dev/kworkflow/issues/168)


### Documentation

* note that a mailbox keeps the later Until ([38a476f](https://github.com/kworkflow-dev/kworkflow/commit/38a476f674c5befbb4ae4656dc75f95e84a472ea))

## [0.39.0-alpha.8](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.7...v0.39.0-alpha.8) (2026-12-28)


### ⚠ BREAKING CHANGES

* **chat:** let open ChatThread_v1 workflows end, or terminate them, before the upgrade. Open runs whose conversation.about reads two or more steps, started by a build of main that had about, can't replay. Let them finish or cancel them. No release has about yet.
* **chat:** let open ChatThread_v1 workflows end, or terminate them, before the upgrade. Set waitEvent.asks only once every worker runs this release. Remove it and let those runs end before a rollback.
* a template whose value is null gives an empty text, and no longer <nil>. A waitEvent whose correlation.value is null now fails the run. Before, it waited for an event with the value <nil>.
* **chat:** a chat thread that is open during the upgrade can fail to replay, because its messages have other texts. Finish or cancel the runs with open threads first, or terminate those threads.
* **chat:** a chat thread that is open during the upgrade can fail to replay, because its messages have other content. Finish or cancel the runs with open threads first, or terminate those threads.
* **chat:** a chat thread that is open during the upgrade can fail to replay, because its messages have other texts. Finish or cancel the runs with open threads first, or terminate those threads.
* **engine:** an open run whose agent got an answer of this form from another agent through askFirst can't replay. Let such runs finish or cancel them before the upgrade.
* **engine:** an open run in a forEach whose early waits have long correlation values, over about 380 KiB in all, can fail to replay after the upgrade. Let it finish or cancel it before.
* **engine:** a waitEvent step whose correlation value is over 8 KiB fails with InputTooLarge.
* **expr:** a Workflow, WorkflowTrigger or EventSource with an unclosed ${{, or with a wrong expression that has a line break, no longer compiles. Run kworkflow compile on yours before the upgrade.
* **engine:** an open run whose step renders more than 8 KiB can fail to replay after the upgrade. Let it finish or cancel it before.

### Features

* **chat:** say what happened and what people can do ([47f24ca](https://github.com/kworkflow-dev/kworkflow/commit/47f24cadf67a635353cee3124e97751bc1c11bb2))
* **chat:** show how a step stands with an emoji ([c790402](https://github.com/kworkflow-dev/kworkflow/commit/c79040211634c2eb9b01ad43f4e06d1c52341c94))
* **chat:** speak as one teammate in a thread ([6ff7e07](https://github.com/kworkflow-dev/kworkflow/commit/6ff7e078f77cc5d9c90e63d9d0532dc6acd8b4fa))
* say in a run's thread what the run is about ([9a61ca8](https://github.com/kworkflow-dev/kworkflow/commit/9a61ca89a95ea1e6d06920a5c22d9dda4183c664))
* show an approval's body under its title ([5cf9513](https://github.com/kworkflow-dev/kworkflow/commit/5cf9513836ef1188473c65f40cb75141734a0b30))


### Bug Fixes

* **chat:** keep the checklist when the first message is too long ([591365b](https://github.com/kworkflow-dev/kworkflow/commit/591365bae673cb7991803d19ddcda5f1db547919))
* **chat:** never leave a thread on "I'm looking into it" ([83d30ae](https://github.com/kworkflow-dev/kworkflow/commit/83d30aefdb6736f5752ed7ae38d85d991976c2ad))
* **chat:** say only what is true in every state ([8f6a007](https://github.com/kworkflow-dev/kworkflow/commit/8f6a007f3fc6c069de5859aa2255a33c9c32c30a))
* **cmd:** wait 15 seconds for a slow Temporal at the start ([5fad347](https://github.com/kworkflow-dev/kworkflow/commit/5fad3474552108815b6ffba9908470a4f13e061e))
* **cmd:** wait 15 seconds for Temporal, and only when a process dials ([09f5fd4](https://github.com/kworkflow-dev/kworkflow/commit/09f5fd44d7fb1e0d29ac6ddacfc272e5e3596d70))
* **controller:** cut a compile error that the API server would refuse ([78a1ab5](https://github.com/kworkflow-dev/kworkflow/commit/78a1ab50db8fcb11b1ae9ba5016d427578cbb36c))
* **engine:** count a render in the workflow task that sends it ([0a0ef29](https://github.com/kworkflow-dev/kworkflow/commit/0a0ef29dc3f3955cffe9795b863bc7861ada1fc9))
* **engine:** count the values of early waits before they are sent ([a543bd2](https://github.com/kworkflow-dev/kworkflow/commit/a543bd2f0ed60798ca62a00dc74be0cc476744e9))
* **engine:** keep what came out of a round that nobody read in time ([d2a9e9a](https://github.com/kworkflow-dev/kworkflow/commit/d2a9e9a1ae2ffc4cab8bd220d00f3668c18ad003))
* **engine:** make the retry test prove its premise, and keep one size test serial ([7564bc2](https://github.com/kworkflow-dev/kworkflow/commit/7564bc2f4846cc565e7871fbfd6295d42eceb084))
* **engine:** meter all that a run sends in one workflow task ([0e0c2b9](https://github.com/kworkflow-dev/kworkflow/commit/0e0c2b9ab41ab7060a7085419c8874081366521b))
* **engine:** read a JSON object that follows prose ([61e3c86](https://github.com/kworkflow-dev/kworkflow/commit/61e3c86ebcfe19c6f0bb539b5cc4e3e99a7561b9))
* **expr:** evaluate an expression that has a line break ([01f8106](https://github.com/kworkflow-dev/kworkflow/commit/01f8106fd2d8f79d137f8801320b144b460bdd99))
* **expr:** evaluate an expression that has a line break ([768c0f9](https://github.com/kworkflow-dev/kworkflow/commit/768c0f984e3e2204a4a6d890540c6aa1ec4e030a)), refs [#355](https://github.com/kworkflow-dev/kworkflow/issues/355)
* **expr:** print nothing for null in a template ([8935404](https://github.com/kworkflow-dev/kworkflow/commit/89354049a03c915a2e9d7dd165f7e6804827896e))
* say when a body is cut, and show no raw JSON as a plan ([a705cf9](https://github.com/kworkflow-dev/kworkflow/commit/a705cf94955807879fb6d7cb71c270c58d0465f9))
* **slackbridge:** show an emoji's code in others' words as text ([ce87abd](https://github.com/kworkflow-dev/kworkflow/commit/ce87abdef2429f3da63ea011de9e9197bfd12aac))


### Performance Improvements

* **slackbridge:** find the codes of emojis without a regexp ([c599b1e](https://github.com/kworkflow-dev/kworkflow/commit/c599b1edada5eaff9412e7bf533722a1fd1856bb))


### Tests

* fail a wait whose correlation value is null ([a01b018](https://github.com/kworkflow-dev/kworkflow/commit/a01b018ae35fdf424a0fe3190dc98acdec27b7cc))

## [0.39.0-alpha.7](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.6...v0.39.0-alpha.7) (2026-12-27)


### ⚠ BREAKING CHANGES

* **chart:** take slack.serveWorker and slack.pollInterval out of your values. With helm upgrade --reuse-values, add --set slack.serveWorker=null,slack.pollInterval=null. If serveWorker was true, nothing else changes. If it was false or unset, let open runs finish before the upgrade, because their Slack threads get no more posts and their later tasks are only in the inbox. In a conversation with an agent that began before the upgrade, mention the bot again. The bridge's ServiceAccount gets create on chatevents in inbox.kworkflow.dev, create on tokenreviews and get on /openid/v1/jwks, and the worker gets a token for the bridge. The chart adds them. Without the chart, add them yourself and set --chat-caller, --chat-bridges and --chat-token-file. To roll back, set slack.serveWorker to true in the older release's values.
* **engine:** let open runs with a waitEvent step finish, or cancel them, and then terminate the open EventMailbox_v1 workflows before the upgrade. A stage that a run comes back to must read output.events, because one visit takes all the events that wait. A wait that was skipped or timed out has the output

### Features

* **chart:** keep every Slack thread in Temporal ([8ca3c39](https://github.com/kworkflow-dev/kworkflow/commit/8ca3c390e931ffbe29a77e550e721386a8893ae4))
* **engine:** collect events that come close together ([d0fc3e7](https://github.com/kworkflow-dev/kworkflow/commit/d0fc3e7d6828172bd0e54ec79a03e21e8596fc93))
* **engine:** return every waiting event from a wait ([c18f159](https://github.com/kworkflow-dev/kworkflow/commit/c18f159f1ca251d2fb18be683e4ea2cb16fa746b))
* **engine:** show events in the run's thread ([2197fd9](https://github.com/kworkflow-dev/kworkflow/commit/2197fd971b2d4b3fca68286b416be805634c8be0))
* show a wait's events in the run's chat thread ([ca9b81d](https://github.com/kworkflow-dev/kworkflow/commit/ca9b81d4739692311cdd90c2426d83165261f1e1))


### Bug Fixes

* **authoring:** log why the server can't read a run ([c2388d0](https://github.com/kworkflow-dev/kworkflow/commit/c2388d05719c14dc5197357b167a462ab0d0edfe))
* **engine:** fail a run whose message or output is too long, instead of hanging it ([8903d66](https://github.com/kworkflow-dev/kworkflow/commit/8903d661323b7af4e2e2756c3d217b2b8f7d55dc))
* **engine:** link a given-back event to the run's trace once ([77cdd6c](https://github.com/kworkflow-dev/kworkflow/commit/77cdd6c183fa3c10a41acba8f664d68de77e92e1))
* **engine:** mark and order what a run shows of its events ([5c11724](https://github.com/kworkflow-dev/kworkflow/commit/5c11724c420dd969bbdfcad0cb05b39506638216))
* **engine:** refuse a message once the run has decided to end ([1393605](https://github.com/kworkflow-dev/kworkflow/commit/1393605f0fce347d22d363a14ad5818445f40f29))
* **engine:** refuse messages to a run that failed before its first step ([11c60f4](https://github.com/kworkflow-dev/kworkflow/commit/11c60f41bcb642e316b35a4be87bb6e50ed64891))
* **engine:** show events with the scope of the wait's latest visit ([073c5c6](https://github.com/kworkflow-dev/kworkflow/commit/073c5c6a05ec01bd402303196e46999e2a4edee7))
* **slackbridge:** answer in conversations that an older bridge began ([cc222ff](https://github.com/kworkflow-dev/kworkflow/commit/cc222ff5f9e6ebf1d717b891b390275fc02e3ffc))

## [0.39.0-alpha.6](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.5...v0.39.0-alpha.6) (2026-12-27)


### ⚠ BREAKING CHANGES

* **engine:** An empty string in a reply to a message no longer changes a key of `output.data`. A title with `output.text` grows with each reply, and over 3,000 characters Slack shows no buttons for it. For a planner that returns the whole plan as text each time, use `${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}`.
* **chat:** the thread of an open run in which somebody interrupts an agent, or which waits in a step that the checklist leaves out, may not replay. Such runs must finish or be cancelled before the upgrade.
* **engine:** After a reply at an approval with discussWith, the agent's `output.text` has the plan and then each reply, and `output.data` keeps the keys that the reply doesn't send. Both had only the last reply before. POST /v1/runs/{namespace}/{id}/messages ignores `approval`. A client that still sends it gets no refusal any more, and its message closes whichever approval is open.
* **chat:** a report keeps its line breaks in the inbox API, and one of over 500 characters is cut to 350 characters or fewer.
* **engine:** three kinds of open runs can't replay. Let them finish or cancel them before the upgrade. An older worker ended an agent step with attempts left at once, after a failure whose type kworkflow doesn't list, such as a connection to kagent that failed, and the run went on. An older worker tried a step again after it had tried for 30 minutes to deliver an answer, and kagent or a proxy had answered with an HTTP error such as 502 or 503. Somebody terminated the AgentStep_v1 workflow of an attempt or of a turn for messages, and the run went on.
* **slack:** POST /v1/runs/{namespace}/{id}/messages no longer returns `held` and no longer reads `approval`. It returns `discussed` instead. The button under an answer from before the upgrade does nothing, and the run never got the message above it, so send that message again. Upgrade the bridge together with the inbox. Open runs replay. With slack.serveWorker on, let each open ChatThread_v1 workflow end, or terminate it, before the upgrade.
* **engine:** three kinds of open runs can't replay. Let them finish or cancel them before the upgrade. An older worker ended an agent step with attempts left at once, after a failure whose type kworkflow doesn't list, such as a connection to kagent that failed, and the run went on. An older worker tried a step again after it couldn't deliver an answer because kagent answered with HTTP 503 for 30 minutes. Somebody terminated the AgentStep_v1 workflow of an attempt or of a turn for messages, and the run went on.
* **engine:** an open run can't replay when somebody terminated an attempt's AgentStep_v1 workflow and the step then tried again. Let such runs finish or cancel them before the upgrade.

### Features

* **slack:** send a reply at a decision straight to the agent that prepared it ([b22b65a](https://github.com/kworkflow-dev/kworkflow/commit/b22b65a928b9166b0374b99d1b8cf880745a61cc))
* **tools:** add a process that calls MCP tools for the worker ([8ffd041](https://github.com/kworkflow-dev/kworkflow/commit/8ffd041a0daf73c64fdf6b5f830b5082452c2a1f))


### Bug Fixes

* **chat:** drop an answer that an interrupt overtakes ([146a8f9](https://github.com/kworkflow-dev/kworkflow/commit/146a8f91f153755d66c2cdff7eecc27a7fa79b59))
* **chat:** keep each line of a run's thread true and whole ([c70eec5](https://github.com/kworkflow-dev/kworkflow/commit/c70eec5f38d8ce432fdff8ad05cc6c3c652e8b10))
* **chat:** quote a report with its Markdown ([db9a225](https://github.com/kworkflow-dev/kworkflow/commit/db9a2259a116fbf6070a3d8ba7bdc8d77b872b55))
* **chat:** say how long a run waits, and not until when ([073a636](https://github.com/kworkflow-dev/kworkflow/commit/073a636eed2c6ac7ee9abefedb092d6fc5db7a58))
* **chat:** say what becomes of a message before the agent answers it ([8137f0a](https://github.com/kworkflow-dev/kworkflow/commit/8137f0abaf5f6e401dbcb5f173ee1370bea60000))
* **engine:** end every old task, and say so while it takes time ([23e0e3a](https://github.com/kworkflow-dev/kworkflow/commit/23e0e3a0b8ff9d4169b8cd7d8442985fdfe9c3f7))
* **engine:** end the last attempt's task before the next one starts ([4c433d3](https://github.com/kworkflow-dev/kworkflow/commit/4c433d3c4974dbe3fe4e36e7866064ee8d375feb))
* **engine:** keep the plan when a reply sends it empty ([0f1a407](https://github.com/kworkflow-dev/kworkflow/commit/0f1a407d8616e9d9c2ea85df1182b68a9e050f7b))
* **engine:** keep the plan when its agent answers a reply at a decision ([3d3a656](https://github.com/kworkflow-dev/kworkflow/commit/3d3a65670697c486a4883b1dc69f872fee1f5db3))
* **engine:** look for a task after a refused opening too ([eba7952](https://github.com/kworkflow-dev/kworkflow/commit/eba7952dcab192c4a538bc9c4a49ab4e8d18ea30))
* **examples:** don't repeat an old answer in the review's report ([2db992a](https://github.com/kworkflow-dev/kworkflow/commit/2db992ac1d4720dbef45e8226b9e310d916f6e54))
* **tools:** answer the pings of a server during a call ([5829f3f](https://github.com/kworkflow-dev/kworkflow/commit/5829f3f5c8478daa7d34a8c67818075f3f435cbd))
* **tools:** bound what one server or one list entry can do ([b756823](https://github.com/kworkflow-dev/kworkflow/commit/b756823104aa45e47c95f1d82c9ddafd40c18421))
* **tools:** keep trouble on the server stream away from the call ([b78f2b1](https://github.com/kworkflow-dev/kworkflow/commit/b78f2b122f8fe5adb4e4f532e0edf70434c29d4d))

## [0.39.0-alpha.5](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.4...v0.39.0-alpha.5) (2026-12-27)


### ⚠ BREAKING CHANGES

* **chat:** a thread's workflow no longer records a version marker. With slack.serveWorker on, open runs must finish or be cancelled before the upgrade.
* **chat:** a thread that Temporal keeps issues new commands when it learns its run. With slack.serveWorker on, its open runs must finish or be cancelled before the upgrade.
* **chat:** a chat thread that Temporal keeps now sends one more private note. With slack.serveWorker on, open threads must end or be terminated before the upgrade.
* **chart:** KworkflowContainerRestarting replaces KworkflowSlackRestarted. Alertmanager routes and silences that name the old one need the new name. The alerts need up for the job kworkflow.
* **chart:** KworkflowDeadlinesOverdue replaces KworkflowHumanTasksOverdue and KworkflowEventWaitsOverdue. Several alerts have more labels, and KworkflowSessionLocked now fires on the second refusal in 10 minutes. Update Alertmanager routes and silences that name them.
* **engine:** kw_runs_total no longer counts a rejected run with status="failed". A query that wants both needs status=~"failed|rejected".
* **engine:** an open run in which a step already started a second attempt can't replay on this release. Let such runs finish or cancel them before the upgrade, and before a rollback.
* **engine:** with slack.serveWorker on, chat threads that are open must finish, or an operator must terminate their chat-run/ workflows, before the upgrade. Runs themselves can stay open.
* **chat:** chat threads that are open with updates can't replay. They must end or be terminated before the upgrade.

### Features

* **chart:** alert on the first failure and show it on the dashboards ([63947fb](https://github.com/kworkflow-dev/kworkflow/commit/63947fbe3e1f61b63892c8b7b2aa2efc27339e55))
* **chart:** alert on the first failure, and say what to do for each alert ([d0178c8](https://github.com/kworkflow-dev/kworkflow/commit/d0178c8727a1fbad045c03feb617a15525982eec))
* **chart:** show slow steps, stuck runs and first failures on the dashboards ([cc7c103](https://github.com/kworkflow-dev/kworkflow/commit/cc7c103a345ee3402bd6238a991c4fa17becacb0))
* **chat:** interrupt an agent from the run's Slack thread ([b4abba0](https://github.com/kworkflow-dev/kworkflow/commit/b4abba07534e99d227c46a8c6fb511b10acb5b95))
* **chat:** keep Slack threads in Temporal, off by default ([b03f726](https://github.com/kworkflow-dev/kworkflow/commit/b03f726e66e3688b6360edf23cb228eeab50a427))
* **chat:** say in a thread that a step tries again ([2e1d71a](https://github.com/kworkflow-dev/kworkflow/commit/2e1d71ac505d8d0cbb91604c02bcc2d762e8db14))
* **chat:** store an event in Temporal without a worker ([e717e3d](https://github.com/kworkflow-dev/kworkflow/commit/e717e3db33cbc720175d0175ac97083bceecc4d5))
* **engine:** a conversation tells the chat thread of a message ([9c8bae2](https://github.com/kworkflow-dev/kworkflow/commit/9c8bae24e2722c4f43b69742870b82765bd89e7f))
* **engine:** a run tells its chat thread at once ([f978399](https://github.com/kworkflow-dev/kworkflow/commit/f978399a0a274d16c716a09f4d38a24b8c7b81ef))
* **engine:** count a run that a person rejected apart from failed runs ([64232c3](https://github.com/kworkflow-dev/kworkflow/commit/64232c366a6e910541f679b7d39a2bbc259b87c1))
* **engine:** let a person interrupt the agent that works ([8bab8be](https://github.com/kworkflow-dev/kworkflow/commit/8bab8be0a05398812c5b9842c9b423a51693fa7b))
* **engine:** wait before a failed step's next attempt ([5abc25c](https://github.com/kworkflow-dev/kworkflow/commit/5abc25ca3eebb1757c41ff0475913c34994901f1))
* **engine:** wait before a failed step's next attempt ([726e808](https://github.com/kworkflow-dev/kworkflow/commit/726e808bff4c917e6ecc226c4a7e06012674553d))
* let a person interrupt an agent with a message ([260b7ca](https://github.com/kworkflow-dev/kworkflow/commit/260b7ca4fb54edb86f3b96c0d69d588f3e6e5960))


### Bug Fixes

* **chart:** alert on a failure that comes back after a restart ([115d621](https://github.com/kworkflow-dev/kworkflow/commit/115d62187b607505c127abf14e7ddb1b384c6f7f))
* **chat:** bound what a thread carries to its next execution ([5c529e8](https://github.com/kworkflow-dev/kworkflow/commit/5c529e82c9d8406e3ed6eaf0dbec41f1b9eba1d4))
* **chat:** keep a backlog before what is new ([a914467](https://github.com/kworkflow-dev/kworkflow/commit/a914467aa970c6f69aa911742c4802cb5cef9d6e))
* **chat:** keep a reply that comes before its thread's workflow ([d24471d](https://github.com/kworkflow-dev/kworkflow/commit/d24471d2c5c201db3245e58bde0e944da7b2ee21))
* **chat:** keep a reply that comes before its thread's workflow ([7a69ebb](https://github.com/kworkflow-dev/kworkflow/commit/7a69ebbe971bec5346212e628373cf83290c8765))
* **chat:** keep an early reply to a run's first message inside a thread ([f693760](https://github.com/kworkflow-dev/kworkflow/commit/f69376091d5a9196e22c892ecea4abae803b024a))
* **chat:** keep an early reply when the first message shows its marks late ([c4658a5](https://github.com/kworkflow-dev/kworkflow/commit/c4658a55c6551becb5e00ac57cae2a79df3c6478))
* **chat:** read a long backlog in parts from the first read on ([8934642](https://github.com/kworkflow-dev/kworkflow/commit/89346424670e0c43da99f43b517d948eae18b39e))
* **chat:** send a refused interrupt note only once ([0168d3d](https://github.com/kworkflow-dev/kworkflow/commit/0168d3dcdc99393994f63016add6fe200a6da6dc))
* **chat:** send the interrupt button again after an outage ([288d8ea](https://github.com/kworkflow-dev/kworkflow/commit/288d8ea0b83f3d04f2bb62658c35d6af6f8042fa))
* **engine:** ask a person once when an interrupt ends the task ([59920cc](https://github.com/kworkflow-dev/kworkflow/commit/59920ccfda1d5c169c496babc4070679ccda615c))
* **engine:** bound what a conversation carries by its whole size ([91947f9](https://github.com/kworkflow-dev/kworkflow/commit/91947f9a8942595b02491677a351aab94f9cc637))
* **engine:** count &lt;, &gt; and & in a message as one byte ([fb19789](https://github.com/kworkflow-dev/kworkflow/commit/fb19789d67970b57119358300a265b20b0d37ae6))
* **engine:** hand back a failed attempt's messages, and heed the fan-out's timeout in a called run ([68876b7](https://github.com/kworkflow-dev/kworkflow/commit/68876b7b414b47d61f21e3dda34b3e9bdefbc8d6))
* **engine:** keep an interrupt an interrupt when a person answers meanwhile ([f06a025](https://github.com/kworkflow-dev/kworkflow/commit/f06a02569e1a997d643486fca38b6bdb49adf8f1))
* **gateway:** keep pulling JetStream messages after a quick one ([8834058](https://github.com/kworkflow-dev/kworkflow/commit/88340584609879335c1a760e47f58bebeb3258c4))
* **gateway:** stop JetStream events from waiting 4 seconds at random ([c5d9b2b](https://github.com/kworkflow-dev/kworkflow/commit/c5d9b2bb993e619076dc41e67ef0984da6fd5e55))
* **inbox:** say in the audit log what a stop did ([33372c6](https://github.com/kworkflow-dev/kworkflow/commit/33372c6757859f65bcea29929546881108ebeac2))
* **slackbridge:** acknowledge a slow click in time ([2062e73](https://github.com/kworkflow-dev/kworkflow/commit/2062e73159be5edd31ba9f8d56a1f252adc7855d))
* **slackbridge:** tell the writer when a message is too long, and wait for slow clicks ([b2030e7](https://github.com/kworkflow-dev/kworkflow/commit/b2030e785e65b65b64988ffa8a828700053ef495))


### Reverts

* **chat:** read a long backlog in one go again ([3bcc698](https://github.com/kworkflow-dev/kworkflow/commit/3bcc6982b2b61366439e56398043607c595b590c))
* keep an early reply to a run's first message inside a thread ([52cbe21](https://github.com/kworkflow-dev/kworkflow/commit/52cbe21028cc02562cab68007999912395948642))


### Code Refactoring

* **chat:** drop the version check for the bounds on a thread ([92356c3](https://github.com/kworkflow-dev/kworkflow/commit/92356c31b6183e4efaf05909fa232b7720e3b753))

## [0.39.0-alpha.4](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.3...v0.39.0-alpha.4) (2026-12-26)


### ⚠ BREAKING CHANGES

* **gateway,inbox,authoring:** the authoring server answers a refused request or an outage with a JSON body, and an outage with 503. At the gateway, a spent budget for token reviews counts as `rejected` with the reason `limited`, where it was `unavailable`.
* **engine:** an approval without `onReject: continue` that nobody answers in time ends its step as `timed_out`, where it was `rejected`. A later step of the same run that compares `steps.<name>.status` with `rejected` no longer takes that branch, so compare it with `timed_out` too. `declined` in `runStatus` stays false for such a run, as before, because the run failed. Slack now says that nobody answered in time, where it said that the answer was no. While old and new workers run together, an agent step on an old worker can get the new result of `AwaitTask`. If its agent failed, the step fails as `StepFailed`, which isn't retried, where `AgentFailed` is. Let open agent steps finish before the upgrade, or start the failed runs again.
* **engine:** an approval without onReject: continue that nobody answers before its deadline fails with HumanDeadlineExceeded and the step status timed_out, where it was ApprovalRejected and rejected. kw_kagent_calls_total counts an HTTP 401 or 403 from kagent under reason="UNAUTHORIZED", where it was "unknown".
* **gateway:** kw_events_total counts a broker's message that isn't delivered again as dead_lettered or dropped, not as rejected, and has a new label, reason.
* **server:** kw_inbox_requests_total{route,outcome} replaces kw_inbox_responses_total and kw_inbox_cancels_total. The outcomes decided and requested are now ok.
* **engine:** GET /v1/runs/{namespace}/{id} and the authoring server's runStatus have waiting, a list of message numbers, in place of the count unread. Upgrade the server, the worker and the Slack bridge together. Until all run this version, a bridge can say that an agent has a message that still waits.
* **slackbridge:** kw_slack_calls_total replaces kw_slack_posts_total, kw_slack_statuses_total and kw_slack_checklist_updates_total. kw_slack_gave_up_total replaces the outcome gave_up of kw_slack_conversation_replies_total. Change dashboards and alerts of your own that read them.
* **engine:** after a rollback, an older worker can't replay an open agent step that waited for a busy session. Let such runs finish or cancel them first.

### Features

* **engine:** let an agent ask another agent before a person ([29989e2](https://github.com/kworkflow-dev/kworkflow/commit/29989e25ba5692ca5b6ad752209fae60e522feb3))
* **engine:** show why a run failed, waited or ran slowly ([853c57b](https://github.com/kworkflow-dev/kworkflow/commit/853c57b323e75bfd44f36f1e2d2bc7ea545961dc))
* **engine:** show why a run failed, waited or ran slowly ([587acb1](https://github.com/kworkflow-dev/kworkflow/commit/587acb1d2f4f585d06c27e85f7f80a7eefd5e0fb))
* **gateway:** say why an event was not accepted ([fd04f92](https://github.com/kworkflow-dev/kworkflow/commit/fd04f926a3ff34e267b42b14c3a25fe084e91551))
* **server:** count and log the requests the inbox and authoring refuse ([b6c6c8f](https://github.com/kworkflow-dev/kworkflow/commit/b6c6c8f3478770687b93d7560c1fb45410c7ccaf))
* **server:** log and count why the inbox, gateway and authoring refuse a request ([4305b26](https://github.com/kworkflow-dev/kworkflow/commit/4305b26246fee7ff5398d9500a193a48fdffaa2c))
* **slackbridge:** alert when Slack and the bridge stop talking ([f9e867c](https://github.com/kworkflow-dev/kworkflow/commit/f9e867ccda31a38e95c683697ba305a05992e396))
* **slackbridge:** alert when Slack and the bridge stop talking ([7e81efb](https://github.com/kworkflow-dev/kworkflow/commit/7e81efb7e809e24e556bac81c679acaef1f3c24e))
* **slackbridge:** let a workflow say when a run gets a thread ([5935397](https://github.com/kworkflow-dev/kworkflow/commit/593539738287e9404e1599144433c822cc5c9080))
* **slackbridge:** put the trace ID on each log line ([03c19c6](https://github.com/kworkflow-dev/kworkflow/commit/03c19c66e6df20c5c805693d064b38cab2d2912a))


### Bug Fixes

* **engine:** keep the notify webhook's URL out of errors ([28c0ca6](https://github.com/kworkflow-dev/kworkflow/commit/28c0ca62246dd4c8b4ed77e0732261bfa96c4fd9))
* **engine:** keep the notify webhook's URL out of errors ([6e97ee3](https://github.com/kworkflow-dev/kworkflow/commit/6e97ee385d997f2989d5aeb542589995e3085b08))
* **engine:** say which messages to a run wait, not how many ([1b79d41](https://github.com/kworkflow-dev/kworkflow/commit/1b79d41c4e09eaf14228eece006da20cb935fd1f))
* **engine:** say which messages to a run wait, not how many ([4c00363](https://github.com/kworkflow-dev/kworkflow/commit/4c0036303f5c51edd146a620b368339284aa1bdd))
* **engine:** start no turn in a busy session after a stop ([ec65997](https://github.com/kworkflow-dev/kworkflow/commit/ec659975e588a6fbfe1f927e6b808249fd32b10b))
* **gateway,inbox,authoring:** let no stranger fire an alert or hide a line ([b920311](https://github.com/kworkflow-dev/kworkflow/commit/b9203112719e82a258524cab19f0033263a629d8))
* **gateway:** answer 404 for a namespace that the server doesn't watch ([6e34b5c](https://github.com/kworkflow-dev/kworkflow/commit/6e34b5cc6392842103387968591aa2d43fb3fd2d))
* **inbox:** refuse an unknown codec caller without a panic before Routes ([4600319](https://github.com/kworkflow-dev/kworkflow/commit/4600319131a0cf7384075fdf2404966b2229ec04))
* **kagent:** replace an invoker token that kagent refuses ([8f2520f](https://github.com/kworkflow-dev/kworkflow/commit/8f2520fc8e1addbea4187e94863d6402b31fa768))
* **kagent:** replace an invoker token that kagent refuses ([a6b5c2f](https://github.com/kworkflow-dev/kworkflow/commit/a6b5c2f5ad211b89565728a79b09c42d13932202)), refs [#21](https://github.com/kworkflow-dev/kworkflow/issues/21)
* **slackbridge:** keep reading a failed run until its thread has it ([7f3c313](https://github.com/kworkflow-dev/kworkflow/commit/7f3c3135c21b558c7ad88e46319bc4fad8d76051))
* **slackbridge:** lose and repeat less after a new connection ([7f6e59a](https://github.com/kworkflow-dev/kworkflow/commit/7f6e59a94c3a87a9548e425f8326fd5404c3ec29))
* **slackbridge:** show lost connections and tell whose refusal it is ([6b07390](https://github.com/kworkflow-dev/kworkflow/commit/6b073903e23a5fac7a069e9b7082b3cf34c10841))
* **slackbridge:** take the replies written without a connection ([bcc030b](https://github.com/kworkflow-dev/kworkflow/commit/bcc030bc2fc93cb05fc9c3f007f9cbbadbca67d6))
* **slackbridge:** take the replies written without a connection ([7a17a1f](https://github.com/kworkflow-dev/kworkflow/commit/7a17a1ffc8e857b7664eadb3a1f9d3a32fca71b6))


### Tests

* **engine:** check the signals that no test covered ([91d8653](https://github.com/kworkflow-dev/kworkflow/commit/91d8653475d78be51085c61a3bd066dfb4acc3b7))

## [0.39.0-alpha.3](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.2...v0.39.0-alpha.3) (2026-12-26)


### ⚠ BREAKING CHANGES

* **gateway:** the API server refuses a new or changed maxBodyBytes over 26214400 on an EventSource. A stored one still applies while its value stays the same, and takes bodies up to 26214400 bytes. On every HTTP port, a body has 10 seconds to arrive, and a connection may idle for 2 minutes.

### Features

* **engine:** tell the agent in a thread how the work goes ([8e8155e](https://github.com/kworkflow-dev/kworkflow/commit/8e8155e4460a98f727c4286e311f16f9aa3a9a87))
* **slackbridge:** show that an agent is still working ([b781782](https://github.com/kworkflow-dev/kworkflow/commit/b781782c2e2ab0f806c3cbd9f1631d7024ff46df))


### Bug Fixes

* **gateway:** bound the size of a request body and the time it takes ([14e048e](https://github.com/kworkflow-dev/kworkflow/commit/14e048e89518b28ced9142d2a09a1727c923d763))
* **httpx:** finish open requests before a server exits ([9b8f624](https://github.com/kworkflow-dev/kworkflow/commit/9b8f6246b2fb0d2b25735859b09c8ca78435a928))
* **inbox:** read the agents' tool calls at the same time ([fc3636b](https://github.com/kworkflow-dev/kworkflow/commit/fc3636b763cdcf5a5c31c036d5374bffe00ece93))
* **slack:** drop the tool calls of an earlier turn at once ([2b49582](https://github.com/kworkflow-dev/kworkflow/commit/2b4958267803ffe425d9ef709e0dc24622be9f19))
* **slack:** let other changes go before tool calls ([b3122ff](https://github.com/kworkflow-dev/kworkflow/commit/b3122fff5ab8dadb4fa887f80120c39cf8a77a89))

## [0.39.0-alpha.2](https://github.com/kworkflow-dev/kworkflow/compare/v0.39.0-alpha.1...v0.39.0-alpha.2) (2026-12-25)


### Bug Fixes

* **inbox:** list the tasks when exact parsing fails ([8f9779f](https://github.com/kworkflow-dev/kworkflow/commit/8f9779fb9c66c66bf0a9ad580ae2bc5899c7e126))
* **inbox:** show every digit of a tool's argument on the inbox page ([488cd12](https://github.com/kworkflow-dev/kworkflow/commit/488cd12893d5d3eb19d964aa251da247038febfa))
* **kagent:** show an approver every digit of a tool's argument ([15dfca9](https://github.com/kworkflow-dev/kworkflow/commit/15dfca9373427e0564e515f510b40576903033e4))
* **kagent:** show an approver every digit of a tool's argument ([e9ea54d](https://github.com/kworkflow-dev/kworkflow/commit/e9ea54dd00c2d5f38f3c1a2e752aa27cd1efbf79))

## [0.39.0-alpha.1](https://github.com/kworkflow-dev/kworkflow/compare/v0.38.1...v0.39.0-alpha.1) (2026-12-25)


### ⚠ BREAKING CHANGES

* **slackbridge:** a run's Slack thread shows the whole report of each step that conversation.checklist has, when the step ends. Before, it showed the first 60 characters or so unless the run went back or failed.

### Features

* **slackbridge:** say what came out of a step and what comes next ([d1e991a](https://github.com/kworkflow-dev/kworkflow/commit/d1e991a2e4bc2ad140de78def3bb4fffca00fa9f))
* **slackbridge:** say what came out of a step and what comes next ([d176731](https://github.com/kworkflow-dev/kworkflow/commit/d176731083c600ae1eaa117854bd04337871f792))


### Bug Fixes

* **compiler:** reject unknown fields on a step result ([1712e00](https://github.com/kworkflow-dev/kworkflow/commit/1712e00f2d8220f8ad3f3547ada9f7f3d13c3148)), refs [#78](https://github.com/kworkflow-dev/kworkflow/issues/78)
* **compiler:** reject unknown fields on step results ([6b88882](https://github.com/kworkflow-dev/kworkflow/commit/6b8888206a19690fd6092568f1d3bac79218500e))
* **slackbridge:** post text when Slack refuses a message's blocks ([ad402fb](https://github.com/kworkflow-dev/kworkflow/commit/ad402fb477f652efeb659f98ec414bc770752e56))
* **slackbridge:** refuse a click only when the message is gone ([a02c2b5](https://github.com/kworkflow-dev/kworkflow/commit/a02c2b57b93458c979e9b1f7987859834256493c))
* **slackbridge:** say a report once when its step ran again ([0c72cff](https://github.com/kworkflow-dev/kworkflow/commit/0c72cff1329b88239606e0b1710d27ec8131682f))
* **slackbridge:** say once that a step without a report is done ([2bc9fc0](https://github.com/kworkflow-dev/kworkflow/commit/2bc9fc05c3078df63341113fef0b0cff96f17751))
* **slackbridge:** show text when Slack refuses a message's blocks ([4e276ca](https://github.com/kworkflow-dev/kworkflow/commit/4e276ca564b4c7c5af6148bdca59cd4fbe403275))
* **slackbridge:** start nothing from a card whose message changed ([d370e55](https://github.com/kworkflow-dev/kworkflow/commit/d370e55768db1d7815cc00a0da2f5ca22d4db5c2))
* **slackbridge:** take back a card after a restart too ([2129f26](https://github.com/kworkflow-dev/kworkflow/commit/2129f26bf8d4905fee0a7d4c3b96d0e5271cb8ca))

## [0.38.1](https://github.com/kworkflow-dev/kworkflow/compare/v0.38.0...v0.38.1) (2026-12-25)


### Bug Fixes

* **slackbridge:** leave empty text out of a run's first message ([3b0666c](https://github.com/kworkflow-dev/kworkflow/commit/3b0666cade1a4dda6e8aa3543d5db6df9fdf53e3))
* **slackbridge:** leave empty text out of a run's first message ([866fa88](https://github.com/kworkflow-dev/kworkflow/commit/866fa88a8c769965f580d416aafbdb86198f162b))

## [0.38.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.37.0...v0.38.0) (2026-12-25)


### Features

* **engine:** give each of output.replies its text and its parsed data ([44231f4](https://github.com/kworkflow-dev/kworkflow/commit/44231f45c5fc0093df28e3ec1dbacef1badb3d78))
* show in the thread what a working agent answers to a message ([6814b04](https://github.com/kworkflow-dev/kworkflow/commit/6814b040c08081462ed9e2de6401d57db65bad6e))
* **slack:** start a run by asking for it ([87a7334](https://github.com/kworkflow-dev/kworkflow/commit/87a73341825e1dc7f84008341a1ebdd8966f5d5f))


### Bug Fixes

* **engine:** decode messages from 0.37.0, whose held was a bool ([505b006](https://github.com/kworkflow-dev/kworkflow/commit/505b006b4100e6a90795501807d5a0175e0f492a))
* **engine:** post only an answer that is about what the agent said ([81340bb](https://github.com/kworkflow-dev/kworkflow/commit/81340bb7408cfc462598f6ec3abf62fc3ec612cc))
* **examples:** count the reviewer's last verdict and show no JSON ([2106729](https://github.com/kworkflow-dev/kworkflow/commit/210672997fcc29b5d341e37f395ffb0d5d7cb475))
* **slackbridge:** name the step that answers a message in one line ([36a1fcd](https://github.com/kworkflow-dev/kworkflow/commit/36a1fcd5ecd4556334f7bad6aa5dd9f9505e4903))

## [0.37.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.36.0...v0.37.0) (2026-12-25)


### Features

* show what came out of a step and what a run leaves ([ef08152](https://github.com/kworkflow-dev/kworkflow/commit/ef08152cf8bd4b3ee1154f3b03770d75dec18873))
* **slack:** have an agent answer replies in a run's thread ([a8ed10b](https://github.com/kworkflow-dev/kworkflow/commit/a8ed10bfc39c1da8c2ffb3140581cd3e130d71e6))
* tell the agent in a run's thread what came out of each step ([d2f811d](https://github.com/kworkflow-dev/kworkflow/commit/d2f811d289bb25e769bca067dde801f343ab4607))


### Bug Fixes

* keep reports the thread doesn't show from the agent that answers ([dc114fc](https://github.com/kworkflow-dev/kworkflow/commit/dc114fcb8a50fd8a0e172a6986050168aa8720b4))
* **slack:** take the answer away with a deleted message ([af71e9c](https://github.com/kworkflow-dev/kworkflow/commit/af71e9c65aa109bdc4eaff4d3650692382a69edf))

## [0.36.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.35.0...v0.36.0) (2026-12-25)


### ⚠ BREAKING CHANGES

* **engine:** an agent step's data no longer has `droppedMessages`, and POST /v1/runs/{namespace}/{id}/messages answers 429 when 50 messages or 32 KiB wait.
* **engine:** an agent step's data no longer has `droppedMessages`, and POST /v1/runs/{namespace}/{id}/messages answers 429 when 50 messages or 32 KiB wait.

### Bug Fixes

* **ci:** look up example schemas locally before asking GitHub ([b408210](https://github.com/kworkflow-dev/kworkflow/commit/b40821067a0c2a739debf5555fa5a1b7ed9a0a54))
* **ci:** look up example schemas locally before asking GitHub ([c680fb5](https://github.com/kworkflow-dev/kworkflow/commit/c680fb52b8af2bd99cfb579b253e783d2651e334))
* **engine:** refuse a message that doesn't fit in the queue ([5d937e6](https://github.com/kworkflow-dev/kworkflow/commit/5d937e657115bfa433936cc48de1600111bcdcf8))
* **engine:** refuse a message that doesn't fit in the queue ([7b461ad](https://github.com/kworkflow-dev/kworkflow/commit/7b461adbf6c152a58449c3994f64d777ba85343c))
* **engine:** say why a run went back when a fan-out partly failed ([d2e8cba](https://github.com/kworkflow-dev/kworkflow/commit/d2e8cbaed88a581adea2a11274525b9f8d1a234a))
* **slackbridge:** keep a status within 50 characters ([aafc743](https://github.com/kworkflow-dev/kworkflow/commit/aafc7430989829073f46c59a3914325840b268e2))
* **slackbridge:** keep a status within 50 characters ([326381b](https://github.com/kworkflow-dev/kworkflow/commit/326381b300c1cc09966a650ebca7f04069cf93b0))
* **slackbridge:** make a run's thread true and plain at every point ([8cc1fde](https://github.com/kworkflow-dev/kworkflow/commit/8cc1fde498c3d2612e021556230ca88815f4eed5))
* **slackbridge:** post nothing old after an upgrade, and take discussWith from the run ([a73f94d](https://github.com/kworkflow-dev/kworkflow/commit/a73f94d5642d401788626baba1b725bcdd9e8f93))
* **slackbridge:** say whether a reply closes an approval from the run's state ([7d2aa86](https://github.com/kworkflow-dev/kworkflow/commit/7d2aa86a4d84bcdbdc0504c9df27d07b9a07fcda))
* **slackbridge:** say whether a reply closes an approval from the run's state ([20b7f45](https://github.com/kworkflow-dev/kworkflow/commit/20b7f45f8dec1e1381dce4f5aba530b33c8dca73))
* **slackbridge:** tell the truth after a restart and about who stopped a run ([8efce60](https://github.com/kworkflow-dev/kworkflow/commit/8efce60dec8d06db7cdb092a100832af0674874e))
* **slackbridge:** tell the truth after a restart and about who stopped a run ([7809387](https://github.com/kworkflow-dev/kworkflow/commit/78093875e27df6416bf815879d5c6286bcbaa64f))
* **test:** bound CPU time, not wall time, in the expression cost tests ([3ae7342](https://github.com/kworkflow-dev/kworkflow/commit/3ae73426b49d3e294d1667d218cfb9602a6bb3ea))
* **test:** make the deadline tests deterministic and bound CPU time in the limit tests ([7031aad](https://github.com/kworkflow-dev/kworkflow/commit/7031aada843b1c25e8df8d0bca01edd5f4029318))

## [0.35.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.34.0...v0.35.0) (2026-12-25)


### Features

* **inbox:** say whether an agent works on a run and what the run skipped ([8bfe0e2](https://github.com/kworkflow-dev/kworkflow/commit/8bfe0e24f4fcad495ad62b1a8221e3da95fd23da))
* **slackbridge:** show each step by a description its author writes ([16333f3](https://github.com/kworkflow-dev/kworkflow/commit/16333f3515ee52f943a7759c5a12080b83918b1c))
* **slackbridge:** show in a thread that an agent works, and what was skipped ([b99a26a](https://github.com/kworkflow-dev/kworkflow/commit/b99a26abc886ebedee0e85645cd0a9bcbcff083b))
* **slackbridge:** show that an agent works, and what a run skipped ([f50b04b](https://github.com/kworkflow-dev/kworkflow/commit/f50b04bcc8405625dcebb5bd9689ffdc9b75f4d7))
* **slack:** name steps by a description their author writes ([7fff8f4](https://github.com/kworkflow-dev/kworkflow/commit/7fff8f452483c3f77e5dc4e94148570bb16e5758))


### Bug Fixes

* **slackbridge:** name a stage skipped at every visit once ([cdbf1b7](https://github.com/kworkflow-dev/kworkflow/commit/cdbf1b75ee03b7293217d6979e34382b9002b9c3))
* **slackbridge:** say that a wait without a description is a wait ([4edee4e](https://github.com/kworkflow-dev/kworkflow/commit/4edee4ec59885b1c5be07afcc5fd2889c79011e7))

## [0.34.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.33.0...v0.34.0) (2026-12-24)


### Features

* **engine:** trace each run on its own and label why steps fail ([4456933](https://github.com/kworkflow-dev/kworkflow/commit/445693350092e9008a33e1e16bf4b2792c6cf3e1))

## [0.33.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.32.0...v0.33.0) (2026-12-24)


### ⚠ BREAKING CHANGES

* **slack:** a run whose history or tree of runs is near its limit fails with RunTooLarge instead of CallRefused.
* **engine:** Before you upgrade to this release or roll back from it, let open runs finish or cancel them. While old and new workers run together, an agent step that loses its reply can stop replaying.

### Features

* **engine:** keep the decisions of a closed run ([bb5d0b2](https://github.com/kworkflow-dev/kworkflow/commit/bb5d0b20e998d628c2c6034ea9227ecad716dc7d))
* let a Workflow step run another Workflow ([1271828](https://github.com/kworkflow-dev/kworkflow/commit/1271828d23d1956463d3cebc3e0da1030d2497fe))
* **slack:** build rich text from an agent's Markdown ([b7299b7](https://github.com/kworkflow-dev/kworkflow/commit/b7299b7841fb2ddd0b9746aa2d82673c88319044))
* **slack:** render the Markdown of an agent's reply ([d646512](https://github.com/kworkflow-dev/kworkflow/commit/d646512f2eb66f65cfbadf4960023a621bc77fcf))
* **slack:** render the Markdown of an agent's reply as rich text ([a85120f](https://github.com/kworkflow-dev/kworkflow/commit/a85120f89563ac7d96d604f44a611c28b2beacd0))
* **slack:** say in the thread how each task and the run ended ([3dfba63](https://github.com/kworkflow-dev/kworkflow/commit/3dfba63e15b9841a494b72ef808bfa0dfce9f295))
* **slack:** say in the thread how each task and the run ended ([5ef6776](https://github.com/kworkflow-dev/kworkflow/commit/5ef67767782a46a226a2b75c8f2930a919e359f6))
* **slack:** write a run's thread in plain words ([bfa6433](https://github.com/kworkflow-dev/kworkflow/commit/bfa643357c552a14edfdf2f51e2e4782aabe8939))


### Bug Fixes

* **engine:** ask an agent with a lost reply to finish its work ([417376e](https://github.com/kworkflow-dev/kworkflow/commit/417376eadacfa5ae0849cb3e1ef04d081a6be8e6))
* **engine:** ask once more for an agent reply that kagent lost ([261ce04](https://github.com/kworkflow-dev/kworkflow/commit/261ce043167c1ec2ed24b6ed5ea6258566c23226))
* **slack:** bound what a hostile reply costs the bridge ([72aea93](https://github.com/kworkflow-dev/kworkflow/commit/72aea930bbb4c6c407935e0fb3fa44f7c842c690))
* **slack:** close the second review of rich text replies ([75865d8](https://github.com/kworkflow-dev/kworkflow/commit/75865d81d2df509387cb17cf04e21101a36b6fc5))
* **slack:** leave out table rows that have no text ([bebda70](https://github.com/kworkflow-dev/kworkflow/commit/bebda7055b3a4d7e443fb32ab589a0fff3e1b647))
* **slack:** make every line of a run's thread true ([324b126](https://github.com/kworkflow-dev/kworkflow/commit/324b1268f8e75b9212b07d1fe5ff2d49621d086e))
* **slack:** name a rejecter only when one task can have failed the run ([321e646](https://github.com/kworkflow-dev/kworkflow/commit/321e6460c274d5942bbcfd8c608b44f6963219a9))
* **slack:** say only what the run knows about a task's end ([4dadc2c](https://github.com/kworkflow-dev/kworkflow/commit/4dadc2c066e607db0f3d79602b261fc49bea8419))

## [0.32.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.31.0...v0.32.0) (2026-12-24)


### Features

* discuss an approval with an agent before deciding ([59d45dd](https://github.com/kworkflow-dev/kworkflow/commit/59d45dd8a525233b025426094a7df3b3b26f7cd2))
* discuss an approval with an agent before deciding ([2960b5a](https://github.com/kworkflow-dev/kworkflow/commit/2960b5a92510ac02fe94fdde9bc2370b5bf2e6cf))
* **engine:** run a workflow step as a child run ([be28868](https://github.com/kworkflow-dev/kworkflow/commit/be28868301021577e3ccf09c072a703ca1139059))
* **slack:** give the agent the thread it is in and the messages people link ([109262b](https://github.com/kworkflow-dev/kworkflow/commit/109262b8f41e24deb476cef479992473526a3e9f))
* **slack:** give the agent the thread it is in and the messages people link ([fad4e68](https://github.com/kworkflow-dev/kworkflow/commit/fad4e68818111f72bf5e39eb9e526c911dede98b))


### Bug Fixes

* **engine:** keep a discussion from using up a graph's visits ([485ef66](https://github.com/kworkflow-dev/kworkflow/commit/485ef66962db96d86d532da7930a9aa958f388a1))
* **slack:** send the whole thread each time and say what the agent lacks ([7126543](https://github.com/kworkflow-dev/kworkflow/commit/7126543a4d186c6e0ef03de72bb7ce78961cd360))

## [0.31.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.30.0...v0.31.0) (2026-12-24)


### Features

* **slack:** send replies in a conversation's thread to the agent ([680f733](https://github.com/kworkflow-dev/kworkflow/commit/680f733c3e6cf7b61452174d3c5e8f89b40086ea))
* **slack:** send replies in a conversation's thread to the agent ([409d33c](https://github.com/kworkflow-dev/kworkflow/commit/409d33ce90947cdb481ca2b470122111c3d8fe74))
* **slack:** trace what the bridge does, refuses and drops ([c8daa54](https://github.com/kworkflow-dev/kworkflow/commit/c8daa540ff7a39100af8b63b89728b5e6dcf077a))
* **slack:** trace what the bridge does, refuses and drops ([41deb43](https://github.com/kworkflow-dev/kworkflow/commit/41deb438d42e28fe4eb7a81a3d5ec78a489ef985))

## [0.30.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.29.1...v0.30.0) (2026-12-24)


### ⚠ BREAKING CHANGES

* **engine:** a parallel or forEach with onFailure: continue that times out no longer fails the run. A step after it now runs. Test for succeeded in expressions that read its results, because a test for failed misses the items that timed out or never started. A later step that needs every result can set if: steps.<name>.status == 'succeeded'. An alert on failed runs no longer fires for this timeout, but kw_steps_total still counts the step as timed_out.

### Features

* **engine:** keep the results of a fan-out that times out ([90329b8](https://github.com/kworkflow-dev/kworkflow/commit/90329b8afe3fafbf6399b6227ec682daba14a136))
* **inbox:** add routes to talk to an agent ([70fdd91](https://github.com/kworkflow-dev/kworkflow/commit/70fdd917bc8c1187b9b4f5fbb8d9ca5e3f736fa3))
* **inbox:** add routes to talk to an agent ([d4f962e](https://github.com/kworkflow-dev/kworkflow/commit/d4f962e73ef86404b94f810bbc778aa298bb37cf))
* **slack:** let people talk to an agent in Slack ([f384fa1](https://github.com/kworkflow-dev/kworkflow/commit/f384fa1388e691cb63674d4c4299a6211f3fea01))
* **slack:** talk to an agent in a channel or a direct message ([b5f402f](https://github.com/kworkflow-dev/kworkflow/commit/b5f402f32602f68aaf20fad69f7d900286f90483))


### Bug Fixes

* **engine:** keep a decision whose human task is cancelled ([76a3000](https://github.com/kworkflow-dev/kworkflow/commit/76a3000234f6af82650834fd9ee6176d46904075))
* **inbox:** keep a person from forging another sender to an agent ([3d36d29](https://github.com/kworkflow-dev/kworkflow/commit/3d36d29572e88ddb81634738abe95d0359bba579))
* **slack:** make tasks, ordering and restarts safe ([687b2d8](https://github.com/kworkflow-dev/kworkflow/commit/687b2d82820bad2ddaa5dce0a1e2d69191c7232a))

## [0.29.1](https://github.com/kworkflow-dev/kworkflow/compare/v0.29.0...v0.29.1) (2026-12-23)


### Bug Fixes

* **engine:** leave data empty when a reply has JSON before its block ([5dbcf5a](https://github.com/kworkflow-dev/kworkflow/commit/5dbcf5a238655e4bf38ff3c6108d9f8c993dc32a))
* **engine:** read an agent's JSON block that follows prose ([1bade17](https://github.com/kworkflow-dev/kworkflow/commit/1bade170e318f3f76588addee6198384304fbcdf))
* **engine:** read an agent's JSON block that follows prose ([755c0dd](https://github.com/kworkflow-dev/kworkflow/commit/755c0dd5829761d321d74215aa072c732a7c90d4))

## [0.29.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.28.0...v0.29.0) (2026-12-23)


### ⚠ BREAKING CHANGES

* **engine:** runs that 0.28.0 or older started must finish or be cancelled before the upgrade.
* **authoring:** the authoring server needs workers from 0.27.0 or later, and it no longer closes approvals that a release before 0.21.0 opened.

### Bug Fixes

* **authoring:** keep an open pull request's change when a GitHub call fails ([2dacbfe](https://github.com/kworkflow-dev/kworkflow/commit/2dacbfe75ab3542158d49582c843d0a79bf55971))
* **authoring:** move a GitOps branch only after its commit exists ([33c2dde](https://github.com/kworkflow-dev/kworkflow/commit/33c2ddec11e95d7d2336aba3887609e5c1eb3a6e))
* **authoring:** refuse an actor JWT agent name that can't be a label value ([4ed11bb](https://github.com/kworkflow-dev/kworkflow/commit/4ed11bb18a80cb8df597ef56d43c5915d814697b))
* **authoring:** report a trigger whose Workflow is gone in listMine ([271bcb9](https://github.com/kworkflow-dev/kworkflow/commit/271bcb98e9ce9f6ac809bc939bf55e133db2be1c))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to d440928 ([4bf8bac](https://github.com/kworkflow-dev/kworkflow/commit/4bf8bace69aaf8b128c6b7288dd37c007e9e5198))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to d440928 ([a174d61](https://github.com/kworkflow-dev/kworkflow/commit/a174d61fc1fcf565f766b73ec2db5608d36836b6))
* **engine:** end a cancelled run as canceled whatever its last step reported ([5b3fa4b](https://github.com/kworkflow-dev/kworkflow/commit/5b3fa4bcb635f7084345dccadb9bd8c26a17ee81))
* **engine:** end a cancelled run as canceled whatever its last step reported ([6442f61](https://github.com/kworkflow-dev/kworkflow/commit/6442f6110edfd47349d5e3d45fbe2b49b634dd8e))
* **engine:** end a cancelled run as canceled when a step times out too ([6fcca82](https://github.com/kworkflow-dev/kworkflow/commit/6fcca822a01c9d6afa4d5f215c8ac8d27f39d762))
* **engine:** end a run cancelled during a fan-out as canceled ([4ecfc05](https://github.com/kworkflow-dev/kworkflow/commit/4ecfc053fa044ac885fa4e90e6e418af9c005014))
* **engine:** end a run cancelled during a fan-out as canceled ([c6a93ea](https://github.com/kworkflow-dev/kworkflow/commit/c6a93eaf815c8173f7f7787edef036a7775f11ea)), refs [#169](https://github.com/kworkflow-dev/kworkflow/issues/169)
* **engine:** keep a cancelled mailbox working ([e19ff52](https://github.com/kworkflow-dev/kworkflow/commit/e19ff52b68f89ffa13590e2a9903903561bd66cf))
* **engine:** keep a cancelled mailbox working ([a172685](https://github.com/kworkflow-dev/kworkflow/commit/a17268567c414a7196e8e2be5fb033af46cac021))


### Code Refactoring

* **authoring:** remove code that only older releases need ([96ba970](https://github.com/kworkflow-dev/kworkflow/commit/96ba97012933ac7fed88b6bd167a84240f1dbda9))
* **engine:** drop the paths for runs from older releases ([0b92b9f](https://github.com/kworkflow-dev/kworkflow/commit/0b92b9fb7f1818482af90d3f3464c40eb0aae09b))

## [0.28.0](https://github.com/kworkflow-dev/kworkflow/compare/v0.27.0...v0.28.0) (2026-12-23)


### ⚠ BREAKING CHANGES

* **gateway:** the gateway takes only ServiceAccount tokens of at most 8 KiB, and the inbox refuses an OIDC ID token over 16 KiB. The server answers headers over 64 KiB with 431, and reads the signing keys through a new ClusterRoleBinding to system:service-account-issuer-discovery. The inbox also refuses more than 32 distinct Impersonate-Group headers, and any impersonated name over 1,024 bytes, with 400 ([#202](https://github.com/kworkflow-dev/kworkflow/issues/202)).
* **authoring:** an agent can't read or message a run it started with startRun before this release.
* **engine:** an upgrade must start from 0.22.0 or later. An older install first upgrades to 0.27.0 and runs it for at least a day, so its open EventDispatch_v1 dispatches finish.

### Features

* **authoring:** trace each tool call and the GitHub and kagent clients ([c8cd1e1](https://github.com/kworkflow-dev/kworkflow/commit/c8cd1e10905305802feb21c8d6c4d869d5ed72a7))
* **cli:** compile Workflows offline with kworkflow compile ([b24da03](https://github.com/kworkflow-dev/kworkflow/commit/b24da03a50a2ee9ba7f5ef9c45a5e048bfed35a3))
* **controller:** start a span for each reconcile ([7678d83](https://github.com/kworkflow-dev/kworkflow/commit/7678d83e5ac3c2563943be10ff417a08491266d6))
* **gateway:** trace each queued message and name the event's source and outcome ([cf56022](https://github.com/kworkflow-dev/kworkflow/commit/cf560223a7e291fbe9407c4fad298919337d88ec))
* **tracing:** trace reconciles, authoring tools and queued events ([a0b8ae6](https://github.com/kworkflow-dev/kworkflow/commit/a0b8ae64b877a24a545beb630acd389be5755118))


### Bug Fixes

* **api:** bound the lists CEL rules fold over ([e15ad12](https://github.com/kworkflow-dev/kworkflow/commit/e15ad12834d3d96304b1fff92e035f5c6c624a6a))
* **authoring:** keep a person's changes when a failed apply takes back its Workflow ([e763daa](https://github.com/kworkflow-dev/kworkflow/commit/e763daa4c13205b5944dd058e1110d7a2bf5f499))
* **authoring:** keep the old message when a describe error is stale ([f4fc695](https://github.com/kworkflow-dev/kworkflow/commit/f4fc6955fe5caf59cfeaea15fbdb6e6b66a9da6a))
* **authoring:** list an agent's runs with one Temporal call ([2786eb2](https://github.com/kworkflow-dev/kworkflow/commit/2786eb2f0dceb29fd82748dcd7b366109e3f6dec))
* **authoring:** refuse auto-approve where the admission policy is missing ([807b181](https://github.com/kworkflow-dev/kworkflow/commit/807b181154b9ed4f565e0579764d0a2447c4daa7))
* **authoring:** refuse auto-approve where the admission policy is missing ([9ccb91a](https://github.com/kworkflow-dev/kworkflow/commit/9ccb91a0c2170c828258adb7d2e158fce592a29f)), refs [#8](https://github.com/kworkflow-dev/kworkflow/issues/8)
* **authoring:** run one agent's applies one at a time with approvals too ([a5d24c1](https://github.com/kworkflow-dev/kworkflow/commit/a5d24c17d8ba39496fe7e278518e18c6097c7361))
* **authoring:** say why deleteTool can't describe an old worker's approval ([4f6b49d](https://github.com/kworkflow-dev/kworkflow/commit/4f6b49d2481b3ae0ce5a3e2003ef6c50b32a298d))
* **authoring:** say why deleteTool can't describe an old worker's approval ([0a19de1](https://github.com/kworkflow-dev/kworkflow/commit/0a19de18562e58b1e98eacb9a09dc1baaff6d0a8))
* **authoring:** send no trace headers to GitHub ([506b0f0](https://github.com/kworkflow-dev/kworkflow/commit/506b0f043cfb7896afa2d44064b432c0eeaa34da))
* **authoring:** send the policy check with the trigger's own name and labels ([5cc663c](https://github.com/kworkflow-dev/kworkflow/commit/5cc663c189514595d28d473e26eed2e682245d6d))
* **authoring:** show a starter agent only the runs it started ([f24380b](https://github.com/kworkflow-dev/kworkflow/commit/f24380b1da07fc34aaaeccbacc86d2e8aa6c7265))
* **authoring:** show a starter agent only the runs it started ([7c015f6](https://github.com/kworkflow-dev/kworkflow/commit/7c015f6b8e4e1b6ac1282af68617e87b6b6d234c)), refs [#111](https://github.com/kworkflow-dev/kworkflow/issues/111)
* **authoring:** take back the Workflow when another agent holds the trigger ([cc1d5bc](https://github.com/kworkflow-dev/kworkflow/commit/cc1d5bc5d663cb82081e605dde79a053701ab144))
* **authoring:** take back the Workflow when another agent holds the trigger ([8e427ed](https://github.com/kworkflow-dev/kworkflow/commit/8e427ed9eef2c89395f54f067922130befb23a1e)), refs [#19](https://github.com/kworkflow-dev/kworkflow/issues/19)
* **authoring:** tell an agent's runs by who started them, not by their ID ([f21481f](https://github.com/kworkflow-dev/kworkflow/commit/f21481fd8f4fa4be4c6a87b2d7d8a7e45291e70d))
* **chart:** hold every authoring write of a trigger to suspend true ([e369d52](https://github.com/kworkflow-dev/kworkflow/commit/e369d523dbe8bdebc4ddba8563b26610c8e25f84))
* **chart:** hold every authoring write of a trigger to suspend true ([ae1e2fd](https://github.com/kworkflow-dev/kworkflow/commit/ae1e2fd2133409804d87edca263438fe0479b8a3)), refs [#20](https://github.com/kworkflow-dev/kworkflow/issues/20)
* **chart:** read 0 and false as values for the namespace and audience ([e41f292](https://github.com/kworkflow-dev/kworkflow/commit/e41f29299db8cff315aefa166c9dcc983a459621))
* **chart:** read 0 and false as values for the namespace and audience ([296376f](https://github.com/kworkflow-dev/kworkflow/commit/296376ff910aecf8e9a4ebd0140e1d351f8810e1))
* **cli:** check the worker's Kubernetes config before it dials Temporal ([87dfe46](https://github.com/kworkflow-dev/kworkflow/commit/87dfe46d272f551800aacb215671b6ca9094de0a))
* **compiler:** run an agent's trigger only on that agent's Workflow ([cec0e8c](https://github.com/kworkflow-dev/kworkflow/commit/cec0e8c9cb47116be3e7777f46e313d48f3798c3))
* **compiler:** run an agent's trigger only on that agent's Workflow ([335968e](https://github.com/kworkflow-dev/kworkflow/commit/335968e450d0304d7c04eedadc3828c57c6561e4)), refs [#9](https://github.com/kworkflow-dev/kworkflow/issues/9)
* **controller:** recheck a trigger when its Workflow's author label changes ([e8ca00f](https://github.com/kworkflow-dev/kworkflow/commit/e8ca00f29dcb6b961ec6a38f3e0d46fc219ac29f))
* **controller:** report a failed read after a lost status write ([66c3976](https://github.com/kworkflow-dev/kworkflow/commit/66c39765c781ac03660dc7f09599d8a38bc07f0d))
* **controller:** report a failed read after a lost status write ([a64f1ff](https://github.com/kworkflow-dev/kworkflow/commit/a64f1ff942d03fa6563ef9a9782436dd5dfd77c1))
* **deps:** update aws-sdk-go-v2 monorepo ([0a5d5fb](https://github.com/kworkflow-dev/kworkflow/commit/0a5d5fb0f0040505394430641831db7073e06ef1))
* **deps:** update aws-sdk-go-v2 monorepo ([716681b](https://github.com/kworkflow-dev/kworkflow/commit/716681b103fadbcccd5a844239d74b816c07388e))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 0e3ee45 ([5a2cceb](https://github.com/kworkflow-dev/kworkflow/commit/5a2cceb67612de35482e6c6d6944177293219ac0))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 0e3ee45 ([7961b47](https://github.com/kworkflow-dev/kworkflow/commit/7961b47878f1f61032d8431333df45bb4a194f49))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 22da388 ([e985b31](https://github.com/kworkflow-dev/kworkflow/commit/e985b3187af9e85d3f0c53a33723fb0c99e71ea6))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 22da388 ([1530696](https://github.com/kworkflow-dev/kworkflow/commit/1530696df5a52ddcccb4fbfa552bbcefe2906d72))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 30bd8d6 ([5a6f81e](https://github.com/kworkflow-dev/kworkflow/commit/5a6f81ed5ee9cc26c1a8998d08dfde0a3bbcbc06))
* **deps:** update github.com/twmb/franz-go/pkg/kfake digest to 30bd8d6 ([0e88064](https://github.com/kworkflow-dev/kworkflow/commit/0e88064218b7074102bb9d435ccfc3444d9de9ec))
* **deps:** update google.golang.org/genproto/googleapis/rpc digest to 6871568 ([6cb6709](https://github.com/kworkflow-dev/kworkflow/commit/6cb67094888434cba2fba7e58a73bc1f8a5177cd))
* **deps:** update google.golang.org/genproto/googleapis/rpc digest to 6871568 ([07b31bc](https://github.com/kworkflow-dev/kworkflow/commit/07b31bc04c347d9768a13089099d73506b898135))
* **deps:** update module go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc to v0.73.0 ([c5cf955](https://github.com/kworkflow-dev/kworkflow/commit/c5cf955d74a94b9a8555a0ad7025965b6e67a01e))
* **deps:** update module go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc to v0.73.0 ([9f71e81](https://github.com/kworkflow-dev/kworkflow/commit/9f71e81e4b564fe253a27c611022199fb4aa1661))
* **deps:** update module go.yaml.in/yaml/v3 to v4 ([e3514e6](https://github.com/kworkflow-dev/kworkflow/commit/e3514e63c7848f167563daeabd03858a9acb8b51))
* **deps:** update module google.golang.org/grpc to v1.86.0 ([cf67349](https://github.com/kworkflow-dev/kworkflow/commit/cf67349d7bc3494e12c6b79eb86e5c2ecec6a983))
* **engine:** cancel a cut-off opening's task and fail it as StepTimedOut ([8020d2b](https://github.com/kworkflow-dev/kworkflow/commit/8020d2b5ad39fd327d2410007039662f9c94886d))
* **engine:** cap an agent step's opening send at the step's timeout ([1b9cbeb](https://github.com/kworkflow-dev/kworkflow/commit/1b9cbeb9c1c5def75af2fbcc4de94fae2207f67d))
* **engine:** cap an agent step's opening send at the step's timeout ([21394a8](https://github.com/kworkflow-dev/kworkflow/commit/21394a84eaf589ee7e20487c884a259ddad5b8b1))
* **engine:** fail an agent question that has no id and no tools ([3b82d72](https://github.com/kworkflow-dev/kworkflow/commit/3b82d729776db3dc48f6b4eeb227fddd39bfa9d5))
* **engine:** fail an agent question that has no id and no tools ([8e5486c](https://github.com/kworkflow-dev/kworkflow/commit/8e5486c45b848a376e5753cc4e3bcb00e8023213))
* **engine:** refuse answers on an approval task ([99ecdd0](https://github.com/kworkflow-dev/kworkflow/commit/99ecdd009bafc85a089b15f9c1767691d27ca032))
* **engine:** refuse answers on an approval task ([23043d2](https://github.com/kworkflow-dev/kworkflow/commit/23043d21cd80738a3fe4bb2a85b97b3c37ed7354)), refs [#124](https://github.com/kworkflow-dev/kworkflow/issues/124)
* **gateway:** bound token size and keep usable signing keys ([33470c9](https://github.com/kworkflow-dev/kworkflow/commit/33470c952256e35665130ddcabacdaa0dc0f7f70))
* **gateway:** check Kubernetes tokens against the issuer's keys first ([38ee1eb](https://github.com/kworkflow-dev/kworkflow/commit/38ee1eb040c32dccfa049c004d4ae3badfd341af)), refs [#113](https://github.com/kworkflow-dev/kworkflow/issues/113) [#18](https://github.com/kworkflow-dev/kworkflow/issues/18)
* **gateway:** check Kubernetes tokens against the issuer's keys first ([#203](https://github.com/kworkflow-dev/kworkflow/issues/203)) ([099c640](https://github.com/kworkflow-dev/kworkflow/commit/099c640e42ec8b5e3a7a1a41057be5fe289f3ca8))
* **gateway:** keep an unknown signing key from firing an alert ([fd12024](https://github.com/kworkflow-dev/kworkflow/commit/fd120242019f306829765942c8b93508d6c7c1c5))
* **gateway:** refuse other spellings of a Kubernetes token ([c429bc3](https://github.com/kworkflow-dev/kworkflow/commit/c429bc30ad38ea24338abdb5b9e6d2cad8d77a8f))
* **inbox:** bound and keep impersonation checks ([333ea2b](https://github.com/kworkflow-dev/kworkflow/commit/333ea2b296e2f834f58e9f1af0ab476d5ef05f9f))
* **inbox:** bound and keep impersonation checks ([2ff3188](https://github.com/kworkflow-dev/kworkflow/commit/2ff3188581bc05c06efce311984985e4991a2e0a)), refs [#112](https://github.com/kworkflow-dev/kworkflow/issues/112)
* **inbox:** hash impersonation keys and refuse long names ([caa9cf5](https://github.com/kworkflow-dev/kworkflow/commit/caa9cf526f856efcca8f99ae2799f21017bff86f))
* **inbox:** key impersonation answers without ambiguity ([f885675](https://github.com/kworkflow-dev/kworkflow/commit/f885675be39b4da166b2441ac339032a9e0512ee))
* **inbox:** share one impersonation review between concurrent requests ([6035cdd](https://github.com/kworkflow-dev/kworkflow/commit/6035cddac5a14e5998a429182cbd08c2d61f8061))
* **kagent:** read structured-output replies in Task.FinalText ([d0ea5c4](https://github.com/kworkflow-dev/kworkflow/commit/d0ea5c47e0a9dfcb923838f2fc19d52286e322b6))
* **kagent:** read structured-output replies in Task.FinalText ([b327b24](https://github.com/kworkflow-dev/kworkflow/commit/b327b24c0b3d1e9077753119f347c1da6a403cbc))
* **slack:** keep a run's thread across bridge restarts ([a82d6d2](https://github.com/kworkflow-dev/kworkflow/commit/a82d6d2d5817594518ab90376dcf7c1fa360cc23))
* **slack:** keep a run's thread across bridge restarts ([49fff8a](https://github.com/kworkflow-dev/kworkflow/commit/49fff8a5bfdec4719018a426323035b43c0174b7)), refs [#128](https://github.com/kworkflow-dev/kworkflow/issues/128)
* **tracing:** name the host and path on a lookup span ([b839349](https://github.com/kworkflow-dev/kworkflow/commit/b8393497a93b9f3eb37e1adf8e997aa4c090222d))
* **tracing:** span statuses that mislead error searches ([9ee02bb](https://github.com/kworkflow-dev/kworkflow/commit/9ee02bbc34f5ef79df71a3de0b698b28a37ff0a8))
* **tracing:** span statuses that mislead error searches ([45b6ca0](https://github.com/kworkflow-dev/kworkflow/commit/45b6ca024ae413227dc2cea99c8f60335240c4da))


### Code Refactoring

* **engine:** retire EventDispatch_v1 ([46dc140](https://github.com/kworkflow-dev/kworkflow/commit/46dc140522e9071786a2a7a22d64f45d95eb4076))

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
