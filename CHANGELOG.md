# Changelog

## [0.8.0](https://github.com/orcher-io/sdk-py/compare/v0.7.0...v0.8.0) (2027-01-02)


### ⚠ BREAKING CHANGES

* **testing:** follow the workflow id reuse policy in the test environment ([#184](https://github.com/orcher-io/sdk-py/issues/184))
* take every duration as a timedelta ([#183](https://github.com/orcher-io/sdk-py/issues/183))
* **client:** read the server URL, namespace and API key from the environment ([#182](https://github.com/orcher-io/sdk-py/issues/182))
* take a retry policy only as a RetryPolicy ([#175](https://github.com/orcher-io/sdk-py/issues/175))
* **interceptors:** count, time, log and trace each workflow run once, as in Go ([#173](https://github.com/orcher-io/sdk-py/issues/173))
* **workflow:** remove the session options nothing reads ([#167](https://github.com/orcher-io/sdk-py/issues/167))

### Features

* **client:** name an update's id with update_id ([#185](https://github.com/orcher-io/sdk-py/issues/185)) ([dff6269](https://github.com/orcher-io/sdk-py/commit/dff6269f207c056c30603518b9e42302ec3cd7e3))
* **client:** read reset, pending and unknown run statuses, on sdk-core 0.29.0 ([#165](https://github.com/orcher-io/sdk-py/issues/165)) ([cb97d90](https://github.com/orcher-io/sdk-py/commit/cb97d906c0fd8c5d0f29b4800920487fba252826))
* **client:** read the server URL, namespace and API key from the environment ([#182](https://github.com/orcher-io/sdk-py/issues/182)) ([b3f4b77](https://github.com/orcher-io/sdk-py/commit/b3f4b77a68e39aa499a165b266b3983a705bdb59))
* **interceptors:** count, time, log and trace each workflow run once, as in Go ([#173](https://github.com/orcher-io/sdk-py/issues/173)) ([9fb4138](https://github.com/orcher-io/sdk-py/commit/9fb4138269c4d1941e67e295a201a9a902489a6a))
* **logging:** send the core's log lines to Python's logging ([#178](https://github.com/orcher-io/sdk-py/issues/178)) ([839fb98](https://github.com/orcher-io/sdk-py/commit/839fb9838c1499723f058357f31ac50e235b4255))
* take a retry policy only as a RetryPolicy ([#175](https://github.com/orcher-io/sdk-py/issues/175)) ([e6e3c97](https://github.com/orcher-io/sdk-py/commit/e6e3c9701b00274c79606d274249dc9adb6af78a))
* take every duration as a timedelta ([#183](https://github.com/orcher-io/sdk-py/issues/183)) ([e0092ed](https://github.com/orcher-io/sdk-py/commit/e0092ed939b6455dea562565c3cee9fa1dd4aea3))
* **testing:** follow the workflow id reuse policy in the test environment ([#184](https://github.com/orcher-io/sdk-py/issues/184)) ([9f7e4b1](https://github.com/orcher-io/sdk-py/commit/9f7e4b1c82b042c794aadd1f0631238bf966ec33))
* **workflow:** remove the session options nothing reads ([#167](https://github.com/orcher-io/sdk-py/issues/167)) ([80f2bd3](https://github.com/orcher-io/sdk-py/commit/80f2bd36ee01e5b8b6d39733bb720c2619c368e3))


### Bug Fixes

* apply namespace retention and keep task results on graceful stop, on sdk-core 0.29.1 ([#169](https://github.com/orcher-io/sdk-py/issues/169)) ([a11ef87](https://github.com/orcher-io/sdk-py/commit/a11ef87d49ab1d87a90d8b562ecc0064294833a7))
* **deps:** move to sdk-core 0.30.0 ([#174](https://github.com/orcher-io/sdk-py/issues/174)) ([9ec4a7a](https://github.com/orcher-io/sdk-py/commit/9ec4a7a51c789f2a1606d3318849d752270d51bc))
* **deps:** move to sdk-core 0.30.1 ([#180](https://github.com/orcher-io/sdk-py/issues/180)) ([7b8c9ba](https://github.com/orcher-io/sdk-py/commit/7b8c9ba920a65794a195ef28920999a48cc85d37))
* give each event a workflow sends its own number ([#171](https://github.com/orcher-io/sdk-py/issues/171)) ([746eb9c](https://github.com/orcher-io/sdk-py/commit/746eb9c40a1f67b0107a92e12e668760637c71f5))
* move to sdk-core 0.29.2 and run the shared contract scenarios in CI ([#170](https://github.com/orcher-io/sdk-py/issues/170)) ([1e874de](https://github.com/orcher-io/sdk-py/commit/1e874de619c1e5d4debb7fdd2d99f05d9681d6b3))
* **testing:** accept [@workflow](https://github.com/workflow) functions in start_workflow and execute_workflow types ([#166](https://github.com/orcher-io/sdk-py/issues/166)) ([113b1fc](https://github.com/orcher-io/sdk-py/commit/113b1fc866dd1777561bc5aef9901106bdbc1686))
* **worker:** log a failed task attempt as one line ([#181](https://github.com/orcher-io/sdk-py/issues/181)) ([464c953](https://github.com/orcher-io/sdk-py/commit/464c953e526fa151f0e3c7e0f48ed93cfa9d1f57))
* **worker:** no false warning when a run completes ([#162](https://github.com/orcher-io/sdk-py/issues/162)) ([9fb59c7](https://github.com/orcher-io/sdk-py/commit/9fb59c7b7c2d4361c235856aa6f87c2da7bf96b8))
* **worker:** write control characters in logged values as escapes ([#186](https://github.com/orcher-io/sdk-py/issues/186)) ([f1e0f33](https://github.com/orcher-io/sdk-py/commit/f1e0f337d7fd03184985d48fc1d747221de05a1e))


### Performance

* **worker:** wake only the branch whose outcome is handed ([#179](https://github.com/orcher-io/sdk-py/issues/179)) ([cd3790a](https://github.com/orcher-io/sdk-py/commit/cd3790ae85226e61102a9de63a3489792c43a00e))


### Documentation

* **client:** say that engine 0.9.0 answers a repeated update id with its first answer ([#187](https://github.com/orcher-io/sdk-py/issues/187)) ([e488c14](https://github.com/orcher-io/sdk-py/commit/e488c1422d9dad57a34db3d828ec1affa418b9d4))

## [0.7.0](https://github.com/orcher-io/sdk-py/compare/v0.6.0...v0.7.0) (2026-12-26)


### ⚠ BREAKING CHANGES

* **workflow:** remove the workflow version ([#161](https://github.com/orcher-io/sdk-py/issues/161))

### Features

* **workflow:** remove the workflow version ([#161](https://github.com/orcher-io/sdk-py/issues/161)) ([1d3dcc0](https://github.com/orcher-io/sdk-py/commit/1d3dcc0952ab7b17509669897d745c92bf09f4f3))


### Bug Fixes

* **workflow:** keep step ids of parallel branches on replay ([#159](https://github.com/orcher-io/sdk-py/issues/159)) ([b4b16de](https://github.com/orcher-io/sdk-py/commit/b4b16de0af21d7387d75fa4d0cad89cb319e041b))


### Documentation

* link the Discord server ([#158](https://github.com/orcher-io/sdk-py/issues/158)) ([7ab6922](https://github.com/orcher-io/sdk-py/commit/7ab692212d7655f61f87f8f6dbf36e018fa124d8))

## [0.6.0](https://github.com/orcher-io/sdk-py/compare/v0.5.5...v0.6.0) (2026-12-26)


### Features

* **encryption:** let clients and workers reject unencrypted payloads ([#152](https://github.com/orcher-io/sdk-py/issues/152)) ([a6232a0](https://github.com/orcher-io/sdk-py/commit/a6232a0398fa95d2b4c1f927cc524f27075555da))
* use the names the other SDKs use ([#155](https://github.com/orcher-io/sdk-py/issues/155)) ([29296b7](https://github.com/orcher-io/sdk-py/commit/29296b7434df44364ecd104f699ba5ea4f671510))
* **worker:** let a worker choose the stream transport ([#150](https://github.com/orcher-io/sdk-py/issues/150)) ([ff2f80d](https://github.com/orcher-io/sdk-py/commit/ff2f80de1d4aadba9998721e150b108e21b71e30))


### Bug Fixes

* **client:** report sdk-core's error codes and retry hint, as Go and Java do ([#156](https://github.com/orcher-io/sdk-py/issues/156)) ([0e4f03d](https://github.com/orcher-io/sdk-py/commit/0e4f03dc846458bc217c87aeea3511cd0e1b2554))
* **converter:** describe a payload that doesn't fit its type by the type alone ([#153](https://github.com/orcher-io/sdk-py/issues/153)) ([1e933bf](https://github.com/orcher-io/sdk-py/commit/1e933bff0338e04f98f1b9e0b22944a9d895c5e7))

## [0.5.5](https://github.com/orcher-io/sdk-py/compare/v0.5.4...v0.5.5) (2026-12-24)


### Features

* **deps:** move to orcher-sdk-core 0.28 ([#149](https://github.com/orcher-io/sdk-py/issues/149)) ([d638743](https://github.com/orcher-io/sdk-py/commit/d638743358d71352e7e7b4e42a24364a0b2b1eb0))
* record task usage and send headers with a task call ([#142](https://github.com/orcher-io/sdk-py/issues/142)) ([899d6b0](https://github.com/orcher-io/sdk-py/commit/899d6b03de06ecf8cec276793604bba48ec902bb))
* run a task call under a provider rate limit ([#140](https://github.com/orcher-io/sdk-py/issues/140)) ([46ddb78](https://github.com/orcher-io/sdk-py/commit/46ddb785a556db8d61bd96d555a754ec630e8e21))
* write and read streams ([#143](https://github.com/orcher-io/sdk-py/issues/143)) ([3b9c0cc](https://github.com/orcher-io/sdk-py/commit/3b9c0cc4c93ff06974b7c1b11f097cd1f2577364))


### Bug Fixes

* **deps:** update PyO3 to 0.30, and audit dependencies in CI ([#146](https://github.com/orcher-io/sdk-py/issues/146)) ([a67fdd5](https://github.com/orcher-io/sdk-py/commit/a67fdd56bad7cf52fb6dfeff93d9834acff6a27b))

## [0.5.4](https://github.com/orcher-io/sdk-py/compare/v0.5.3...v0.5.4) (2026-12-20)


### Features

* guard a change to a workflow with ctx.patched(id) ([#134](https://github.com/orcher-io/sdk-py/issues/134)) ([77befa3](https://github.com/orcher-io/sdk-py/commit/77befa37a3c84f492c6bf5cd826bf9fe274ed87c))
* let a task call or [@task](https://github.com/task) set its dispatch priority ([#133](https://github.com/orcher-io/sdk-py/issues/133)) ([03b6c55](https://github.com/orcher-io/sdk-py/commit/03b6c5523dce4408a212bb009d9ff3f7069a6006))
* name the operation making an actor state write ([#127](https://github.com/orcher-io/sdk-py/issues/127)) ([dde0ca2](https://github.com/orcher-io/sdk-py/commit/dde0ca2076b4c4eaffa30af4ce85841dabb1c3a8))
* record each ctx.execute closure's result as soon as it finishes ([#130](https://github.com/orcher-io/sdk-py/issues/130)) ([c1fdc17](https://github.com/orcher-io/sdk-py/commit/c1fdc1761386ee389d247799ef6d1caa79b3c5df))
* replay recorded and exported runs against workflow code with replay_histories ([#132](https://github.com/orcher-io/sdk-py/issues/132)) ([3d4e929](https://github.com/orcher-io/sdk-py/commit/3d4e9290f55cc333e4f2c7dabb30fd1ee89b7693))
* **worker:** hold the live runs sdk-core says to, and drop the ones it releases ([#138](https://github.com/orcher-io/sdk-py/issues/138)) ([b29c44f](https://github.com/orcher-io/sdk-py/commit/b29c44f7af10fc95c808e1f3d1da8d24f6af0d90))
* **worker:** live runs: hold a workflow's code between activations ([#136](https://github.com/orcher-io/sdk-py/issues/136)) ([2481ee8](https://github.com/orcher-io/sdk-py/commit/2481ee86534db01916c8f88bfcabbe2676a5b30d))
* **worker:** report the event loop's pressure, and stop claiming work over a limit ([#139](https://github.com/orcher-io/sdk-py/issues/139)) ([0524ae4](https://github.com/orcher-io/sdk-py/commit/0524ae43a2dcdf6f26b51ee7734d5275463e82ae))
* **worker:** run verify activations for release checks ([#137](https://github.com/orcher-io/sdk-py/issues/137)) ([38d8f5f](https://github.com/orcher-io/sdk-py/commit/38d8f5f977a7cdff10b5f6b2e40909e056ae3358))


### Performance

* **worker:** answer host calls that are already done without the event loop ([#135](https://github.com/orcher-io/sdk-py/issues/135)) ([755170a](https://github.com/orcher-io/sdk-py/commit/755170a8cb76b8efbb486d7a8dd96cc88adf0005))

## [0.5.3](https://github.com/orcher-io/sdk-py/compare/v0.5.2...v0.5.3) (2026-12-11)


### Features

* cover the whole workflow context in the testing environment ([#105](https://github.com/orcher-io/sdk-py/issues/105)) ([e6e5f55](https://github.com/orcher-io/sdk-py/commit/e6e5f557bd261deb09919970cbee0a0c290af278))
* invoke actor operations through Client.actor ([#103](https://github.com/orcher-io/sdk-py/issues/103)) ([010f4b4](https://github.com/orcher-io/sdk-py/commit/010f4b45b272626a509aed5d5125d7f13d72199e)), closes [#20](https://github.com/orcher-io/sdk-py/issues/20)


### Bug Fixes

* take sdk-core 0.23.5, which renews a workflow claim while its activation runs ([#120](https://github.com/orcher-io/sdk-py/issues/120)) ([ea7679a](https://github.com/orcher-io/sdk-py/commit/ea7679a6d9432736ecacbd21eac5be5a315d0edb)), closes [#119](https://github.com/orcher-io/sdk-py/issues/119)

## [0.5.2](https://github.com/orcher-io/sdk-py/compare/v0.5.1...v0.5.2) (2026-11-29)


### Bug Fixes

* keep a run waiting on a step whose signal the workflow swallowed ([#116](https://github.com/orcher-io/sdk-py/issues/116)) ([a3d736c](https://github.com/orcher-io/sdk-py/commit/a3d736cff0d2d66b3a4c2b61f49d09ef2acbdd12)), closes [#115](https://github.com/orcher-io/sdk-py/issues/115)

## [0.5.1](https://github.com/orcher-io/sdk-py/compare/v0.5.0...v0.5.1) (2026-11-29)


### Bug Fixes

* configure how many sessions a worker hosts, and say which session options do nothing ([#104](https://github.com/orcher-io/sdk-py/issues/104)) ([b783a34](https://github.com/orcher-io/sdk-py/commit/b783a3417405552f827f0bb953c904810f710c66)), closes [#18](https://github.com/orcher-io/sdk-py/issues/18)
* say that [@workflow](https://github.com/workflow)(cron_schedule=) has no effect ([#102](https://github.com/orcher-io/sdk-py/issues/102)) ([ad7132c](https://github.com/orcher-io/sdk-py/commit/ad7132cbb8e81e2493a31d8e03530024c4614ca2)), closes [#16](https://github.com/orcher-io/sdk-py/issues/16)
* say that the worker's binary_checksum has no effect ([#101](https://github.com/orcher-io/sdk-py/issues/101)) ([cb8a1a9](https://github.com/orcher-io/sdk-py/commit/cb8a1a97d93d762345c08bfe1c1edf8b6a8deb8c)), closes [#17](https://github.com/orcher-io/sdk-py/issues/17)
* say what a call answered from history called ([#110](https://github.com/orcher-io/sdk-py/issues/110)) ([f0031f1](https://github.com/orcher-io/sdk-py/commit/f0031f19510a64bd3d27950b2af241df1f8c5813)), closes [#109](https://github.com/orcher-io/sdk-py/issues/109)
* take sdk-core 0.23.4, which compares answered calls with the journal ([#112](https://github.com/orcher-io/sdk-py/issues/112)) ([d90d9bc](https://github.com/orcher-io/sdk-py/commit/d90d9bcedad15a5e00f1bb0a53aa8b6597465011)), closes [#111](https://github.com/orcher-io/sdk-py/issues/111)

## [0.5.0](https://github.com/orcher-io/sdk-py/compare/v0.4.20...v0.5.0) (2026-11-22)


### ⚠ BREAKING CHANGES

* encrypt and compress payloads end to end ([#100](https://github.com/orcher-io/sdk-py/issues/100))

### Features

* encrypt and compress payloads end to end ([#100](https://github.com/orcher-io/sdk-py/issues/100)) ([8b2ab5b](https://github.com/orcher-io/sdk-py/commit/8b2ab5be0a7c68e38a0754e33a327d3f9ce0d2c8))


### Documentation

* link the documentation site from the README ([#97](https://github.com/orcher-io/sdk-py/issues/97)) ([cb23e99](https://github.com/orcher-io/sdk-py/commit/cb23e992c951e48bfbf80bd474362553906e878e))

## [0.4.20](https://github.com/orcher-io/sdk-py/compare/v0.4.19...v0.4.20) (2026-11-18)


### Features

* build on orcher-sdk-core 0.23.2 ([#91](https://github.com/orcher-io/sdk-py/issues/91)) ([b842cb4](https://github.com/orcher-io/sdk-py/commit/b842cb43aee77eb772c3d6730547804a13946a35))


### Bug Fixes

* do not complete a session again on replay ([#96](https://github.com/orcher-io/sdk-py/issues/96)) ([ff11d7e](https://github.com/orcher-io/sdk-py/commit/ff11d7e7ad8d635b49562138ffa857d5fa9cbc65)), closes [#49](https://github.com/orcher-io/sdk-py/issues/49)
* keep sub-second precision in task retry intervals ([#94](https://github.com/orcher-io/sdk-py/issues/94)) ([09211a3](https://github.com/orcher-io/sdk-py/commit/09211a31f0887880f0fd0abdd8f8b11d329a58e6)), closes [#46](https://github.com/orcher-io/sdk-py/issues/46) [#62](https://github.com/orcher-io/sdk-py/issues/62)
* order replayed updates by the run's order of outcomes ([#95](https://github.com/orcher-io/sdk-py/issues/95)) ([db0c8bb](https://github.com/orcher-io/sdk-py/commit/db0c8bb35e5a2017ee5c8851fa1d6e1e9f13daf2)), closes [#56](https://github.com/orcher-io/sdk-py/issues/56)
* use inspect.iscoroutinefunction, not the deprecated asyncio one ([#93](https://github.com/orcher-io/sdk-py/issues/93)) ([358b8db](https://github.com/orcher-io/sdk-py/commit/358b8db749d291545f36b1d7211158271ef90ff6)), closes [#66](https://github.com/orcher-io/sdk-py/issues/66)

## [0.4.19](https://github.com/orcher-io/sdk-py/compare/v0.4.18...v0.4.19) (2026-11-13)


### Bug Fixes

* report replaying only while the code re-runs what it already ran ([#90](https://github.com/orcher-io/sdk-py/issues/90)) ([4db24a2](https://github.com/orcher-io/sdk-py/commit/4db24a24bc0dfe5b32720eb5a5510917f34205cf)), closes [#89](https://github.com/orcher-io/sdk-py/issues/89)


### Documentation

* the banner follows the GitHub theme, not the computer's ([#86](https://github.com/orcher-io/sdk-py/issues/86)) ([f99bb34](https://github.com/orcher-io/sdk-py/commit/f99bb349b1eeaee90ae5ce3dbd1b34dd3fe1d0ed))

## [0.4.18](https://github.com/orcher-io/sdk-py/compare/v0.4.17...v0.4.18) (2026-11-01)


### Features

* build on orcher-sdk-core 0.23.0 ([#83](https://github.com/orcher-io/sdk-py/issues/83)) ([7b058ab](https://github.com/orcher-io/sdk-py/commit/7b058ab4153920419cc83ca8ea3040aa51b20529))

## [0.4.17](https://github.com/orcher-io/sdk-py/compare/v0.4.16...v0.4.17) (2026-11-01)


### Features

* build on orcher-sdk-core 0.22.1 ([#79](https://github.com/orcher-io/sdk-py/issues/79)) ([86460d7](https://github.com/orcher-io/sdk-py/commit/86460d7625eb2fd5d7a9329eee0df0b5ccccc9fa))


### Changes

* report task and actor outcomes through the encoded host ([#82](https://github.com/orcher-io/sdk-py/issues/82)) ([4439b90](https://github.com/orcher-io/sdk-py/commit/4439b904f678290ff328803f7f4ae2cfc6bb6ded))

## [0.4.16](https://github.com/orcher-io/sdk-py/compare/v0.4.15...v0.4.16) (2026-10-24)


### Features

* run workflows bound to the kernel's step-id scheme ([#77](https://github.com/orcher-io/sdk-py/issues/77)) ([cbf458c](https://github.com/orcher-io/sdk-py/commit/cbf458c2fc14354ebcffaecd496d42c9bbd65bed)), closes [#45](https://github.com/orcher-io/sdk-py/issues/45)

## [0.4.15](https://github.com/orcher-io/sdk-py/compare/v0.4.14...v0.4.15) (2026-10-24)


### Features

* make every client call through sdk-core's client protocol ([#75](https://github.com/orcher-io/sdk-py/issues/75)) ([6207adb](https://github.com/orcher-io/sdk-py/commit/6207adb62ba044c1fd77a6bc6fa83141a83085a4))

## [0.4.14](https://github.com/orcher-io/sdk-py/compare/v0.4.13...v0.4.14) (2026-10-23)


### Features

* run on sdk-core 0.20 ([#73](https://github.com/orcher-io/sdk-py/issues/73)) ([f19b821](https://github.com/orcher-io/sdk-py/commit/f19b8214bfe684f9eb6e8a56262cbc9b933a864a))

## [0.4.13](https://github.com/orcher-io/sdk-py/compare/v0.4.12...v0.4.13) (2026-10-21)


### Features

* carry work and answers to Python as protocol messages ([#71](https://github.com/orcher-io/sdk-py/issues/71)) ([17374d5](https://github.com/orcher-io/sdk-py/commit/17374d55bf03934dfdd43c5b0c1c649ee00e4fb6))
* expose the worker's measurements of the engine wire and its work ([#69](https://github.com/orcher-io/sdk-py/issues/69)) ([25d4a41](https://github.com/orcher-io/sdk-py/commit/25d4a41e5488c85cd63bc73b126b3cf9f8ce9c29))
* move to sdk-core 0.19 ([#72](https://github.com/orcher-io/sdk-py/issues/72)) ([cbcf234](https://github.com/orcher-io/sdk-py/commit/cbcf234544a170af339a059de080cf4f36c73ace))

## [0.4.12](https://github.com/orcher-io/sdk-py/compare/v0.4.11...v0.4.12) (2026-10-20)


### Bug Fixes

* mark a workflow failure non-retryable only when its code raised it so ([#65](https://github.com/orcher-io/sdk-py/issues/65)) ([72e521f](https://github.com/orcher-io/sdk-py/commit/72e521fcb14fb1fe5b7084f5a549fd2bd06abff7))
* send the calls a failing workflow made before it failed ([#67](https://github.com/orcher-io/sdk-py/issues/67)) ([0509ae8](https://github.com/orcher-io/sdk-py/commit/0509ae8f8c7cb8aa62e5a0ac262c0654583187f6))

## [0.4.11](https://github.com/orcher-io/sdk-py/compare/v0.4.10...v0.4.11) (2026-10-18)


### Features

* let a child workflow and a restart-fresh set their retry policy ([#61](https://github.com/orcher-io/sdk-py/issues/61)) ([1de93f2](https://github.com/orcher-io/sdk-py/commit/1de93f2bd5eea9e336fbd22b47b1aa7de78efa75)), closes [#59](https://github.com/orcher-io/sdk-py/issues/59)

## [0.4.10](https://github.com/orcher-io/sdk-py/compare/v0.4.9...v0.4.10) (2026-10-17)


### Features

* expose a task failure's error type and whether it was cancelled ([#57](https://github.com/orcher-io/sdk-py/issues/57)) ([7be00a8](https://github.com/orcher-io/sdk-py/commit/7be00a89bc5f9e11f077a35740ecd61bbd724ec5))


### Bug Fixes

* deliver a cancellation by the kernel's order of outcomes ([#54](https://github.com/orcher-io/sdk-py/issues/54)) ([eb91a60](https://github.com/orcher-io/sdk-py/commit/eb91a609ddad9646554054b371bfdaf33fb9f490))

## [0.4.9](https://github.com/orcher-io/sdk-py/compare/v0.4.8...v0.4.9) (2026-10-15)


### Features

* build on sdk-core 0.15 and carry restart timeouts and terminated-child reasons ([#51](https://github.com/orcher-io/sdk-py/issues/51)) ([c9a329e](https://github.com/orcher-io/sdk-py/commit/c9a329e9c7cf9c2e8746d7808aafa72cb2695ac4))
* run the worker on the shared worker host ([#47](https://github.com/orcher-io/sdk-py/issues/47)) ([7a0490b](https://github.com/orcher-io/sdk-py/commit/7a0490b9ff59587fcf52502559facb232014c88d))


### Bug Fixes

* read a workflow run's attempt as the engine numbers it ([#53](https://github.com/orcher-io/sdk-py/issues/53)) ([733fb93](https://github.com/orcher-io/sdk-py/commit/733fb934eb23301c2ca437392146fe12a968d2fb))
* send the default max attempts when a retry policy omits it ([#55](https://github.com/orcher-io/sdk-py/issues/55)) ([e3c790f](https://github.com/orcher-io/sdk-py/commit/e3c790f493c9f1644b635db6aaa070841744adf4))

## [0.4.8](https://github.com/orcher-io/sdk-py/compare/v0.4.7...v0.4.8) (2026-10-11)


### Bug Fixes

* derive a child workflow's default id from its parent ([#43](https://github.com/orcher-io/sdk-py/issues/43)) ([5eb71e6](https://github.com/orcher-io/sdk-py/commit/5eb71e635ad0b8e6aa2c7d64d2203f3bb11767dd)), closes [#41](https://github.com/orcher-io/sdk-py/issues/41)
* import auto-discovered modules once and report failures ([#39](https://github.com/orcher-io/sdk-py/issues/39)) ([8976996](https://github.com/orcher-io/sdk-py/commit/89769961fea4ef2750b43af8d1d4b6d1b549ad76)), closes [#21](https://github.com/orcher-io/sdk-py/issues/21)
* keep the state an update handler sets across activations ([#40](https://github.com/orcher-io/sdk-py/issues/40)) ([ad0c010](https://github.com/orcher-io/sdk-py/commit/ad0c0108da0e1c2d7b9779518a44c5a4fbffa7f1)), closes [#19](https://github.com/orcher-io/sdk-py/issues/19)
* pass several start args to a workflow one to one ([#38](https://github.com/orcher-io/sdk-py/issues/38)) ([80a2f93](https://github.com/orcher-io/sdk-py/commit/80a2f933b8086cf8ea41da17545eb638fa368ade)), closes [#14](https://github.com/orcher-io/sdk-py/issues/14)
* return falsy workflow results instead of None ([#37](https://github.com/orcher-io/sdk-py/issues/37)) ([8b5d152](https://github.com/orcher-io/sdk-py/commit/8b5d152908ab77c305f1aaaa1f93a75b40ca83e7)), closes [#6](https://github.com/orcher-io/sdk-py/issues/6)

## [0.4.7](https://github.com/orcher-io/sdk-py/compare/v0.4.6...v0.4.7) (2026-10-10)


### Bug Fixes

* keep the type of a class or function decorated with [@workflow](https://github.com/workflow) ([#33](https://github.com/orcher-io/sdk-py/issues/33)) ([5b24875](https://github.com/orcher-io/sdk-py/commit/5b24875dcebfa144e6fc14d477bcf526a952c5b6))
* name orcher-sdk in the missing native module error ([#32](https://github.com/orcher-io/sdk-py/issues/32)) ([cf73809](https://github.com/orcher-io/sdk-py/commit/cf738092b106a3bb9e19fef6a315d1f0605c656f))
* restore dataclass results of [@tasks](https://github.com/tasks) methods ([#34](https://github.com/orcher-io/sdk-py/issues/34)) ([14bae5b](https://github.com/orcher-io/sdk-py/commit/14bae5b0b46932458e2c169e2a3f42fec62332e0))

## [0.4.6](https://github.com/orcher-io/sdk-py/compare/v0.4.5...v0.4.6) (2026-10-09)


### Features

* let a workflow clean up when it is cancelled ([#29](https://github.com/orcher-io/sdk-py/issues/29)) ([397945f](https://github.com/orcher-io/sdk-py/commit/397945f269ef5a12a45495580a8f281d271b9dd9))

## [0.4.5](https://github.com/orcher-io/sdk-py/compare/v0.4.4...v0.4.5) (2026-10-09)


### Features

* build on orcher-sdk-core 0.10, with a cleanup limit on cancellation ([dbf481a](https://github.com/orcher-io/sdk-py/commit/dbf481ac59d73184aea6375aa728e9529af6b511))

## [0.4.4](https://github.com/orcher-io/sdk-py/compare/v0.4.3...v0.4.4) (2026-10-08)


### Features

* TLS and mTLS for workers, automatic TLS for https:// URLs ([#25](https://github.com/orcher-io/sdk-py/issues/25)) ([9833b4b](https://github.com/orcher-io/sdk-py/commit/9833b4bcb28fbeba488133d64d4cedc6bb5c7bc8))

## [0.4.3](https://github.com/orcher-io/sdk-py/compare/v0.4.2...v0.4.3) (2026-10-07)


### Bug Fixes

* accept interceptor factories in WorkerBuilder.interceptor() ([#10](https://github.com/orcher-io/sdk-py/issues/10)) ([3e49a88](https://github.com/orcher-io/sdk-py/commit/3e49a88d57da847b9581863b0cab4c81bac29f01))

## [0.4.2](https://github.com/orcher-io/sdk-py/compare/v0.4.1...v0.4.2) (2026-10-05)


### Bug Fixes

* report the steps each activation reached, and build on orcher-sdk-core 0.9.0 so code that no longer replays a run is caught ([#9](https://github.com/orcher-io/sdk-py/issues/9)) ([505fc51](https://github.com/orcher-io/sdk-py/commit/505fc51a95ae4a52ca1ac282c264cef8212e19ca))


### Documentation

* read the version badge from the registry with a short cache ([#7](https://github.com/orcher-io/sdk-py/issues/7)) ([9b05380](https://github.com/orcher-io/sdk-py/commit/9b05380f74ff372666fb9e0b6a38f8074e16f0cd))

## [0.4.1](https://github.com/orcher-io/sdk-py/compare/v0.4.0...v0.4.1) (2026-10-04)


### Bug Fixes

* build on orcher-sdk-core 0.8.1 for 32 MiB messages, and count task attempts from 1 ([#4](https://github.com/orcher-io/sdk-py/issues/4)) ([7a6d939](https://github.com/orcher-io/sdk-py/commit/7a6d93967e918e9e8baa94b554add398e0054078)), closes [#3](https://github.com/orcher-io/sdk-py/issues/3)

## Changelog
