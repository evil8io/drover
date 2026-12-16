# Changelog

## [0.32.2](https://github.com/evil8io/drover/compare/v0.32.1...v0.32.2) (2026-12-16)


### Miscellaneous Chores

* **deps:** update googleapis/release-please-action digest to 551209b ([#200](https://github.com/evil8io/drover/issues/200)) ([6ef2b1e](https://github.com/evil8io/drover/commit/6ef2b1ec8077b6ae422a6d9224da99998265648d))

## [0.32.1](https://github.com/evil8io/drover/compare/v0.32.0...v0.32.1) (2026-12-13)


### Bug Fixes

* **deps:** update module google.golang.org/grpc to v1.86.0 ([#197](https://github.com/evil8io/drover/issues/197)) ([e4b040b](https://github.com/evil8io/drover/commit/e4b040bec31a014de63c0519faa6230131482a6e))
* **deps:** update opentelemetry-go monorepo to v1.48.0 ([#193](https://github.com/evil8io/drover/issues/193)) ([ede9e31](https://github.com/evil8io/drover/commit/ede9e311051ce7bb9c9063e38f2dd54df9c213a0))
* **deps:** update opentelemetry-go-contrib monorepo to v0.73.0 ([#194](https://github.com/evil8io/drover/issues/194)) ([555af3e](https://github.com/evil8io/drover/commit/555af3e8b4919c78397384b23e6084fea4b5bbae))
* **project-sync:** set the span status Ok when OpenBao answers 404 to a LIST without keys ([#199](https://github.com/evil8io/drover/issues/199)) ([d418cdd](https://github.com/evil8io/drover/commit/d418cdda1b2bb7ce95ae57a0b915514cf3457425))


### Miscellaneous Chores

* **deps:** update dependency golangci/golangci-lint to v2.16.0 ([#198](https://github.com/evil8io/drover/issues/198)) ([861b80e](https://github.com/evil8io/drover/commit/861b80ebe9fa5a2712f0a4c6714939fab886f16b))
* **deps:** update golang:1.27 docker digest to 69a6673 ([#195](https://github.com/evil8io/drover/issues/195)) ([55aecdb](https://github.com/evil8io/drover/commit/55aecdb411b56fd2fd44fcdd4150b38d99b9e02e))
* **deps:** update golang:1.27 docker digest to 6c84d96 ([#191](https://github.com/evil8io/drover/issues/191)) ([5c5f950](https://github.com/evil8io/drover/commit/5c5f9500532bb5c21855f9c055d27d16bd784ed7))
* **deps:** update googleapis/release-please-action digest to 668c1de ([#196](https://github.com/evil8io/drover/issues/196)) ([8f339a2](https://github.com/evil8io/drover/commit/8f339a22ba48f7d2878a2598fcb90ca0d2f33d99))

## [0.32.0](https://github.com/evil8io/drover/compare/v0.31.1...v0.32.0) (2026-11-29)


### Features

* **api-filter:** add flags for the limits on the upstream connections of merged watches ([608f656](https://github.com/evil8io/drover/commit/608f656a0cb93662b3a444e8dc883065d21565ce))
* set a soft memory limit of the Go runtime from the memory limit of the cgroup ([bf0f9ab](https://github.com/evil8io/drover/commit/bf0f9abd0a00021dd418a9d6e3c8b6a778eb12a8))


### Bug Fixes

* **api-filter:** bound the event data and the upstream connections of merged watches ([608f656](https://github.com/evil8io/drover/commit/608f656a0cb93662b3a444e8dc883065d21565ce))
* **api-filter:** bound the memory of the allowed-set fetches and of the namespace watch events ([bf0f9ab](https://github.com/evil8io/drover/commit/bf0f9abd0a00021dd418a9d6e3c8b6a778eb12a8))
* **api-filter:** close the client connection of a watch stream 5 s after the stream ends ([608f656](https://github.com/evil8io/drover/commit/608f656a0cb93662b3a444e8dc883065d21565ce))
* **api-filter:** discard the data frames of a merged watch client and refuse a control frame above 125 bytes ([608f656](https://github.com/evil8io/drover/commit/608f656a0cb93662b3a444e8dc883065d21565ce))
* **api-filter:** end a merged watch when its allowed set is not read again for four cache TTLs ([608f656](https://github.com/evil8io/drover/commit/608f656a0cb93662b3a444e8dc883065d21565ce))
* **api-filter:** end a namespace watch when its allowed set cannot be read again ([bf0f9ab](https://github.com/evil8io/drover/commit/bf0f9abd0a00021dd418a9d6e3c8b6a778eb12a8))
* **api-filter:** limit the allowed-set fetches and the fetch slots per user, and cache a denied fetch ([bf0f9ab](https://github.com/evil8io/drover/commit/bf0f9abd0a00021dd418a9d6e3c8b6a778eb12a8))
* **api-filter:** log no websocket header value of an upstream answer ([608f656](https://github.com/evil8io/drover/commit/608f656a0cb93662b3a444e8dc883065d21565ce))
* **api-filter:** take the project of a namespace from its project annotation ([bf0f9ab](https://github.com/evil8io/drover/commit/bf0f9abd0a00021dd418a9d6e3c8b6a778eb12a8))
* **deps:** update golang.org/x/net to v0.62.0 ([#184](https://github.com/evil8io/drover/issues/184)) ([4104ff2](https://github.com/evil8io/drover/commit/4104ff228946d116b4a1c17ff528e336af439897))
* **project-sync:** delete a login role or a credential role only when it is an object of the service ([e636f44](https://github.com/evil8io/drover/commit/e636f4445cfc6b4bb54b1da98664ef1da4024474))
* **project-sync:** read a namespace again before a role binding write from an older list ([e636f44](https://github.com/evil8io/drover/commit/e636f4445cfc6b4bb54b1da98664ef1da4024474))
* **project-sync:** treat a display name or a copied value above 4096 bytes as absent ([e636f44](https://github.com/evil8io/drover/commit/e636f4445cfc6b4bb54b1da98664ef1da4024474))
* **project-sync:** write no OpenBao role or policy of another writer, and no login role without a policy of the service ([e636f44](https://github.com/evil8io/drover/commit/e636f4445cfc6b4bb54b1da98664ef1da4024474))
* **project-sync:** write the role bindings again when a namespace is moved back to its project ([e636f44](https://github.com/evil8io/drover/commit/e636f4445cfc6b4bb54b1da98664ef1da4024474))
* **rotate-token:** write the token Secret only when no other run changed it after the read ([#186](https://github.com/evil8io/drover/issues/186)) ([3013e27](https://github.com/evil8io/drover/commit/3013e27c0b8a612de60d722ba493da53bedcb8ee))

## [0.31.1](https://github.com/evil8io/drover/compare/v0.31.0...v0.31.1) (2026-11-25)


### Miscellaneous Chores

* **deps:** update actions/setup-go digest to d8cbb80 ([#178](https://github.com/evil8io/drover/issues/178)) ([b5622cc](https://github.com/evil8io/drover/commit/b5622cca93f55d7f800bb8992f25375980ce1d80))
* **deps:** update amannn/action-semantic-pull-request digest to 66e7292 ([#179](https://github.com/evil8io/drover/issues/179)) ([82358a1](https://github.com/evil8io/drover/commit/82358a18a38c41cece226c763ada1cc875ffb671))
* **deps:** update dataaxiom/ghcr-cleanup-action digest to ac45a8c ([#180](https://github.com/evil8io/drover/issues/180)) ([4d7fdc1](https://github.com/evil8io/drover/commit/4d7fdc1e3c93bd5b845e99436939fefbe08aa231))

## [0.31.0](https://github.com/evil8io/drover/compare/v0.30.1...v0.31.0) (2026-11-12)


### Features

* **project-sync:** export the source identity and the role of each trust statement as a gauge ([#174](https://github.com/evil8io/drover/issues/174)) ([f25a8f3](https://github.com/evil8io/drover/commit/f25a8f3f3cca2ca6db880d2013f56e14cd6d50ee))

## [0.30.1](https://github.com/evil8io/drover/compare/v0.30.0...v0.30.1) (2026-11-01)


### Bug Fixes

* **deps:** update module google.golang.org/grpc to v1.85.0 ([#161](https://github.com/evil8io/drover/issues/161)) ([72edbe3](https://github.com/evil8io/drover/commit/72edbe3356a1fc219f11ceee2eaeb7a97c1ab209))

## [0.30.0](https://github.com/evil8io/drover/compare/v0.29.0...v0.30.0) (2026-10-17)


### ⚠ BREAKING CHANGES

* **project-sync:** the account namespace is `drover-<cluster id>-<project>`, the ClusterRoleBindings and the bound RoleBindings have that prefix, the `allowed_kubernetes_namespaces` of each OpenBao role follows, and a login role is `<cluster id>_<project>_<statement>`. A client sends the new namespace name in `kubernetes_namespace` of a credential request, and the new role name at a login. The first reconcile run after the upgrade writes the new objects, and it deletes each old login role that the last status of a project names. The old account namespaces and their bindings stay. Delete the old bindings first, then the old namespaces, as `docs/project-sync.md` describes.

### Features

* **project-sync:** put the cluster id in the names of the account namespace, the bindings, and the login roles ([#153](https://github.com/evil8io/drover/issues/153)) ([52ead13](https://github.com/evil8io/drover/commit/52ead13209c86e9e7859ee6cdc876df847114274))

## [0.29.0](https://github.com/evil8io/drover/compare/v0.28.0...v0.29.0) (2026-10-17)


### Features

* **project-sync:** write the namespace count of each project to an annotation ([#152](https://github.com/evil8io/drover/issues/152)) ([c231f5d](https://github.com/evil8io/drover/commit/c231f5d3c0260e370cef07f9ddbe8224e0277ab1))

## [0.28.0](https://github.com/evil8io/drover/compare/v0.27.3...v0.28.0) (2026-10-16)


### ⚠ BREAKING CHANGES

* **project-sync:** every key that project-sync writes is under managed.drover.evil8.io/, and the default trust annotation is drover.evil8.io/trust-policy.

### Features

* **project-sync:** move the keys of the service to the prefix managed.drover.evil8.io ([#147](https://github.com/evil8io/drover/issues/147)) ([8c0cd44](https://github.com/evil8io/drover/commit/8c0cd447ab1deb48035fe1fe0696d0ef0d6536d1))

## [0.27.3](https://github.com/evil8io/drover/compare/v0.27.2...v0.27.3) (2026-10-15)


### Bug Fixes

* **api-filter:** keep the native answer when a namespace of a fan-out list fails with a status other than 403 ([#145](https://github.com/evil8io/drover/issues/145)) ([f2a60f6](https://github.com/evil8io/drover/commit/f2a60f67c0f6dc97aa4b295d5fbe75390ba89ec6))

## [0.27.2](https://github.com/evil8io/drover/compare/v0.27.1...v0.27.2) (2026-10-15)


### Bug Fixes

* **api-filter:** give an empty collection a resourceVersion and keep an all-denied watch open ([#143](https://github.com/evil8io/drover/issues/143)) ([e384628](https://github.com/evil8io/drover/commit/e384628f43f9a6f63fc3e1b0bb4cffbdb8ac6344))

## [0.27.1](https://github.com/evil8io/drover/compare/v0.27.0...v0.27.1) (2026-10-11)


### Bug Fixes

* **project-sync:** warn for a bound Role without its namespace, and keep the lister going after a failed list ([#140](https://github.com/evil8io/drover/issues/140)) ([b6773d0](https://github.com/evil8io/drover/commit/b6773d0834ef9ecd4c44926c938f36061faac681))

## [0.27.0](https://github.com/evil8io/drover/compare/v0.26.0...v0.27.0) (2026-10-11)


### Features

* **project-sync:** bind extra roles to the project ServiceAccounts ([#139](https://github.com/evil8io/drover/issues/139)) ([f30eeae](https://github.com/evil8io/drover/commit/f30eeaeab2fdf0712bee983013d7887947092771))


### Bug Fixes

* **deps:** update opentelemetry-go monorepo to v1.47.0 ([#123](https://github.com/evil8io/drover/issues/123)) ([a87a2de](https://github.com/evil8io/drover/commit/a87a2de67c536f796e7e1a24b9ec43c2247eb7f1))

## [0.26.0](https://github.com/evil8io/drover/compare/v0.25.0...v0.26.0) (2026-10-04)


### ⚠ BREAKING CHANGES

* change each query that selects a drover metric by the attribute `cluster` to `drover.cluster`, also in a dashboard.

### Features

* name the cluster attribute of every metric drover.cluster ([#133](https://github.com/evil8io/drover/issues/133)) ([5c540ed](https://github.com/evil8io/drover/commit/5c540edbc2ac514c97a035a52494b9404bf6ac2b))

## [0.25.0](https://github.com/evil8io/drover/compare/v0.24.0...v0.25.0) (2026-10-04)


### Features

* **project-sync:** export the readiness of each trust statement as a gauge ([#131](https://github.com/evil8io/drover/issues/131)) ([4133dfd](https://github.com/evil8io/drover/commit/4133dfd1e18900472af35014641dccf881e90c8d))

## [0.24.0](https://github.com/evil8io/drover/compare/v0.23.0...v0.24.0) (2026-10-03)


### ⚠ BREAKING CHANGES

* **project-sync:** name a login role <project>_<name> and harden the trust reconcile ([#129](https://github.com/evil8io/drover/issues/129))

### Bug Fixes

* **project-sync:** name a login role &lt;project&gt;_&lt;name&gt; and harden the trust reconcile ([#129](https://github.com/evil8io/drover/issues/129)) ([8d36f19](https://github.com/evil8io/drover/commit/8d36f192226c8f7d5427b8a75806af5b5af7fd2e))

## [0.23.0](https://github.com/evil8io/drover/compare/v0.22.2...v0.23.0) (2026-10-03)


### Features

* **project-sync:** write the OpenBao login roles of the project trust statements ([#126](https://github.com/evil8io/drover/issues/126)) ([5d5fe1c](https://github.com/evil8io/drover/commit/5d5fe1c92e5eb3400e7f4b95432b2b087f12c66c))


### Bug Fixes

* **deps:** update opentelemetry-go-contrib monorepo to v0.72.0 ([#124](https://github.com/evil8io/drover/issues/124)) ([be94d95](https://github.com/evil8io/drover/commit/be94d9505f631cdec4517bdb52648b99d59e9777))

## [0.22.2](https://github.com/evil8io/drover/compare/v0.22.1...v0.22.2) (2026-09-28)


### Bug Fixes

* **api-filter:** key the caller limits on the token and the user, and select complete projects only ([#121](https://github.com/evil8io/drover/issues/121)) ([9fe04f9](https://github.com/evil8io/drover/commit/9fe04f9a5cd663ce2f05ea4f353d0a6eff3814d3))
* **api-filter:** take ServiceAccount namespaces from cluster rules only, and fix three watch defects ([#118](https://github.com/evil8io/drover/issues/118)) ([9ca39eb](https://github.com/evil8io/drover/commit/9ca39eb498f10b06a5798d41150af45ef1cbcd00))
* **project-sync:** close the review findings of the watches and the accounts ([#120](https://github.com/evil8io/drover/issues/120)) ([41068ee](https://github.com/evil8io/drover/commit/41068ee8c1d920f81d059a38710fe254267de8e1))
* **project-sync:** delete only own OpenBao objects, and write a lost config again ([#119](https://github.com/evil8io/drover/issues/119)) ([ee3b08f](https://github.com/evil8io/drover/commit/ee3b08f6abca331013d978c951ac246e451f02f4))
* **rotate-token:** keep the mounted token at a Job retry after a reduced ttl ([#117](https://github.com/evil8io/drover/issues/117)) ([f5a9f61](https://github.com/evil8io/drover/commit/f5a9f61b25ff4c893afb2c1bd8a52267192059d4))
* **telemetry:** redact the query of url.full at export, not at span start ([#115](https://github.com/evil8io/drover/issues/115)) ([bd8b533](https://github.com/evil8io/drover/commit/bd8b53306653d44679be549526685e94428fc4ff))

## [0.22.1](https://github.com/evil8io/drover/compare/v0.22.0...v0.22.1) (2026-09-28)


### Bug Fixes

* **project-sync:** delete an OpenBao policy without a role of a gone project ([#111](https://github.com/evil8io/drover/issues/111)) ([41d7c34](https://github.com/evil8io/drover/commit/41d7c34dc266b8986014f3c71080cd63873b28e6))

## [0.22.0](https://github.com/evil8io/drover/compare/v0.21.0...v0.22.0) (2026-09-27)


### Features

* **project-sync:** keep the OpenBao mounts, roles, and policies ([#109](https://github.com/evil8io/drover/issues/109)) ([3abc381](https://github.com/evil8io/drover/commit/3abc381a04da31d4e949aaff1487957943af6592))
* **project-sync:** write the OpenBao Role and RoleBinding from the project watch ([#108](https://github.com/evil8io/drover/issues/108)) ([347ffe8](https://github.com/evil8io/drover/commit/347ffe8c3bc472b11f16e0c14e8f85a2a5939080))


### Bug Fixes

* **telemetry:** send no service.name for an empty service name ([#106](https://github.com/evil8io/drover/issues/106)) ([66fcaff](https://github.com/evil8io/drover/commit/66fcaff1ad881d6b299bd15853f4022465757e9e))

## [0.21.0](https://github.com/evil8io/drover/compare/v0.20.0...v0.21.0) (2026-09-27)


### Features

* **project-sync:** send the Rancher CA in the OpenBao config ([#104](https://github.com/evil8io/drover/issues/104)) ([c6051bf](https://github.com/evil8io/drover/commit/c6051bf7cdbaab42e99e69a8a9665c4bf1b26727))

## [0.20.0](https://github.com/evil8io/drover/compare/v0.19.1...v0.20.0) (2026-09-27)


### Features

* **project-sync:** write the Kubernetes secrets engine config into OpenBao ([#102](https://github.com/evil8io/drover/issues/102)) ([3a609c1](https://github.com/evil8io/drover/commit/3a609c12c659f1084d1e8845e89a6d8dd4d10b4d))

## [0.19.1](https://github.com/evil8io/drover/compare/v0.19.0...v0.19.1) (2026-09-26)


### Bug Fixes

* **project-sync:** remove the synced keys from a namespace in no project ([#100](https://github.com/evil8io/drover/issues/100)) ([239d46b](https://github.com/evil8io/drover/commit/239d46b3df844a3e1cd1dacccf857b5cee61135b))

## [0.19.0](https://github.com/evil8io/drover/compare/v0.18.0...v0.19.0) (2026-09-26)


### Features

* **project-sync:** keep ServiceAccounts per project role ([#97](https://github.com/evil8io/drover/issues/97)) ([522879a](https://github.com/evil8io/drover/commit/522879a9eb9566734840d769c5d7e61dbd2cea38))

## [0.18.0](https://github.com/evil8io/drover/compare/v0.17.0...v0.18.0) (2026-09-25)


### Features

* **project-sync:** watch the projects of the Rancher cluster ([#95](https://github.com/evil8io/drover/issues/95)) ([9260b0b](https://github.com/evil8io/drover/commit/9260b0b2531e58b8dbcce3a74817220cd0377475))

## [0.17.0](https://github.com/evil8io/drover/compare/v0.16.2...v0.17.0) (2026-09-25)


### Features

* **api-filter:** read the allowed set of a ServiceAccount caller from its RBAC rules ([#94](https://github.com/evil8io/drover/issues/94)) ([eaa93ca](https://github.com/evil8io/drover/commit/eaa93ca9b97349c0fe84d083cc87e262b72144e1))


### Bug Fixes

* **deps:** update module google.golang.org/grpc to v1.84.0 ([#92](https://github.com/evil8io/drover/issues/92)) ([ec38ba9](https://github.com/evil8io/drover/commit/ec38ba9f11272536504bbe5a2d738d1f599b7725))

## [0.16.2](https://github.com/evil8io/drover/compare/v0.16.1...v0.16.2) (2026-09-24)


### Bug Fixes

* **rotate-token:** fail the run when the granted ttl is inside the renew window ([#89](https://github.com/evil8io/drover/issues/89)) ([f2f6023](https://github.com/evil8io/drover/commit/f2f60230a7e7fead4f7fd0589a7e415f460d30ee))
* **rotate-token:** keep the token of the Secret at the prune ([#86](https://github.com/evil8io/drover/issues/86)) ([47f5fd5](https://github.com/evil8io/drover/commit/47f5fd5586a10d746e42813fe74a1329f3b02eb9))
* **rotate-token:** reject a password shorter than 12 characters ([#91](https://github.com/evil8io/drover/issues/91)) ([36ed93a](https://github.com/evil8io/drover/commit/36ed93adf7b342a350a5234a8178efc21fa10fde))
* **rotate-token:** require https for the Rancher URL, and stop at a redirect ([#90](https://github.com/evil8io/drover/issues/90)) ([2905232](https://github.com/evil8io/drover/commit/2905232a1a93311ec0c4ecc86cb8e619ff36194e))
* **rotate-token:** run the token steps after a failed password step ([#88](https://github.com/evil8io/drover/issues/88)) ([ec4055f](https://github.com/evil8io/drover/commit/ec4055f4f5053371993f34751e4edd4992c63247))

## [0.16.1](https://github.com/evil8io/drover/compare/v0.16.0...v0.16.1) (2026-09-24)


### Bug Fixes

* **api-filter:** skip the DELETED event of a lost namespace that the upstream sent ([#81](https://github.com/evil8io/drover/issues/81)) ([52e5e66](https://github.com/evil8io/drover/commit/52e5e66e451b269cc1ba5eb763184c3abc3e03f0))

## [0.16.0](https://github.com/evil8io/drover/compare/v0.15.0...v0.16.0) (2026-09-24)


### Features

* **api-filter:** keep a namespace watch open across a change of the allowed set ([#79](https://github.com/evil8io/drover/issues/79)) ([f14bdad](https://github.com/evil8io/drover/commit/f14bdad34a349660c8f9d397bd434f64fa2ea24b))

## [0.15.0](https://github.com/evil8io/drover/compare/v0.14.2...v0.15.0) (2026-09-24)


### Features

* **api-filter:** add a gained namespace to a running merged watch ([#77](https://github.com/evil8io/drover/issues/77)) ([97fa8b8](https://github.com/evil8io/drover/commit/97fa8b8a747869a5c00a4ba41a30c15bd81dae44))

## [0.14.2](https://github.com/evil8io/drover/compare/v0.14.1...v0.14.2) (2026-09-24)


### Bug Fixes

* **api-filter:** relay a websocket watch in the framing of the upstream ([#74](https://github.com/evil8io/drover/issues/74)) ([7a1b379](https://github.com/evil8io/drover/commit/7a1b37939671b28af9b08f7aa0637b76b596c4f0))

## [0.14.1](https://github.com/evil8io/drover/compare/v0.14.0...v0.14.1) (2026-09-24)


### Bug Fixes

* **api-filter:** bound the namespaced requests of all fan-outs together ([#73](https://github.com/evil8io/drover/issues/73)) ([24b336a](https://github.com/evil8io/drover/commit/24b336ab195ab256ed8645d2fe803bfed6d4c963))
* **api-filter:** cap the review body at 64 KiB, and grant on the echoed spec only ([#68](https://github.com/evil8io/drover/issues/68)) ([f34a601](https://github.com/evil8io/drover/commit/f34a601fe3b34385e17ac83eff9928b932a6e0e3))
* **api-filter:** key the allowed set on the credential that Rancher reads, and limit the fetches per caller ([#67](https://github.com/evil8io/drover/issues/67)) ([0b53803](https://github.com/evil8io/drover/commit/0b538035c9f202f8d4ee4e8689307d62bea14b7b))
* **api-filter:** reserve a watch slot before the upstream request, per caller and in total ([#69](https://github.com/evil8io/drover/issues/69)) ([7e82e07](https://github.com/evil8io/drover/commit/7e82e0739767ba4d97a879e337836f7bae55d995))
* **api-filter:** select only the projects that contain an allowed namespace ([#70](https://github.com/evil8io/drover/issues/70)) ([bd8040e](https://github.com/evil8io/drover/commit/bd8040e952ea75b232c7b041c744f5a91f55e8e9))
* **project-sync:** page the namespace list, and keep only the keys that the sync reads ([#72](https://github.com/evil8io/drover/issues/72)) ([292e2b3](https://github.com/evil8io/drover/commit/292e2b38926c5fe0f1028554fd16514d4df1f595))

## [0.14.0](https://github.com/evil8io/drover/compare/v0.13.0...v0.14.0) (2026-09-21)


### Features

* **rotate-token:** write the password hash of the service user ([#64](https://github.com/evil8io/drover/issues/64)) ([f629972](https://github.com/evil8io/drover/commit/f6299728b5f9d4dbe3b4586d21277080404e20bd))

## [0.13.0](https://github.com/evil8io/drover/compare/v0.12.1...v0.13.0) (2026-09-21)


### Features

* add a flag that skips the certificate verification of Rancher ([#62](https://github.com/evil8io/drover/issues/62)) ([fb77d3c](https://github.com/evil8io/drover/commit/fb77d3c73ff6c599ac67d6b004b928382eea9ccf))
* **api-filter:** end the initial events of a merged watch-list ([#59](https://github.com/evil8io/drover/issues/59)) ([529bf33](https://github.com/evil8io/drover/commit/529bf3318676f37a28904657b558094a71e8f890))
* **project-sync:** coalesce the watch events, and reconcile the clusters in parallel ([#63](https://github.com/evil8io/drover/issues/63)) ([30d94fa](https://github.com/evil8io/drover/commit/30d94fa08c7b77df3642b20ca09c2d81713c9447))


### Bug Fixes

* **telemetry:** drop the query from url.full on a client span ([#58](https://github.com/evil8io/drover/issues/58)) ([1515891](https://github.com/evil8io/drover/commit/15158911ffbc8395a2c0b8f5c1de07cd29fc8584))

## [0.12.1](https://github.com/evil8io/drover/compare/v0.12.0...v0.12.1) (2026-09-21)


### Bug Fixes

* **api-filter:** close the findings of a security and reliability review ([#57](https://github.com/evil8io/drover/issues/57)) ([06834f9](https://github.com/evil8io/drover/commit/06834f98d2eed274ba0193e9df67acfdd50e2483))
* **project-sync:** remove only a key of the allow list ([#53](https://github.com/evil8io/drover/issues/53)) ([8d9b3fa](https://github.com/evil8io/drover/commit/8d9b3fa0c8ee07c88b564654c3e9261d5da00cd1))
* **rotate-token:** keep the new token whatever its position in the list ([#54](https://github.com/evil8io/drover/issues/54)) ([4bc64e9](https://github.com/evil8io/drover/commit/4bc64e90328d0f63f01ea48c8d96f0a2f61b47bf))

## [0.12.0](https://github.com/evil8io/drover/compare/v0.11.1...v0.12.0) (2026-09-20)


### Features

* merge a cluster-wide watch of a namespaced kind ([#51](https://github.com/evil8io/drover/issues/51)) ([9c80dfa](https://github.com/evil8io/drover/commit/9c80dfa2ed17f4284665a88aea8edbea1b247d7c))

## [0.11.1](https://github.com/evil8io/drover/compare/v0.11.0...v0.11.1) (2026-09-20)


### Bug Fixes

* put the path template on the span as http.route ([#49](https://github.com/evil8io/drover/issues/49)) ([f94c01c](https://github.com/evil8io/drover/commit/f94c01cf375ea4eed424d66a6effb82461917dfb))

## [0.11.0](https://github.com/evil8io/drover/compare/v0.10.2...v0.11.0) (2026-09-20)


### Features

* name a span after the method and a path template ([#47](https://github.com/evil8io/drover/issues/47)) ([bd4d330](https://github.com/evil8io/drover/commit/bd4d3305867cfc16a6dcf090f78ea142b0da62ba))

## [0.10.2](https://github.com/evil8io/drover/compare/v0.10.1...v0.10.2) (2026-09-20)


### Bug Fixes

* keep the kind of a custom resource list in the merged answer ([#45](https://github.com/evil8io/drover/issues/45)) ([1e95e72](https://github.com/evil8io/drover/commit/1e95e72e312cacef0835bf4a9b6e97632d96b69b))

## [0.10.1](https://github.com/evil8io/drover/compare/v0.10.0...v0.10.1) (2026-09-20)


### Bug Fixes

* answer an empty collection when the caller may see no object ([#43](https://github.com/evil8io/drover/issues/43)) ([41f9e1c](https://github.com/evil8io/drover/commit/41f9e1cd3da27f4080dcc034b8ea0758e185896f))

## [0.10.0](https://github.com/evil8io/drover/compare/v0.9.1...v0.10.0) (2026-09-20)


### ⚠ BREAKING CHANGES

* the subcommand `namespace-filter` is now `api-filter`.

### Features

* rename the command to api-filter and merge a cluster-wide list ([#41](https://github.com/evil8io/drover/issues/41)) ([2807c2e](https://github.com/evil8io/drover/commit/2807c2e696c16c28c30b72813d965b5df3194e11))

## [0.9.1](https://github.com/evil8io/drover/compare/v0.9.0...v0.9.1) (2026-09-19)


### Bug Fixes

* end a namespace watch when the selector of the caller changes ([#39](https://github.com/evil8io/drover/issues/39)) ([a8d46c2](https://github.com/evil8io/drover/commit/a8d46c2dd735858c793732849d0a68883c97bb31))

## [0.9.0](https://github.com/evil8io/drover/compare/v0.8.1...v0.9.0) (2026-09-19)


### Features

* watch namespaces, and track the keys that the sync owns ([#37](https://github.com/evil8io/drover/issues/37)) ([35a0999](https://github.com/evil8io/drover/commit/35a09993a8109a6cb525336a5ad23c1652cc2d25))

## [0.8.1](https://github.com/evil8io/drover/compare/v0.8.0...v0.8.1) (2026-09-19)


### Bug Fixes

* read a websocket watch as a byte stream, not one event per message ([#35](https://github.com/evil8io/drover/issues/35)) ([d4b1950](https://github.com/evil8io/drover/commit/d4b1950ae15bb030ae1a898103ba4e732b2170ff))

## [0.8.0](https://github.com/evil8io/drover/compare/v0.7.0...v0.8.0) (2026-09-19)


### Features

* cap the allowed-set cache and its fetch rate ([#32](https://github.com/evil8io/drover/issues/32)) ([c969cf0](https://github.com/evil8io/drover/commit/c969cf02f340d018ef372966500cddcbf7661428))
* copy the project display name to a namespace label or annotation ([#28](https://github.com/evil8io/drover/issues/28)) ([f7502ef](https://github.com/evil8io/drover/commit/f7502ef9b9943fad760048566a9b9d8738a6d6cf))
* give a namespace watch an exact label selector ([#33](https://github.com/evil8io/drover/issues/33)) ([d7b5571](https://github.com/evil8io/drover/commit/d7b557161a229edf5c3fd54a05e8d6d56478c57d))
* name the caller of a namespace-filter request in logs and spans ([#34](https://github.com/evil8io/drover/issues/34)) ([82c79d2](https://github.com/evil8io/drover/commit/82c79d2fc1f61225123a98288577a9d32fe4b4f4))


### Bug Fixes

* filter the namespace watch frames of a websocket upgrade ([#31](https://github.com/evil8io/drover/issues/31)) ([8b4ea2e](https://github.com/evil8io/drover/commit/8b4ea2e61fd34643c83349d501f93dc3eb1bfc09))
* grant a namespace list review only with an allowed namespace ([#29](https://github.com/evil8io/drover/issues/29)) ([684f7d3](https://github.com/evil8io/drover/commit/684f7d3150b8ab564501891cd3015da96fdb59c1))

## [0.7.0](https://github.com/evil8io/drover/compare/v0.6.0...v0.7.0) (2026-09-19)


### Features

* select a namespace list by project, not by name ([#27](https://github.com/evil8io/drover/issues/27)) ([dffbe07](https://github.com/evil8io/drover/commit/dffbe0796220aa29c387effc3009851a61967296))


### Bug Fixes

* stream the Steve allowed-set decode to cut peak memory ([#25](https://github.com/evil8io/drover/issues/25)) ([13f42f4](https://github.com/evil8io/drover/commit/13f42f424186b91506731cc258d6a517071c15cf))

## [0.6.0](https://github.com/evil8io/drover/compare/v0.5.0...v0.6.0) (2026-09-18)


### Features

* add telemetry and instrument the namespace filter ([#22](https://github.com/evil8io/drover/issues/22)) ([09b8e49](https://github.com/evil8io/drover/commit/09b8e494d66091ae7165b1797181732a028e8687))
* add telemetry to project-sync and rotate-token ([#24](https://github.com/evil8io/drover/issues/24)) ([2b6b4cd](https://github.com/evil8io/drover/commit/2b6b4cd7ab188c87d5b0edbbdfa992c03f9112ba))

## [0.5.0](https://github.com/evil8io/drover/compare/v0.4.1...v0.5.0) (2026-09-18)


### Features

* end open watches with EOF before shutdown ([#20](https://github.com/evil8io/drover/issues/20)) ([a7ffbe1](https://github.com/evil8io/drover/commit/a7ffbe1b28ea8ff1d70d9e061ddf1788fa213e58))

## [0.4.1](https://github.com/evil8io/drover/compare/v0.4.0...v0.4.1) (2026-09-18)


### Bug Fixes

* keep a JSON Accept on a namespace watch and read table events ([#18](https://github.com/evil8io/drover/issues/18)) ([46dfb34](https://github.com/evil8io/drover/commit/46dfb34b6f5c8df42450065a2bfac209e29eee68))

## [0.4.0](https://github.com/evil8io/drover/compare/v0.3.2...v0.4.0) (2026-09-18)


### Features

* filter a namespace watch by event, not by a fixed selector ([#16](https://github.com/evil8io/drover/issues/16)) ([bf4ff46](https://github.com/evil8io/drover/commit/bf4ff4683e2d46028525cf0a9f3f166b46f437d6))

## [0.3.2](https://github.com/evil8io/drover/compare/v0.3.1...v0.3.2) (2026-09-18)


### Bug Fixes

* grant a namespace list review that names a namespace ([#14](https://github.com/evil8io/drover/issues/14)) ([defcdd2](https://github.com/evil8io/drover/commit/defcdd24a170f936a407c0a3fe11df584be08066))

## [0.3.1](https://github.com/evil8io/drover/compare/v0.3.0...v0.3.1) (2026-09-18)


### Bug Fixes

* read a protobuf access review ([#12](https://github.com/evil8io/drover/issues/12)) ([04f1289](https://github.com/evil8io/drover/commit/04f12898aeab3f2d29cbacc513920c70e822a78e))

## [0.3.0](https://github.com/evil8io/drover/compare/v0.2.0...v0.3.0) (2026-09-18)


### ⚠ BREAKING CHANGES

* rename to drover and add subcommands ([#7](https://github.com/evil8io/drover/issues/7))

### Features

* add the project-sync subcommand ([#10](https://github.com/evil8io/drover/issues/10)) ([175f824](https://github.com/evil8io/drover/commit/175f82442ba3d235fe0fc3018e3ae5be84bf8e49))
* add the rotate-token subcommand ([#11](https://github.com/evil8io/drover/issues/11)) ([0923031](https://github.com/evil8io/drover/commit/0923031aea832c53f9347cff9e92b8b5962815ca))
* rename to drover and add subcommands ([#7](https://github.com/evil8io/drover/issues/7)) ([3acf1dd](https://github.com/evil8io/drover/commit/3acf1ddfcdfb4f46368f3f607e5941886b7f220d))


### Bug Fixes

* start without a token file ([#9](https://github.com/evil8io/drover/issues/9)) ([1dbf669](https://github.com/evil8io/drover/commit/1dbf669ff0c8226934f5dc7ab38ec9bd0760df10))

## [0.2.0](https://github.com/evil8io/rancher-namespace-filter/compare/v0.1.0...v0.2.0) (2026-09-18)


### Features

* add a Helm chart ([#4](https://github.com/evil8io/rancher-namespace-filter/issues/4)) ([857d73c](https://github.com/evil8io/rancher-namespace-filter/commit/857d73c71f385cfbff2cdbc3b729413c853978ed))

## 0.1.0 (2026-09-18)


### Features

* add the namespace filter service ([#1](https://github.com/evil8io/rancher-namespace-filter/issues/1)) ([03529de](https://github.com/evil8io/rancher-namespace-filter/commit/03529de1dcbbec29889230421c909d6da70c00c4))
