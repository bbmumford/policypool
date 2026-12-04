# Changelog

## [0.3.0](https://github.com/bbmumford/policypool/compare/v0.2.0...v0.3.0) (2026-12-04)


### ⚠ BREAKING CHANGES

* Identity.Oldest and AdvanceGeneration are removed.
* a driver whose connections lack either context form fails to open with ErrDriverFailed.

### Bug Fixes

* go.mod requires filekind v0.3.0, the release whose Want names one generation, as Identity now reads it ([5fbc39c](https://github.com/bbmumford/policypool/commit/5fbc39c384a4c6657c849f9f335fa8ee053bdc8d))


### Code Refactoring

* a pool connection must offer ExecerContext and QueryerContext, and one that does not is refused at open ([ae40173](https://github.com/bbmumford/policypool/commit/ae40173d4b99085c36b97eb54b78e343bec9f436))
* an Identity names one generation, and every new connection checks the file's kind and generation ([e81d208](https://github.com/bbmumford/policypool/commit/e81d208dc67403d8cbd866ed3fcf25d4e9fd934f))

## [0.2.0](https://github.com/bbmumford/policypool/compare/v0.1.0...v0.2.0) (2026-11-28)


### Features

* an identity can be check-only, for a copy whose header its source stamped, and CheckIdentity checks the file behind a pool policypool did not open ([bd5c29e](https://github.com/bbmumford/policypool/commit/bd5c29e3137afd27c644034b3af95b12b2e9b5dd))


### Bug Fixes

* a busy checkpoint after a new file's first stamp is retried, then reported as ErrFileBusy, never as a file-identity refusal ([41c7aca](https://github.com/bbmumford/policypool/commit/41c7acad5965fa8b228f00a437290553f5adfd69))
* every new connection of an identity pool checks the kind of the file it opened, so a file replaced at the path is refused ([b4b370c](https://github.com/bbmumford/policypool/commit/b4b370c8acf26ba5d733b8ddd6230e06b634ee24))
* go.mod requires filekind v0.1.1, so the module builds without a workspace ([a9212a6](https://github.com/bbmumford/policypool/commit/a9212a61c5987de0c12f871af20117bc5392e58a))
* go.mod requires filekind v0.2.0 and Go 1.27.4 ([c2029ed](https://github.com/bbmumford/policypool/commit/c2029ed3598995d3899daf6e696dae53661df718))
* policypool requires filekind v0.1.2, whose header read takes both fields from one statement ([ec06af6](https://github.com/bbmumford/policypool/commit/ec06af66494e610c3b927e19ac15f5ac76294ee6))
