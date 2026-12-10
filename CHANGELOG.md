## [3.0.2](https://github.com/CoCreateJS/sqlite/compare/v3.0.1...v3.0.2) (2026-12-10)


### Bug Fixes

* update CoCreate dependency ranges ([11976f0](https://github.com/CoCreateJS/sqlite/commit/11976f0418eafd41d49971668f8a54e17b53442a))

## [3.0.1](https://github.com/CoCreateJS/sqlite/compare/v3.0.0...v3.0.1) (2026-12-10)


### Bug Fixes

* update dependencies and release automation ([5069234](https://github.com/CoCreateJS/sqlite/commit/50692345613026b4118b0589052492745208a1cb))

# [3.0.0](https://github.com/CoCreateJS/sqlite/compare/v2.0.2...v3.0.0) (2026-12-04)


* feat!: use camelCase identity fields ([47d0628](https://github.com/CoCreateJS/sqlite/commit/47d06281d3a9dfebf45bf615fed495ca45f2bb7c))


### Bug Fixes

* standardize execute database payloads ([d8229cb](https://github.com/CoCreateJS/sqlite/commit/d8229cb853af41fd79058891b3763c55f4be86b5))
* update server dependencies and database behavior ([8cc663f](https://github.com/CoCreateJS/sqlite/commit/8cc663f50a00600bfc084c809dcad545874ada42))


### BREAKING CHANGES

* Replace organization_id and user_id contracts with organizationId and userId.

## [2.0.2](https://github.com/CoCreateJS/sqlite/compare/v2.0.1...v2.0.2) (2026-11-07)


### Bug Fixes

* bump CoCreate dependency versions ([34bbb52](https://github.com/CoCreateJS/sqlite/commit/34bbb52b873334a49483de0a82a3da3be0e2c17c))

## [2.0.1](https://github.com/CoCreateJS/sqlite/compare/v2.0.0...v2.0.1) (2026-11-05)


### Bug Fixes

* upgrade CoCreate dependencies to v2 ([dd35b43](https://github.com/CoCreateJS/sqlite/commit/dd35b435191d780e0825cac8c49fa3215df57ae4))

# [2.0.0](https://github.com/CoCreateJS/sqlite/compare/v1.2.1...v2.0.0) (2026-11-02)


### Bug Fixes

* add Deno specific entries to .gitignore ([e8bc2c7](https://github.com/CoCreateJS/sqlite/commit/e8bc2c7732e8de3d9bf099ed44131278ab7722b6))
* bump [@cocreate](https://github.com/cocreate) dependencies ([795fb63](https://github.com/CoCreateJS/sqlite/commit/795fb636c383b0866b010217ad45ced12b59f45e))
* bump versions ([8f0807c](https://github.com/CoCreateJS/sqlite/commit/8f0807cec97c4da0c79e0f56d431e01a82884313))
* bump versions ([c905399](https://github.com/CoCreateJS/sqlite/commit/c9053998feddcdedcb9d79a07bb7bb50d51e9796))
* bumped dependencies ([b47ff4d](https://github.com/CoCreateJS/sqlite/commit/b47ff4d8d108e1bff20ce6048ffa1632c8ccb694))
* remove trailing slash from node_modules entry in .gitignore ([5718e60](https://github.com/CoCreateJS/sqlite/commit/5718e60fee1320ef1983c216d83dd30a80e822fa))
* remove unused error handling and worker thread logic from index.js ([d48acc1](https://github.com/CoCreateJS/sqlite/commit/d48acc18e328394fe1aee79991bcbda12d1db5b0))
* replace legacy $filter field with filter ([d965d03](https://github.com/CoCreateJS/sqlite/commit/d965d03eb7a222a4cf9021969d249a86e1b27a41))
* update exports path for dist in package.json ([3157372](https://github.com/CoCreateJS/sqlite/commit/315737207740832768982544b9c63f8f1bf830ff))
* update git url ([23c345a](https://github.com/CoCreateJS/sqlite/commit/23c345a40e046738774bc26559a56a5c2a8ab5c6))
* update GitHub Actions to use latest versions and sync package.json description ([00ba8cd](https://github.com/CoCreateJS/sqlite/commit/00ba8cd3166d45de5f1f1d90232a962360d99b03))


### chore

* record package identity migration as breaking ([b7e200f](https://github.com/CoCreateJS/sqlite/commit/b7e200fcf1dfa8750331398a22b362ab490ed072))


### Features

* aded dist ([5148324](https://github.com/CoCreateJS/sqlite/commit/514832465bb95f72e18543362d98656ff0dca4b5))
* bump all dependencies ([14ebb46](https://github.com/CoCreateJS/sqlite/commit/14ebb460f484eeef218d0b93fd416ed2fb043fc1))
* bumped all dependency versions ([791fca3](https://github.com/CoCreateJS/sqlite/commit/791fca360c3a065684b4baca978b8a67484bfee5))
* dist build ([c4d825a](https://github.com/CoCreateJS/sqlite/commit/c4d825a635d19b60228e441bff83ec73036db923))
* enhance package exports and implement self-cleaning bundle plugin ([dc3dd20](https://github.com/CoCreateJS/sqlite/commit/dc3dd20c8ca7b4049914f9449dd2c22ca742fffd))
* enhance SQLite worker isolate with error handling and CRUD operations ([ac2bff0](https://github.com/CoCreateJS/sqlite/commit/ac2bff01baa93583b2e563c3687d219c0553bc87))
* implement object operations for SQL Rows with create, read, update, and delete methods ([17d60e2](https://github.com/CoCreateJS/sqlite/commit/17d60e2d17c0e6c7478b70faaa364f7a850a8f11))
* integrate SelfCleaningBundlePlugin into webpack configuration and remove installer config ([1f0441e](https://github.com/CoCreateJS/sqlite/commit/1f0441ee7a6fa75e0ffb7c7b9f16ea937c40699b))
* support storage authentication tokens ([cd32a73](https://github.com/CoCreateJS/sqlite/commit/cd32a73e2a53accbeddae8f227b141903d148ff6))


### BREAKING CHANGES

* Consumers must install packages from the @cocreate scope and use CoCreateJS repository identities; previous package and repository identities are no longer supported.

## [1.2.1](https://github.com/CoCreateJS/CoCreate-sqlite/compare/v1.2.0...v1.2.1) (2026-07-19)


### Bug Fixes

* set default branch to main ([7fd1489](https://github.com/CoCreateJS/CoCreate-sqlite/commit/7fd1489e3c95dc8c6cb8e104af141b6b49ea01c4))

# [1.2.0](https://github.com/CoCreateJS/CoCreate-sqlite/compare/v1.1.0...v1.2.0) (2026-07-19)


### Features

* Update README to reflect CoCreate-sqlite functionality and documentation ([bfd599f](https://github.com/CoCreateJS/CoCreate-sqlite/commit/bfd599f98289370b4db52a993e0c51ab1b9559b0))

# [1.1.0](https://github.com/CoCreateJS/CoCreate-sqlite/compare/v1.0.0...v1.1.0) (2026-07-18)


### Features

* Refactor to use @libsql/client and update database handling ([3569e47](https://github.com/CoCreateJS/CoCreate-sqlite/commit/3569e47a98dc076ff8beb45e59880abefbbf3da7))

# 1.0.0 (2026-07-18)


### Features

* Initial Release ([70602b4](https://github.com/CoCreateJS/CoCreate-sqlite/commit/70602b461adededea5180c18435be4db3dac607d))
