# Changelog

## [0.39.0](https://github.com/JonathanBerhe/gvdb/compare/v0.38.0...v0.39.0) (2026-12-04)


### Features

* **chart:** add GKE values overlay ([#130](https://github.com/JonathanBerhe/gvdb/issues/130)) ([f54bcb0](https://github.com/JonathanBerhe/gvdb/commit/f54bcb063505a9c9febc1e1079c6ceee1d8c2d6b))
* **chart:** opt-in cert-manager TLS and External Secrets integration ([#132](https://github.com/JonathanBerhe/gvdb/issues/132)) ([d21ae00](https://github.com/JonathanBerhe/gvdb/commit/d21ae0083d21354e7edbbbff02d114eacecbf399))
* **cluster:** mutual TLS between cluster processes ([#255](https://github.com/JonathanBerhe/gvdb/issues/255)) ([eaf5b0f](https://github.com/JonathanBerhe/gvdb/commit/eaf5b0f372b6717f00c74b60bf8aa3617e40b6b5))
* **consensus:** Raft over mutual TLS ([#258](https://github.com/JonathanBerhe/gvdb/issues/258)) ([a27b0f9](https://github.com/JonathanBerhe/gvdb/commit/a27b0f9e17295cf00ba258e8dd746ea0fdbcf8aa))
* **deploy:** issue the cluster certificate with cert-manager ([#253](https://github.com/JonathanBerhe/gvdb/issues/253)) ([f9f85c2](https://github.com/JonathanBerhe/gvdb/commit/f9f85c2ea4c3f9e04b1675b7a9ee44c9953e4d89))
* **operator:** issue the cluster certificate with cert-manager ([#254](https://github.com/JonathanBerhe/gvdb/issues/254)) ([f3bec80](https://github.com/JonathanBerhe/gvdb/commit/f3bec80f522cec2b12edae801cb74092d7151d86))
* **python-sdk:** backup/restore support with regenerated stubs ([#137](https://github.com/JonathanBerhe/gvdb/issues/137)) ([a34f5c8](https://github.com/JonathanBerhe/gvdb/commit/a34f5c8d7225b12279c46222ad29c7df9fd24798))
* **rust-sdk:** add async Rust SDK crate, tests, CI, and docs ([#195](https://github.com/JonathanBerhe/gvdb/issues/195)) ([d1b6bd9](https://github.com/JonathanBerhe/gvdb/commit/d1b6bd957a76870fb9d46f74d90c97e1305bc135))
* **storage:** add Google Cloud Storage object-store backend ([ab0bec6](https://github.com/JonathanBerhe/gvdb/commit/ab0bec61ac259f6daa73c3e6309fb5cc18d504d0))
* **storage:** add Google Cloud Storage object-store backend ([ab312c5](https://github.com/JonathanBerhe/gvdb/commit/ab312c5f22f40bda0f301c56259b1f4d3c57a9ea))
* **storage:** make tiered storage upload end to end + chart object-store config ([#133](https://github.com/JonathanBerhe/gvdb/issues/133)) ([98b0ba4](https://github.com/JonathanBerhe/gvdb/commit/98b0ba42c7dd7502ea50e7adafbedbb621ef7c09))


### Bug Fixes

* **auth:** check backup and restore jobs against their collection ([#246](https://github.com/JonathanBerhe/gvdb/issues/246)) ([3c7b044](https://github.com/JonathanBerhe/gvdb/commit/3c7b0442d2ed8b57c44abfc5e5add974c30ccb22))
* **auth:** return UNAUTHENTICATED for a missing or unknown API key ([#257](https://github.com/JonathanBerhe/gvdb/issues/257)) ([0b6acfd](https://github.com/JonathanBerhe/gvdb/commit/0b6acfd9a47cb3159e9730af21d795dffc544b41))
* **cluster:** check API keys only at the proxy ([#256](https://github.com/JonathanBerhe/gvdb/issues/256)) ([567dc62](https://github.com/JonathanBerhe/gvdb/commit/567dc627310dd41ebb431e51c5386247f136c09c))
* **cluster:** handle each data node failure once ([#184](https://github.com/JonathanBerhe/gvdb/issues/184)) ([4e282ac](https://github.com/JonathanBerhe/gvdb/commit/4e282ac0bf5783b8dac839e2eddaba284dec0eb4))
* **cluster:** persist the collection registry across restarts ([#141](https://github.com/JonathanBerhe/gvdb/issues/141)) ([86b2ce8](https://github.com/JonathanBerhe/gvdb/commit/86b2ce8a271a1ecbce1a2498ca85aea11a946d3e))
* **cluster:** start the coordinator health-check loop on the Raft leader ([#183](https://github.com/JonathanBerhe/gvdb/issues/183)) ([b54dc93](https://github.com/JonathanBerhe/gvdb/commit/b54dc93efc1cb334c5842be7a507cbfab76f3e1f))
* **cluster:** stop a shard move when the shard map refuses a step ([#266](https://github.com/JonathanBerhe/gvdb/issues/266)) ([513d6a2](https://github.com/JonathanBerhe/gvdb/commit/513d6a2447a633120277aaab846fd7b1193b41ef))
* **common:** keep the thread pool of the logger until its last flush ([#271](https://github.com/JonathanBerhe/gvdb/issues/271)) ([790f549](https://github.com/JonathanBerhe/gvdb/commit/790f549975d55dfc4105a96115f2aaaa2e397269))
* **config:** keep each auth role entry as written ([#244](https://github.com/JonathanBerhe/gvdb/issues/244)) ([a17f8fd](https://github.com/JonathanBerhe/gvdb/commit/a17f8fdd88e93770795105a90ede79b42c9a44e2))
* **consensus:** patch NuRaft so a shutdown does not race a failed membership RPC ([#242](https://github.com/JonathanBerhe/gvdb/issues/242)) ([b74e0ed](https://github.com/JonathanBerhe/gvdb/commit/b74e0ed5a8c57833efd8b5f670c522cab48ad2f1))
* **consensus:** store Raft log keys in index order ([#182](https://github.com/JonathanBerhe/gvdb/issues/182)) ([0328e2d](https://github.com/JonathanBerhe/gvdb/commit/0328e2d1205db32dc9c8332912281d529843bbea))
* **core:** allow only letters, digits, '_' and '-' in collection names ([#248](https://github.com/JonathanBerhe/gvdb/issues/248)) ([d8e6a59](https://github.com/JonathanBerhe/gvdb/commit/d8e6a592735cb86a00dc89026e0f81ea49ce7a6f))
* **core:** reject malformed filters and bound filter recursion ([#142](https://github.com/JonathanBerhe/gvdb/issues/142)) ([6fe53ad](https://github.com/JonathanBerhe/gvdb/commit/6fe53adf325574d9a8ece89a557355c7e36bc34f))
* **core:** reject zero vectors for COSINE ([#191](https://github.com/JonathanBerhe/gvdb/issues/191)) ([776e919](https://github.com/JonathanBerhe/gvdb/commit/776e9195838de1e88242d7cee560dd407dc4fc05))
* **import:** check the source URI before an import takes a slot ([#249](https://github.com/JonathanBerhe/gvdb/issues/249)) ([d98c282](https://github.com/JonathanBerhe/gvdb/commit/d98c28228089766e27edbf510388b99945228c73))
* **import:** make the server-side import read NumPy files only ([#268](https://github.com/JonathanBerhe/gvdb/issues/268)) ([1c840a1](https://github.com/JonathanBerhe/gvdb/commit/1c840a13517e8934d17466139847233a80896d21))
* **index:** keep vector ids of 2^63 and above in FAISS indexes ([#200](https://github.com/JonathanBerhe/gvdb/issues/200)) ([b3cf65f](https://github.com/JonathanBerhe/gvdb/commit/b3cf65fed6ecc6ee587c3d4cb62751068cde2b6c))
* **index:** rebuild the Metal GPU buffer when an index loads ([#194](https://github.com/JonathanBerhe/gvdb/issues/194)) ([1a2a83f](https://github.com/JonathanBerhe/gvdb/commit/1a2a83f275b785e9a6e3683b9924752eab42a17d))
* **index:** return canonical distances from every index ([#189](https://github.com/JonathanBerhe/gvdb/issues/189)) ([503d1a7](https://github.com/JonathanBerhe/gvdb/commit/503d1a7fee31cebfc631b66fb3c507c589772f34))
* **index:** update FAISS to v1.16.0 for its race-free HNSW build ([#243](https://github.com/JonathanBerhe/gvdb/issues/243)) ([1e00afa](https://github.com/JonathanBerhe/gvdb/commit/1e00afa087d0201f289cd7fc6d66c09ea8d14843))
* **network:** route by-id operations across all collection segments ([#139](https://github.com/JonathanBerhe/gvdb/issues/139)) ([4632d0c](https://github.com/JonathanBerhe/gvdb/commit/4632d0ceb04b394c7316c29bcfe07c452bd61b44))
* **proxy:** check the role of each request ([#181](https://github.com/JonathanBerhe/gvdb/issues/181)) ([739498f](https://github.com/JonathanBerhe/gvdb/commit/739498f1fafa06367e7a37fc0d11e7c88e699fd4))
* **proxy:** forward the bulk import calls to the data node ([#264](https://github.com/JonathanBerhe/gvdb/issues/264)) ([9056686](https://github.com/JonathanBerhe/gvdb/commit/9056686b42bffb7be9a3c7c3301f2479ce35397f))
* **python:** fix client metadata, importers, TLS, packaging, and tests ([#192](https://github.com/JonathanBerhe/gvdb/issues/192)) ([4e77186](https://github.com/JonathanBerhe/gvdb/commit/4e771867df1dacb7e7bbef2f87793a372219f7bb))
* **rpc:** keep every status code between absl and gRPC ([#273](https://github.com/JonathanBerhe/gvdb/issues/273)) ([7cdd86e](https://github.com/JonathanBerhe/gvdb/commit/7cdd86e0aa9bd56aa02de5a7ee76b69716ed1027))
* **rust-sdk:** harden validation, TLS, importers, and deny unwrap ([#199](https://github.com/JonathanBerhe/gvdb/issues/199)) ([a09b39f](https://github.com/JonathanBerhe/gvdb/commit/a09b39fd3f2a81f9a83fc963d6d9793d0987b92b))
* **search:** apply the filter in hybrid search ([#187](https://github.com/JonathanBerhe/gvdb/issues/187)) ([563f1d6](https://github.com/JonathanBerhe/gvdb/commit/563f1d654483891534da69eb5eb7a40c40f089ff))
* **search:** keep the nearest results when merging filtered segments ([#196](https://github.com/JonathanBerhe/gvdb/issues/196)) ([5ab74ff](https://github.com/JonathanBerhe/gvdb/commit/5ab74ff2f09b9bbf67dc16a5001f44eef4b7df66))
* **search:** one radius meaning for range search ([#190](https://github.com/JonathanBerhe/gvdb/issues/190)) ([e1b9e88](https://github.com/JonathanBerhe/gvdb/commit/e1b9e88b8158facaa912b65774bfab203ec6aa74))
* **search:** refuse a query vector of another dimension in every search ([#245](https://github.com/JonathanBerhe/gvdb/issues/245)) ([1d7efff](https://github.com/JonathanBerhe/gvdb/commit/1d7efff42b48d9ad323fc9096903a853855ef656))
* **search:** return INVALID_ARGUMENT for a bad filter ([#186](https://github.com/JonathanBerhe/gvdb/issues/186)) ([512fb8e](https://github.com/JonathanBerhe/gvdb/commit/512fb8e8976eb74c2116087b1c72303f89b554f1))
* **search:** search every segment of the collection in range, hybrid and shard queries ([#239](https://github.com/JonathanBerhe/gvdb/issues/239)) ([6b37ba2](https://github.com/JonathanBerhe/gvdb/commit/6b37ba24cc18e148e2e8c5d57536b4c09d377de8))
* **search:** search further when a filter passes few candidates ([#197](https://github.com/JonathanBerhe/gvdb/issues/197)) ([878af5e](https://github.com/JonathanBerhe/gvdb/commit/878af5e4a84d43f5a5722e1fe6d5526b5495674f))
* **search:** skip expired vectors in hybrid search ([#188](https://github.com/JonathanBerhe/gvdb/issues/188)) ([d077f38](https://github.com/JonathanBerhe/gvdb/commit/d077f38f544b46f49b98949f6eeb4a20cb501822))
* **server:** refuse a TLS setting that cannot load its files ([#251](https://github.com/JonathanBerhe/gvdb/issues/251)) ([6b3031c](https://github.com/JonathanBerhe/gvdb/commit/6b3031cac8f048388cf6987675aaf8cadb6e315e))
* **server:** set only the shutdown flag in the signal handler ([#265](https://github.com/JonathanBerhe/gvdb/issues/265)) ([7695b1f](https://github.com/JonathanBerhe/gvdb/commit/7695b1fde34d5968307405dc942eccf8d535e7f2))
* **server:** stop every program when its config file does not load ([#247](https://github.com/JonathanBerhe/gvdb/issues/247)) ([c992b13](https://github.com/JonathanBerhe/gvdb/commit/c992b138e4efde5ff048714e0b8277b6ecf31711))
* **service:** accept vectors without metadata anywhere in an insert ([#270](https://github.com/JonathanBerhe/gvdb/issues/270)) ([a4547c5](https://github.com/JonathanBerhe/gvdb/commit/a4547c5e4357b385106c90eaeb60fa96eb60ef96))
* **service:** clear the query cache after every write ([#261](https://github.com/JonathanBerhe/gvdb/issues/261)) ([8f0378c](https://github.com/JonathanBerhe/gvdb/commit/8f0378c515336dd3a6457c22c3cf4cd957efa59e))
* **service:** fan reads out only on query nodes ([#259](https://github.com/JonathanBerhe/gvdb/issues/259)) ([3bac6ce](https://github.com/JonathanBerhe/gvdb/commit/3bac6cea49e20ef68fa36108920da758a5ee87c9))
* **service:** forget the cached metadata of a dropped collection ([#260](https://github.com/JonathanBerhe/gvdb/issues/260)) ([83ea760](https://github.com/JonathanBerhe/gvdb/commit/83ea7608977f88965164c457fee3f3f4032d10e1))
* **service:** return the error of a segment in HybridSearch ([#267](https://github.com/JonathanBerhe/gvdb/issues/267)) ([857b678](https://github.com/JonathanBerhe/gvdb/commit/857b678f202c1ccc6c1cf4a39b119efc029cd61d))
* **storage:** build the scalar indexes when a segment loads ([#263](https://github.com/JonathanBerhe/gvdb/issues/263)) ([3ce3832](https://github.com/JonathanBerhe/gvdb/commit/3ce3832307ee50609698bcbc73b2605c67696b31))
* **storage:** catch mid-read I/O errors in GcsObjectStore::PutObjectFromFile ([7ec4eba](https://github.com/JonathanBerhe/gvdb/commit/7ec4ebafd00280768c9b3c91d4431608a71acd68))
* **storage:** flush restored segments so restores survive restarts ([#140](https://github.com/JonathanBerhe/gvdb/issues/140)) ([9d75f51](https://github.com/JonathanBerhe/gvdb/commit/9d75f51a2226df5ca3efe8eab83c2c827b242fea))
* **storage:** guard the manifest URI of a backup job ([#274](https://github.com/JonathanBerhe/gvdb/issues/274)) ([afcda6a](https://github.com/JonathanBerhe/gvdb/commit/afcda6a0c117480b96309c4a253e5a181d12deee))
* **storage:** keep sparse vectors and TTL across segment flush and load ([#185](https://github.com/JonathanBerhe/gvdb/issues/185)) ([4eccbcc](https://github.com/JonathanBerhe/gvdb/commit/4eccbcc0d60c25ad59bcc9d8ebd92e6afece299c))
* **storage:** keep the scalar index current after UpdateMetadata ([#262](https://github.com/JonathanBerhe/gvdb/issues/262)) ([644ef67](https://github.com/JonathanBerhe/gvdb/commit/644ef674b8515a22b4f30f3d14554bc4b7284b9f))
* **storage:** per-store GCS credentials + warn on S3 type without endpoint ([db27730](https://github.com/JonathanBerhe/gvdb/commit/db2773007d34ec6bea9c2e80eb8eaa8861204d09))
* **storage:** rebuild missing indexes when installing restored segments ([#136](https://github.com/JonathanBerhe/gvdb/issues/136)) ([9fd77f0](https://github.com/JonathanBerhe/gvdb/commit/9fd77f0b0c0f01c0cab060ad2f696ded13c06403))
* **storage:** retry failed tiered-storage uploads with backoff ([#138](https://github.com/JonathanBerhe/gvdb/issues/138)) ([6aab718](https://github.com/JonathanBerhe/gvdb/commit/6aab7181c3a885363dbbc391afef4939155e55e8))
* **storage:** skip expired vectors in range search ([#193](https://github.com/JonathanBerhe/gvdb/issues/193)) ([224ab0f](https://github.com/JonathanBerhe/gvdb/commit/224ab0f9d4c4e965cc1eac9beed0d727e7a9c955))
* **storage:** split insert batches larger than the segment size cap ([#135](https://github.com/JonathanBerhe/gvdb/issues/135)) ([3b97af8](https://github.com/JonathanBerhe/gvdb/commit/3b97af8df6d6cbd70dff959a8bf32f6969205191))
* **storage:** wait for a running upload before a segment is dropped ([#250](https://github.com/JonathanBerhe/gvdb/issues/250)) ([1f5a6a3](https://github.com/JonathanBerhe/gvdb/commit/1f5a6a3bcdebd64413aa4c6e0b8874ced026eae4))
* **write:** write each StreamInsert message through the Insert path ([#241](https://github.com/JonathanBerhe/gvdb/issues/241)) ([0e3022a](https://github.com/JonathanBerhe/gvdb/commit/0e3022a7ca0798db42e21d5aed52dd5e1f8cc68c))

## [0.38.0](https://github.com/JonathanBerhe/gvdb/compare/v0.37.0...v0.38.0) (2026-07-05)


### Features

* **chart:** add opt-in Ingress and Gateway API GRPCRoute templates ([bdb81a0](https://github.com/JonathanBerhe/gvdb/commit/bdb81a0852906541773a852dc282634bcf890857))


### Bug Fixes

* **cluster:** close the create-to-insert window on fresh collections ([27e4525](https://github.com/JonathanBerhe/gvdb/commit/27e45258894eb975e5c3ea45283228e562d1310a))

## [0.37.0](https://github.com/JonathanBerhe/gvdb/compare/v0.36.0...v0.37.0) (2026-05-29)


### Features

* **chart:** complete Phase 1.10 pod-hardening primitives ([66ad2f8](https://github.com/JonathanBerhe/gvdb/commit/66ad2f8c4a513c10097e25cd056d390449069487))
* **chart:** complete Phase 1.10 pod-hardening primitives ([8219f65](https://github.com/JonathanBerhe/gvdb/commit/8219f6538e3677965c55cae95fda0bb4b60c4e1f))

## [0.36.0](https://github.com/JonathanBerhe/gvdb/compare/v0.35.0...v0.36.0) (2026-05-28)


### Features

* **chart:** add opt-in pre-upgrade health-check hook ([b33ba23](https://github.com/JonathanBerhe/gvdb/commit/b33ba23107e468230e20277d1962b8d00ae4150b))
* **chart:** add opt-in pre-upgrade health-check hook ([1324bab](https://github.com/JonathanBerhe/gvdb/commit/1324bab13f0271294e03de1f2eb122abdd171814))

## [0.35.0](https://github.com/JonathanBerhe/gvdb/compare/v0.34.2...v0.35.0) (2026-05-28)


### Features

* **chart:** add EKS values overlay with NLB, gp3, and IRSA defaults ([1401397](https://github.com/JonathanBerhe/gvdb/commit/1401397b2f04cd643a74983f9d90e37de35762bd))
* **chart:** add EKS values overlay with NLB, gp3, and IRSA defaults ([8b73e94](https://github.com/JonathanBerhe/gvdb/commit/8b73e94c636207d42b2cfa218e03efcbe23f3d24))

## [0.34.2](https://github.com/JonathanBerhe/gvdb/compare/v0.34.1...v0.34.2) (2026-05-26)


### Bug Fixes

* **operator-chart:** use full ghcr.io path for default image ([b56ab14](https://github.com/JonathanBerhe/gvdb/commit/b56ab14e84e4fb8d554e49e937d8746d909de062))
* **operator-chart:** use full ghcr.io path for default image ([9e0b962](https://github.com/JonathanBerhe/gvdb/commit/9e0b96231804675b3508b29ba9dfd683b074aa55))

## [0.34.1](https://github.com/JonathanBerhe/gvdb/compare/v0.34.0...v0.34.1) (2026-05-26)


### Bug Fixes

* **chart:** use full ghcr.io path for default image so public install works ([949ee6e](https://github.com/JonathanBerhe/gvdb/commit/949ee6eef0694bf3fd4c2bef4435f883ed8c09ad))
* **chart:** use full ghcr.io path for default image so public install works ([de7fe96](https://github.com/JonathanBerhe/gvdb/commit/de7fe96b1bbe0a2e4017343c201a6b013635753c))
* **readme:** replace removed --data-nodes flag in bare-metal proxy example ([8bcb1a9](https://github.com/JonathanBerhe/gvdb/commit/8bcb1a9c5f5bb00940ce710ff9d49a94ad601a5b))
* **readme:** replace removed --data-nodes flag in bare-metal proxy example ([12f1d54](https://github.com/JonathanBerhe/gvdb/commit/12f1d54b224b1f52dc2463845bd79539b3f2a829))

## [0.34.0](https://github.com/JonathanBerhe/gvdb/compare/v0.33.0...v0.34.0) (2026-05-18)


### Features

* **backup:** add backup/restore docs, e2e tests, and final wiring fixes ([59df25d](https://github.com/JonathanBerhe/gvdb/commit/59df25d2366bbc4679c468c228800555dbe371ba))
* **backup:** add backup/restore managers and manifest serialization ([869f80e](https://github.com/JonathanBerhe/gvdb/commit/869f80e73a99a7f6aba66e7b1e6970f255a251ab))
* **backup:** add backup/restore proto contract and Permission enum entries ([1fdfec0](https://github.com/JonathanBerhe/gvdb/commit/1fdfec00e4a736237c6d80fade9c577c0f73cc5e))
* **backup:** add GVDBBackup and GVDBRestore CRDs and reconcilers ([7489aa9](https://github.com/JonathanBerhe/gvdb/commit/7489aa9c73779ef2c010b791a51d9875754ef7fe))
* **backup:** construct backup managers in single-node, data-node, and coordinator binaries ([af5a96a](https://github.com/JonathanBerhe/gvdb/commit/af5a96a6da79d0c2abe63c6d6f88f63736e95505))
* **backup:** kind+operator e2e test for GVDBBackup and GVDBRestore CRs ([c141ce0](https://github.com/JonathanBerhe/gvdb/commit/c141ce01a98661590fcbf96dbdafb8153178c920))
* **backup:** orchestrate per-shard backup and restore from coordinator ([cecd237](https://github.com/JonathanBerhe/gvdb/commit/cecd2374bc95477802ccc80d6bad2b671c570169))
* **backup:** wire backup/restore RPCs in vectordb and internal services ([1263366](https://github.com/JonathanBerhe/gvdb/commit/126336658766118841deb1c52b04f1b5a8b8e34c))


### Bug Fixes

* **makefile:** generate-operator-pb cleans up after itself instead of leaving stale stubs ([da4a6de](https://github.com/JonathanBerhe/gvdb/commit/da4a6dec32ef0d88a371f110b4e08ebd6c6c3166))
* **operator:** retry transient gRPC errors in backup/restore reconcilers ([3343081](https://github.com/JonathanBerhe/gvdb/commit/33430811a0a845507617f7dff99ef8db85771008))
* **operator:** stop SSA rollout patches from clearing StatefulSet selector ([19d4dae](https://github.com/JonathanBerhe/gvdb/commit/19d4dae69ebc1d5d6cc905ae0845e26c9de63c56))
* **operator:** unblock kind+CR backup/restore e2e ([5288dd0](https://github.com/JonathanBerhe/gvdb/commit/5288dd0bd22061e3cc4c57a85697ae2818670fbd))
* **operator:** wire --config /etc/gvdb/config.yaml in coordinator+data-node startup ([86add1b](https://github.com/JonathanBerhe/gvdb/commit/86add1be5875dd6b26ab1af50ca6f0d933d95d35))

## [0.33.0](https://github.com/JonathanBerhe/gvdb/compare/v0.32.1...v0.33.0) (2026-05-15)


### Features

* **index:** CUDA acceleration via faiss-gpu + Modal dev-loop harness ([026486d](https://github.com/JonathanBerhe/gvdb/commit/026486df81f973e8f5cf88451d37168eaada9e70))
* **index:** CUDA acceleration via faiss-gpu + Modal dev-loop harness ([d81729f](https://github.com/JonathanBerhe/gvdb/commit/d81729f810bde7686cb85678bf76329f72e5d237))


### Bug Fixes

* **cuda:** apply review feedback (serialize GPU search, AddBatch coverage, secrets ignore) ([5d5f439](https://github.com/JonathanBerhe/gvdb/commit/5d5f439d2307c5a8f98756e8f1418c8a319f4861))
* **cuda:** unblock Modal A10G smoke test (link order, CUDA archs, Modal 1.x API) ([79ee0b8](https://github.com/JonathanBerhe/gvdb/commit/79ee0b89ef54678ca5f3ef286c67330ebe17c9a4))


### Performance

* **bench:** default cuda_bench to A10G and trim sweep to 10K-100K ([f825006](https://github.com/JonathanBerhe/gvdb/commit/f825006c7af6901e7f700ee3015fa90ade985d52))

## [0.32.1](https://github.com/JonathanBerhe/gvdb/compare/v0.32.0...v0.32.1) (2026-05-04)


### Bug Fixes

* **cluster:** allow same-term primary→not-primary in RecordNotPrimary ([bf37f04](https://github.com/JonathanBerhe/gvdb/commit/bf37f04c4d23b2d3b97c3cf79b71ab395f267761))
* **cluster:** allow same-term primary→not-primary; enable tests in CI ([600560f](https://github.com/JonathanBerhe/gvdb/commit/600560fb86d617c4ce25fbb5c36013fc6515be97))

## [0.32.0](https://github.com/JonathanBerhe/gvdb/compare/v0.31.0...v0.32.0) (2026-05-02)


### Features

* **cluster:** two-phase primary swap + write-side ABORTED retry ([7d12632](https://github.com/JonathanBerhe/gvdb/commit/7d126321ce7114f1d077b59ec0ca75a6db2c95f0))
* **network:** primary-term write enforcement + two-phase swap ([53c66dc](https://github.com/JonathanBerhe/gvdb/commit/53c66dcfeb466274a1fc3a4770e1ed40b9e2e495))
* **network:** write-path primary-term enforcement (0b.3 part 2 step 3) ([8d51d0c](https://github.com/JonathanBerhe/gvdb/commit/8d51d0cc62c453b984f38911a66bc23740bcefb5))

## [0.31.0](https://github.com/JonathanBerhe/gvdb/compare/v0.30.0...v0.31.0) (2026-04-29)


### Features

* **helm:** NetworkPolicy, Prometheus PodMonitor, zone-spread defaults, chart CI ([c82ef6b](https://github.com/JonathanBerhe/gvdb/commit/c82ef6b85758699d550cf8f42cdec852fccfbe61))

## [0.30.0](https://github.com/JonathanBerhe/gvdb/compare/v0.29.0...v0.30.0) (2026-04-29)


### Features

* **cluster:** primary-term foundation ([f7fb790](https://github.com/JonathanBerhe/gvdb/commit/f7fb790e742826d7220682d56272606ac2533a06))

## [0.29.0](https://github.com/JonathanBerhe/gvdb/compare/v0.28.0...v0.29.0) (2026-04-25)


### Features

* **network:** drain-era replica fallback for read paths (0b.2) ([bb6a1c8](https://github.com/JonathanBerhe/gvdb/commit/bb6a1c848f26a7ce69b9f955565533f6c6237fe5))
* **network:** drain-era replica fallback for read paths (0b.2) ([cb83e25](https://github.com/JonathanBerhe/gvdb/commit/cb83e25a4db292f486711060f7fb0d8a12424cfd))


### Bug Fixes

* **network:** PR-95 review fixes — drop range-search per-node fallback, add RouteQuery deadline, rename helper, doc tightening ([eee3d20](https://github.com/JonathanBerhe/gvdb/commit/eee3d20ef9e3bce55c5a8ce02820cd6ce9ffe732))

## [0.28.0](https://github.com/JonathanBerhe/gvdb/compare/v0.27.0...v0.28.0) (2026-04-25)


### Features

* **operator:** data-node scale reconciler with pre-drain safety (1.8.c) ([4e22980](https://github.com/JonathanBerhe/gvdb/commit/4e22980db6d0686fac2c7312df373c6367dbd776))
* **operator:** data-node scale reconciler with pre-drain safety (1.8.c) ([3becfab](https://github.com/JonathanBerhe/gvdb/commit/3becfab61fa145050468ac43a6426036f90c0a0d))


### Bug Fixes

* **operator:** PR-93 review fixes — event reason, SSA ownership, state-machine ordering ([0cafd39](https://github.com/JonathanBerhe/gvdb/commit/0cafd39100e2dd3ce11323976d2ac3067ccf0765))

## [0.27.0](https://github.com/JonathanBerhe/gvdb/compare/v0.26.1...v0.27.0) (2026-04-24)


### Features

* **operator:** coordinator scale reconciler — ghost peer cleanup + leadership transfer (1.8) ([2fd61f0](https://github.com/JonathanBerhe/gvdb/commit/2fd61f011483285a6a1a0b72da007470392028b1))
* **operator:** coordinator scale reconciler — ghost peer cleanup + leadership transfer (1.8) ([50d14f7](https://github.com/JonathanBerhe/gvdb/commit/50d14f7dd91404bed57f7d22bef7122ec4a36147))

## [0.26.1](https://github.com/JonathanBerhe/gvdb/compare/v0.26.0...v0.26.1) (2026-04-24)


### Bug Fixes

* **release-please:** inline x-release-please-version markers on operator Chart.yaml so release-please bumps it in sync with the root chart ([b55b111](https://github.com/JonathanBerhe/gvdb/commit/b55b1116caba60bbdcac2dfdd0a2ed94f6fa0c93))
* **release-please:** sync gvdb-operator Chart.yaml with root chart version ([a795d5b](https://github.com/JonathanBerhe/gvdb/commit/a795d5bfb840cd3bca1abe8e72fc9a31e2c3c1aa))

## [0.26.0](https://github.com/JonathanBerhe/gvdb/compare/v0.25.0...v0.26.0) (2026-04-23)


### Features

* **consensus:** coordinator Raft auto-join via JoinCluster / RemovePeer RPCs ([9227a64](https://github.com/JonathanBerhe/gvdb/commit/9227a642e29bce739ea06126e6c706830cf5eb4f))
* **consensus:** coordinator Raft auto-join via JoinCluster / RemovePeer RPCs ([c0913c5](https://github.com/JonathanBerhe/gvdb/commit/c0913c57971fcb731058c3e1f7f4498a2625ec85))


### Bug Fixes

* **consensus:** 1.7b review fixes — exponential backoff, consistency check, idempotent logging, 3-node integration test ([c537538](https://github.com/JonathanBerhe/gvdb/commit/c537538b080abe7497aa9e6ad67ee251059b682c))

## [0.25.0](https://github.com/JonathanBerhe/gvdb/compare/v0.24.0...v0.25.0) (2026-04-22)


### Features

* **network:** proxy query-node discovery via dns:/// headless service ([879bcd5](https://github.com/JonathanBerhe/gvdb/commit/879bcd52253cb07608ff9312589dd522699e46fc))
* **network:** proxy query-node discovery via dns:/// headless service ([09e9295](https://github.com/JonathanBerhe/gvdb/commit/09e9295263c672cab10c7b70c0f6eb869783ac18))


### Bug Fixes

* **deploy:** restore Helm + k8s proxy args after --data-nodes removal; lock-free client getters ([0d7e049](https://github.com/JonathanBerhe/gvdb/commit/0d7e049a6104beb2bb4256971ca16f7b7b4c8a0d))

## [0.24.0](https://github.com/JonathanBerhe/gvdb/compare/v0.23.0...v0.24.0) (2026-04-22)


### Features

* **operator:** query-node pod-by-pod rollout + proxy rollout condition ([bbb679f](https://github.com/JonathanBerhe/gvdb/commit/bbb679f7430df2c33e8c1147ca2ab3f5bb0cced5))
* **operator:** query-node pod-by-pod rollout + proxy rollout condition ([80c141f](https://github.com/JonathanBerhe/gvdb/commit/80c141f6ca773b52d131d03140b619b4cb13f51a))


### Bug Fixes

* **operator:** query-node + proxy rollout review fixes — stability ordering, partition log format, proxy tests ([49f6571](https://github.com/JonathanBerhe/gvdb/commit/49f6571a607cc2fcea9e8cd3a24ef88639f87cf7))

## [0.23.0](https://github.com/JonathanBerhe/gvdb/compare/v0.22.0...v0.23.0) (2026-04-22)


### Features

* **operator:** drain-aware data-node rolling upgrade via partition ([b3a0f11](https://github.com/JonathanBerhe/gvdb/commit/b3a0f11147a5f5f5627d8c06f2cc444b8333ddf1))
* **operator:** drain-aware data-node rolling upgrade via partition ([62d3075](https://github.com/JonathanBerhe/gvdb/commit/62d3075303b1b115a281a00961b01e22dd6e7158))


### Bug Fixes

* **operator:** data-node rollout review fixes — health ordering, primary-node safety, data-node filter ([7ec2fe7](https://github.com/JonathanBerhe/gvdb/commit/7ec2fe7d830229f7c1d5bf1c9cd0e4158028b777))

## [0.22.0](https://github.com/JonathanBerhe/gvdb/compare/v0.21.0...v0.22.0) (2026-04-21)


### Features

* **consensus+cluster:** expose leader info and last-rebalance timestamp ([39c3fd2](https://github.com/JonathanBerhe/gvdb/commit/39c3fd2a60e71b7305129912b7e33663c201320e))
* **operator:** populate status.coordinatorLeader and status.lastRebalance ([19256ac](https://github.com/JonathanBerhe/gvdb/commit/19256ac2819a8fa7c5ed16f386e58bb5e6e48aa8))
* **operator:** production-safe rollout + leader/rebalance status ([14a18d3](https://github.com/JonathanBerhe/gvdb/commit/14a18d3cef975f19ece2c7f1f2a5f430f3ae50b8))
* **operator:** Raft-quorum-aware coordinator rolling upgrade via partition ([efa3528](https://github.com/JonathanBerhe/gvdb/commit/efa3528454fd90442ab38adc24639cd5cbc53847))
* **proto:** GetLeaderInfo RPC + lastRebalance field on cluster health ([73fb9ca](https://github.com/JonathanBerhe/gvdb/commit/73fb9ca98aab5ac47bea551f62fa9a1a59d3b543))


### Bug Fixes

* **operator:** review fixups — durable lastRebalance, leader-guard, current_term, SSA partition, term-stability gate ([64ca350](https://github.com/JonathanBerhe/gvdb/commit/64ca35023ebb75ef346aca9bb6697d59d317d3d4))

## [0.21.0](https://github.com/JonathanBerhe/gvdb/compare/v0.20.1...v0.21.0) (2026-04-21)


### Features

* **operator:** Go-native renderer for coordinator/data-node/query-node/proxy + services + ConfigMap ([0c85714](https://github.com/JonathanBerhe/gvdb/commit/0c8571467ec522b86d367d6cea2591348303005e))
* **operator:** GVDBCluster CRD + reconciler for Tier 0b.6 (first slice) ([a0858eb](https://github.com/JonathanBerhe/gvdb/commit/a0858ebec3891a469daa2142350c4d8f42c780ad))
* **operator:** GVDBCluster reconciler + status from VectorDBService gRPC ([60281a4](https://github.com/JonathanBerhe/gvdb/commit/60281a49069be4d4e38d9b98dd0f7e2ae2142f98))
* **operator:** GVDBCluster v1alpha1 type and CRD manifest ([49bf324](https://github.com/JonathanBerhe/gvdb/commit/49bf324e3cb39d79c4d472bdcf9c34c1a4942ceb))
* **operator:** hardening renderers (PDB, ServiceAccount, PriorityClass, anti-affinity) ([28cd447](https://github.com/JonathanBerhe/gvdb/commit/28cd44726812ab42c65e75f5f94bb47cfb5e361f))


### Bug Fixes

* **operator:** SSA + PriorityClass cleanup + stable conditions + render consolidation ([3f4ad7d](https://github.com/JonathanBerhe/gvdb/commit/3f4ad7d3f596230b5f5aaeb83576c8c9adbc9f96))

## [0.20.1](https://github.com/JonathanBerhe/gvdb/compare/v0.20.0...v0.20.1) (2026-04-21)


### Bug Fixes

* **consensus:** enable distributed Raft leader election for HA coordinator ([bc49146](https://github.com/JonathanBerhe/gvdb/commit/bc49146b9ec7ccdd8a42c412edc0f04076dd5852))
* **consensus:** persist Raft log+state and route log_store reads through persistent mode ([c4776c4](https://github.com/JonathanBerhe/gvdb/commit/c4776c4e3e91b086d3b7adfd1739f1220543a5a4))
* **consensus:** start raft_server in ctor so election timer actually arms ([9f9492d](https://github.com/JonathanBerhe/gvdb/commit/9f9492d2ae9abb1ddf6c91a51bd0852448d5913f))

## [0.20.0](https://github.com/JonathanBerhe/gvdb/compare/v0.19.0...v0.20.0) (2026-04-20)


### Features

* **chart+consensus:** coordinator HA + production hardening primitives ([048b998](https://github.com/JonathanBerhe/gvdb/commit/048b99838b35130b88eca29ed58f604bb38fb38a))
* **consensus:** coordinator HA via ordinal-based Raft peer seeding ([7cbad11](https://github.com/JonathanBerhe/gvdb/commit/7cbad1164c921fd994263f086ec4a7d930cec076))
* **helm:** opt-in hardening primitives for production K8s ([948de5c](https://github.com/JonathanBerhe/gvdb/commit/948de5cff525a3c8a4705d832e34481ef0a92c70))


### Bug Fixes

* **chart+consensus:** enable HA bootstrap via parallel pods and tolerant election wait ([758c9ee](https://github.com/JonathanBerhe/gvdb/commit/758c9ee986a38f4103f6f3f777ce9de2e81841a3))
* **chart+consensus:** harden Raft peer seeding and chart primitives ([b2c8141](https://github.com/JonathanBerhe/gvdb/commit/b2c8141f64a2f53983d567127e5c70ecd2f604eb))

## [0.19.0](https://github.com/JonathanBerhe/gvdb/compare/v0.18.0...v0.19.0) (2026-04-19)


### Features

* **cluster:** auto-rebalance on new data node join ([e787770](https://github.com/JonathanBerhe/gvdb/commit/e78777086938220a5ab0e83691ee01b7f243617f))
* **cluster:** auto-rebalance on new data node join ([1ce2908](https://github.com/JonathanBerhe/gvdb/commit/1ce2908b4e149579d2e15e590eed369723ce1ce0))
* **cluster:** graceful shard drain on node SIGTERM ([7a03f9f](https://github.com/JonathanBerhe/gvdb/commit/7a03f9f3a6f9d1c3ffba424e974a4ae4540c9471))
* **cluster:** graceful shard drain on node SIGTERM ([67113b0](https://github.com/JonathanBerhe/gvdb/commit/67113b0aeb9d27e156bf31129c8a86c9292a82f8))


### Bug Fixes

* **cluster:** harden auto-rebalance lifecycle, metrics, and observability ([2bb70f7](https://github.com/JonathanBerhe/gvdb/commit/2bb70f7678bdf2d671fbf22e34f91eed68546c12))
* **cluster:** retry drain-wait on RPC error and filter stale draining nodes ([ba5399f](https://github.com/JonathanBerhe/gvdb/commit/ba5399fc8027d8838d83f894c2030f7044aad4bb))

## [0.18.0](https://github.com/JonathanBerhe/gvdb/compare/v0.17.0...v0.18.0) (2026-04-19)


### Features

* **cluster:** signal draining state via final heartbeat on SIGTERM ([6d11736](https://github.com/JonathanBerhe/gvdb/commit/6d11736adbf2417cc21efb4650955c502cca977f))
* **cluster:** signal draining state via final heartbeat on SIGTERM ([ba61e12](https://github.com/JonathanBerhe/gvdb/commit/ba61e12ddca537037c4e6beb86d8e1922303ab8f))


### Bug Fixes

* **cluster:** address review feedback on drain signaling ([19a4fff](https://github.com/JonathanBerhe/gvdb/commit/19a4fff77928d489931c9164cc4e502dae98812a))
* **connectors:** remove duplicate shadow artifact in publications ([3767508](https://github.com/JonathanBerhe/gvdb/commit/376750862528d55ffbf833a304bb8d9a6711e649))
* **connectors:** unblock Java publish + sync docs site ([e52ce9d](https://github.com/JonathanBerhe/gvdb/commit/e52ce9db8b4a8b7356e18d7aba33a3531e5c1cad))

## [0.17.0](https://github.com/JonathanBerhe/gvdb/compare/v0.16.0...v0.17.0) (2026-04-18)


### Features

* **connectors:** modernize Java connector APIs and tests ([3c757e5](https://github.com/JonathanBerhe/gvdb/commit/3c757e5be4174b14e8cd767ff9574d0a609654a5))
* **connectors:** modernize Java connector APIs and tests ([1c136e7](https://github.com/JonathanBerhe/gvdb/commit/1c136e7eca9885752aa613f0cacbb7bdae288e37))
* **docs:** add Zensical docs site auto-deployed to GitHub Pages ([49bc02b](https://github.com/JonathanBerhe/gvdb/commit/49bc02b74f50cbd7be6eb762bb8fc8a039eda808))
* **docs:** add Zensical docs site auto-deployed to GitHub Pages ([32afe99](https://github.com/JonathanBerhe/gvdb/commit/32afe993476aea961a097f68f2c512a568fa2171))
* **storage:** FilesystemObjectStore backend and shared IObjectStore contract tests ([796535c](https://github.com/JonathanBerhe/gvdb/commit/796535ca9230f0bab28e45960382daab30f677c8))
* **storage:** FilesystemObjectStore backend and shared IObjectStore contract tests ([2508097](https://github.com/JonathanBerhe/gvdb/commit/2508097af5b54e8bc832c414ec7955fccd5ccb49))
* **utils:** xxHash64 checksum utility for integrity verification ([175dd64](https://github.com/JonathanBerhe/gvdb/commit/175dd64f7367c65e51b314bc5ee71cd2870e3190))
* **utils:** xxHash64 checksum utility for integrity verification ([1d76161](https://github.com/JonathanBerhe/gvdb/commit/1d7616152bfc3787ac34143b3facb9fac150862e))


### Bug Fixes

* **docs:** align SDK/Helm/config docs with real API + harden deploy workflow ([ff6f899](https://github.com/JonathanBerhe/gvdb/commit/ff6f8996963662240ebbacff3c827f0471bd1b53))
* **docs:** install Zensical into uv venv for PEP 668 systems ([0425d7c](https://github.com/JonathanBerhe/gvdb/commit/0425d7ce058f6504d9977713336971f9096abeb7))
* **storage:** fsync temp file and parent dir for durable FilesystemObjectStore writes ([6552095](https://github.com/JonathanBerhe/gvdb/commit/65520955a89912b38a81e25c33966ba725ffada1))
* **storage:** use reserved .gvdb-tmp subdir for atomic-write temps ([4836f9c](https://github.com/JonathanBerhe/gvdb/commit/4836f9ce04bd59d3fb0e4dd2d94abf01369cdfd9))
* **storage:** validate absolute() error in FilesystemObjectStore::Create ([2300131](https://github.com/JonathanBerhe/gvdb/commit/230013181af3f8377536a0601aa66f095c22a26a))

## [0.16.0](https://github.com/JonathanBerhe/gvdb/compare/v0.15.0...v0.16.0) (2026-04-16)


### Features

* **core:** adaptive index parameters for AUTO resolution ([2465cf2](https://github.com/JonathanBerhe/gvdb/commit/2465cf26bb6b759e40cd37a10555b3307ac8836e))
* **core:** adaptive index parameters for AUTO resolution ([e02720f](https://github.com/JonathanBerhe/gvdb/commit/e02720f2025d0e232c23e35c70e0623c2031e1cd))


### Bug Fixes

* **index:** plumb adaptive ef_search and nprobe through factory ([911b244](https://github.com/JonathanBerhe/gvdb/commit/911b2446122a138c8fa18e64b1e168f0401bb2b0))

## [0.15.0](https://github.com/JonathanBerhe/gvdb/compare/v0.14.0...v0.15.0) (2026-04-16)


### Features

* **connectors:** Flink Sink V2 with checkpoint flush ([f4c7c33](https://github.com/JonathanBerhe/gvdb/commit/f4c7c3342402931b5f55071a07b9d935e9d70d60))
* **connectors:** Java client and Gradle scaffold for Spark/Flink connectors ([20ef425](https://github.com/JonathanBerhe/gvdb/commit/20ef425e4f312ba15e3307d3cdf4b7159a26746d))
* **connectors:** Spark and Flink connectors with Java client ([d0d173d](https://github.com/JonathanBerhe/gvdb/commit/d0d173d49a884cba7568e73a4aa48576de884722))
* **connectors:** Spark DataSource V2 read path ([705ec0c](https://github.com/JonathanBerhe/gvdb/commit/705ec0cb80127889b313963a9a2df5816e7c1730))
* **connectors:** Spark DataSource V2 write path ([0967130](https://github.com/JonathanBerhe/gvdb/commit/09671305d2073f5c80839cfb5121f2ef6dadfd6c))
* **connectors:** usage examples for Java client, Spark and Flink ([3f50bde](https://github.com/JonathanBerhe/gvdb/commit/3f50bdeac1620b5a89be2e32c39a45668e6ecb66))


### Bug Fixes

* **connectors:** proto codegen task ordering for clean CI builds ([97db997](https://github.com/JonathanBerhe/gvdb/commit/97db997a75490c365827c65653fb5c240a8ece3f))
* **connectors:** resource leaks, thread safety, and type handling bugs ([0cbf1a5](https://github.com/JonathanBerhe/gvdb/commit/0cbf1a560fe05f6c3d86f45963978434aea9369c))

## [0.14.0](https://github.com/JonathanBerhe/gvdb/compare/v0.13.0...v0.14.0) (2026-04-15)


### Features

* **storage:** server-side bulk import from S3 ([8c63e45](https://github.com/JonathanBerhe/gvdb/commit/8c63e45d5f4a46aa043ddb6b624d022d85f04ec9))
* **storage:** server-side bulk import from S3 (NumPy .npy) ([8260eaa](https://github.com/JonathanBerhe/gvdb/commit/8260eaa504c5fe4882572f5d6f782cfc70009131))


### Bug Fixes

* **ci:** remove build dependency from test target ([734c851](https://github.com/JonathanBerhe/gvdb/commit/734c851e75c4e969c3cfe8a9a747d115916a1940))
* **sdk:** format long line in client.py for ruff compliance ([80c9b2d](https://github.com/JonathanBerhe/gvdb/commit/80c9b2dd608485b7f513398773f2326e3bc249fe))
* **storage:** bulk import concurrency bugs, RBAC bypass, Metal GPU init ([4ea48e8](https://github.com/JonathanBerhe/gvdb/commit/4ea48e880fc2e749e7f35654254d01b284741fb9))

## [0.13.0](https://github.com/JonathanBerhe/gvdb/compare/v0.12.0...v0.13.0) (2026-04-13)


### Features

* **index:** Apple Metal GPU acceleration — 16-24x speedup on Apple Silicon ([94f1271](https://github.com/JonathanBerhe/gvdb/commit/94f1271a8777d11710bc9c9bab8ce687b4c286d6))
* **index:** Apple Metal GPU acceleration — 16-24x speedup on Apple Silicon ([1e01a44](https://github.com/JonathanBerhe/gvdb/commit/1e01a441016acc13b036a8418d8295e417e9de05))

## [0.12.0](https://github.com/JonathanBerhe/gvdb/compare/v0.11.0...v0.12.0) (2026-04-12)


### Features

* **network:** structured audit logging ([4db999f](https://github.com/JonathanBerhe/gvdb/commit/4db999f2f64562912edf32ad26767822da48e3a6))
* **network:** structured audit logging — JSON interceptor, per-RPC trail, opt-in config ([3ba6917](https://github.com/JonathanBerhe/gvdb/commit/3ba6917a882dd231f460ab4f3febe439a5f6c11b))

## [0.11.0](https://github.com/JonathanBerhe/gvdb/compare/v0.10.0...v0.11.0) (2026-04-12)


### Features

* **sdk:** bulk data import — Parquet, NumPy, DataFrame, CSV, h5ad ([7b75382](https://github.com/JonathanBerhe/gvdb/commit/7b75382e6528000c09a57e2ba2c393df9aa22714))
* **sdk:** bulk data import — Parquet, NumPy, DataFrame, CSV, h5ad ([de93d0d](https://github.com/JonathanBerhe/gvdb/commit/de93d0dcd2a6b3db7a5f1104def16661078b9991))


### Bug Fixes

* **sdk:** retry safety, RESOURCE_EXHAUSTED handling, NaN checks in bulk importers ([a1993c5](https://github.com/JonathanBerhe/gvdb/commit/a1993c5193dee089360e30c60e691a6b42da3f7c))

## [0.10.0](https://github.com/JonathanBerhe/gvdb/compare/v0.9.0...v0.10.0) (2026-04-12)


### Features

* **cluster:** implement dynamic shard rebalancing execution ([73dd296](https://github.com/JonathanBerhe/gvdb/commit/73dd296abc976dbca3763aa2ce21252b128d50c9))
* **cluster:** implement dynamic shard rebalancing execution ([a3d1832](https://github.com/JonathanBerhe/gvdb/commit/a3d18323c3a9a73d0a23694769bdb8c5c5ed1062))


### Bug Fixes

* **cluster:** RAII scope guard, primary-move RemoveReplica, snapshot-consistent rebalance plan ([cd37a76](https://github.com/JonathanBerhe/gvdb/commit/cd37a7671b00977373272fe3bb4f2251498e2811))

## [0.9.0](https://github.com/JonathanBerhe/gvdb/compare/v0.8.0...v0.9.0) (2026-04-11)


### Features

* **storage:** add S3/MinIO tiered storage with ISegmentStore interface ([181b7ac](https://github.com/JonathanBerhe/gvdb/commit/181b7ac696e4b10db12a25d92f937d6e8c64679d))
* **storage:** add S3/MinIO tiered storage with ISegmentStore interface ([80891b0](https://github.com/JonathanBerhe/gvdb/commit/80891b081865ff4d609aa99bedd84f69ecca2f24))


### Bug Fixes

* **storage,network:** fix S3 tiered storage bugs and add RangeSearch distributed fan-out ([0328024](https://github.com/JonathanBerhe/gvdb/commit/03280240a086c64b9b2a63a0f624821cb05aa2ae))

## [0.8.0](https://github.com/JonathanBerhe/gvdb/compare/v0.7.0...v0.8.0) (2026-04-10)


### Features

* **auth:** add RBAC with 4 roles and per-collection scoping ([3b0097e](https://github.com/JonathanBerhe/gvdb/commit/3b0097e6a8c959f306d88640f350405436a9b969))
* **auth:** add RBAC with 4 roles and per-collection scoping ([7c998bf](https://github.com/JonathanBerhe/gvdb/commit/7c998bf511dcc2e78e34bb3ba3ec59a418cfead5))
* **sdk:** add Python SDK test suite, lint, CI, and fix search filter bug ([c6c2f9f](https://github.com/JonathanBerhe/gvdb/commit/c6c2f9f0ace7344a4b9620c1a78a609c8f3bc4a6))


### Bug Fixes

* **auth:** close thread-local leak, fail-open bypass, and substring auth bypass ([a04fccc](https://github.com/JonathanBerhe/gvdb/commit/a04fccc774bd19cceba995d3e2f8e2513a9d95ef))
* **auth:** validate RBAC config — reject unknown roles, empty keys, missing collections ([884d18f](https://github.com/JonathanBerhe/gvdb/commit/884d18fe5c101e21d8637f2024f5693c474425a4))
* **network:** add missing Upsert, RangeSearch, ListVectors to proxy ([e58c4e9](https://github.com/JonathanBerhe/gvdb/commit/e58c4e93bd8fd44d941f053ca4e92174822f48a7))
* **sdk:** fix list_collections missing auth header and update_metadata field mismatch ([c4c5c06](https://github.com/JonathanBerhe/gvdb/commit/c4c5c06606dcea27cb738bd973cece641a3b15a3))

## [0.7.0](https://github.com/JonathanBerhe/gvdb/compare/v0.6.0...v0.7.0) (2026-04-08)


### Features

* **index:** add AUTO index type with per-segment selection ([771af33](https://github.com/JonathanBerhe/gvdb/commit/771af33785e65e59f9c53b6b64010fec0fa639f6))
* **index:** add AUTO index type with per-segment selection ([a56c22a](https://github.com/JonathanBerhe/gvdb/commit/a56c22ad3d7dd3aeb20038d429272ddde7266d7b))

## [0.6.0](https://github.com/JonathanBerhe/gvdb/compare/v0.5.0...v0.6.0) (2026-04-08)


### Features

* **storage:** add per-vector TTL with background sweep and expiry filtering ([970f110](https://github.com/JonathanBerhe/gvdb/commit/970f11013562f46ba9a8000eb5f6026996c2e160))
* **storage:** per-vector TTL with background sweep and expiry filtering ([15b18d7](https://github.com/JonathanBerhe/gvdb/commit/15b18d72a64eb3a557e8be2fd414285ee6b64733))


### Bug Fixes

* **storage:** resolve TTL race conditions, perf, and correctness issues ([e0670a8](https://github.com/JonathanBerhe/gvdb/commit/e0670a8e722da092d1bbb908c12d97149cca4ae6))

## [0.5.0](https://github.com/JonathanBerhe/gvdb/compare/v0.4.0...v0.5.0) (2026-04-07)


### Features

* **index:** add sparse vector support with three-way hybrid retrieval ([22df808](https://github.com/JonathanBerhe/gvdb/commit/22df80846cf59d2d8c92fd2d3537a8f08e0560b6))
* **index:** sparse vector support with three-way hybrid retrieval ([5377528](https://github.com/JonathanBerhe/gvdb/commit/5377528a2a7f636b7c3291e12d6f146dffed03a0))

## [0.4.0](https://github.com/JonathanBerhe/gvdb/compare/v0.3.1...v0.4.0) (2026-04-06)


### Features

* **cluster:** coordinator-driven read repair ([16aab64](https://github.com/JonathanBerhe/gvdb/commit/16aab647e978a8f6846aa794ed4dbb83ce5f1217))
* **cluster:** coordinator-driven read repair with background consistency checking ([6e106cb](https://github.com/JonathanBerhe/gvdb/commit/6e106cb511027b51565edd9c0dd9e94a754071b7))

## [0.3.1](https://github.com/JonathanBerhe/gvdb/compare/v0.3.0...v0.3.1) (2026-04-06)


### Bug Fixes

* **storage,network:** iterator safety, typed shard metadata, insert error propagation ([b241984](https://github.com/JonathanBerhe/gvdb/commit/b2419847ffdd0a9752990266d0cdcf1edbc9d63b))
* **storage:** segment rotation with capacity-aware GetWritableSegment and background build loop ([f53631f](https://github.com/JonathanBerhe/gvdb/commit/f53631f8ca5ceb7589835fec8b9b574c9e062df9))
* **storage:** segment rotation, distributed build loop, and metadata type preservation ([6a2af72](https://github.com/JonathanBerhe/gvdb/commit/6a2af7269984f527396722b5f11d7d2e10c5b33d))

## [0.3.0](https://github.com/JonathanBerhe/gvdb/compare/v0.2.0...v0.3.0) (2026-04-04)


### Features

* **index:** add IVF_TURBOQUANT — IVF partitioning with TurboQuant compression ([76d8d2e](https://github.com/JonathanBerhe/gvdb/commit/76d8d2e0da90ee1d51d9eda070c483d70154a86f))
* **index:** add IVF_TURBOQUANT — IVF partitioning with TurboQuant compression ([5998f4b](https://github.com/JonathanBerhe/gvdb/commit/5998f4b8d163d8df7cf96a26ab4ab8e1db4ff0f1))

## [0.2.0](https://github.com/JonathanBerhe/gvdb/compare/v0.1.8...v0.2.0) (2026-04-04)


### Features

* **cluster:** implement data node index building and segment compaction ([a6023ec](https://github.com/JonathanBerhe/gvdb/commit/a6023ecd363e59fc239cc70455b10fedf4345c03))
* **cluster:** implement data node index building and segment compaction ([045b73c](https://github.com/JonathanBerhe/gvdb/commit/045b73cabd00936e008871283dc92d7c0fd20f32))
* **python:** add upsert() and range_search() to Python SDK ([4c34722](https://github.com/JonathanBerhe/gvdb/commit/4c34722115a5886f560ea646d3823586469539e4))
* **storage,index:** add scalar metadata indexes, upsert, and range search ([2bfb975](https://github.com/JonathanBerhe/gvdb/commit/2bfb975434280f77aca90112c1c7fc463ce4629d))
* **storage,index:** add scalar metadata indexes, upsert, and range search ([dac227e](https://github.com/JonathanBerhe/gvdb/commit/dac227e9a067dbc061b14897ec4e3ce8adbb23a9))


### Bug Fixes

* **ci:** stop demoting feat commits to patch bumps in pre-major ([30a45ba](https://github.com/JonathanBerhe/gvdb/commit/30a45ba607030c55780d61a8c2a2495195c87a22))

## [0.1.8](https://github.com/JonathanBerhe/gvdb/compare/v0.1.7...v0.1.8) (2026-04-04)


### Features

* **index:** add TurboQuant data-oblivious vector quantization ([35eadf1](https://github.com/JonathanBerhe/gvdb/commit/35eadf1227b87d3aa91a5b822acf1b042f3ba699))
* **network:** add ListVectors RPC for web UI vector browsing ([a590e43](https://github.com/JonathanBerhe/gvdb/commit/a590e4374ee44b5a712c53a93534e1d83e7ff140))
* **ui:** add build-ui/run-ui Makefile targets and update README ([61d9085](https://github.com/JonathanBerhe/gvdb/commit/61d9085be7ab7af5f9fab134d1b1512e95c55fd1))
* **ui:** add collection detail page with vector browser and search playground ([b8c936a](https://github.com/JonathanBerhe/gvdb/commit/b8c936a042ee242920ee926d4800ecd447c49670))
* **ui:** add Docker image and Helm sidecar deployment for web UI ([06a5aa1](https://github.com/JonathanBerhe/gvdb/commit/06a5aa175cede9de59f9e9a350aa7a9f06e43b83))
* **ui:** add Go REST gateway with collection/search/hybrid endpoints ([9c91305](https://github.com/JonathanBerhe/gvdb/commit/9c91305102b45035d9b0e2232772eb0eb92511a3))
* **ui:** add metrics dashboard with Recharts charts and Prometheus proxy ([272f61d](https://github.com/JonathanBerhe/gvdb/commit/272f61dc6bafdfaa80074ae88a3e91f9c4491a4f))
* **ui:** add web management UI with React SPA and Go REST gateway ([5fee951](https://github.com/JonathanBerhe/gvdb/commit/5fee9510729778564eba105682476aea534ddc87))
* **ui:** add web management UI with React SPA and Go REST gateway ([ce692b5](https://github.com/JonathanBerhe/gvdb/commit/ce692b5fff934bec3316cefbc38f1fd358e8e245))
* **ui:** redesign with pitch black dark mode, minimal palette, and theme toggle ([daaf739](https://github.com/JonathanBerhe/gvdb/commit/daaf739362d50eebedfcb248b317799df228afb2))


### Bug Fixes

* **index:** add missing #include &lt;mutex&gt; for GCC compatibility in TurboQuant ([577fe1a](https://github.com/JonathanBerhe/gvdb/commit/577fe1a60d891fdf91dfd5b84083aa492bb2dfc8))
* **ui:** handle null labels in metrics, reduce binary size with strip flags ([06870a0](https://github.com/JonathanBerhe/gvdb/commit/06870a048211c87dbc6f056b6ed231f7cde02d29))

## [0.1.7](https://github.com/JonathanBerhe/gvdb/compare/v0.1.6...v0.1.7) (2026-04-03)


### Features

* **search:** add hybrid search with BM25 + vector RRF fusion ([6a3d5ef](https://github.com/JonathanBerhe/gvdb/commit/6a3d5efa66f002d888390fcf5e86949dfa0227fe))
* **search:** add hybrid search with BM25 + vector RRF fusion ([e575f59](https://github.com/JonathanBerhe/gvdb/commit/e575f59955bc65fbb22fc3710d7584baad695083))
* **search:** add hybrid search with BM25 + vector RRF fusion ([32685d7](https://github.com/JonathanBerhe/gvdb/commit/32685d7060fe17c19a2788a0557657a2b95505ec))
* **search:** add hybrid search with BM25 + vector RRF fusion ([32e4f2a](https://github.com/JonathanBerhe/gvdb/commit/32e4f2ac63f981876e66c003a83f47411de5f75b))

## [0.1.6](https://github.com/JonathanBerhe/gvdb/compare/v0.1.5...v0.1.6) (2026-04-03)


### Features

* **compute:** add LRU query result cache ([a664216](https://github.com/JonathanBerhe/gvdb/commit/a664216a981a6e5dc3310f3f037907a8850229d0))
* **compute:** add LRU query result cache with 377x speedup on cache hits ([77b28d6](https://github.com/JonathanBerhe/gvdb/commit/77b28d6c943569ce3557eccf07f24b97bec5e990))

## [0.1.5](https://github.com/JonathanBerhe/gvdb/compare/v0.1.4...v0.1.5) (2026-04-02)


### Features

* **monitoring:** instrument all operations and add RED method Grafana dashboard ([9a486f6](https://github.com/JonathanBerhe/gvdb/commit/9a486f6144c893120ba167e23ba0f11cfb64b12e))
* **monitoring:** instrument all operations and add RED method Grafana dashboard ([91b76ff](https://github.com/JonathanBerhe/gvdb/commit/91b76ffbbfdb784fb868c93cc14aa0684462ae27))

## [0.1.4](https://github.com/JonathanBerhe/gvdb/compare/v0.1.3...v0.1.4) (2026-04-02)


### Bug Fixes

* **ci:** lowercase OCI registry names for ghcr.io ([c8c4fdd](https://github.com/JonathanBerhe/gvdb/commit/c8c4fddd4ceb15fb26b51a2ae54940f347aa96dc))
* **ci:** lowercase OCI registry names for ghcr.io compatibility ([c9b07a5](https://github.com/JonathanBerhe/gvdb/commit/c9b07a50674a56d797a7f63087f5cc852dcc4f2d))
* **ci:** skip build-and-test on push for non-code changes ([2e08896](https://github.com/JonathanBerhe/gvdb/commit/2e0889621f39f36fc6712398f74711f25e920084))

## [0.1.3](https://github.com/JonathanBerhe/gvdb/compare/v0.1.2...v0.1.3) (2026-04-02)


### Features

* **network:** add streaming inserts via client-streaming gRPC ([f973440](https://github.com/JonathanBerhe/gvdb/commit/f9734405b59dca32860dcf3005270d112bda0d93))
* **network:** add streaming inserts via client-streaming gRPC ([7ad70d3](https://github.com/JonathanBerhe/gvdb/commit/7ad70d30faee3b198b5b4cef869abc1577db286f))

## [0.1.2](https://github.com/JonathanBerhe/gvdb/compare/v0.1.1...v0.1.2) (2026-04-02)


### Features

* **ci:** add PyPI publish workflow for Python SDK ([1c4e47e](https://github.com/JonathanBerhe/gvdb/commit/1c4e47e49a697698c49737f486ffe005acc2d187))
* **sdk:** add api_key authentication to Python client ([97f2755](https://github.com/JonathanBerhe/gvdb/commit/97f27556c71cddecb5c0f19078ff0aa309bb16a0))
* **sdk:** add Python client for GVDB ([ed22e32](https://github.com/JonathanBerhe/gvdb/commit/ed22e3222490603924d173af18a27d57c48aeb21))
* **sdk:** add Python client for GVDB ([79fda95](https://github.com/JonathanBerhe/gvdb/commit/79fda956c8ec6e02793f873350228ba58e9a8725))

## [0.1.1](https://github.com/JonathanBerhe/gvdb/compare/v0.1.0...v0.1.1) (2026-04-02)


### Features

* add metadata filtering with SQL-like query support ([e1c06ce](https://github.com/JonathanBerhe/gvdb/commit/e1c06ce834c51a21b5e586f495fa18f6cf04e80f))
* add production hardening (metrics, config, monitoring) ([73502cd](https://github.com/JonathanBerhe/gvdb/commit/73502cd89bf6505b30695a5d1925f6d3969a5347))
* **ci:** add semver release pipeline with release-please ([52711ba](https://github.com/JonathanBerhe/gvdb/commit/52711baf355f955dfb869918acadf5421a4db0c9))
* **cluster:** add NodeRegistry with heartbeat protocol and multi-node binaries ([9440004](https://github.com/JonathanBerhe/gvdb/commit/94400048394c79b5d2273fba18a55aa8904337da))
* complete single-node GVDB with high-dimensional vector support ([a46a624](https://github.com/JonathanBerhe/gvdb/commit/a46a6240feb229904846d41a79f62c6742cd52ef))
* **consensus, storage:** add state maschine support ([3a0b1e7](https://github.com/JonathanBerhe/gvdb/commit/3a0b1e76e1798349f1fdf440aa3171b384006b54))
* **deploy:** add Docker, Kubernetes, and cloud-native infrastructure ([2e24176](https://github.com/JonathanBerhe/gvdb/commit/2e2417664ec1577f8fcc30801ca4fcdb408b76a8))
* **deploy:** add Helm chart for GVDB deployment ([7bcdbc8](https://github.com/JonathanBerhe/gvdb/commit/7bcdbc853d0edec144b49a64f154a457d20a523d))
* **deploy:** add Helm chart OCI release pipeline ([2bfae74](https://github.com/JonathanBerhe/gvdb/commit/2bfae7422c9b34503dae0577214cfab3026ba2e1))
* distributed mode with multi-shard, persistence, TLS, and auth ([456246e](https://github.com/JonathanBerhe/gvdb/commit/456246eecc4c78b99c10156331b2ba6bed70a2de))
* **index:** IVF_SQ ([7336977](https://github.com/JonathanBerhe/gvdb/commit/733697714cb18a225e199699d94272bf1ee1fb20))
* **storage:** implement type-safe metadata serialization and segment replication ([d854ea1](https://github.com/JonathanBerhe/gvdb/commit/d854ea1767aecdbf97787435b802e495cbff11f1))


### Bug Fixes

* add missing #include &lt;cstring&gt; for Linux GCC compatibility ([7f9dea2](https://github.com/JonathanBerhe/gvdb/commit/7f9dea2fb050803ab4c561dadf8628a6e213494e))
* add missing #include &lt;mutex&gt; for Linux GCC compatibility ([bbd85d5](https://github.com/JonathanBerhe/gvdb/commit/bbd85d5b43e2c0e194b28ff6bc67bfcb6029ad8e))
* also suppress -Wstringop-overflow GCC 13 false positive in spdlog/fmt ([9ab90ca](https://github.com/JonathanBerhe/gvdb/commit/9ab90cac2e96cc23d0aabdca8c8078caeec463e3))
* suppress GCC 13 false positive -Warray-bounds in spdlog/fmt ([bc8ee82](https://github.com/JonathanBerhe/gvdb/commit/bc8ee820542f64b2053fef77f79fffd908bf944d))
* **utils:** wrap spdlog format strings with fmt::runtime() for GCC compatibility ([7559e26](https://github.com/JonathanBerhe/gvdb/commit/7559e26568188b85f202dec4a98581edd089a4bf))
