# Changelog

## [1.0.3](https://github.com/metril/rtl-amr/compare/v1.0.2...v1.0.3) (2026-12-28)


### Bug Fixes

* make gas flow a 15 minute average that adds up to the total and stays available ([#16](https://github.com/metril/rtl-amr/issues/16)) ([ac069a7](https://github.com/metril/rtl-amr/commit/ac069a79405a86f8cb1ed44e11c2e308971245d1))

## [1.0.2](https://github.com/metril/rtl-amr/compare/v1.0.1...v1.0.2) (2026-12-23)


### Bug Fixes

* **release:** label release images with their version instead of edge ([4c04d0b](https://github.com/metril/rtl-amr/commit/4c04d0b8b3f6263c36ba8d9e34a9b673876510c7))

## [1.0.1](https://github.com/metril/rtl-amr/compare/v1.0.0...v1.0.1) (2026-12-23)


### Bug Fixes

* **config:** normalise meter units and reject ones Home Assistant does not accept ([93fb90f](https://github.com/metril/rtl-amr/commit/93fb90fd2c4d255e01b5ec8a6f32122e9aef2252))
* **mqtt:** publish flow in units Home Assistant accepts, mark sensors offline on stop, ignore stale totals after a reset ([69201dd](https://github.com/metril/rtl-amr/commit/69201ddc183f3f80ce2c338681765bc855cdc42e))
* **pipeline:** decay the rate on unchanged readings so it cannot stick after usage stops ([40e936a](https://github.com/metril/rtl-amr/commit/40e936a5d8ed65b82008b10d7e14c8ebdc6d30d4))

## 1.0.0 (2026-12-20)


### Features

* rtl-amr SCM decoder with rtl_tcp mux, MQTT discovery and VictoriaMetrics sinks ([02b4c67](https://github.com/metril/rtl-amr/commit/02b4c6740af9c266a6c0a8bdf9494e3ed0f231d4))


### Bug Fixes

* **mqtt:** use rtl_amr node_id in discovery topics so one EMQX ACL wildcard matches ([581fa6c](https://github.com/metril/rtl-amr/commit/581fa6ce6143cbf76030624fcfec42ee23942f5d))
* mux IQ alignment and gap signalling, mqtt seed gate and subscribe retry, supervisor stale restart ([67a6724](https://github.com/metril/rtl-amr/commit/67a6724a79a2d73b1c0b9505a91552b3faee3554))
* pipeline last-seen, silence, wrap and rebase handling; vm retry, trim and shutdown flush ([52c37fd](https://github.com/metril/rtl-amr/commit/52c37fd1010235679dba83e6fda52a0846e7e81e))
