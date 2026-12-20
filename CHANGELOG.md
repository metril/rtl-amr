# Changelog

## 1.0.0 (2026-12-20)


### Features

* rtl-amr SCM decoder with rtl_tcp mux, MQTT discovery and VictoriaMetrics sinks ([02b4c67](https://github.com/metril/rtl-amr/commit/02b4c6740af9c266a6c0a8bdf9494e3ed0f231d4))


### Bug Fixes

* **mqtt:** use rtl_amr node_id in discovery topics so one EMQX ACL wildcard matches ([581fa6c](https://github.com/metril/rtl-amr/commit/581fa6ce6143cbf76030624fcfec42ee23942f5d))
* mux IQ alignment and gap signalling, mqtt seed gate and subscribe retry, supervisor stale restart ([67a6724](https://github.com/metril/rtl-amr/commit/67a6724a79a2d73b1c0b9505a91552b3faee3554))
* pipeline last-seen, silence, wrap and rebase handling; vm retry, trim and shutdown flush ([52c37fd](https://github.com/metril/rtl-amr/commit/52c37fd1010235679dba83e6fda52a0846e7e81e))
