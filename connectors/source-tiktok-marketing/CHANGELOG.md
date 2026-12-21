# Changelog

## [0.2.4](https://github.com/synclet-io/connectors/compare/source-tiktok-marketing-v0.2.3...source-tiktok-marketing-v0.2.4) (2026-12-21)


### Features

* **source-tiktok-marketing:** include_deleted_ads_in_reports reads deleted ads in ad-level reports ([#87](https://github.com/synclet-io/connectors/issues/87)) ([5beae06](https://github.com/synclet-io/connectors/commit/5beae06bb69f7e7e87fa40065b3a6c9d761ec624))

## [0.2.3](https://github.com/synclet-io/connectors/compare/source-tiktok-marketing-v0.2.2...source-tiktok-marketing-v0.2.3) (2026-12-21)


### Features

* **source-tiktok-marketing:** Airbyte metric sets, ad audience reports ([c4f2183](https://github.com/synclet-io/connectors/commit/c4f2183d648966929246dec758ec40a41657577e))
* **source-tiktok-marketing:** Airbyte metric sets, ad audience reports ([4602764](https://github.com/synclet-io/connectors/commit/46027642765e6d02e5d90284173df6016593647e))

## [0.2.2](https://github.com/synclet-io/connectors/compare/source-tiktok-marketing-v0.2.1...source-tiktok-marketing-v0.2.2) (2026-12-18)


### Bug Fixes

* **source-tiktok-marketing:** no ad_status filter on ad-level reports ([1a12a39](https://github.com/synclet-io/connectors/commit/1a12a39ead2d57d21f478cee847e33fcf310c9fd))
* **source-tiktok-marketing:** no ad_status filter on ad-level reports ([54abdc3](https://github.com/synclet-io/connectors/commit/54abdc3be4a5da11d798117e78843f8e701b98d0))

## [0.2.1](https://github.com/synclet-io/connectors/compare/source-tiktok-marketing-v0.2.0...source-tiktok-marketing-v0.2.1) (2026-12-18)


### Features

* **source-tiktok-marketing:** ads_report_hourly ([a9754b2](https://github.com/synclet-io/connectors/commit/a9754b29f575d1aa354259039914fcb6bbbe3722))
* **source-tiktok-marketing:** ads_report_hourly ([fe295e6](https://github.com/synclet-io/connectors/commit/fe295e64d0fdbe950f153921f59b7c0bb1fccd66))

## [0.2.0](https://github.com/synclet-io/connectors/compare/source-tiktok-marketing-v0.1.0...source-tiktok-marketing-v0.2.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* **source-tiktok-marketing:** include_deleted adds deleted objects to every stream by default, the environment setting is gone and advertisers emits industry_id instead of industry.

### Features

* **source-tiktok-marketing:** ad report by country, deleted objects, no sandbox ([ceb0f04](https://github.com/synclet-io/connectors/commit/ceb0f04aebd32f658227587ac59fadb4b67080ff))

## 0.1.0 (2026-10-19)


### Features

* **source-tiktok-marketing:** 40067 after the first page of a report window fails the stream ([5ef2167](https://github.com/synclet-io/connectors/commit/5ef216710e7fc2a48a052baf5b8b4476cb06179b))
* **source-tiktok-marketing:** advertisers, entities and daily BASIC reports source ([897faf3](https://github.com/synclet-io/connectors/commit/897faf34f386ecd8433263043ef44a6aab27b029))
* **source-tiktok-marketing:** fail on report rows outside the window, batch 40001 as config error ([d867cdc](https://github.com/synclet-io/connectors/commit/d867cdc2603f9d5e6c8cbe09890b00dc9c270616))


### Bug Fixes

* sources send sourceStats on every state through synclet-go-sdk v0.4.0 ([4eb0e12](https://github.com/synclet-io/connectors/commit/4eb0e12e66e7b8f3b529996a03f08497fa6500e8))

## Changelog
