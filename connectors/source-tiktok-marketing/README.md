# source-tiktok-marketing

[TikTok Business API](https://business-api.tiktok.com/portal/docs) source built on
[synclet-go-sdk](https://github.com/synclet-io/synclet-go-sdk). Reads TikTok advertisers, their
campaigns, ad groups and ads, daily BASIC reports at ad, ad group, campaign and advertiser level and
at ad level by country, an hourly BASIC report at ad level, and daily AUDIENCE reports at ad level by
gender and age and by platform, the reports incrementally. Deleted campaigns, ad groups
and ads are read too unless `include_deleted` is `false`; the ad-level reports leave deleted ads out
unless `include_deleted_ads_in_reports` is `true` (Deleted objects).

```bash
task test CONNECTOR=source-tiktok-marketing     # no network, no credentials
task build CONNECTOR=source-tiktok-marketing
docker run --rm -v "$PWD:/data" ghcr.io/synclet-io/connectors/source-tiktok-marketing:dev check --config /data/config.json
```

Requests go to `https://business-api.tiktok.com/open_api/v1.3/`.

## Configuration

| Key | Required | Meaning |
|---|---|---|
| `access_token` | yes | Long-lived access token of a TikTok Business API app. Sent only in the `Access-Token` header, never in a URL |
| `advertiser_ids` | yes | Advertisers to read, as digits; each must be authorised for the token |
| `start_date` | yes | First day of the report streams, `YYYY-MM-DD` |
| `end_date` | no | Last day of the report streams; empty reads up to tomorrow (UTC) |
| `lookback_days` | no | Days, 0 to 30, before the saved day an incremental report read starts again (default 3) |
| `include_deleted` | no | Read deleted campaigns, ad groups and ads, and the ad group and campaign report rows of deleted objects (default `true`) |
| `include_deleted_ads_in_reports` | no | Read the rows of deleted ads in the ad-level reports with a second request per report window (default `false`) |

```json
{"access_token": "<token>", "advertiser_ids": ["<advertiser id>"], "start_date": "2026-01-01"}
```

The token is the long-lived one TikTok issues when an advertiser authorises your app. The advertiser ids are
configured by hand: listing the advertisers of a token (`oauth2/advertiser/get/`) needs the app id
and app secret as well, which this connector does not ask for.

`check` requests `advertiser/info/` for the configured advertisers, 100 per request. Codes 40102,
40104 and 40105 fail with `access token is invalid or expired (code <n>)`. Code 40001, or an
advertiser missing from the answer, fails with `advertiser <id> is not authorised for this access
token`; when the API refuses a batch with 40001, each advertiser is checked on its own to name it, and a
batch refused although each advertiser passes alone fails with `advertiser/info/ refused advertisers
<ids> together with code 40001: <message>`.

## Streams

Every stream is in the namespace `tiktok_marketing`. Advertisers are read one after another.

| Stream | Request | Sync modes | Primary key |
|---|---|---|---|
| `advertisers` | `advertiser/info/` | full refresh | `advertiser_id` |
| `campaigns` | `campaign/get/` | full refresh | `campaign_id` |
| `ad_groups` | `adgroup/get/` | full refresh | `adgroup_id` |
| `ads` | `ad/get/` | full refresh | `ad_id` |
| `ads_report_daily` | `report/integrated/get/`, `data_level=AUCTION_AD` | full refresh, incremental | `ad_id`, `stat_time_day` |
| `ads_report_by_country_daily` | same, `AUCTION_AD` by `country_code` | full refresh, incremental | `ad_id`, `country_code`, `stat_time_day` |
| `ads_report_hourly` | same, `AUCTION_AD` by `stat_time_hour` | full refresh, incremental | `ad_id`, `stat_time_hour` |
| `ads_audience_report_daily` | same, `report_type=AUDIENCE`, `AUCTION_AD` by `gender` and `age` | full refresh, incremental | `ad_id`, `gender`, `age`, `stat_time_day` |
| `ads_audience_report_by_platform_daily` | same, `AUDIENCE`, `AUCTION_AD` by `platform` | full refresh, incremental | `ad_id`, `platform`, `stat_time_day` |
| `ad_groups_report_daily` | same, `AUCTION_ADGROUP` | full refresh, incremental | `adgroup_id`, `stat_time_day` |
| `campaigns_report_daily` | same, `AUCTION_CAMPAIGN` | full refresh, incremental | `campaign_id`, `stat_time_day` |
| `advertisers_report_daily` | same, `AUCTION_ADVERTISER` | full refresh, incremental | `advertiser_id`, `stat_time_day` |

The entity streams ask for an explicit `fields` list and emit only those fields; their times
(`create_time`, `modify_time`) stay strings as the API sends them, and `utm_params` of `ads` is the
list of `{key, value}` the API sends. They read everything on each sync and have no cursor. The
`advertisers` stream emits `industry_id`; the API deprecates `industry`.

The report streams request `report_type=BASIC` (`AUDIENCE` for the audience streams) with the
dimensions `[<level id>, "stat_time_day"]` (`"stat_time_hour"` for `ads_report_hourly`) followed by
the stream's breakdown (`country_code`; `gender` and `age`; `platform`).

The ad group, campaign and advertiser reports ask for the metrics `spend`, `impressions`, `clicks`,
`ctr`, `cpc`, `cpm`, `reach`, `frequency`, `conversion`, `cost_per_conversion` and
`conversion_rate`. The ad-level reports ask for the metrics the Airbyte TikTok source asks for in its
streams of the same reports (`ads_reports_daily`, `ads_reports_by_country_daily`,
`ads_reports_hourly`, `ads_audience_reports_daily`, `ads_audience_reports_by_platform_daily`), listed
in `discover.go`, and for the attribute metrics `campaign_id`, `campaign_name`, `adgroup_id`,
`adgroup_name`, `ad_name`, `ad_text`, `placement_type`, `promotion_type`, `tt_app_id`, `tt_app_name`,
`mobile_app_id` and `dpa_target_audience_type`.

A record carries `advertiser_id`, the level id, the breakdown as the API sends it (`country_code`
`None` where TikTok did not determine the country), `stat_time_day` as `YYYY-MM-DD` or
`stat_time_hour`, the attributes as strings and the metrics as numbers; a metric the API sends as
`-` is null. A row without its time, with a time in another format or outside the requested range
fails the stream with the stream, advertiser, range and time.

## Deleted objects

A synchronous report leaves out deleted campaigns, ad groups and ads unless its status filter says
otherwise, and the get endpoints leave them out unless `secondary_status` does. With
`include_deleted` (the default) `ad_groups_report_daily` and `campaigns_report_daily` send `filtering`
with `adgroup_status` or `campaign_status` `IN ["STATUS_ALL"]`, and `campaigns`, `ad_groups` and `ads`
send `filtering` with `secondary_status` `CAMPAIGN_STATUS_ALL`, `ADGROUP_STATUS_ALL` or
`AD_STATUS_ALL`. With `false` neither is sent.

The ad-level reports (`ads_report_daily`, `ads_report_by_country_daily`, `ads_report_hourly` and the
two audience reports) send no status filter, and the API leaves out the ads deleted by the time a
window is read. A row of a deleted ad that a sync read before the ad was deleted stays in the
destination. `include_deleted` does not change these reports. With `include_deleted_ads_in_reports`
each of their windows is read twice with the same parameters: first without `filtering`, then, once
that request has succeeded, with `filtering` `ad_status` `IN ["STATUS_DELETE"]`, which returns only the
rows of deleted ads. Together they hold every ad's rows. An empty second response is no error; any
error of the second request, 40067 included, fails the stream, and the state of a window is saved
only after both requests. An ad deleted between the two requests can come in both with the same
primary key. `STATUS_ALL` is not used at the ad level: with a time dimension the API answers it with no
rows or leaves out ads that are not deleted, depending on the dates.

The spend of deleted ads is also in the ad group, campaign and advertiser reports. The advertiser
level has no status filter and includes every ad.

Lists are paged 1000 at a time by `page` and `page_size` until `page_info.total_page`.

## Report windows

A daily report stream reads each advertiser in ascending windows of 30 days. When the API refuses a
window with code 40067 (date range too long), the window is halved (30, 15, 7, 3, 1 days) and stays at
that size for the rest of that advertiser; 40067 on a one-day window fails the stream, and so does
40067 on a later page of a window, whose earlier rows are already emitted.

`ads_report_hourly` reads one day per request, the longest range the API allows with
`stat_time_hour`, so it sends one request per advertiser and day from `start_date` on; 40067 fails the
stream. A record's `stat_time_hour` is the start of the hour in the advertiser's time zone, as
`YYYY-MM-DDTHH:MM:SS` without a zone (`airbyte_type` `timestamp_without_timezone`), and its day must
be the requested day.

## Incremental sync

The report streams use the source-defined cursor `stat_time_day` (`stat_time_hour` for
`ads_report_hourly`) and keep one entry per advertiser, the last day read:

```json
{"advertisers": {"<advertiser id>": {"stat_time_day": "2026-10-17"}}}
```

A read of an advertiser requests from its saved day minus `lookback_days`, never before
`start_date` (or from `start_date` without a saved entry), up to `end_date` or tomorrow (UTC), and
saves the state after each window with that window's last day. A report day is a day of the
advertiser's time zone, which can be ahead of UTC, so tomorrow (UTC) covers the current day of every
advertiser. TikTok publishes most metrics within about 30 minutes and corrects them the next day;
`reach` and `frequency` arrive about 16 hours late. The default lookback of 3 days re-reads them.

## Errors and throttling

TikTok answers errors with HTTP 200 and a non-zero `code` in the body. The throttling codes 40016,
40100 and 40133 and HTTP 429 are retried up to 9 times, a minute apart: once an app reaches its
per-minute limit, the API asks it to stop calling the endpoint for 5 minutes. The transient codes
50000, 51002, 51004, 51041 and 60001, 5xx responses and transport errors are retried up to 5 times
after a delay that starts at 1 second and doubles, at most a minute. Requests are sent one at a time.
Every other code fails the stream at once with `tiktok <path>: code <code>: <message>`, as do retries
that run out.
