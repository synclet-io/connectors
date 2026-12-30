# source-facebook-marketing

[Facebook Marketing API](https://developers.facebook.com/docs/marketing-api) source built on
[synclet-go-sdk](https://github.com/synclet-io/synclet-go-sdk). Reads Meta ad accounts, their
campaigns, ad sets, ads and creatives, business extended credits, daily ad insights through the
asynchronous report API, the insights incrementally by `date_start`, and the activity log of each ad
account, incrementally by `event_time`.

```bash
task test CONNECTOR=source-facebook-marketing     # no network, no credentials
task build CONNECTOR=source-facebook-marketing
docker run --rm -v "$PWD:/data" ghcr.io/synclet-io/connectors/source-facebook-marketing:dev check --config /data/config.json
```

Requests go to Graph API `v26.0` (the `apiVersion` constant in `client.go`). Meta releases a version
every few months and retires each about two years later; bump the constant and re-run the tests.

## Configuration

| Key | Required | Meaning |
|---|---|---|
| `credentials` | yes | Access tokens, each with the ad accounts and businesses it reads; see below |
| `start_date` | yes | First day of the insights streams and `activities`, `YYYY-MM-DD` |
| `end_date` | no | Last day of the insights streams and `activities`; empty reads up to today |
| `lookback_days` | no | Days before the saved `date_start` an incremental read starts again (default 28) |
| `window_days` | no | Days of the `ad_insights_window` window, today included, at least 1 (default 8: 7 full days and today) |
| `graph_api_base_url` | no | Replaces `https://graph.facebook.com`, for example a proxy; `/v26.0/` is appended |
| `graph_api_headers` | no | Extra headers for every request, `[{"name": "...", "value": "..."}]` |

Each credential has:

| Key | Required | Meaning |
|---|---|---|
| `name` | no | Names the credential in errors, which otherwise say `credentials[<index>]`; unique within the source |
| `access_token` | yes | Long-lived user or system-user token with `ads_read`. Sent only as `Authorization: Bearer <token>`, never in a URL |
| `account_ids` | yes | Ad accounts the token reads, with or without the `act_` prefix |
| `business_ids` | no | Businesses whose extended credits `business_extended_credits` reads with the token |

```json
{
  "credentials": [
    {"name": "bm-1", "access_token": "<token 1>", "account_ids": ["act_1234567890"], "business_ids": ["9876543210"]},
    {"name": "bm-2", "access_token": "<token 2>", "account_ids": ["act_2345678901", "act_3456789012"]}
  ],
  "start_date": "2026-01-01"
}
```

Several credentials read ad accounts that no single token can reach, such as those of several
business managers, in one source. The spec gives `credentials` one empty credential as its default,
so the form of a new source opens with it. Versions before 0.2.1 also took `access_token`,
`account_ids` and `business_ids` at the top level; they are no longer read, and a configuration that
still sets only them fails with `credentials needs at least one credential` until they move into a
credential.

An ad account or business belongs to one credential only. `graph_api_base_url`,
`graph_api_headers` and the dates apply to every credential. Records carry `account_id`, and the
insights state keeps one entry per account whatever credential reads it, so moving an account to
another credential keeps its state.

`check` requests, for each credential, `me` (an invalid or expired token fails as such),
`me/permissions` (fails with `missing ads_read permission` unless `ads_read` is granted) and every
ad account (fails with `ad account act_<id> not accessible` for an unknown account or one the token
cannot read). It names every credential that fails.

A credential whose read fails, say with an expired token or after the throttling retries, is skipped
for the rest of the sync: a log line names it, and the other credentials are read and save their
state. The sync then fails with an error that names each skipped credential, such as
`1 of 2 credentials failed, the others were read: credentials "bm-1": ad_accounts: invalid or expired access token (...)`.
The failure is reported as a config error when one of the skipped credentials failed with one, and
as a system error otherwise.

`meta.json` lists only `graph.facebook.com` in `allowed_hosts`: the field takes literal host names
and has no way to name a host taken from the configuration, so a proxy in `graph_api_base_url` is not
in it. Synclet records the list but does not enforce it; a platform that does must allow the proxy
host itself.

## Streams

Every stream is in the namespace `facebook_marketing`. Credentials, and the accounts and businesses
of each, are read one after another.

| Stream | Request | Sync modes | Primary key |
|---|---|---|---|
| `ad_insights` | insights, level `ad`, `time_increment=1` | full refresh, incremental | `account_id`, `ad_id`, `date_start` |
| `ad_insights_age` | same, breakdown `age` | full refresh, incremental | + `age` |
| `ad_insights_age_gender` | same, breakdowns `age,gender` | full refresh, incremental | + `age`, `gender` |
| `ad_insights_country` | same, breakdown `country` | full refresh, incremental | + `country` |
| `ad_insights_platform` | same, breakdowns `publisher_platform,platform_position` | full refresh, incremental | + `publisher_platform`, `platform_position` |
| `ad_insights_hourly` | same, breakdown `hourly_stats_aggregated_by_advertiser_time_zone` | full refresh, incremental | + that field |
| `ad_insights_window` | insights, level `ad`, `time_increment=all_days`, the last `window_days` days | full refresh | `account_id`, `ad_id`, `date_start` |
| `account_spend_daily` | insights, level `account` | full refresh, incremental | `account_id`, `date_start` |
| `business_extended_credits` | `<business_id>/extendedcredits` | full refresh | `id` |
| `ad_accounts` | `act_<id>` | full refresh | `id` |
| `campaigns` | `act_<id>/campaigns` | full refresh | `id` |
| `adsets` | `act_<id>/adsets` | full refresh | `id` |
| `ads` | `act_<id>/ads` | full refresh | `id` |
| `ad_creatives` | `act_<id>/adcreatives` | full refresh | `id` |
| `activities` | `act_<id>/activities` | full refresh, incremental | `account_id`, `event_key` |

The ad-level insights streams carry ids and names of the campaign, ad set and ad, `spend`, `clicks`,
`unique_clicks`, `impressions`, `inline_link_clicks`, `unique_inline_link_clicks`, and the action
arrays `actions`, `cost_per_thruplay`, `unique_outbound_clicks` and the video watch actions; all
but `ad_insights_hourly` also carry `reach`, which Meta does not compute with hourly breakdowns (it
sends 0).

`account_spend_daily` has one row per account and day: `account_id`, `account_currency`, `date_start`,
`spend`, `impressions`, `clicks`, `inline_link_clicks`, `reach`, `frequency`, `cpc`, `cpm`, `ctr`, the
action arrays `outbound_clicks`, `actions` and `action_values`, and the video watch actions of the
ad-level streams. `reach` counts a person once a day for the whole account, so it is not the sum of the
`reach` of its ads.

The entity streams carry, besides ids, names, `created_time` and `updated_time`:

| Stream | Fields |
|---|---|
| `ad_accounts` | `currency`, `timezone_name`, `timezone_offset_hours_utc`, `account_status`, `disable_reason`, `business_id`, `business_name` (from `business{id,name}`), and the amounts `spend_cap`, `amount_spent`, `balance` |
| `campaigns` | `status`, `effective_status`, `objective`, `bid_strategy`, `start_time`, `stop_time`, and the amounts `daily_budget`, `lifetime_budget`, `budget_remaining`, `spend_cap` |
| `adsets` | `campaign_id`, `status`, `effective_status`, `bid_strategy`, `start_time`, `end_time`, and the amounts `daily_budget`, `lifetime_budget`, `budget_remaining` |
| `ads` | `campaign_id`, `adset_id`, `status`, `effective_status`, `creative_id` (from `creative{id}`), `ad_review_feedback` (object), `issues_info` (array) |
| `ad_creatives` | `title`, `body`, `object_type`, `thumbnail_url` |

`business_id` and `business_name` need the `business_management` permission, which the rest of the
source does not. When Meta refuses them to a token (code 100, `Requires business_management permission
to access the field`), the account is read again without them: both are null, and the read logs a
warning and goes on.

Meta sends these amounts in the smallest unit of the account currency, such as cents for USD; each
is emitted as Meta sends it and again as `<name>_amount`, a decimal number in the account currency
(CLP, COP, CRC, HUF, ISK, IDR, JPY, KRW, PYG, TWD and VND have no smaller unit). `campaigns` and
`adsets` read the account currency with `act_<id>?fields=currency`. A budget or spend cap that is not
set is null, not 0: Meta sends `0` for the budget of the other level (campaign or ad set) and for an
account without a spend cap, and `922337203685478` for a campaign whose spend cap was removed.
`budget_remaining`, `amount_spent` and `balance` keep 0.

Numbers the API sends as strings are emitted as JSON numbers, and Graph times
(`2026-10-01T08:30:00+0000`) as RFC 3339. `business_extended_credits` flattens each amount
(`balance`, `credit_available`, `online_max_balance`, `max_balance`, `allocated_amount`) into
`<name>_amount` (a number; `1,234.50`, `1.234,50`, `1234,50` and `1 234,50` are all read), `<name>_currency`,
`<name>_amount_in_hundredths` and `<name>_offsetted_amount`; `date_created` is the time of the read.
Lists are paged 500 at a time by `paging.cursors.after`. When Meta answers a page with code 1
`Please reduce the amount of data you're asking for, then retry your request`, the page is asked for
again with half as many objects, down to one, and the smaller size is kept for the rest of the list;
each halving is logged as a warning.

The entity streams read everything on each sync. `campaigns`, `adsets` and `ads` ask for every
`effective_status` but `DELETED`: without the filter Meta leaves out `ARCHIVED`, and these edges cannot
return deleted objects, so a deleted object keeps the last status read in an append-dedup table.

Meta still changes insights for about 28 days, and breakdowns older than 13 months lose `reach` and
`frequency`.

## Insights window

`ad_insights_window` has the fields of `ad_insights` and `date_stop`, one row per ad with impressions
in the window: `date_start` and `date_stop` are its first and last day. Every metric is for the whole
window. `reach` and the `unique_*` metrics are not a sum of days: they count a person once, while
adding up the days of `ad_insights` counts the same person on every day.

The window ends today (UTC), or at `end_date` when that is earlier, and starts `window_days` - 1 days
before its end, never before `start_date`. `lookback_days` does not apply. Every sync reads the window
again and saves no state; with the `overwrite` destination mode the table holds the current window only.

## Activities

`activities` reads the activity log of each ad account: changes of the account, its campaigns, ad
sets, ads, audiences and billing, with every event type and no filter. Each request asks for every
field of [AdActivity](https://developers.facebook.com/docs/marketing-api/reference/ad-activity/) in
`v26.0`: `actor_id`, `actor_name`, `application_id`, `application_name`, `date_time_in_timezone`,
`event_time`, `event_type`, `extra_data`, `object_id`, `object_name`, `object_type` and
`translated_event_type`. Records carry these fields, `account_id` (the account read, without `act_`)
and `event_key`; `event_time` is RFC 3339, `extra_data` the JSON string Meta sends, and `object_type`
may be empty. A change of the account status is the event type `ad_account_update_status`.

Meta writes `translated_event_type` and `date_time_in_timezone` in the language of the token's user;
the type of an event is `event_type`, which is the same in every language.

Meta sends no event id, and `account_id`, `event_time`, `event_type` and `object_id` are not unique:
two changes of one object in one second, such as two image edits, differ only in `extra_data`. The
primary key is therefore `account_id` and `event_key`, the SHA-256 (hex) of the canonical JSON (keys
in alphabetical order, no spaces, HTML characters not escaped) of `account_id`, `event_time` (as Meta
sends it), `event_type`, `object_id`, `object_type`, `actor_id`, `application_id` and `extra_data`,
each as Meta sends it and null when missing. The localized fields and the names are left out of the
key: they change with the token's language or a rename, while the event does not. Records with the
same key are one event; a read emits the first of them.

A read asks for a range with `since` and `until` in Unix seconds: Meta takes a date in `until` as
the start of that day, which would leave the day out. The range starts at `start_date` 00:00 UTC, or
for an incremental read of an account with a saved time, an hour before its latest saved
`event_time`, never before `start_date`; it ends at the time of the read, or at the end of `end_date`
(00:00 UTC of the next day) when that is earlier. The hour of overlap reads again the events in the
same second as the saved one; their repeats are dropped by the primary key in an append-dedup table.
`lookback_days` does not apply: an event does not change once it is logged. Events outside the range
are dropped.

## Insights reports

Each insights stream creates one asynchronous report job per account (`POST act_<id>/insights` with
`level`, `time_increment` (`all_days` for `ad_insights_window`, else `1`), `time_range`, `fields` and
`breakdowns`), polls it every 2 seconds until
`async_status` is `Job Completed` with `async_percent_completion` 100, then pages its rows; Meta may still
answer those pages with error 2637 (`The adreport job is not completed yet`) for a while, and such a
page is requested again like a transient error. A `Job Failed` or `Job Skipped` job, or one
still unfinished after 1800 polls, is created again up to 3 times; after that the stream fails with
an error that names the stream, the account and the range, such as
`ad_insights: account act_1234567890 2026-09-20..2026-10-18: report job ended with "Job Failed" 4 times`.
Rows outside the requested range are dropped.

## Incremental sync

The insights streams but `ad_insights_window` use the source-defined cursor `date_start` and keep one entry per account:

```json
{"accounts": {"1234567890": {"date_start": "2026-10-17"}}}
```

A read of an account requests from its saved `date_start` minus `lookback_days`, never before
`start_date` (or from `start_date` without a saved entry), up to `end_date` or today, and saves the
state of every account after each account. The saved `date_start` is the last day of the range read,
whether or not Meta returned rows for it, so an account without spend moves on with the others
instead of being read again from its last day with rows.

Each report logs a line with the stream, account, range, rows, time it took and the use of the rate
limits ([Throttling](#throttling)), such as
`ad_insights: account act_1234567890 2026-10-14..2026-10-18: 1240 rows in 18s; 7 requests, limits: account 40% -> 42%, tier standard_access`.

To re-sync a past range, set an account's `date_start` (plus the lookback) and `end_date` in the state
by hand: the next read stops at that `end_date`, and the state it saves no longer has one.

`activities` uses the source-defined cursor `event_time` and keeps the latest `event_time` read of
each account, saved after each account; an account without events read has no entry:

```json
{"accounts": {"1234567890": {"event_time": "2026-10-17T21:44:24Z"}}}
```

Each account logs a line with its range, events, time and use of the rate limits, such as
`activities: account act_1234567890 2026-10-17T20:44:24Z..2026-10-18T12:00:00Z: 12 events in 1s; 1 request, limits: account 42%`.

## Throttling

Meta reports rate limiting with Graph error codes 4, 17, 32, 613 and 80000-80014, sent with HTTP 400
and sometimes 200, not 429. Such a response is retried up to 5 times after the longest wait the
headers name: `estimated_time_to_regain_access` (minutes) in `X-Business-Use-Case-Usage` and
`reset_time_duration` (seconds) in `X-Ad-Account-Usage`, at most an hour. Without them, and for 5xx
responses, transient errors (codes 1, 2, 2637, but not the code 1 that asks for less data) and
transport errors, the delay starts at 5 seconds and doubles. HTTP 429 without one of those codes and every other error fail at once; error 190 is
reported as an invalid or expired access token.

The log lines of the insights streams, `activities` and the streams read from an edge of the account,
such as `adsets`, end with the number of requests the connector made for the account and stream, and
the percentages of the limits from the response headers, the first and the last when they differ:

| In the log | Header |
|---|---|
| `account` | `acc_id_util_pct` of `X-Ad-Account-Usage` |
| `insights account`, `insights app` | `acc_id_util_pct` and `app_id_util_pct` of `X-FB-Ads-Insights-Throttle` |
| `<type> hourly`, such as `ads_insights hourly` | the highest of `call_count`, `total_cputime` and `total_time` of that type in `X-Business-Use-Case-Usage` |
| `tier` | `ads_api_access_tier` |

A limit no header names is left out. The percentages count every caller Meta counts against the same
limit, not only this sync. Every throttled request is logged as a warning with its wait and the same
figures, and the error after the last retry has them too.

## Differences from the earlier private connector

This connector replaces an earlier private Airbyte connector; its stream names, keys, cursors and
fields are kept (`TestCatalogParity` pins them). It differs in:

- `lookback_days` (default 28) applies to every incremental insights stream; the earlier connector re-read 30 days
  on `account_spend_daily` only;
- `start_date` is required;
- numeric strings are emitted as numbers, and only schema fields are emitted (`date_stop` only in
  `ad_insights_window`);
- the token travels in the `Authorization` header;
- state is saved after each account;
- the streams `ad_accounts`, `campaigns`, `adsets`, `ads` and `ad_creatives` are added;
- the stream `ad_insights_window` is added;
- the ad-level insights streams but `ad_insights_hourly` add `reach`;
- `account_spend_daily` adds every metric but `spend`.
