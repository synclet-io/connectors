package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
)

func onlyAdvertiserA(c *Config) { c.AdvertiserIDs = []string{testAdvertiserA} }

// windows returns the start_date..end_date of every report request of an
// advertiser, in order.
func windows(h *hits, adv string) []string {
	var out []string
	for _, r := range h.of(reportPath) {
		if r.query.Get("advertiser_id") == adv {
			out = append(out, r.query.Get("start_date")+".."+r.query.Get("end_date"))
		}
	}
	return out
}

func reportStateMsg(stream, state string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`[{"type":"STREAM","stream":{"stream_descriptor":{"name":%q,"namespace":%q},"stream_state":%s}}]`,
		stream, namespace, state))
}

func cursors(recs []map[string]any) []string {
	var ds []string
	for _, r := range recs {
		ds = append(ds, r[statTimeDay].(string))
	}
	slices.Sort(ds)
	return slices.Compact(ds)
}

func TestReportIncremental(t *testing.T) {
	lookback := func(n int) *int { return &n }
	tests := []struct {
		name         string
		cfg          Config
		saved        string
		since, until string
	}{
		{name: "no state reads from start_date", since: "2026-08-01", until: "2026-10-18"},
		{name: "default lookback of 3 days", saved: "2026-10-10", since: "2026-10-07", until: "2026-10-18"},
		{name: "lookback clamped to start_date", saved: "2026-08-02", since: "2026-08-01", until: "2026-10-18"},
		{name: "lookback 0", cfg: Config{LookbackDays: lookback(0)}, saved: "2026-10-10", since: "2026-10-10", until: "2026-10-18"},
		{name: "lookback 10", cfg: Config{LookbackDays: lookback(10)}, saved: "2026-10-10", since: "2026-09-30", until: "2026-10-18"},
		{name: "config end_date", cfg: Config{EndDate: "2026-10-05"}, since: "2026-08-01", until: "2026-10-05"},
		{name: "future end_date stops at the last day", cfg: Config{EndDate: "2026-12-01"}, since: "2026-08-01", until: "2026-10-18"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.cfg
			cfg.StartDate = testStartDate
			since, until, err := reportRange(cfg, advertiserState{StatTimeDay: tt.saved}, time.Date(2026, 10, 18, 0, 0, 0, 0, time.UTC))
			require.NoError(t, err)
			assert.Equal(t, tt.since, since.Format(dateLayout))
			assert.Equal(t, tt.until, until.Format(dateLayout))
		})
	}

	t.Run("first read walks 30-day windows from start_date to tomorrow (UTC) and saves after each", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-31..2026-09-29", "2026-09-30..2026-10-19"}, windows(h, testAdvertiserA))
		req := h.of(reportPath)[0].query
		assert.Equal(t, "BASIC", req.Get("report_type"))
		assert.Equal(t, "AUCTION_AD", req.Get("data_level"))
		assert.JSONEq(t, `["ad_id","stat_time_day"]`, req.Get("dimensions"))

		states := out.States()
		require.Len(t, states, 3, "one state per window")
		for i, day := range []string{"2026-08-30", "2026-09-29", "2026-10-19"} {
			assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"`+day+`"}}}`, string(states[i].Stream.StreamState))
		}

		recs := records(t, out, streamAdsReportDaily)
		assert.Equal(t, []string{"2026-08-01", "2026-08-15", "2026-08-30", "2026-08-31", "2026-09-15", "2026-09-29",
			"2026-09-30", "2026-10-07", "2026-10-10", "2026-10-16", "2026-10-17"}, cursors(recs))
		var row map[string]any
		for _, r := range recs {
			if r["ad_id"] == "1820000000000001" && r[statTimeDay] == "2026-08-30" {
				row = r
			}
		}
		assert.Equal(t, map[string]any{
			"advertiser_id": testAdvertiserA, "ad_id": "1820000000000001", "stat_time_day": "2026-08-30",
			"spend": 40.0, "impressions": 4000.0, "clicks": 80.0, "ctr": 2.0, "cpc": 0.5, "cpm": 10.0,
			"reach": 3200.0, "frequency": 1.25, "conversion": 0.0, "cost_per_conversion": nil, "conversion_rate": 0.0,
		}, row, "metrics become numbers, a dash becomes null and the record is kept")
	})

	t.Run("saved stat_time_day per advertiser minus the lookback", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		state := reportStateMsg(streamCampaignsReportDaily, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-10"},"1000000002":{"stat_time_day":"2026-08-02"}}}`)
		out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeIncremental, streamCampaignsReportDaily), state)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{"2026-10-07..2026-10-19"}, windows(h, testAdvertiserA))
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-31..2026-09-29", "2026-09-30..2026-10-19"}, windows(h, testAdvertiserB))

		var daysA []string
		for _, r := range records(t, out, streamCampaignsReportDaily) {
			if r["advertiser_id"] == testAdvertiserA {
				daysA = append(daysA, r[statTimeDay].(string))
			}
		}
		assert.Equal(t, []string{"2026-10-07", "2026-10-10", "2026-10-16", "2026-10-17"}, daysA)

		states := out.States()
		require.Len(t, states, 4)
		assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-19"},"1000000002":{"stat_time_day":"2026-08-02"}}}`,
			string(states[0].Stream.StreamState))
		assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-19"},"1000000002":{"stat_time_day":"2026-10-19"}}}`,
			string(states[3].Stream.StreamState))
	})

	t.Run("full refresh ignores state and saves none", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		state := reportStateMsg(streamAdvertisersReportDaily, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-10"}}}`)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeFullRefresh, streamAdvertisersReportDaily), state)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-31..2026-09-29", "2026-09-30..2026-10-19"}, windows(h, testAdvertiserA))
		assert.Empty(t, out.States())
		assert.Len(t, records(t, out, streamAdvertisersReportDaily), 11)
	})
}

func TestWindowHalving(t *testing.T) {
	dateRange := fixture{file: "errors/40067"}

	t.Run("40067 halves the window, which stays reduced for the advertiser", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {dateRange, {}}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeIncremental, streamAdGroupsReportDaily), nil)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{
			"2026-08-01..2026-08-30", "2026-08-01..2026-08-15", "2026-08-16..2026-08-30", "2026-08-31..2026-09-14",
			"2026-09-15..2026-09-29", "2026-09-30..2026-10-14", "2026-10-15..2026-10-19",
		}, windows(h, testAdvertiserA))
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-31..2026-09-29", "2026-09-30..2026-10-19"}, windows(h, testAdvertiserB),
			"another advertiser starts at 30 days")
		assert.Len(t, records(t, out, streamAdGroupsReportDaily), 22)
	})

	t.Run("halving goes 30, 15, 7, 3, 1 days", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {dateRange, dateRange, dateRange, dateRange, {}}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdGroupsReportDaily), nil)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-01..2026-08-15", "2026-08-01..2026-08-07", "2026-08-01..2026-08-03",
			"2026-08-01..2026-08-01", "2026-08-02..2026-08-02"}, windows(h, testAdvertiserA)[:6])
	})

	t.Run("40067 on a later page fails the stream without re-reading the window", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {{file: "report/invalid/page1_of_2"}, dateRange}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
		require.EqualError(t, out.Err, "ads_report_daily: advertiser 1000000001 2026-08-01..2026-08-30: "+
			"tiktok report/integrated/get/: code 40067: The date range of the report is too long. (page 2)")
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-01..2026-08-30"}, windows(h, testAdvertiserA))
		assert.Len(t, records(t, out, streamAdsReportDaily), 1, "the row of page 1 is emitted once")
		assert.Empty(t, out.States())
	})

	t.Run("40067 on a one-day window fails the stream", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {dateRange}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdGroupsReportDaily), nil)
		require.EqualError(t, out.Err, "ad_groups_report_daily: advertiser 1000000001 2026-08-01..2026-08-01: "+
			"tiktok report/integrated/get/: code 40067: The date range of the report is too long.")
		assert.Len(t, h.of(reportPath), 5)
		assert.Empty(t, out.States())
	})
}

func TestReportRowOutsideWindow(t *testing.T) {
	tests := []struct {
		name, file, err string
	}{
		{
			name: "day before the window", file: "report/invalid/outside_window",
			err: "ads_report_daily: advertiser 1000000001 2026-08-01..2026-08-30: report row of day 2026-07-31 is outside the requested window",
		},
		{
			name: "row without a day", file: "report/invalid/no_day",
			err: "ads_report_daily: advertiser 1000000001 2026-08-01..2026-08-30: report row has no stat_time_day",
		},
		{
			name: "day in another format", file: "report/invalid/day_malformed",
			err: `ads_report_daily: advertiser 1000000001 2026-08-01..2026-08-30: report row has stat_time_day "2026/08/01", not YYYY-MM-DD`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := fixtureServer(t, map[string][]fixture{reportPath: {{file: tt.file}}})
			src, _ := testSource(srv)
			out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
			require.EqualError(t, out.Err, tt.err)
			assert.Empty(t, records(t, out, streamAdsReportDaily))
			assert.Empty(t, out.States())
		})
	}
}

func TestReportDeletedFilter(t *testing.T) {
	statusFilter := func(f string) string {
		return `[{"field_name":"` + f + `","filter_type":"IN","filter_value":"[\"STATUS_ALL\"]"}]`
	}
	tests := []struct {
		stream, filtering string
	}{
		{stream: streamAdsReportDaily},
		{stream: streamAdsReportByCountry},
		{stream: streamAdsReportHourly},
		{stream: streamAdsAudienceReport},
		{stream: streamAdsAudienceReportByPlatform},
		{stream: streamAdGroupsReportDaily, filtering: statusFilter("adgroup_status")},
		{stream: streamCampaignsReportDaily, filtering: statusFilter("campaign_status")},
		{stream: streamAdvertisersReportDaily},
	}
	for _, tt := range tests {
		t.Run(tt.stream+" by default", func(t *testing.T) {
			srv, h := fixtureServer(t, nil)
			src, _ := testSource(srv)
			out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, tt.stream), nil)
			require.NoError(t, out.Err)
			reqs := h.of(reportPath)
			require.NotEmpty(t, reqs)
			for _, r := range reqs {
				if tt.filtering == "" {
					assert.NotContains(t, r.query, "filtering", "the ad and advertiser levels have no status filter")
					continue
				}
				assert.JSONEq(t, tt.filtering, r.query.Get("filtering"))
			}
		})
		t.Run(tt.stream+" without include_deleted", func(t *testing.T) {
			srv, h := fixtureServer(t, nil)
			src, _ := testSource(srv)
			off := false
			cfg := testConfig(t, func(c *Config) { onlyAdvertiserA(c); c.IncludeDeleted = &off })
			out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeIncremental, tt.stream), nil)
			require.NoError(t, out.Err)
			for _, r := range h.of(reportPath) {
				assert.NotContains(t, r.query, "filtering")
			}
		})
	}
}

func TestReportByCountry(t *testing.T) {
	srv, h := fixtureServer(t, nil)
	src, _ := testSource(srv)
	out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportByCountry), nil)
	require.NoError(t, out.Err)

	req := h.of(reportPath)[0].query
	assert.Equal(t, "AUCTION_AD", req.Get("data_level"))
	assert.JSONEq(t, `["ad_id","stat_time_day","country_code"]`, req.Get("dimensions"))
	var metrics []string
	require.NoError(t, json.Unmarshal([]byte(req.Get("metrics")), &metrics))
	assert.Equal(t, slices.Concat(adCountryMetrics, adAttributes), metrics)

	recs := records(t, out, streamAdsReportByCountry)
	require.Len(t, recs, 6)
	var countries []string
	for _, r := range recs {
		countries = append(countries, r["country_code"].(string))
	}
	assert.Equal(t, []string{"US", "DE", "US", "US", "None", "US"}, countries, "an undetermined country stays as the API sends it")
	assert.Equal(t, map[string]any{
		"advertiser_id": testAdvertiserA, "ad_id": "1820000000000001", "country_code": "DE", "stat_time_day": "2026-08-01",
		"campaign_id": "1800000000000001", "campaign_name": "Example Campaign A",
		"adgroup_id": "1810000000000001", "adgroup_name": "Example Ad Group A", "ad_name": "Example Ad A1",
		"spend": 8.0, "impressions": 800.0, "clicks": 16.0, "ctr": 2.0, "cpc": 0.5, "cpm": 10.0,
		"reach": 640.0, "frequency": 1.25, "conversion": 0.0, "cost_per_conversion": nil, "conversion_rate": 0.0,
	}, recs[1])
	assert.Equal(t, "2026-10-19", recs[5][statTimeDay], "the day after today (UTC) is read")
	states := out.States()
	require.NotEmpty(t, states)
	assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-19"}}}`, string(states[len(states)-1].Stream.StreamState))
}

func TestReportHourly(t *testing.T) {
	t.Run("one day per request from the saved day minus the lookback, saving each day", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		state := reportStateMsg(streamAdsReportHourly, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-17"}}}`)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportHourly), state)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{
			"2026-10-14..2026-10-14", "2026-10-15..2026-10-15", "2026-10-16..2026-10-16",
			"2026-10-17..2026-10-17", "2026-10-18..2026-10-18", "2026-10-19..2026-10-19",
		}, windows(h, testAdvertiserA))
		req := h.of(reportPath)[0].query
		assert.Equal(t, "AUCTION_AD", req.Get("data_level"))
		assert.JSONEq(t, `["ad_id","stat_time_hour"]`, req.Get("dimensions"))

		recs := records(t, out, streamAdsReportHourly)
		var hours []string
		for _, r := range recs {
			hours = append(hours, r[statTimeHour].(string))
		}
		assert.Equal(t, []string{"2026-10-17T09:00:00", "2026-10-17T10:00:00", "2026-10-18T00:00:00", "2026-10-18T23:00:00",
			"2026-10-19T01:00:00"}, hours, "a time without a zone, the hours of tomorrow (UTC) included")
		assert.Equal(t, map[string]any{
			"advertiser_id": testAdvertiserA, "ad_id": "1820000000000001", "stat_time_hour": "2026-10-18T23:00:00",
			"spend": 5.0, "impressions": 500.0, "clicks": 10.0, "ctr": 2.0, "cpc": 0.5, "cpm": 10.0,
			"reach": 400.0, "frequency": 1.25, "conversion": 1.0, "cost_per_conversion": 5.0, "conversion_rate": 10.0,
		}, recs[3])

		states := out.States()
		require.Len(t, states, 6, "one state per day")
		assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-14"}}}`, string(states[0].Stream.StreamState))
		assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"2026-10-19"}}}`, string(states[5].Stream.StreamState))
	})

	t.Run("40067 fails the stream without splitting the day", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {{file: "errors/40067"}}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportHourly), nil)
		require.EqualError(t, out.Err, "ads_report_hourly: advertiser 1000000001 2026-08-01..2026-08-01: "+
			"tiktok report/integrated/get/: code 40067: The date range of the report is too long.")
		assert.Len(t, h.of(reportPath), 1)
	})

	tests := []struct {
		name, file, err string
	}{
		{
			name: "hour of another day", file: "report/invalid/hour_outside_window",
			err: "ads_report_hourly: advertiser 1000000001 2026-08-01..2026-08-01: report row of hour 2026-07-31T10:00:00 is outside the requested window",
		},
		{
			name: "hour without a time", file: "report/invalid/hour_without_time",
			err: `ads_report_hourly: advertiser 1000000001 2026-08-01..2026-08-01: report row has stat_time_hour "2026-08-01", not YYYY-MM-DD HH:MM:SS`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := fixtureServer(t, map[string][]fixture{reportPath: {{file: tt.file}}})
			src, _ := testSource(srv)
			out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, streamAdsReportHourly), nil)
			require.EqualError(t, out.Err, tt.err)
			assert.Empty(t, records(t, out, streamAdsReportHourly))
			assert.Empty(t, out.States())
		})
	}
}

func TestReportAudience(t *testing.T) {
	tests := []struct {
		stream, dimensions string
		breakdowns         []string
		want               [][]string
	}{
		{
			stream: streamAdsAudienceReport, dimensions: `["ad_id","stat_time_day","gender","age"]`, breakdowns: []string{"gender", "age"},
			want: [][]string{{"MALE", "AGE_25_34"}, {"FEMALE", "AGE_25_34"}, {"NONE", "NONE"}},
		},
		{
			stream: streamAdsAudienceReportByPlatform, dimensions: `["ad_id","stat_time_day","platform"]`, breakdowns: []string{"platform"},
			want: [][]string{{"ANDROID"}, {"IPHONE"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.stream, func(t *testing.T) {
			srv, h := fixtureServer(t, nil)
			src, _ := testSource(srv)
			out := runRead(t, src, testConfig(t, onlyAdvertiserA), configured(t, src, synclet.SyncModeIncremental, tt.stream), nil)
			require.NoError(t, out.Err)

			req := h.of(reportPath)[0].query
			assert.Equal(t, "AUDIENCE", req.Get("report_type"))
			assert.Equal(t, "AUCTION_AD", req.Get("data_level"))
			assert.JSONEq(t, tt.dimensions, req.Get("dimensions"))
			var metrics []string
			require.NoError(t, json.Unmarshal([]byte(req.Get("metrics")), &metrics))
			assert.Equal(t, slices.Concat(adAudienceMetrics, adAttributes), metrics)
			assert.NotContains(t, req, "filtering")

			recs := records(t, out, tt.stream)
			var got [][]string
			for _, r := range recs {
				var key []string
				for _, b := range tt.breakdowns {
					key = append(key, r[b].(string))
				}
				got = append(got, key)
			}
			assert.Equal(t, tt.want, got)
			first := recs[0]
			assert.Equal(t, "2026-08-01", first["stat_time_day"])
			assert.Equal(t, "Example text A1", first["ad_text"], "attributes stay strings")
			assert.Equal(t, "-", first["tt_app_name"], "an attribute keeps a dash")
			assert.Equal(t, 0.5, first["cpc"], "a metric is a number")
			assert.Contains(t, first, "video_play_actions")
			assert.Contains(t, recs[1], "cost_per_conversion")
			assert.Nil(t, recs[1]["cost_per_conversion"], "a dash metric is null")
		})
	}
}

// deletedAdID is the ad of the _deleted report fixtures.
const deletedAdID = "1820000000000009"

// adLevelReports are the report streams that read deleted ads with
// include_deleted_ads_in_reports.
var adLevelReports = []string{
	streamAdsReportDaily, streamAdsReportByCountry, streamAdsReportHourly, streamAdsAudienceReport, streamAdsAudienceReportByPlatform,
}

// deletedAdsConfig reads advertiser A from 2026-08-01 to end, with
// include_deleted_ads_in_reports set to on.
func deletedAdsConfig(t *testing.T, end string, on bool) json.RawMessage {
	return testConfig(t, func(c *Config) {
		onlyAdvertiserA(c)
		c.EndDate = end
		c.IncludeDeletedAdsInReports = on
	})
}

// withoutFiltering returns q without its filtering parameter.
func withoutFiltering(q map[string][]string) map[string][]string {
	out := map[string][]string{}
	for k, v := range q {
		if k != "filtering" {
			out[k] = v
		}
	}
	return out
}

func TestReportDeletedAds(t *testing.T) {
	dateRange := fixture{file: "errors/40067"}

	for _, stream := range adLevelReports {
		t.Run(stream+" reads each window again with the deleted ads filter", func(t *testing.T) {
			srv, h := fixtureServer(t, nil)
			src, _ := testSource(srv)
			out := runRead(t, src, deletedAdsConfig(t, "2026-08-02", true), configured(t, src, synclet.SyncModeIncremental, stream), nil)
			require.NoError(t, out.Err)

			reqs := h.of(reportPath)
			wantWindows := []string{"2026-08-01..2026-08-02", "2026-08-01..2026-08-02"}
			if stream == streamAdsReportHourly {
				wantWindows = []string{"2026-08-01..2026-08-01", "2026-08-01..2026-08-01", "2026-08-02..2026-08-02", "2026-08-02..2026-08-02"}
			}
			assert.Equal(t, wantWindows, windows(h, testAdvertiserA))
			for i := 0; i+1 < len(reqs); i += 2 {
				first, second := reqs[i].query, reqs[i+1].query
				assert.NotContains(t, first, "filtering")
				assert.Equal(t, deletedAdsFiltering, second.Get("filtering"))
				assert.Equal(t, withoutFiltering(first), withoutFiltering(second), "the same request but its filtering")
			}

			var deleted int
			lastDeleted := -1
			for i, m := range out.Messages {
				if m.Type != synclet.MessageTypeRecord {
					continue
				}
				var rec map[string]any
				require.NoError(t, json.Unmarshal(m.Record.Data, &rec))
				if rec["ad_id"] == deletedAdID {
					deleted++
					lastDeleted = i
				}
			}
			assert.Equal(t, 1, deleted, "the row of the deleted ad is emitted")

			states := out.States()
			require.Len(t, states, len(wantWindows)/2, "one state per window")
			assert.JSONEq(t, `{"advertisers":{"1000000001":{"stat_time_day":"2026-08-02"}}}`, string(states[len(states)-1].Stream.StreamState))
			firstState := slices.IndexFunc(out.Messages, func(m synclet.Message) bool { return m.Type == synclet.MessageTypeState })
			assert.Less(t, lastDeleted, firstState, "the window is saved after its second request")
		})

		for name, on := range map[string]*bool{"without the field": nil, "with false": new(bool)} {
			t.Run(stream+" "+name+" sends one request per window", func(t *testing.T) {
				srv, h := fixtureServer(t, nil)
				src, _ := testSource(srv)
				cfg := deletedAdsConfig(t, "2026-08-02", on != nil && *on)
				if on == nil {
					var m map[string]any
					require.NoError(t, json.Unmarshal(cfg, &m))
					require.NotContains(t, m, "include_deleted_ads_in_reports")
				}
				out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeIncremental, stream), nil)
				require.NoError(t, out.Err)
				want := []string{"2026-08-01..2026-08-02"}
				if stream == streamAdsReportHourly {
					want = []string{"2026-08-01..2026-08-01", "2026-08-02..2026-08-02"}
				}
				assert.Equal(t, want, windows(h, testAdvertiserA))
				for _, r := range h.of(reportPath) {
					assert.NotContains(t, r.query, "filtering")
				}
				for _, r := range records(t, out, stream) {
					assert.NotEqual(t, deletedAdID, r["ad_id"])
				}
			})
		}
	}

	t.Run("an empty second response keeps the rows of the first and saves the window", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		cfg := testConfig(t, func(c *Config) {
			c.AdvertiserIDs = []string{testAdvertiserB}
			c.EndDate = "2026-08-30"
			c.IncludeDeletedAdsInReports = true
		})
		out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
		require.NoError(t, out.Err)
		assert.Len(t, h.of(reportPath), 2)
		assert.NotEmpty(t, records(t, out, streamAdsReportDaily))
		states := out.States()
		require.Len(t, states, 1)
		assert.JSONEq(t, `{"advertisers":{"1000000002":{"stat_time_day":"2026-08-30"}}}`, string(states[0].Stream.StreamState))
	})

	t.Run("an error of the second request fails the stream without saving the window", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {{}, {file: "errors/40002"}}})
		src, _ := testSource(srv)
		out := runRead(t, src, deletedAdsConfig(t, "2026-08-30", true), configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
		require.EqualError(t, out.Err, "ads_report_daily: advertiser 1000000001 2026-08-01..2026-08-30: deleted ads: "+
			"tiktok report/integrated/get/: code 40002: Invalid parameter: data_level is not supported.")
		assert.Len(t, h.of(reportPath), 2)
		assert.Empty(t, out.States())
	})

	t.Run("40067 on the first page of the first request halves the window, both requests read each half", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {dateRange, {}}})
		src, _ := testSource(srv)
		out := runRead(t, src, deletedAdsConfig(t, "2026-08-30", true), configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
		require.NoError(t, out.Err)
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-01..2026-08-15", "2026-08-01..2026-08-15",
			"2026-08-16..2026-08-30", "2026-08-16..2026-08-30"}, windows(h, testAdvertiserA))
		var filters []string
		for _, r := range h.of(reportPath) {
			filters = append(filters, r.query.Get("filtering"))
		}
		assert.Equal(t, []string{"", "", deletedAdsFiltering, "", deletedAdsFiltering}, filters)
		assert.Len(t, out.States(), 2)
	})

	t.Run("40067 on the second request fails the stream without halving", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{reportPath: {{}, dateRange}})
		src, _ := testSource(srv)
		out := runRead(t, src, deletedAdsConfig(t, "2026-08-30", true), configured(t, src, synclet.SyncModeIncremental, streamAdsReportDaily), nil)
		require.EqualError(t, out.Err, "ads_report_daily: advertiser 1000000001 2026-08-01..2026-08-30: deleted ads: "+
			"tiktok report/integrated/get/: code 40067: The date range of the report is too long.")
		assert.Equal(t, []string{"2026-08-01..2026-08-30", "2026-08-01..2026-08-30"}, windows(h, testAdvertiserA))
		assert.Empty(t, out.States())
	})

	for _, stream := range []string{streamAdGroupsReportDaily, streamCampaignsReportDaily, streamAdvertisersReportDaily} {
		t.Run(stream+" sends the same requests with the field", func(t *testing.T) {
			queries := func(on bool) []map[string][]string {
				srv, h := fixtureServer(t, nil)
				src, _ := testSource(srv)
				out := runRead(t, src, deletedAdsConfig(t, "", on), configured(t, src, synclet.SyncModeIncremental, stream), nil)
				require.NoError(t, out.Err)
				var qs []map[string][]string
				for _, r := range h.of(reportPath) {
					qs = append(qs, r.query)
				}
				return qs
			}
			off := queries(false)
			require.NotEmpty(t, off)
			assert.Equal(t, off, queries(true))
		})
	}
}
