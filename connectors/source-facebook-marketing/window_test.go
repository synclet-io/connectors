package main

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
)

func TestInsightsWindowCatalog(t *testing.T) {
	srv, _ := fixtureServer(t, nil)
	src, _ := testSource(srv)
	streams := discoverStreams(t, src)
	daily, got := toParity(t, streams[streamAdInsights]), toParity(t, streams[streamAdInsightsWindow])

	assert.Equal(t, []string{"full_refresh"}, got.SyncModes)
	assert.Equal(t, [][]string{{"account_id"}, {"ad_id"}, {"date_start"}}, got.PrimaryKey)
	assert.Empty(t, got.Cursor)
	assert.Equal(t, "string", got.Properties["date_stop"].Type)
	assert.Len(t, got.Properties, len(daily.Properties)+1, "the fields of ad_insights and date_stop")
	for name, p := range daily.Properties {
		assert.Equal(t, p.Type, got.Properties[name].Type, name)
		if name == "reach" || strings.HasPrefix(name, "unique_") {
			assert.Contains(t, got.Properties[name].Description, "whole window, not a sum of days", name)
			assert.NotContains(t, p.Description, "window", "ad_insights keeps its own description of %s", name)
		}
	}
}

func TestReadInsightsWindow(t *testing.T) {
	post := "act_" + testAccountA + "/insights"

	t.Run("one report for the whole window, no state", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeFullRefresh, streamAdInsightsWindow), nil)
		require.NoError(t, out.Err)

		posts := requestsOf(h, http.MethodPost, post)
		require.Len(t, posts, 1)
		form := posts[0].form
		assert.Equal(t, "ad", form.Get("level"))
		assert.Equal(t, "all_days", form.Get("time_increment"))
		assert.JSONEq(t, `{"since":"2026-10-14","until":"2026-10-18"}`, form.Get("time_range"), "8 days, cut at start_date")
		assert.False(t, form.Has("breakdowns"))
		assert.False(t, form.Has("filtering"))
		daily, _ := streamByName(streamAdInsights)
		requested := strings.Split(form.Get("fields"), ",")
		assert.Equal(t, daily.requestFields(), requested, "the fields of ad_insights")
		assert.True(t, slices.Contains(requested, "reach"))

		recs := records(t, out, streamAdInsightsWindow)
		require.Len(t, recs, 2, "one row per ad")
		for _, r := range recs {
			assert.Equal(t, "2026-10-14", r["date_start"])
			assert.Equal(t, "2026-10-18", r["date_stop"])
			assert.Equal(t, 420.0, r["reach"])
		}
		assert.Empty(t, out.States())
	})

	t.Run("window_days sets the window, lookback_days does not", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		window, lookback := 3, 1
		cfg := testConfig(t, func(c *Config) { onlyAccountA(c); c.WindowDays, c.LookbackDays = &window, &lookback })
		out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeFullRefresh, streamAdInsightsWindow), nil)
		require.NoError(t, out.Err)
		posts := requestsOf(h, http.MethodPost, post)
		require.Len(t, posts, 1)
		assert.JSONEq(t, `{"since":"2026-10-16","until":"2026-10-18"}`, posts[0].form.Get("time_range"))
	})
}

func TestInsightsWindow(t *testing.T) {
	days := func(n int) *int { return &n }
	for _, tt := range []struct {
		name         string
		cfg          Config
		since, until string
	}{
		{name: "default: 7 full days and today", since: "2026-10-11", until: "2026-10-18"},
		{name: "window_days", cfg: Config{WindowDays: days(30)}, since: "2026-09-19", until: "2026-10-18"},
		{name: "one day is today", cfg: Config{WindowDays: days(1)}, since: "2026-10-18", until: "2026-10-18"},
		{name: "never before start_date", cfg: Config{StartDate: "2026-10-15"}, since: "2026-10-15", until: "2026-10-18"},
		{name: "ends at end_date", cfg: Config{EndDate: "2026-10-10"}, since: "2026-10-03", until: "2026-10-10"},
		{name: "future end_date stops at today", cfg: Config{EndDate: "2026-12-01"}, since: "2026-10-11", until: "2026-10-18"},
		{name: "lookback_days does not apply", cfg: Config{LookbackDays: days(3)}, since: "2026-10-11", until: "2026-10-18"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.cfg
			if cfg.StartDate == "" {
				cfg.StartDate = "2026-09-01"
			}
			since, until, err := insightsWindow(cfg, day("2026-10-18"))
			require.NoError(t, err)
			assert.Equal(t, tt.since, since.Format(dateLayout))
			assert.Equal(t, tt.until, until.Format(dateLayout))
		})
	}
}
