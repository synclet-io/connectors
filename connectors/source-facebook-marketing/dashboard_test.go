package main

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
)

// byID returns the records by their id.
func byID(recs []map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, r := range recs {
		out[r["id"].(string)] = r
	}
	return out
}

func TestReadDashboardFields(t *testing.T) {
	srv, h := fixtureServer(t, nil)
	src, _ := testSource(srv)
	out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeFullRefresh,
		streamAdAccounts, streamCampaigns, streamAdSets, streamAds, streamAdCreatives), nil)
	require.NoError(t, out.Err)

	t.Run("ad accounts", func(t *testing.T) {
		accounts := byID(records(t, out, streamAdAccounts))
		a := accounts["act_"+testAccountA]
		assert.NotContains(t, a, "spend_cap", "a spend cap of 0 is no spend cap")
		assert.NotContains(t, a, "spend_cap_amount")
		assert.Equal(t, 123456.0, a["amount_spent"])
		assert.Equal(t, 1234.56, a["amount_spent_amount"], "USD cents")
		assert.Equal(t, 50.0, a["balance_amount"])
		assert.Equal(t, 0.0, a["disable_reason"])
		assert.Equal(t, testBusiness, a["business_id"])
		assert.Equal(t, "Example Business", a["business_name"])
		assert.Equal(t, 0.0, a["timezone_offset_hours_utc"])

		b := accounts["act_"+testAccountB]
		assert.Equal(t, 2000000.0, b["spend_cap"])
		assert.Equal(t, 2000000.0, b["spend_cap_amount"], "JPY has no smaller unit")
		assert.Equal(t, 98765.0, b["amount_spent_amount"])
		assert.Equal(t, 0.0, b["balance"], "a zero balance stays 0")
		assert.Equal(t, 9.0, b["timezone_offset_hours_utc"])
		assert.NotContains(t, b, "business_id", "an account without a business")
	})

	t.Run("campaigns", func(t *testing.T) {
		campaigns := byID(records(t, out, streamCampaigns))
		require.Len(t, campaigns, 3)
		c := campaigns["620001"]
		assert.Equal(t, 5000.0, c["daily_budget"])
		assert.Equal(t, 50.0, c["daily_budget_amount"])
		assert.NotContains(t, c, "lifetime_budget", "a lifetime budget of 0 is no lifetime budget")
		assert.Equal(t, 12.34, c["budget_remaining_amount"])
		assert.Equal(t, "LOWEST_COST_WITHOUT_CAP", c["bid_strategy"])
		assert.Equal(t, "2026-02-01T10:00:00Z", c["start_time"])
		assert.NotContains(t, c, "stop_time")
		assert.Equal(t, "ARCHIVED", campaigns["620002"]["effective_status"])

		jpy := campaigns["620003"]
		assert.NotContains(t, jpy, "daily_budget")
		assert.Equal(t, 300000.0, jpy["lifetime_budget_amount"], "JPY has no smaller unit")
		assert.NotContains(t, jpy, "spend_cap", "the value that removes a spend cap")
		assert.Equal(t, "2026-12-31T14:00:00Z", jpy["stop_time"])
	})

	t.Run("ad sets", func(t *testing.T) {
		adsets := byID(records(t, out, streamAdSets))
		assert.Equal(t, 25.0, adsets["630001"]["daily_budget_amount"])
		assert.NotContains(t, adsets["630002"], "daily_budget", "the budget is on the campaign")
		assert.Equal(t, 0.0, adsets["630002"]["budget_remaining"])
		assert.Equal(t, "2026-11-30T10:00:00Z", adsets["630002"]["end_time"])
	})

	t.Run("ads", func(t *testing.T) {
		ads := byID(records(t, out, streamAds))
		rejected := ads["640002"]
		assert.Equal(t, "650002", rejected["creative_id"])
		assert.Equal(t, "DISAPPROVED", rejected["effective_status"])
		assert.Equal(t, map[string]any{"global": map[string]any{"Misleading Claims": "Ads may not contain claims that are exaggerated."}},
			rejected["ad_review_feedback"], "an object, not a string")
		issues, ok := rejected["issues_info"].([]any)
		require.True(t, ok)
		assert.Len(t, issues, 1)
		assert.Equal(t, []any{}, ads["640001"]["issues_info"])
	})

	t.Run("requests", func(t *testing.T) {
		// The fields of the first request of path, with commas around them.
		fieldsOf := func(path string) string {
			reqs := requestsOf(h, http.MethodGet, path)
			require.NotEmpty(t, reqs, path)
			return "," + reqs[0].query.Get("fields") + ","
		}
		accountFields := fieldsOf("act_" + testAccountA)
		assert.Equal(t, 1, strings.Count(accountFields, ",business{id,name},"), "business_id and business_name share one request field")
		assert.NotContains(t, accountFields, ",business_id,")
		assert.NotContains(t, accountFields, "_amount", "decimal amounts are computed")
		assert.Contains(t, fieldsOf("act_"+testAccountA+"/ads"), ",creative{id},")

		for _, edge := range []string{"campaigns", "adsets", "ads"} {
			var statuses []string
			raw := requestsOf(h, http.MethodGet, "act_"+testAccountA+"/"+edge)[0].query.Get("effective_status")
			require.NoError(t, json.Unmarshal([]byte(raw), &statuses), edge)
			assert.Contains(t, statuses, "ARCHIVED", edge)
			assert.Contains(t, statuses, "DISAPPROVED", edge)
			assert.NotContains(t, statuses, "DELETED", "%s cannot return deleted objects", edge)
		}
		assert.False(t, requestsOf(h, http.MethodGet, "act_"+testAccountA+"/adcreatives")[0].query.Has("effective_status"))
	})
}

func TestInsightsReach(t *testing.T) {
	for _, d := range streamDefs {
		if d.kind != kindInsights || d.level != "ad" {
			continue
		}
		hourly := slices.Contains(d.breakdowns, hourlyBreakdown)
		assert.Equal(t, !hourly, slices.Contains(d.requestFields(), "reach"),
			"%s: Meta has no reach with hourly breakdowns", d.name)
	}

	srv, _ := fixtureServer(t, nil)
	src, _ := testSource(srv)
	out := runRead(t, src, testConfig(t, onlyAccountA), configured(t, src, synclet.SyncModeFullRefresh, streamAdInsights), nil)
	require.NoError(t, out.Err)
	recs := records(t, out, streamAdInsights)
	require.NotEmpty(t, recs)
	assert.Equal(t, 150.0, recs[0]["reach"])
}

func TestMinorToAmount(t *testing.T) {
	for _, tt := range []struct{ minor, currency, want string }{
		{"12345", "USD", "123.45"},
		{"7", "EUR", "0.07"},
		{"-250", "usd", "-2.50"},
		{"0", "USD", "0.00"},
		{"500", "JPY", "500"},
		{"1500", "KRW", "1500"},
	} {
		got, ok := minorToAmount(json.Number(tt.minor), tt.currency)
		assert.True(t, ok, tt.minor)
		assert.Equal(t, json.Number(tt.want), got, "%s %s", tt.minor, tt.currency)
	}
	_, ok := minorToAmount("12.5", "USD")
	assert.False(t, ok)
}

func TestListAsksForLessData(t *testing.T) {
	ads := "act_" + testAccountA + "/ads"
	srv, h := fixtureServer(t, map[string][]fixture{"GET " + ads: {
		{status: http.StatusInternalServerError, file: "errors/too_much_data"},
		{status: http.StatusInternalServerError, file: "errors/too_much_data"},
		{file: "act_1111111111/ads"},
	}})
	src, w := testSource(srv)
	out := runRead(t, src, testConfig(t, onlyAccountA), configured(t, src, synclet.SyncModeFullRefresh, streamAds), nil)
	require.NoError(t, out.Err)
	assert.Len(t, records(t, out, streamAds), 2)

	var limits []string
	for _, r := range requestsOf(h, http.MethodGet, ads) {
		limits = append(limits, r.query.Get("limit"))
	}
	assert.Equal(t, []string{"500", "250", "125"}, limits, "each refusal halves the page, without waiting")
	assert.Empty(t, w.list())

	var warns []string
	for _, l := range out.Logs() {
		if l.Level == synclet.LogLevelWarn {
			warns = append(warns, l.Message)
		}
	}
	assert.Equal(t, []string{
		"GET " + ads + ": Meta asks for less data, page size 500 is now 250",
		"GET " + ads + ": Meta asks for less data, page size 250 is now 125",
	}, warns)
}

func TestListGivesUpOnOneObject(t *testing.T) {
	srv, h := fixtureServer(t, map[string][]fixture{"GET act_" + testAccountA + "/ads": {
		{status: http.StatusInternalServerError, file: "errors/too_much_data"},
	}})
	src, _ := testSource(srv)
	out := runRead(t, src, testConfig(t, onlyAccountA), configured(t, src, synclet.SyncModeFullRefresh, streamAds), nil)
	require.ErrorContains(t, out.Err, "reduce the amount of data")
	assert.Len(t, requestsOf(h, http.MethodGet, "act_"+testAccountA+"/ads"), 9, "500 halved down to 1: 500, 250, 125, 62, 31, 15, 7, 3, 1")
}
