package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
)

// activityRequestFields are the AdActivity fields of the Graph API reference
// v26.0, which activities asks for.
var activityRequestFields = []string{
	"event_time", "event_type", "object_id", "object_name", "object_type", "actor_id", "actor_name",
	"application_id", "application_name", "extra_data", "date_time_in_timezone", "translated_event_type",
}

// Unix seconds of the times the activities tests read from and up to.
const (
	unixStartDate  = "1791936000" // 2026-10-14T00:00:00Z, start_date of testConfig
	unixTestNow    = "1792324800" // 2026-10-18T12:00:00Z, testNow
	unixSavedMinus = "1792224930" // 2026-10-17T08:15:30Z, the saved 09:15:30 minus an hour
	unixEndDate    = "1792195200" // 2026-10-17T00:00:00Z, the end of end_date 2026-10-16
)

func activityKeys(recs []map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, r := range recs {
		out[r["event_key"].(string)] = r
	}
	return out
}

func eventTimes(recs []map[string]any) []string {
	var ts []string
	for _, r := range recs {
		ts = append(ts, r["event_time"].(string))
	}
	return ts
}

func savedActivities(account, eventTime string) json.RawMessage {
	return json.RawMessage(`[{"type":"STREAM","stream":{"stream_descriptor":{"name":"activities","namespace":"facebook_marketing"},` +
		`"stream_state":{"accounts":{"` + account + `":{"event_time":"` + eventTime + `"}}}}}]`)
}

func TestActivitiesCatalog(t *testing.T) {
	srv, _ := fixtureServer(t, nil)
	src, _ := testSource(srv)
	got := toParity(t, discoverStreams(t, src)[streamActivities])
	props := map[string]parityProp{}
	for _, f := range activityFields {
		props[f.name] = parityProp{Type: "string", Format: string(f.format), Description: f.desc}
	}
	assert.Equal(t, parityStream{
		Name:       streamActivities,
		Namespace:  namespace,
		SyncModes:  []string{"full_refresh", "incremental"},
		PrimaryKey: [][]string{{"account_id"}, {"event_key"}},
		Cursor:     []string{"event_time"},
		Properties: props,
	}, got)
	assert.Len(t, got.Properties, 14)
	assert.Equal(t, "date-time", got.Properties["event_time"].Format)
	assert.Contains(t, got.Properties["event_type"].Description, "ad_account_update_status")
}

func TestReadActivities(t *testing.T) {
	path := "act_" + testAccountA + "/activities"

	t.Run("request: every field, Unix seconds, pages", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAccountA), configured(t, src, synclet.SyncModeFullRefresh, streamActivities), nil)
		require.NoError(t, out.Err)

		reqs := requestsOf(h, http.MethodGet, path)
		require.Len(t, reqs, 2)
		for _, r := range reqs {
			assert.Equal(t, activityRequestFields, strings.Split(r.query.Get("fields"), ","))
			assert.Equal(t, unixStartDate, r.query.Get("since"), "a first read starts at start_date 00:00 UTC")
			assert.Equal(t, unixTestNow, r.query.Get("until"), "up to the time of the read")
			assert.Equal(t, "500", r.query.Get("limit"))
			assert.Empty(t, r.query.Get("filtering"), "events of every type")
		}
		assert.Empty(t, reqs[0].query.Get("after"))
		assert.Equal(t, "act2", reqs[1].query.Get("after"))
	})

	t.Run("records", func(t *testing.T) {
		srv, _ := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAccountA), configured(t, src, synclet.SyncModeFullRefresh, streamActivities), nil)
		require.NoError(t, out.Err)
		recs := records(t, out, streamActivities)
		assert.Equal(t, []string{"2026-10-17T21:44:24Z", "2026-10-17T09:15:00Z", "2026-10-17T09:15:00Z", "2026-10-15T08:00:00Z"},
			eventTimes(recs), "event_time in RFC 3339; the repeat of an event and the event before start_date are dropped")

		byKey := activityKeys(recs)
		require.Len(t, byKey, 4)
		status := byKey["5ebe181ac30de99778b0904330501f87c34b4ecaa92cb9fc829fc869ddf80845"]
		require.NotNil(t, status, "event_key is the SHA-256 of the canonical JSON of the key fields")
		assert.Equal(t, map[string]any{
			"account_id":            testAccountA,
			"event_key":             "5ebe181ac30de99778b0904330501f87c34b4ecaa92cb9fc829fc869ddf80845",
			"event_time":            "2026-10-17T21:44:24Z",
			"event_type":            "ad_account_update_status",
			"object_id":             testAccountA,
			"object_name":           "Account A",
			"object_type":           "ACCOUNT",
			"actor_id":              "100000000000001",
			"actor_name":            "Example User",
			"application_id":        "200000000000001",
			"application_name":      "Example App",
			"extra_data":            `{"old_value":"Active","new_value":"Disabled"}`,
			"date_time_in_timezone": "10/17/2026 at 2:44 PM",
			"translated_event_type": "Account status updated",
		}, status)
		for _, r := range recs {
			if r["event_type"] == "edit_images" {
				assert.Equal(t, "", r["object_type"], "an empty object_type stays empty")
				assert.Equal(t, "Images edited", r["translated_event_type"], "the first of two records with one event_key is kept")
			}
		}
	})

	t.Run("incremental read starts an hour before the saved event_time", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeIncremental, streamActivities),
			savedActivities("act_"+testAccountA, "2026-10-17T09:15:30Z"))
		require.NoError(t, out.Err)

		reqs := requestsOf(h, http.MethodGet, path)
		require.NotEmpty(t, reqs)
		assert.Equal(t, unixSavedMinus, reqs[0].query.Get("since"))
		assert.Equal(t, unixTestNow, reqs[0].query.Get("until"))
		reqsB := requestsOf(h, http.MethodGet, "act_"+testAccountB+"/activities")
		require.Len(t, reqsB, 1)
		assert.Equal(t, unixStartDate, reqsB[0].query.Get("since"), "an account without a saved time starts at start_date")

		assert.Equal(t, []string{"2026-10-17T21:44:24Z", "2026-10-17T09:15:00Z", "2026-10-17T09:15:00Z"}, eventTimes(records(t, out, streamActivities)),
			"events in the overlap are read again")
		states := out.States()
		require.Len(t, states, 2, "one state per account")
		want := `{"accounts":{"1111111111":{"event_time":"2026-10-17T21:44:24Z"}}}`
		assert.JSONEq(t, want, string(states[0].Stream.StreamState), "the latest event_time read")
		assert.JSONEq(t, want, string(states[1].Stream.StreamState), "an account without events saves nothing")

		var logged []string
		for _, l := range out.Logs() {
			if l.Level == synclet.LogLevelInfo {
				logged = append(logged, l.Message)
			}
		}
		assert.Equal(t, []string{
			"activities: account act_1111111111 2026-10-17T08:15:30Z..2026-10-18T12:00:00Z: 3 events in 0s; 2 requests",
			"activities: account act_2222222222 2026-10-14T00:00:00Z..2026-10-18T12:00:00Z: 0 events in 0s; 1 request",
		}, logged)
	})

	t.Run("end_date ends the read at the end of that day", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		cfg := testConfig(t, func(c *Config) { onlyAccountA(c); c.EndDate = "2026-10-16" })
		out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeIncremental, streamActivities), nil)
		require.NoError(t, out.Err)
		reqs := requestsOf(h, http.MethodGet, path)
		require.NotEmpty(t, reqs)
		assert.Equal(t, unixEndDate, reqs[0].query.Get("until"))
		assert.Equal(t, []string{"2026-10-15T08:00:00Z"}, eventTimes(records(t, out, streamActivities)))
		states := out.States()
		require.Len(t, states, 1)
		assert.JSONEq(t, `{"accounts":{"1111111111":{"event_time":"2026-10-15T08:00:00Z"}}}`, string(states[0].Stream.StreamState))
	})

	t.Run("lookback_days does not apply", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		lookback := 7
		cfg := testConfig(t, func(c *Config) { onlyAccountA(c); c.LookbackDays = &lookback })
		out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeIncremental, streamActivities),
			savedActivities(testAccountA, "2026-10-17T09:15:30Z"))
		require.NoError(t, out.Err)
		assert.Equal(t, unixSavedMinus, requestsOf(h, http.MethodGet, path)[0].query.Get("since"))
	})

	t.Run("a saved event_time that is not RFC 3339 fails the read", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, onlyAccountA), configured(t, src, synclet.SyncModeIncremental, streamActivities),
			savedActivities(testAccountA, "2026-10-17"))
		require.Error(t, out.Err)
		assert.Contains(t, out.Err.Error(), `activities: account act_1111111111: saved event_time "2026-10-17" is not an RFC 3339 time`)
		assert.Empty(t, requestsOf(h, http.MethodGet, path))
	})
}

func TestActivitiesRange(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		require.NoError(t, err)
		return v
	}
	now := at("2026-10-18T12:00:00Z")
	tests := []struct {
		name         string
		end          string
		latest       time.Time
		since, until string
	}{
		{name: "no saved time reads from start_date", since: "2026-09-01T00:00:00Z", until: "2026-10-18T12:00:00Z"},
		{name: "an hour before the saved time", latest: at("2026-10-10T05:30:00Z"), since: "2026-10-10T04:30:00Z", until: "2026-10-18T12:00:00Z"},
		{name: "never before start_date", latest: at("2026-09-01T00:20:00Z"), since: "2026-09-01T00:00:00Z", until: "2026-10-18T12:00:00Z"},
		{name: "end_date ends at the next midnight", end: "2026-10-05", since: "2026-09-01T00:00:00Z", until: "2026-10-06T00:00:00Z"},
		{name: "end_date of today stops at now", end: "2026-10-18", since: "2026-09-01T00:00:00Z", until: "2026-10-18T12:00:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			since, until, err := activitiesRange(Config{StartDate: "2026-09-01", EndDate: tt.end}, tt.latest, now)
			require.NoError(t, err)
			assert.Equal(t, tt.since, since.UTC().Format(time.RFC3339))
			assert.Equal(t, tt.until, until.UTC().Format(time.RFC3339))
		})
	}
}

func TestEventKey(t *testing.T) {
	event := map[string]any{
		"event_time": "2026-10-17T09:15:00+0000", "event_type": "edit_images", "object_id": "1111111111",
		"object_name": "Account A", "object_type": "", "actor_id": "100000000000001", "actor_name": "Example User",
		"application_id": "200000000000001", "application_name": "Example App", "extra_data": `{"image_hash":"aaa"}`,
		"date_time_in_timezone": "10/17/2026 at 2:15 AM", "translated_event_type": "Images edited",
	}
	with := func(k string, v any) map[string]any {
		out := map[string]any{}
		for key, val := range event {
			out[key] = val
		}
		out[k] = v
		return out
	}
	key := func(acct string, obj map[string]any) string {
		k, err := eventKey(acct, obj)
		require.NoError(t, err)
		return k
	}
	base := key(testAccountA, event)
	assert.Len(t, base, 64)

	for _, k := range []string{"translated_event_type", "date_time_in_timezone", "object_name", "actor_name", "application_name"} {
		assert.Equal(t, base, key(testAccountA, with(k, "other")), "%s is not part of the key", k)
	}
	for _, k := range eventKeyFields {
		assert.NotEqual(t, base, key(testAccountA, with(k, "other")), "%s is part of the key", k)
	}
	assert.NotEqual(t, base, key(testAccountB, event), "account_id is part of the key")
	assert.NotEqual(t, base, key(testAccountA, with("extra_data", `{"image_hash":"bbb"}`)),
		"two changes in one second that differ only in extra_data are two events")

	missing := with("application_id", nil)
	delete(missing, "application_id")
	assert.Equal(t, key(testAccountA, with("application_id", nil)), key(testAccountA, missing), "a missing field counts as null")
	assert.Equal(t, "5ebe181ac30de99778b0904330501f87c34b4ecaa92cb9fc829fc869ddf80845", key(testAccountA, map[string]any{
		"event_time": "2026-10-17T21:44:24+0000", "event_type": "ad_account_update_status", "object_id": testAccountA,
		"object_type": "ACCOUNT", "actor_id": "100000000000001", "application_id": "200000000000001",
		"extra_data": `{"old_value":"Active","new_value":"Disabled"}`,
	}), "SHA-256 of the JSON with keys in alphabetical order and no spaces")
}
