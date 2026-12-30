package main

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
	"github.com/synclet-io/synclet-go-sdk/testkit"
)

func header(kv ...string) http.Header {
	h := http.Header{}
	for i := 0; i < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

func TestUsageString(t *testing.T) {
	tests := []struct {
		name      string
		responses []http.Header
		want      string
	}{
		{name: "no responses", want: "0 requests"},
		{name: "no headers", responses: []http.Header{header()}, want: "1 request"},
		{name: "invalid header", responses: []http.Header{header("X-Ad-Account-Usage", "{")}, want: "1 request"},
		{
			name: "first and last percentage",
			responses: []http.Header{
				header("X-Ad-Account-Usage", `{"acc_id_util_pct":9.67,"ads_api_access_tier":"standard_access"}`),
				header("X-Ad-Account-Usage", `{"acc_id_util_pct":11}`),
				header("X-Ad-Account-Usage", `{"acc_id_util_pct":12.5}`),
			},
			want: "3 requests, limits: account 9.67% -> 12.5%, tier standard_access",
		},
		{
			name:      "zero is shown",
			responses: []http.Header{header("X-Ad-Account-Usage", `{"acc_id_util_pct":0}`)},
			want:      "1 request, limits: account 0%",
		},
		{
			name: "every header, the highest hourly share of each type",
			responses: []http.Header{header(
				"X-FB-Ads-Insights-Throttle", `{"app_id_util_pct":0.09,"acc_id_util_pct":10,"ads_api_access_tier":"development_access"}`,
				"X-Business-Use-Case-Usage", `{"1":[{"type":"ads_insights","call_count":1,"total_cputime":7,"total_time":3},{"type":"ads_management","call_count":95}],"2":[{"type":"ads_insights","call_count":5}]}`,
			)},
			want: "1 request, limits: ads_insights hourly 7%, ads_management hourly 95%, insights account 10%, insights app 0.09%, tier development_access",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var u usage
			for _, h := range tt.responses {
				u.requests++
				u.add(parseUsage(h))
			}
			assert.Equal(t, tt.want, u.String())
		})
	}
}

func TestReadLogsUsage(t *testing.T) {
	path := "act_" + testAccountA + "/adsets"
	throttledResponse := fixture{status: http.StatusBadRequest, file: "errors/throttled", header: map[string]string{
		"X-Ad-Account-Usage": `{"acc_id_util_pct":100,"reset_time_duration":300,"ads_api_access_tier":"development_access"}`,
	}}
	messages := func(out *testkit.Output, level synclet.LogLevel) []string {
		var ms []string
		for _, l := range out.Logs() {
			if l.Level == level {
				ms = append(ms, l.Message)
			}
		}
		return ms
	}

	t.Run("a throttled request is a warning, the counts start again with each account", func(t *testing.T) {
		srv, _ := fixtureServer(t, map[string][]fixture{"GET " + path: {throttledResponse, {file: path, header: map[string]string{
			"X-Ad-Account-Usage": `{"acc_id_util_pct":3,"ads_api_access_tier":"development_access"}`,
		}}}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeFullRefresh, streamAdSets), nil)
		require.NoError(t, out.Err)
		warnings := messages(out, synclet.LogLevelWarn)
		require.Len(t, warnings, 1)
		assert.Contains(t, warnings[0], "adsets: account act_1111111111: GET "+path+": HTTP 400 code 80000/2446079")
		assert.Contains(t, warnings[0], "throttled, waiting 5m0s before retry 1 of 5 (2 requests, limits: account 100%, tier development_access)")
		infos := messages(out, synclet.LogLevelInfo)
		require.Len(t, infos, 2)
		assert.Regexp(t, `^adsets: account act_1111111111: \d+ rows in 0s; 3 requests, limits: account 100% -> 3%, tier development_access$`, infos[0])
		assert.Regexp(t, `^adsets: account act_2222222222: \d+ rows in 0s; 2 requests$`, infos[1])
	})

	t.Run("the error after the last retry has the usage", func(t *testing.T) {
		srv, _ := fixtureServer(t, map[string][]fixture{"GET " + path: {throttledResponse}})
		src, _ := testSource(srv)
		out := runRead(t, src, testConfig(t, nil), configured(t, src, synclet.SyncModeFullRefresh, streamAdSets), nil)
		require.ErrorContains(t, out.Err, "(7 requests, limits: account 100%, tier development_access)")
		assert.Len(t, messages(out, synclet.LogLevelWarn), retries)
	})
}
