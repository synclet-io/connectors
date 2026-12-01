package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
)

// credentialsConfig reads account A with testToken under the name "first" and
// account B and the business with testToken2 under no name.
func credentialsConfig(t *testing.T, edit func(*Config)) json.RawMessage {
	t.Helper()
	return testConfig(t, func(c *Config) {
		c.AccessToken, c.AccountIDs, c.BusinessIDs = "", nil, nil
		c.Credentials = []Credential{
			{Name: "first", AccessToken: testToken, AccountIDs: []string{"act_" + testAccountA}},
			{AccessToken: testToken2, AccountIDs: []string{testAccountB}, BusinessIDs: []string{testBusiness}},
		}
		if edit != nil {
			edit(c)
		}
	})
}

// tokensByOwner maps each account and business the requests name to the
// tokens they were sent with.
func tokensByOwner(h *hits) map[string][]string {
	out := map[string][]string{}
	for _, r := range h.list() {
		for _, id := range []string{testAccountA, testAccountB, testBusiness} {
			if strings.Contains(r.path, id) && !strings.Contains(strings.Join(out[id], ","), r.token) {
				out[id] = append(out[id], r.token)
			}
		}
	}
	return out
}

func TestReadCredentials(t *testing.T) {
	t.Run("each credential reads its accounts and businesses with its token", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, credentialsConfig(t, nil),
			configured(t, src, synclet.SyncModeFullRefresh, streamAdAccounts, streamBusinessCredits), nil)
		require.NoError(t, out.Err)
		assert.Len(t, records(t, out, streamAdAccounts), 2)
		assert.Len(t, records(t, out, streamBusinessCredits), 2)
		assert.Equal(t, map[string][]string{
			testAccountA: {testToken}, testAccountB: {testToken2}, testBusiness: {testToken2},
		}, tokensByOwner(h))
	})

	t.Run("insights state is shared by the credentials", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		out := runRead(t, src, credentialsConfig(t, nil), configured(t, src, synclet.SyncModeIncremental, streamAdInsights), nil)
		require.NoError(t, out.Err)
		states := out.States()
		require.Len(t, states, 2, "one state per account")
		assert.JSONEq(t, `{"accounts":{"1111111111":{"date_start":"2026-10-17"},"2222222222":{"date_start":"2026-10-16"}}}`,
			string(states[1].Stream.StreamState))
		assert.Equal(t, map[string][]string{testAccountA: {testToken}, testAccountB: {testToken2}}, tokensByOwner(h))
	})

	t.Run("a failed credential is skipped and named", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		cfg := credentialsConfig(t, func(c *Config) { c.Credentials[0].AccessToken = "expired-token" })
		state := json.RawMessage(`[{"type":"STREAM","stream":{"stream_descriptor":{"name":"ad_insights","namespace":"` + namespace +
			`"},"stream_state":{"accounts":{"1111111111":{"date_start":"2026-10-10"}}}}}]`)
		cat := configured(t, src, synclet.SyncModeIncremental, streamAdAccounts, streamAdInsights)
		out := runRead(t, src, cfg, cat, state)

		require.Error(t, out.Err)
		assert.Contains(t, out.Err.Error(), `1 of 2 credentials failed, the others were read: credentials "first": ad_accounts: invalid or expired access token (GET act_1111111111`)
		traces := out.ErrorTraces()
		require.Len(t, traces, 1)
		assert.Equal(t, synclet.FailureTypeConfigError, traces[0].FailureType, "a retry cannot fix a token")

		var logged []string
		for _, l := range out.Logs() {
			logged = append(logged, l.Message)
		}
		assert.Contains(t, strings.Join(logged, "\n"), `credentials "first": ad_accounts: invalid or expired access token`)
		assert.Contains(t, strings.Join(logged, "\n"), "its other streams are skipped")

		accounts := records(t, out, streamAdAccounts)
		require.Len(t, accounts, 1)
		assert.Equal(t, testAccountB, accounts[0]["account_id"])
		for _, r := range records(t, out, streamAdInsights) {
			assert.Equal(t, testAccountB, r["account_id"])
		}
		assert.Equal(t, map[string][]string{testAccountA: {"expired-token"}, testAccountB: {testToken2}}, tokensByOwner(h),
			"the failed credential sends no request after its failure")

		states := out.States()
		require.Len(t, states, 1)
		assert.JSONEq(t, `{"accounts":{"1111111111":{"date_start":"2026-10-10"},"2222222222":{"date_start":"2026-10-16"}}}`,
			string(states[0].Stream.StreamState), "the skipped account keeps its saved state")
	})

	t.Run("a failure a retry can fix is a system error", func(t *testing.T) {
		srv, _ := fixtureServer(t, map[string][]fixture{
			"GET act_" + testAccountA: {{status: http.StatusBadRequest, file: "errors/no_account"}},
		})
		src, _ := testSource(srv)
		out := runRead(t, src, credentialsConfig(t, nil), configured(t, src, synclet.SyncModeFullRefresh, streamAdAccounts), nil)
		require.Error(t, out.Err)
		assert.Contains(t, out.Err.Error(), `1 of 2 credentials failed, the others were read: credentials "first": ad_accounts: GET act_1111111111: HTTP 400 code 100/33`)
		traces := out.ErrorTraces()
		require.Len(t, traces, 1)
		assert.Equal(t, synclet.FailureTypeSystemError, traces[0].FailureType)
		assert.Len(t, records(t, out, streamAdAccounts), 1)
	})

	t.Run("every credential failed", func(t *testing.T) {
		srv, _ := fixtureServer(t, nil)
		src, _ := testSource(srv)
		cfg := credentialsConfig(t, func(c *Config) {
			c.Credentials[0].AccessToken = "expired-token"
			c.Credentials[1].AccessToken = "expired-token"
		})
		out := runRead(t, src, cfg, configured(t, src, synclet.SyncModeFullRefresh, streamAdAccounts), nil)
		require.Error(t, out.Err)
		assert.Contains(t, out.Err.Error(), `2 of 2 credentials failed`)
		assert.Contains(t, out.Err.Error(), `credentials "first": ad_accounts`)
		assert.Contains(t, out.Err.Error(), `; credentials[1]: ad_accounts`)
	})
}

func TestCheckCredentials(t *testing.T) {
	t.Run("succeeds", func(t *testing.T) {
		srv, h := fixtureServer(t, nil)
		src, _ := testSource(srv)
		status := runCheck(t, src, credentialsConfig(t, nil))
		assert.Equal(t, synclet.ConnectionStatusSucceeded, status.Status, status.Message)
		assert.Equal(t, []string{
			"GET me", "GET me/permissions", "GET act_" + testAccountA,
			"GET me", "GET me/permissions", "GET act_" + testAccountB,
		}, h.keys())
		assert.Equal(t, map[string][]string{testAccountA: {testToken}, testAccountB: {testToken2}}, tokensByOwner(h))
	})

	t.Run("names each credential that fails and checks the others", func(t *testing.T) {
		srv, h := fixtureServer(t, map[string][]fixture{
			"GET act_" + testAccountB: {{status: http.StatusForbidden, file: "errors/no_permission"}},
		})
		src, _ := testSource(srv)
		status := runCheck(t, src, credentialsConfig(t, func(c *Config) { c.Credentials[0].AccessToken = "expired-token" }))
		assert.Equal(t, synclet.ConnectionStatusFailed, status.Status)
		assert.Contains(t, status.Message, `credentials "first": invalid or expired access token (GET me`)
		assert.Contains(t, status.Message, "credentials[1]: ad account act_2222222222 not accessible")
		assert.Contains(t, h.keys(), "GET act_"+testAccountB)
	})
}
