package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	synclet "github.com/synclet-io/synclet-go-sdk"
)

func TestConfigValidate(t *testing.T) {
	zero, neg := 0, -1
	valid := func(edit func(*Config)) Config {
		c := Config{Credentials: []Credential{{AccessToken: "x", AccountIDs: []string{"act_123", "456"}}}, StartDate: "2026-01-31"}
		if edit != nil {
			edit(&c)
		}
		return c
	}
	tests := []struct {
		name string
		cfg  Config
		err  string
	}{
		{name: "valid", cfg: valid(nil)},
		{name: "no credentials", cfg: valid(func(c *Config) { c.Credentials = nil }), err: "credentials needs at least one credential"},
		{name: "empty credential", cfg: valid(func(c *Config) { c.Credentials = []Credential{{}} }), err: "credentials[0]: access_token is required\ncredentials[0]: account_ids needs at least one ad account id"},
		{name: "no start_date", cfg: valid(func(c *Config) { c.StartDate = "" }), err: "start_date is required"},
		{name: "bad start_date", cfg: valid(func(c *Config) { c.StartDate = "2026-1-31" }), err: `start_date "2026-1-31" is not a YYYY-MM-DD date`},
		{name: "bad end_date", cfg: valid(func(c *Config) { c.EndDate = "2026-02-30" }), err: `end_date "2026-02-30" is not a YYYY-MM-DD date`},
		{name: "end before start", cfg: valid(func(c *Config) { c.EndDate = "2026-01-30" }), err: "end_date 2026-01-30 is before start_date 2026-01-31"},
		{name: "negative lookback", cfg: valid(func(c *Config) { c.LookbackDays = &neg }), err: "lookback_days -1 is negative"},
		{name: "zero window", cfg: valid(func(c *Config) { c.WindowDays = &zero }), err: "window_days 0 is less than 1"},
		{name: "negative window", cfg: valid(func(c *Config) { c.WindowDays = &neg }), err: "window_days -1 is less than 1"},
		{name: "bad base URL", cfg: valid(func(c *Config) { c.GraphAPIBaseURL = "graph.example.com" }), err: "graph_api_base_url"},
		{name: "account listed twice", cfg: valid(func(c *Config) { c.Credentials[0].AccountIDs = []string{"act_123", "123"} }), err: "credentials[0]: ad account act_123 is listed twice"},
		{name: "header without name", cfg: valid(func(c *Config) { c.GraphAPIHeaders = []Header{{Value: "v"}} }), err: "graph_api_headers[0] has no name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.validate()
			if tt.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.err)
		})
	}
}

func TestConfigValidateCredentials(t *testing.T) {
	valid := func(edit func(*Config)) Config {
		c := Config{
			Credentials: []Credential{
				{Name: "first", AccessToken: "x", AccountIDs: []string{"act_123"}, BusinessIDs: []string{"789"}},
				{AccessToken: "y", AccountIDs: []string{"456"}},
			},
			StartDate: "2026-01-31",
		}
		if edit != nil {
			edit(&c)
		}
		return c
	}
	tests := []struct {
		name string
		cfg  Config
		err  string
	}{
		{name: "valid", cfg: valid(nil)},
		{name: "no access_token", cfg: valid(func(c *Config) { c.Credentials[1].AccessToken = "" }), err: "credentials[1]: access_token is required"},
		{name: "no accounts", cfg: valid(func(c *Config) { c.Credentials[0].AccountIDs = nil }), err: `credentials "first": account_ids needs at least one ad account id`},
		{name: "bad account", cfg: valid(func(c *Config) { c.Credentials[1].AccountIDs = []string{"act_4x"} }), err: `credentials[1]: account id "act_4x" is not a number`},
		{name: "bad business", cfg: valid(func(c *Config) { c.Credentials[1].BusinessIDs = []string{"biz"} }), err: `credentials[1]: business id "biz" is not a number`},
		{
			name: "account in two credentials",
			cfg:  valid(func(c *Config) { c.Credentials[1].AccountIDs = []string{"123"} }),
			err:  `ad account act_123 is listed in both credentials "first" and credentials[1]`,
		},
		{
			name: "business in two credentials",
			cfg:  valid(func(c *Config) { c.Credentials[1].BusinessIDs = []string{"789"} }),
			err:  `business 789 is listed in both credentials "first" and credentials[1]`,
		},
		{name: "same name twice", cfg: valid(func(c *Config) { c.Credentials[1].Name = "first" }), err: `credentials "first": name "first" is used by another credential`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.validate()
			if tt.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.err)
		})
	}
}

func TestConfigCredentials(t *testing.T) {
	c := Credential{AccessToken: "x", AccountIDs: []string{"act_123", " 456 "}}
	assert.Equal(t, []string{"123", "456"}, c.accounts())
	assert.Equal(t, `credentials "a"`, Credential{Name: "a"}.label(0))
	assert.Equal(t, "credentials[1]", Credential{}.label(1))
	assert.Equal(t, defaultLookbackDays, Config{}.lookback())
	assert.Equal(t, 8, Config{}.window())
}

func TestConfigWithoutCredentials(t *testing.T) {
	var c Config
	require.NoError(t, json.Unmarshal([]byte(`{"access_token":"x","account_ids":["act_123"],"start_date":"2026-01-31"}`), &c))
	assert.EqualError(t, c.validate(), "credentials needs at least one credential",
		"access_token and account_ids outside credentials are not read")
}

func TestSpecCredentials(t *testing.T) {
	spec, err := Source{}.Spec(t.Context())
	require.NoError(t, err)
	cs := spec.ConnectionSpecification
	assert.Contains(t, cs.Required, synclet.PropertyName("credentials"))
	for _, key := range []synclet.PropertyName{"access_token", "account_ids", "business_ids"} {
		assert.NotContains(t, cs.Properties.Properties, key, "%s is set only inside credentials", key)
	}
	raw, err := json.Marshal(cs.Properties.Properties["credentials"].Default)
	require.NoError(t, err)
	assert.JSONEq(t, `[{}]`, string(raw), "the form of a new source opens with one credential")
}
