package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// accountUsage is the X-Ad-Account-Usage header: the share of the ad
// account's rate limit used by every caller of the app, in percent.
type accountUsage struct {
	Percent *float64 `json:"acc_id_util_pct"`
	Seconds float64  `json:"reset_time_duration"`
	Tier    string   `json:"ads_api_access_tier"`
}

// insightsUsage is the X-FB-Ads-Insights-Throttle header: the shares of the
// insights load limits of the ad account and of the app, in percent.
type insightsUsage struct {
	AccountPercent *float64 `json:"acc_id_util_pct"`
	AppPercent     *float64 `json:"app_id_util_pct"`
	Tier           string   `json:"ads_api_access_tier"`
}

// businessUsage is an entry of the X-Business-Use-Case-Usage header: the
// shares of the hourly limits of one type of calls, in percent.
type businessUsage struct {
	Type    string  `json:"type"`
	Calls   float64 `json:"call_count"`
	CPUTime float64 `json:"total_cputime"`
	Time    float64 `json:"total_time"`
	Minutes float64 `json:"estimated_time_to_regain_access"`
	Tier    string  `json:"ads_api_access_tier"`
}

// usageHeaders are the rate limit headers of one response. A header that is
// missing or not valid JSON leaves its field empty.
type usageHeaders struct {
	account  accountUsage
	insights insightsUsage
	business []businessUsage
}

func parseUsage(h http.Header) usageHeaders {
	var u usageHeaders
	if v, ok := headerJSON[accountUsage](h, "X-Ad-Account-Usage"); ok {
		u.account = v
	}
	if v, ok := headerJSON[insightsUsage](h, "X-FB-Ads-Insights-Throttle"); ok {
		u.insights = v
	}
	if v, ok := headerJSON[map[string][]businessUsage](h, "X-Business-Use-Case-Usage"); ok {
		for _, entries := range v {
			u.business = append(u.business, entries...)
		}
	}
	return u
}

func headerJSON[T any](h http.Header, name string) (T, bool) {
	var v T
	err := json.Unmarshal([]byte(h.Get(name)), &v)
	return v, err == nil
}

// throttleWait returns how long the headers of a throttled response ask to
// wait: the longest estimated_time_to_regain_access (minutes) of
// X-Business-Use-Case-Usage and reset_time_duration (seconds) of
// X-Ad-Account-Usage, capped at maxThrottleWait, or zero when neither says.
func (u usageHeaders) throttleWait() time.Duration {
	d := time.Duration(u.account.Seconds * float64(time.Second))
	for _, b := range u.business {
		d = max(d, time.Duration(b.Minutes*float64(time.Minute)))
	}
	return min(d, maxThrottleWait)
}

// limitUsage is the first and the latest percentage seen of one limit.
type limitUsage struct {
	name        string
	first, last float64
}

// usage counts the requests of one read, such as a stream of an account, and
// keeps what their responses said about the rate limits.
type usage struct {
	requests int
	limits   []limitUsage
	tier     string
}

// add records the headers of a response.
func (u *usage) add(h usageHeaders) {
	if h.account.Percent != nil {
		u.set("account", *h.account.Percent)
	}
	if h.insights.AccountPercent != nil {
		u.set("insights account", *h.insights.AccountPercent)
	}
	if h.insights.AppPercent != nil {
		u.set("insights app", *h.insights.AppPercent)
	}
	// The header can hold several entries of a type: the highest counts.
	highest := map[string]float64{}
	for _, b := range h.business {
		if b.Type != "" {
			highest[b.Type] = max(highest[b.Type], b.Calls, b.CPUTime, b.Time)
		}
		u.setTier(b.Tier)
	}
	for name, percent := range highest {
		u.set(name+" hourly", percent)
	}
	u.setTier(h.insights.Tier)
	u.setTier(h.account.Tier)
}

func (u *usage) set(name string, percent float64) {
	i := slices.IndexFunc(u.limits, func(l limitUsage) bool { return l.name == name })
	if i < 0 {
		u.limits = append(u.limits, limitUsage{name: name, first: percent, last: percent})
		return
	}
	u.limits[i].last = percent
}

func (u *usage) setTier(tier string) {
	if tier != "" {
		u.tier = tier
	}
}

// String describes the usage for the log, such as "6 requests, limits:
// account 40% -> 42%, ads_insights hourly 3%, tier standard_access". The
// limits are left out when no response named one.
func (u *usage) String() string {
	msg := fmt.Sprintf("%d requests", u.requests)
	if u.requests == 1 {
		msg = "1 request"
	}
	if len(u.limits) > 0 {
		limits := slices.Clone(u.limits)
		slices.SortFunc(limits, func(a, b limitUsage) int { return strings.Compare(a.name, b.name) })
		parts := make([]string, len(limits))
		for i, l := range limits {
			parts[i] = l.name + " " + percent(l.first)
			if l.last != l.first {
				parts[i] += " -> " + percent(l.last)
			}
		}
		msg += ", limits: " + strings.Join(parts, ", ")
	}
	if u.tier != "" {
		msg += ", tier " + u.tier
	}
	return msg
}

func percent(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) + "%" }
