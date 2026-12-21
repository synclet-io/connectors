package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// apiHourLayout is how the API sends stat_time_day and stat_time_hour.
const apiHourLayout = "2006-01-02 15:04:05"

// hourLayout is a stat_time_hour value of a record: a time without a zone, in
// the advertiser's time zone.
const hourLayout = "2006-01-02T15:04:05"

// parse returns the record value of a time the API sent and its day,
// YYYY-MM-DD: the day itself for stat_time_day, from "YYYY-MM-DD" or
// "YYYY-MM-DD HH:MM:SS", and YYYY-MM-DDTHH:MM:SS for stat_time_hour.
func (g timeGrain) parse(v string) (value, day string, err error) {
	if g.dimension == statTimeHour {
		t, err := time.Parse(apiHourLayout, v)
		if err != nil {
			return "", "", fmt.Errorf("report row has %s %q, not YYYY-MM-DD HH:MM:SS", g.dimension, v)
		}
		return t.Format(hourLayout), t.Format(dateLayout), nil
	}
	day, _, _ = strings.Cut(v, " ")
	if _, err := time.Parse(dateLayout, day); err != nil {
		return "", "", fmt.Errorf("report row has %s %q, not YYYY-MM-DD", g.dimension, v)
	}
	return day, day, nil
}

// reportState is the STREAM state of a report stream. Its windows are whole
// days for every time dimension, so it keeps the last day read.
type reportState struct {
	Advertisers map[string]advertiserState `json:"advertisers"`
}

// advertiserState is the saved progress of one advertiser: the last day of
// the last report window read.
type advertiserState struct {
	StatTimeDay string `json:"stat_time_day,omitempty"`
}

func loadReportState(desc synclet.StreamDescriptor, state *synclet.InputState) (reportState, error) {
	st := reportState{Advertisers: map[string]advertiserState{}}
	raw := state.Stream(desc)
	if raw == nil {
		return st, nil
	}
	var saved reportState
	if err := json.Unmarshal(raw, &saved); err != nil {
		return st, synclet.ConfigError(fmt.Errorf("state of %s: %w", desc.Name, err))
	}
	for id, a := range saved.Advertisers {
		st.Advertisers[id] = a
	}
	return st, nil
}

// reportRange returns the days to read for one advertiser: from the saved
// stat_time_day minus lookback days, never before start_date, or from
// start_date without a saved day; up to end_date, else lastDay.
func reportRange(cfg Config, saved advertiserState, lastDay time.Time) (since, until time.Time, err error) {
	since, err = cfg.start()
	if err != nil {
		return since, until, err
	}
	if saved.StatTimeDay != "" {
		d, err := parseDate("saved stat_time_day", saved.StatTimeDay)
		if err != nil {
			return since, until, err
		}
		if d = d.AddDate(0, 0, -cfg.lookback()); d.After(since) {
			since = d
		}
	}
	until = lastDay
	end, err := cfg.end()
	if err != nil {
		return since, until, err
	}
	if !end.IsZero() && end.Before(until) {
		until = end
	}
	return since, until, nil
}

// readReport reads a report stream one advertiser at a time, in ascending
// windows of up to d.grain.windowDays days, up to tomorrow (UTC): a report day is a
// day of the advertiser's time zone, which can be ahead of UTC. A window
// refused with code 40067 on its first page is halved; on a later page, whose
// earlier rows are already emitted, it fails the stream. With
// include_deleted_ads_in_reports, a window of an ad-level report is read again
// with the deleted ads filter once the first request has succeeded; any
// error of that request fails the stream. An incremental read saves the state
// of every advertiser after each window.
func (s Source) readReport(ctx context.Context, c *apiClient, cfg Config, d streamDef, cs synclet.ConfiguredStream, state *synclet.InputState, em *synclet.Emitter) error {
	desc := cs.Stream.Descriptor()
	incremental := cs.SyncMode == synclet.SyncModeIncremental
	st := reportState{Advertisers: map[string]advertiserState{}}
	if incremental {
		var err error
		if st, err = loadReportState(desc, state); err != nil {
			return err
		}
	}
	lastDay := s.today().AddDate(0, 0, 1)
	filtering, err := reportFiltering(d, cfg.includeDeleted())
	if err != nil {
		return err
	}
	var deleted string
	if d.deletedAds && cfg.IncludeDeletedAdsInReports {
		if deleted, err = statusFiltering("ad_status", "STATUS_DELETE"); err != nil {
			return err
		}
	}
	emit := func(rec map[string]any) error { return em.Record(desc, rec) }
	for _, adv := range cfg.advertisers() {
		since, until, err := reportRange(cfg, st.Advertisers[adv], lastDay)
		if err != nil {
			return synclet.ConfigError(fmt.Errorf("%s: advertiser %s: %w", d.name, adv, err))
		}
		days := d.grain.windowDays
		for start := since; !start.After(until); {
			end := minTime(start.AddDate(0, 0, days-1), until)
			first, last := start.Format(dateLayout), end.Format(dateLayout)
			err := readWindow(ctx, c, d, adv, filtering, first, last, emit)
			var ae *apiError
			var later *laterPageError
			if errors.As(err, &ae) && ae.code == codeDateRange && days > 1 && !errors.As(err, &later) {
				days /= 2
				continue
			}
			if err != nil {
				return fmt.Errorf("%s: advertiser %s %s..%s: %w", d.name, adv, first, last, err)
			}
			if deleted != "" {
				if err := readWindow(ctx, c, d, adv, deleted, first, last, emit); err != nil {
					return fmt.Errorf("%s: advertiser %s %s..%s: deleted ads: %w", d.name, adv, first, last, err)
				}
			}
			if incremental {
				st.Advertisers[adv] = advertiserState{StatTimeDay: last}
				if err := em.StreamState(desc, st); err != nil {
					return err
				}
			}
			start = end.AddDate(0, 0, 1)
		}
	}
	return nil
}

// reportFiltering returns the filtering parameter of the report requests of
// d: with includeDeleted, its status filter set to STATUS_ALL, since a
// synchronous report leaves out deleted objects by default. It is empty
// without includeDeleted or a status filter.
func reportFiltering(d streamDef, includeDeleted bool) (string, error) {
	if !includeDeleted || d.statusFilter == "" {
		return "", nil
	}
	return statusFiltering(d.statusFilter, "STATUS_ALL")
}

// statusFiltering returns the filtering parameter that keeps the rows whose
// status field is status.
func statusFiltering(field, status string) (string, error) {
	b, err := json.Marshal([]map[string]string{{
		"field_name": field, "filter_type": "IN", "filter_value": jsonList(status),
	}})
	return string(b), err
}

// readWindow calls fn with the record of every report row of one advertiser
// from first to last, both YYYY-MM-DD. A row without stat_time_day or outside
// that range fails the window.
func readWindow(ctx context.Context, c *apiClient, d streamDef, adv, filtering, first, last string, fn func(map[string]any) error) error {
	q := url.Values{
		"advertiser_id": {adv},
		"report_type":   {d.reportType},
		"data_level":    {d.dataLevel},
		"dimensions":    {jsonList(d.reportDimensions()...)},
		"metrics":       {jsonList(slices.Concat(d.metrics, d.attributes)...)},
		"start_date":    {first},
		"end_date":      {last},
	}
	if filtering != "" {
		q.Set("filtering", filtering)
	}
	return c.list(ctx, "report/integrated/get/", q, func(row map[string]any) error {
		rec := reportRecord(d, adv, row)
		raw, ok := rec[d.grain.dimension].(string)
		if !ok || raw == "" {
			return fmt.Errorf("report row has no %s", d.grain.dimension)
		}
		value, day, err := d.grain.parse(raw)
		if err != nil {
			return err
		}
		if day < first || day > last {
			return fmt.Errorf("report row of %s %s is outside the requested window", d.grain.unit, value)
		}
		rec[d.grain.dimension] = value
		return fn(rec)
	})
}

// reportRecord flattens the dimensions and metrics of one report row into a
// record of d with advertiser_id; the time stays as the API sent it.
func reportRecord(d streamDef, adv string, row map[string]any) map[string]any {
	flat := map[string]any{"advertiser_id": adv}
	for _, part := range []string{"metrics", "dimensions"} {
		if m, ok := row[part].(map[string]any); ok {
			for k, v := range m {
				flat[k] = v
			}
		}
	}
	return record(d.fields, flat)
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
