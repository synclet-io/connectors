package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

const (
	// firstPollInterval is the wait before each of the first firstPolls status
	// requests of a report job, pollInterval the wait before every later one.
	firstPollInterval = 5 * time.Second
	firstPolls        = 3
	pollInterval      = 10 * time.Second
	// jobRetries is how many times a failed or skipped report job is created
	// again before its stream fails.
	jobRetries = 3
	// maxJobWait is how long a report job is polled before it counts as stuck
	// and is created again.
	maxJobWait = time.Hour

	statusCompleted = "Job Completed"
	statusFailed    = "Job Failed"
	statusSkipped   = "Job Skipped"
)

// insightsState is the STREAM state of an insights stream.
type insightsState struct {
	Accounts map[string]accountState `json:"accounts"`
}

// accountState is the saved progress of one ad account. DateStart is the last
// day of the latest range read, whether or not it had rows. EndDate, set by hand together with an earlier
// DateStart, ends the next read there to re-sync a past range; it is not
// saved again.
type accountState struct {
	DateStart string `json:"date_start,omitempty"`
	EndDate   string `json:"end_date,omitempty"`
}

func loadInsightsState(desc synclet.StreamDescriptor, state *synclet.InputState) (insightsState, error) {
	st := insightsState{Accounts: map[string]accountState{}}
	raw := state.Stream(desc)
	if raw == nil {
		return st, nil
	}
	var saved insightsState
	if err := json.Unmarshal(raw, &saved); err != nil {
		return st, synclet.ConfigError(fmt.Errorf("state of %s: %w", desc.Name, err))
	}
	for id, a := range saved.Accounts {
		st.Accounts[stripAct(id)] = a
	}
	return st, nil
}

// insightsRange returns the days to read for one account: from the saved
// date_start minus lookback days, never before start_date, or from start_date
// without a saved date; up to the saved end_date, else end_date, else today.
func insightsRange(cfg Config, saved accountState, today time.Time) (since, until time.Time, err error) {
	since, err = cfg.start()
	if err != nil {
		return since, until, err
	}
	if saved.DateStart != "" {
		d, err := parseDate("saved date_start", saved.DateStart)
		if err != nil {
			return since, until, err
		}
		if d = d.AddDate(0, 0, -cfg.lookback()); d.After(since) {
			since = d
		}
	}
	until = today
	end, err := cfg.end()
	if err != nil {
		return since, until, err
	}
	if saved.EndDate != "" {
		if end, err = parseDate("saved end_date", saved.EndDate); err != nil {
			return since, until, err
		}
	}
	if !end.IsZero() && end.Before(until) {
		until = end
	}
	return since, until, nil
}

// insightsWindow returns the days ad_insights_window reads: window_days days
// up to today, or up to end_date when that is earlier, never before
// start_date.
func insightsWindow(cfg Config, today time.Time) (since, until time.Time, err error) {
	start, err := cfg.start()
	if err != nil {
		return since, until, err
	}
	end, err := cfg.end()
	if err != nil {
		return since, until, err
	}
	until = today
	if !end.IsZero() && end.Before(until) {
		until = end
	}
	since = until.AddDate(0, 0, 1-cfg.window())
	if since.Before(start) {
		since = start
	}
	return since, until, nil
}

// readInsights reads an insights stream for accounts, one at a time. st is
// the state of an incremental read, saved with every account after each
// account; it is nil for a full refresh.
func (s Source) readInsights(ctx context.Context, c *apiClient, cfg Config, accounts []string, d streamDef, desc synclet.StreamDescriptor, st *insightsState, em *synclet.Emitter) error {
	today := s.today()
	for _, acct := range accounts {
		var saved accountState
		if st != nil {
			saved = st.Accounts[acct]
		}
		var since, until time.Time
		var err error
		if d.window {
			since, until, err = insightsWindow(cfg, today)
		} else {
			since, until, err = insightsRange(cfg, saved, today)
		}
		if err != nil {
			return synclet.ConfigError(fmt.Errorf("%s: account act_%s: %w", d.name, acct, err))
		}
		read := saved.DateStart
		if !since.After(until) {
			first, last := since.Format(dateLayout), until.Format(dateLayout)
			started := s.clock()
			rows := 0
			c.begin(d.name + ": account act_" + acct)
			err = s.readReport(ctx, c, d, acct, first, last, func(obj map[string]any) error {
				day, _ := obj["date_start"].(string)
				if day < first || day > last {
					return nil
				}
				rows++
				return emitted(em.Record(desc, record(d.fields, obj, "")))
			})
			if err != nil {
				return err
			}
			// The whole range is read, with or without rows: the next read
			// starts lookback days before its last day rather than before the
			// last day with rows, which an idle account would never move.
			read = max(read, last)
			took := s.clock().Sub(started).Round(time.Second)
			if err := em.Log(synclet.LogLevelInfo, fmt.Sprintf("%s: account act_%s %s..%s: %d rows in %s; %s", d.name, acct, first, last, rows, took, &c.usage)); err != nil {
				return emitted(err)
			}
		}
		if st != nil {
			st.Accounts[acct] = accountState{DateStart: read}
			if err := em.StreamState(desc, *st); err != nil {
				return emitted(err)
			}
		}
	}
	return nil
}

// readReport runs an async insights report job for one account and range
// and calls fn with every row. A failed, skipped or stuck job is created
// again up to jobRetries times.
func (s Source) readReport(ctx context.Context, c *apiClient, d streamDef, acct, since, until string, fn func(map[string]any) error) error {
	var status string
	for attempt := 0; attempt <= jobRetries; attempt++ {
		id, st, err := s.runJob(ctx, c, d, acct, since, until)
		if err != nil {
			return fmt.Errorf("%s: account act_%s %s..%s: %w", d.name, acct, since, until, err)
		}
		if st == statusCompleted {
			if err := c.list(ctx, id+"/insights", nil, fn); err != nil {
				return fmt.Errorf("%s: account act_%s %s..%s: %w", d.name, acct, since, until, err)
			}
			return nil
		}
		status = st
	}
	return fmt.Errorf("%s: account act_%s %s..%s: report job ended with %q %d times", d.name, acct, since, until, status, jobRetries+1)
}

// runJob creates a report job and polls it until it fails, is skipped, or is
// completed at 100 percent, and returns its id and last status.
func (s Source) runJob(ctx context.Context, c *apiClient, d streamDef, acct, since, until string) (string, string, error) {
	timeRange, err := json.Marshal(map[string]string{"since": since, "until": until})
	if err != nil {
		return "", "", err
	}
	increment := "1"
	if d.window {
		increment = "all_days"
	}
	form := url.Values{
		"level":          {d.level},
		"time_increment": {increment},
		"time_range":     {string(timeRange)},
		"fields":         {strings.Join(d.requestFields(), ",")},
	}
	if len(d.breakdowns) > 0 {
		form.Set("breakdowns", strings.Join(d.breakdowns, ","))
	}
	var created struct {
		ReportRunID string `json:"report_run_id"`
	}
	if err := c.post(ctx, "act_"+acct+"/insights", form, &created); err != nil {
		return "", "", err
	}
	if created.ReportRunID == "" {
		return "", "", fmt.Errorf("report job created without a report_run_id")
	}
	var waited time.Duration
	for poll := 0; waited < maxJobWait; poll++ {
		interval := pollInterval
		if poll < firstPolls {
			interval = firstPollInterval
		}
		if err := c.wait(ctx, interval); err != nil {
			return "", "", err
		}
		waited += interval
		var run struct {
			Status  string `json:"async_status"`
			Percent int    `json:"async_percent_completion"`
		}
		q := url.Values{"fields": {"async_status,async_percent_completion"}}
		if err := c.get(ctx, created.ReportRunID, q, &run); err != nil {
			return "", "", err
		}
		switch {
		case run.Status == statusCompleted && run.Percent == 100,
			run.Status == statusFailed, run.Status == statusSkipped:
			return created.ReportRunID, run.Status, nil
		}
	}
	return created.ReportRunID, "not completed after polling", nil
}
