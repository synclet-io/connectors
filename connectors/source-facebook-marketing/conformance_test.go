package main

import (
	"testing"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
	"github.com/synclet-io/synclet-go-sdk/testkit"
)

func TestConformance(t *testing.T) {
	srv, _ := fixtureServer(t, nil)
	src, _ := testSource(srv)
	cfg := testConfig(t, nil)
	broken := testConfig(t, func(c *Config) { c.Credentials[0].AccessToken = "expired-token" })
	var all []string
	for _, d := range streamDefs {
		all = append(all, d.name)
	}

	t.Run("full refresh", func(t *testing.T) {
		testkit.RunSourceSuite(t, src, testkit.SourceSuite{
			Config: cfg, BrokenConfig: broken, Catalog: configured(t, src, synclet.SyncModeFullRefresh, all...),
		})
	})

	t.Run("incremental", func(t *testing.T) {
		testkit.RunSourceSuite(t, src, testkit.SourceSuite{
			Config: cfg, BrokenConfig: broken,
			Catalog: configured(t, src, synclet.SyncModeIncremental, streamAdInsights, streamAccountSpendDaily, streamActivities),
			// An insights read starts lookback_days before the saved
			// date_start, never before start_date; an activities read an
			// hour before the saved event_time.
			Lookback: func(desc synclet.StreamDescriptor, cursor any) (any, error) {
				if desc.Name == streamActivities {
					t, err := time.Parse(time.RFC3339, cursor.(string))
					if err != nil {
						return nil, err
					}
					return t.Add(-activityOverlap).Format(time.RFC3339), nil
				}
				d, err := parseDate("cursor", cursor.(string))
				if err != nil {
					return nil, err
				}
				return max(d.AddDate(0, 0, -defaultLookbackDays).Format(dateLayout), "2026-10-14"), nil
			},
		})
	})
}
