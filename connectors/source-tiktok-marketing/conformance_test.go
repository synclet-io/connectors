package main

import (
	"testing"

	synclet "github.com/synclet-io/synclet-go-sdk"
	"github.com/synclet-io/synclet-go-sdk/testkit"
)

func TestConformance(t *testing.T) {
	srv, _ := fixtureServer(t, nil)
	src, _ := testSource(srv)
	cfg := testConfig(t, nil)
	broken := testConfig(t, func(c *Config) { c.AccessToken = "expired-token" })
	var all, reports []string
	for _, d := range streamDefs {
		all = append(all, d.name)
		if d.incremental() {
			reports = append(reports, d.name)
		}
	}

	t.Run("full refresh", func(t *testing.T) {
		testkit.RunSourceSuite(t, src, testkit.SourceSuite{
			Config: cfg, BrokenConfig: broken, Catalog: configured(t, src, synclet.SyncModeFullRefresh, all...),
		})
	})

	t.Run("incremental", func(t *testing.T) {
		testkit.RunSourceSuite(t, src, testkit.SourceSuite{
			Config: cfg, BrokenConfig: broken,
			Catalog: configured(t, src, synclet.SyncModeIncremental, reports...),
			// A read starts lookback_days before the saved day, never before
			// start_date: the start of that day for stat_time_hour.
			Lookback: func(desc synclet.StreamDescriptor, cursor any) (any, error) {
				v := cursor.(string)
				d, err := parseDate("cursor", v[:min(len(v), len(dateLayout))])
				if err != nil {
					return nil, err
				}
				from := max(d.AddDate(0, 0, -defaultLookbackDays).Format(dateLayout), testStartDate)
				if desc.Name == streamAdsReportHourly {
					return from + "T00:00:00", nil
				}
				return from, nil
			},
		})
	})
}
