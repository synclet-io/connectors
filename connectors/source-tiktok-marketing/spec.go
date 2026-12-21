package main

import (
	"context"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// booleanType is the JSON schema boolean type, which the SDK has no constant for.
const booleanType synclet.PropType = "boolean"

func order(n int) *int { return &n }

func typed(t ...synclet.PropType) synclet.PropertyType {
	return synclet.PropertyType{Type: synclet.PropTypes(t)}
}

// Spec returns the connector's capabilities and configuration schema.
func (Source) Spec(_ context.Context) (*synclet.ConnectorSpecification, error) {
	return &synclet.ConnectorSpecification{
		DocumentationURL:    "https://github.com/synclet-io/connectors/tree/main/connectors/source-tiktok-marketing",
		SupportsIncremental: true,
		ProtocolVersion:     "0.5.2",
		SupportedDestinationSyncModes: []synclet.DestinationSyncMode{
			synclet.DestinationSyncModeOverwrite,
			synclet.DestinationSyncModeAppend,
			synclet.DestinationSyncModeAppendDedup,
		},
		ConnectionSpecification: synclet.ConnectionSpecification{
			Title:       "TikTok Marketing Source Spec",
			Description: "Reads TikTok advertisers, campaigns, ad groups, ads, daily BASIC reports, also by country, an hourly ad report and daily ad AUDIENCE reports from the TikTok Business API.",
			Type:        "object",
			Required:    []synclet.PropertyName{"access_token", "advertiser_ids", "start_date"},
			Properties: synclet.Properties{Properties: map[synclet.PropertyName]synclet.PropertySpec{
				"access_token": {
					Title:        "Access Token",
					Description:  "Long-lived access token of a TikTok Business API app. It is sent in the Access-Token header.",
					PropertyType: typed(synclet.String), IsSecret: true, Order: order(0),
				},
				"advertiser_ids": {
					Title:        "Advertiser IDs",
					Description:  "Advertisers to read; each must be authorised for the access token.",
					PropertyType: typed(synclet.Array), Items: map[string]any{"type": "string", "pattern": "^[0-9]+$"},
					Examples: []string{"1234567890123456789"}, Order: order(1),
				},
				"start_date": {
					Title:        "Start Date",
					Description:  "First day, YYYY-MM-DD, whose reports are read.",
					PropertyType: typed(synclet.String), Format: synclet.Date, Examples: []string{"2026-01-01"}, Order: order(2),
				},
				"end_date": {
					Title:        "End Date",
					Description:  "Last day, YYYY-MM-DD, whose reports are read; empty reads up to tomorrow (UTC), the current day of every advertiser time zone.",
					PropertyType: typed(synclet.String), Format: synclet.Date, Order: order(3),
				},
				"lookback_days": {
					Title:        "Lookback Days",
					Description:  "Days, 0 to 30, before the saved stat_time_day an incremental report read starts again, since TikTok still updates recent days.",
					PropertyType: typed(synclet.Integer), Default: defaultLookbackDays, Order: order(4),
				},
				"include_deleted": {
					Title:        "Include Deleted",
					Description:  "Read deleted campaigns, ad groups and ads, and the ad group and campaign report rows of deleted objects. Ad-level reports leave deleted ads out.",
					PropertyType: typed(booleanType), Default: true, Order: order(5),
				},
				"include_deleted_ads_in_reports": {
					Title:        "Include Deleted Ads In Reports",
					Description:  "Ad-level reports leave out ads deleted by the time they are read; with this field a second request per report window reads them.",
					PropertyType: typed(booleanType), Default: false, Order: order(6),
				},
			}},
		},
	}, nil
}
