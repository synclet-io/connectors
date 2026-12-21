package main

import (
	"context"
	"slices"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// namespace is the namespace of every stream.
const namespace = "tiktok_marketing"

const (
	streamAdvertisers                 = "advertisers"
	streamCampaigns                   = "campaigns"
	streamAdGroups                    = "ad_groups"
	streamAds                         = "ads"
	streamAdsReportDaily              = "ads_report_daily"
	streamAdsReportByCountry          = "ads_report_by_country_daily"
	streamAdsReportHourly             = "ads_report_hourly"
	streamAdsAudienceReport           = "ads_audience_report_daily"
	streamAdsAudienceReportByPlatform = "ads_audience_report_by_platform_daily"
	streamAdGroupsReportDaily         = "ad_groups_report_daily"
	streamCampaignsReportDaily        = "campaigns_report_daily"
	streamAdvertisersReportDaily      = "advertisers_report_daily"
)

// The report types of the report streams.
const (
	reportBasic    = "BASIC"
	reportAudience = "AUDIENCE"
)

// The time dimensions of the report streams, each the cursor of its streams.
const (
	statTimeDay  = "stat_time_day"
	statTimeHour = "stat_time_hour"
)

// timeGrain is the time dimension of a report stream: its cursor and how
// long a date range one request may cover.
type timeGrain struct {
	dimension  string
	unit       string // day or hour, as error messages name a row's time
	windowDays int
}

var (
	// dayGrain reads windows of up to 30 days; a range the API refuses with
	// code 40067 is halved down to one day.
	dayGrain = timeGrain{dimension: statTimeDay, unit: "day", windowDays: 30}
	// hourGrain reads one day per request, the longest range the API allows
	// with stat_time_hour.
	hourGrain = timeGrain{dimension: statTimeHour, unit: "hour", windowDays: 1}
)

// field returns the schema field of the time dimension: a date, or a
// date-time without a zone.
func (g timeGrain) field() field {
	if g.dimension == statTimeHour {
		return field{name: g.dimension, typ: []synclet.PropType{synclet.String}, format: synclet.DateTime, airbyteType: synclet.TimestampWOTZ}
	}
	return field{name: g.dimension, typ: []synclet.PropType{synclet.String}, format: synclet.Date}
}

type streamKind int

const (
	kindAdvertisers streamKind = iota
	kindEntity
	kindReport
)

// field is one top-level field of a stream's schema; items is the schema of
// the elements of an array field.
type field struct {
	name        string
	typ         []synclet.PropType
	format      synclet.FormatType
	airbyteType synclet.AirbytePropType
	items       map[string]any
}

// streamDef describes one stream and how it is read.
type streamDef struct {
	name   string
	kind   streamKind
	fields []field
	pk     []string
	// path is the get endpoint of a kindEntity stream, and allStatus the
	// secondary_status filter value that includes deleted objects.
	path      string
	allStatus string
	// reportType, dataLevel, dimension, grain and breakdowns are the report
	// request of a kindReport stream: its report_type, data_level, the id
	// dimension, the time dimension and the dimensions after it. metrics are
	// the numeric metrics it asks for, attributes the attribute metrics, and statusFilter
	// the filter that includes deleted objects. It is empty at the ad level,
	// where the API returns no rows for a report with a time dimension and an
	// ad_status filter other than STATUS_NOT_DELETE, and at the advertiser
	// level, which has no such filter. deletedAds marks an ad-level report,
	// whose rows of deleted ads a second request per window reads with
	// include_deleted_ads_in_reports.
	reportType   string
	dataLevel    string
	dimension    string
	grain        timeGrain
	breakdowns   []string
	metrics      []string
	attributes   []string
	statusFilter string
	deletedAds   bool
}

func (d streamDef) incremental() bool { return d.kind == kindReport }

// requestFields returns the schema field names a get request asks for.
func (d streamDef) requestFields() []string {
	names := make([]string, len(d.fields))
	for i, f := range d.fields {
		names[i] = f.name
	}
	return names
}

func (d streamDef) stream() synclet.Stream {
	props := map[synclet.PropertyName]synclet.PropertySpec{}
	for _, f := range d.fields {
		pt := typed(f.typ...)
		pt.AirbyteType = f.airbyteType
		props[synclet.PropertyName(f.name)] = synclet.PropertySpec{PropertyType: pt, Format: f.format, Items: f.items}
	}
	s := synclet.Stream{
		Name:                    d.name,
		Namespace:               namespace,
		JSONSchema:              synclet.ObjectSchema(props),
		SupportedSyncModes:      []synclet.SyncMode{synclet.SyncModeFullRefresh},
		SourceDefinedPrimaryKey: [][]string{},
	}
	for _, k := range d.pk {
		s.SourceDefinedPrimaryKey = append(s.SourceDefinedPrimaryKey, []string{k})
	}
	if d.incremental() {
		s.SupportedSyncModes = append(s.SupportedSyncModes, synclet.SyncModeIncremental)
		s.SourceDefinedCursor = true
		s.DefaultCursorField = []string{d.grain.dimension}
	}
	return s
}

func fields(typ synclet.PropType, names ...string) []field {
	out := make([]field, len(names))
	for i, n := range names {
		out[i] = field{name: n, typ: []synclet.PropType{typ}}
	}
	return out
}

func concat(parts ...[]field) []field { return slices.Concat(parts...) }

// basicMetrics are the metrics of the ad group, campaign and advertiser
// reports.
var basicMetrics = []string{
	"spend", "impressions", "clicks", "ctr", "cpc", "cpm", "reach", "frequency",
	"conversion", "cost_per_conversion", "conversion_rate",
}

// The metrics of the ad-level reports, each set within the next: the audience
// reports, the report by country, the hourly report and the daily report. They
// are the sets the Airbyte TikTok source asks for in its streams of the same
// reports.
var (
	adAudienceMetrics = []string{
		"conversion", "cost_per_conversion", "conversion_rate", "real_time_conversion",
		"real_time_cost_per_conversion", "real_time_conversion_rate", "result", "cost_per_result",
		"result_rate", "real_time_result", "real_time_cost_per_result", "real_time_result_rate", "spend",
		"cpc", "cpm", "impressions", "clicks", "ctr", "reach", "cost_per_1000_reached", "frequency",
		"video_play_actions", "video_watched_2s", "video_watched_6s", "average_video_play",
		"average_video_play_per_user", "video_views_p25", "video_views_p50", "video_views_p75",
		"video_views_p100", "profile_visits", "likes", "comments", "shares", "follows", "clicks_on_music_disc",
	}
	adCountryMetrics = slices.Concat(adAudienceMetrics, []string{
		"secondary_goal_result", "cost_per_secondary_goal_result", "secondary_goal_result_rate",
		"total_purchase_value", "total_onsite_shopping_value", "onsite_shopping", "vta_purchase",
		"vta_conversion", "cta_purchase", "cta_conversion", "total_pageview", "complete_payment",
		"value_per_complete_payment", "total_complete_payment_rate", "profile_visits_rate", "registration",
		"registration_rate", "sales_lead", "sales_lead_rate", "cost_per_app_install", "cost_per_registration",
		"cost_per_sales_lead", "cost_per_total_sales_lead", "cost_per_total_app_event_add_to_cart",
		"total_app_event_add_to_cart", "real_time_app_install", "real_time_app_install_cost", "app_install",
	})
	adHourlyMetrics = slices.Concat(adCountryMetrics, []string{
		"purchase", "purchase_rate", "cost_per_purchase", "engaged_view", "engagements", "paid_engaged_view",
		"engaged_view_through_conversions", "paid_engagement_engaged_view", "engaged_view_15s",
		"paid_engaged_view_15s", "paid_engagement_engaged_view_15s",
	})
	adDailyMetrics = slices.Concat(adHourlyMetrics, []string{
		"web_event_add_to_cart", "page_content_view_events", "onsite_on_web_cart", "onsite_on_web_detail",
		"total_view_content", "total_purchase", "total_sales_lead_value", "on_web_order",
		"total_on_web_order_value", "cost_per_on_web_order", "value_per_on_web_order", "on_web_order_rate",
	})
)

// adAttributes are the attribute metrics of every ad-level report: the ad's
// campaign, ad group, text, placement and app.
var adAttributes = []string{
	"campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name", "ad_text", "placement_type",
	"promotion_type", "tt_app_id", "tt_app_name", "mobile_app_id", "dpa_target_audience_type",
}

// report returns the report stream d with its fields and primary key: the
// advertiser, the dimensions, the attributes as strings and the metrics.
func report(d streamDef) streamDef {
	fs := fields(synclet.String, "advertiser_id")
	if d.dimension != "advertiser_id" {
		fs = append(fs, fields(synclet.String, d.dimension)...)
	}
	d.pk = []string{d.dimension}
	fs = append(fs, fields(synclet.String, d.breakdowns...)...)
	d.pk = append(d.pk, d.breakdowns...)
	fs = append(fs, d.grain.field())
	d.pk = append(d.pk, d.grain.dimension)
	fs = append(fs, fields(synclet.String, d.attributes...)...)
	for _, m := range d.metrics {
		fs = append(fs, field{name: m, typ: []synclet.PropType{synclet.Null, synclet.Number}})
	}
	d.kind, d.fields = kindReport, fs
	return d
}

// reportDimensions returns the dimensions a report request of d asks for.
func (d streamDef) reportDimensions() []string {
	return slices.Concat([]string{d.dimension, d.grain.dimension}, d.breakdowns)
}

func entity(name, path, pk, allStatus string, fs ...[]field) streamDef {
	return streamDef{name: name, kind: kindEntity, path: path, allStatus: allStatus, fields: concat(fs...), pk: []string{pk}}
}

// utmParams is the URL parameters of an ad, a list of {key, value}.
var utmParams = field{
	name: "utm_params", typ: []synclet.PropType{synclet.Array},
	items: map[string]any{"type": "object", "properties": map[string]any{
		"key": map[string]any{"type": "string"}, "value": map[string]any{"type": "string"},
	}},
}

// streamDefs lists every stream in discover order.
var streamDefs = []streamDef{
	{
		name: streamAdvertisers,
		kind: kindAdvertisers,
		fields: concat(
			fields(synclet.String, "advertiser_id", "name", "company", "status", "role", "currency", "timezone",
				"display_timezone", "country", "industry_id", "description"),
			fields(synclet.Number, "balance"),
			fields(synclet.Integer, "create_time"),
		),
		pk: []string{"advertiser_id"},
	},
	entity(streamCampaigns, "campaign/get/", "campaign_id", "CAMPAIGN_STATUS_ALL",
		fields(synclet.String, "campaign_id", "advertiser_id", "campaign_name", "campaign_type", "objective_type",
			"budget_mode", "operation_status", "secondary_status", "create_time", "modify_time"),
		fields(synclet.Number, "budget")),
	entity(streamAdGroups, "adgroup/get/", "adgroup_id", "ADGROUP_STATUS_ALL",
		fields(synclet.String, "adgroup_id", "advertiser_id", "campaign_id", "adgroup_name", "placement_type",
			"budget_mode", "bid_type", "optimization_goal", "billing_event", "schedule_type", "schedule_start_time",
			"schedule_end_time", "operation_status", "secondary_status", "create_time", "modify_time"),
		fields(synclet.Number, "budget", "bid_price")),
	entity(streamAds, "ad/get/", "ad_id", "AD_STATUS_ALL",
		fields(synclet.String, "ad_id", "advertiser_id", "campaign_id", "campaign_name", "adgroup_id", "adgroup_name",
			"ad_name", "ad_format", "creative_type", "ad_text", "call_to_action", "landing_page_url", "operation_status",
			"secondary_status", "create_time", "modify_time"),
		[]field{utmParams}),
	report(streamDef{
		name: streamAdsReportDaily, reportType: reportBasic, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: dayGrain,
		metrics: adDailyMetrics, attributes: adAttributes, deletedAds: true,
	}),
	report(streamDef{
		name: streamAdsReportByCountry, reportType: reportBasic, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: dayGrain,
		breakdowns: []string{"country_code"}, metrics: adCountryMetrics, attributes: adAttributes, deletedAds: true,
	}),
	report(streamDef{
		name: streamAdsReportHourly, reportType: reportBasic, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: hourGrain,
		metrics: adHourlyMetrics, attributes: adAttributes, deletedAds: true,
	}),
	report(streamDef{
		name: streamAdsAudienceReport, reportType: reportAudience, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: dayGrain,
		breakdowns: []string{"gender", "age"}, metrics: adAudienceMetrics, attributes: adAttributes, deletedAds: true,
	}),
	report(streamDef{
		name: streamAdsAudienceReportByPlatform, reportType: reportAudience, dataLevel: "AUCTION_AD", dimension: "ad_id",
		grain: dayGrain, breakdowns: []string{"platform"}, metrics: adAudienceMetrics, attributes: adAttributes,
		deletedAds: true,
	}),
	report(streamDef{
		name: streamAdGroupsReportDaily, reportType: reportBasic, dataLevel: "AUCTION_ADGROUP", dimension: "adgroup_id",
		grain: dayGrain, metrics: basicMetrics, statusFilter: "adgroup_status",
	}),
	report(streamDef{
		name: streamCampaignsReportDaily, reportType: reportBasic, dataLevel: "AUCTION_CAMPAIGN", dimension: "campaign_id",
		grain: dayGrain, metrics: basicMetrics, statusFilter: "campaign_status",
	}),
	report(streamDef{
		name: streamAdvertisersReportDaily, reportType: reportBasic, dataLevel: "AUCTION_ADVERTISER", dimension: "advertiser_id",
		grain: dayGrain, metrics: basicMetrics,
	}),
}

func streamByName(name string) (streamDef, bool) {
	for _, d := range streamDefs {
		if d.name == name {
			return d, true
		}
	}
	return streamDef{}, false
}

// Discover returns every stream; the API has the same streams for every
// advertiser, so nothing is requested.
func (Source) Discover(_ context.Context, cfg Config) (*synclet.Catalog, error) {
	if err := cfg.validate(); err != nil {
		return nil, synclet.ConfigError(err)
	}
	cat := &synclet.Catalog{}
	for _, d := range streamDefs {
		cat.Streams = append(cat.Streams, d.stream())
	}
	return cat, nil
}
