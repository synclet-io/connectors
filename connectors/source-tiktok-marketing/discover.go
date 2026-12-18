package main

import (
	"context"
	"slices"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// namespace is the namespace of every stream.
const namespace = "tiktok_marketing"

const (
	streamAdvertisers            = "advertisers"
	streamCampaigns              = "campaigns"
	streamAdGroups               = "ad_groups"
	streamAds                    = "ads"
	streamAdsReportDaily         = "ads_report_daily"
	streamAdsReportByCountry     = "ads_report_by_country_daily"
	streamAdsReportHourly        = "ads_report_hourly"
	streamAdGroupsReportDaily    = "ad_groups_report_daily"
	streamCampaignsReportDaily   = "campaigns_report_daily"
	streamAdvertisersReportDaily = "advertisers_report_daily"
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
	// dataLevel, dimension, grain and breakdown are the report request of a
	// kindReport stream: its data_level, the id dimension, the time
	// dimension and an optional third dimension. attributes are the
	// attribute metrics it asks for next to reportMetrics, and statusFilter
	// the filter that includes deleted objects. It is empty at the ad level,
	// where the API returns no rows for a report with a time dimension and an
	// ad_status filter other than STATUS_NOT_DELETE, and at the advertiser
	// level, which has no such filter.
	dataLevel    string
	dimension    string
	grain        timeGrain
	breakdown    string
	attributes   []string
	statusFilter string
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

// reportMetrics are the metrics every report stream asks for.
var reportMetrics = []string{
	"spend", "impressions", "clicks", "ctr", "cpc", "cpm", "reach", "frequency",
	"conversion", "cost_per_conversion", "conversion_rate",
}

// report returns the report stream d with its fields and primary key: the
// advertiser, the dimensions, the attributes as strings and the metrics.
func report(d streamDef) streamDef {
	fs := fields(synclet.String, "advertiser_id")
	if d.dimension != "advertiser_id" {
		fs = append(fs, fields(synclet.String, d.dimension)...)
	}
	d.pk = []string{d.dimension}
	if d.breakdown != "" {
		fs = append(fs, fields(synclet.String, d.breakdown)...)
		d.pk = append(d.pk, d.breakdown)
	}
	fs = append(fs, d.grain.field())
	d.pk = append(d.pk, d.grain.dimension)
	fs = append(fs, fields(synclet.String, d.attributes...)...)
	for _, m := range reportMetrics {
		fs = append(fs, field{name: m, typ: []synclet.PropType{synclet.Null, synclet.Number}})
	}
	d.kind, d.fields = kindReport, fs
	return d
}

// reportDimensions returns the dimensions a report request of d asks for.
func (d streamDef) reportDimensions() []string {
	dims := []string{d.dimension, d.grain.dimension}
	if d.breakdown != "" {
		dims = append(dims, d.breakdown)
	}
	return dims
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
	report(streamDef{name: streamAdsReportDaily, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: dayGrain}),
	report(streamDef{
		name: streamAdsReportByCountry, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: dayGrain, breakdown: "country_code",
		attributes: []string{"campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name"},
	}),
	report(streamDef{name: streamAdsReportHourly, dataLevel: "AUCTION_AD", dimension: "ad_id", grain: hourGrain}),
	report(streamDef{
		name: streamAdGroupsReportDaily, dataLevel: "AUCTION_ADGROUP", dimension: "adgroup_id", grain: dayGrain,
		statusFilter: "adgroup_status",
	}),
	report(streamDef{
		name: streamCampaignsReportDaily, dataLevel: "AUCTION_CAMPAIGN", dimension: "campaign_id", grain: dayGrain,
		statusFilter: "campaign_status",
	}),
	report(streamDef{name: streamAdvertisersReportDaily, dataLevel: "AUCTION_ADVERTISER", dimension: "advertiser_id", grain: dayGrain}),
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
