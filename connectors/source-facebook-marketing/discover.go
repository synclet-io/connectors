package main

import (
	"context"
	"slices"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// namespace is the namespace of every stream.
const namespace = "facebook_marketing"

// boolean is the JSON schema boolean type, which the SDK has no constant for.
const boolean synclet.PropType = "boolean"

const (
	streamAdInsights          = "ad_insights"
	streamAdInsightsAge       = "ad_insights_age"
	streamAdInsightsAgeGender = "ad_insights_age_gender"
	streamAdInsightsCountry   = "ad_insights_country"
	streamAdInsightsPlatform  = "ad_insights_platform"
	streamAdInsightsHourly    = "ad_insights_hourly"
	streamAdInsightsWindow    = "ad_insights_window"
	streamAccountSpendDaily   = "account_spend_daily"
	streamBusinessCredits     = "business_extended_credits"
	streamAdAccounts          = "ad_accounts"
	streamCampaigns           = "campaigns"
	streamAdSets              = "adsets"
	streamAds                 = "ads"
	streamAdCreatives         = "ad_creatives"
	streamActivities          = "activities"
)

type streamKind int

const (
	kindInsights streamKind = iota
	kindAdAccounts
	kindEdge
	kindBusinessCredits
	kindActivities
)

// field is one top-level field of a stream's schema.
type field struct {
	name   string
	typ    synclet.PropType
	format synclet.FormatType
	desc   string
	// request is the field the API is asked for, such as creative{id}, and
	// path where its value is in the response, such as creative.id; both
	// default to name.
	request string
	path    []string
	// none are values of the API that mean the field is not set, such as
	// "0" for a budget; the record has null for them.
	none []string
	// minor marks an amount in the smallest unit of the account currency;
	// the stream also has <name>_amount, the same amount as a decimal number.
	minor bool
	// derived marks a field the connector computes, not requested.
	derived bool
	// permission is a permission besides ads_read that Meta requires for the
	// field; a token without it reads the stream without the field.
	permission string
}

// streamDef describes one stream and how it is read.
type streamDef struct {
	name   string
	kind   streamKind
	fields []field
	pk     []string
	// level and breakdowns are the insights request of a kindInsights stream.
	level      string
	breakdowns []string
	// window marks a kindInsights stream read as one row for the last
	// window_days days instead of a row for each day.
	window bool
	// edge is the ad account edge a kindEdge stream lists.
	edge string
}

func (d streamDef) incremental() bool {
	return (d.kind == kindInsights && !d.window) || d.kind == kindActivities
}

// cursorField is the source-defined cursor of an incremental stream.
func (d streamDef) cursorField() string {
	if d.kind == kindActivities {
		return "event_time"
	}
	return "date_start"
}

// requestFields returns the fields a request asks the API for: every schema
// field but the breakdowns, date_start and date_stop, which the API adds on
// its own, and the fields the connector computes.
func (d streamDef) requestFields() []string {
	var names []string
	for _, f := range d.fields {
		if f.derived || f.name == "date_start" || f.name == "date_stop" || slices.Contains(d.breakdowns, f.name) {
			continue
		}
		r := f.request
		if r == "" {
			r = f.name
		}
		if !slices.Contains(names, r) {
			names = append(names, r)
		}
	}
	return names
}

// withoutPermission returns the stream without the fields that require
// permission.
func (d streamDef) withoutPermission(permission string) streamDef {
	d.fields = slices.DeleteFunc(slices.Clone(d.fields), func(f field) bool { return f.permission == permission })
	return d
}

// hasMinorAmounts says whether the stream has amounts in the smallest
// currency unit, whose decimal amounts need the account currency.
func (d streamDef) hasMinorAmounts() bool {
	return slices.ContainsFunc(d.fields, func(f field) bool { return f.minor })
}

func (d streamDef) stream() synclet.Stream {
	props := map[synclet.PropertyName]synclet.PropertySpec{}
	for _, f := range d.fields {
		props[synclet.PropertyName(f.name)] = synclet.PropertySpec{Description: f.desc, PropertyType: typed(f.typ), Format: f.format}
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
		s.DefaultCursorField = []string{d.cursorField()}
	}
	return s
}

func fields(typ synclet.PropType, names ...string) []field {
	out := make([]field, len(names))
	for i, n := range names {
		out[i] = field{name: n, typ: typ}
	}
	return out
}

func timeFields(names ...string) []field {
	out := make([]field, len(names))
	for i, n := range names {
		out[i] = field{name: n, typ: synclet.String, format: synclet.DateTime}
	}
	return out
}

func concat(parts ...[]field) []field { return slices.Concat(parts...) }

// described sets desc of a field.
func described(f field, desc string) field {
	f.desc = desc
	return f
}

// ref is a field read from a linked object, such as creative_id from
// creative{id}.
func ref(name, request string, path ...string) field {
	return field{name: name, typ: synclet.String, request: request, path: path}
}

// businessManagement is the permission Meta requires for the business of an ad
// account.
const businessManagement = "business_management"

// businessRef is a field of the business that owns an ad account.
func businessRef(name, key, desc string) field {
	f := described(ref(name, "business{id,name}", "business", key), desc+" Null when the token lacks "+businessManagement+".")
	f.permission = businessManagement
	return f
}

// unsetBudget are the values Meta sends for a budget or spend cap that is
// not set: 0, and for a campaign spend cap also the value that removes it.
var unsetBudget = []string{"0", "922337203685478"}

// minorAmount is an amount in the smallest unit of the account currency, such
// as cents for USD, followed by the same amount as a decimal number. Values of
// none become null in both.
func minorAmount(name, meaning string, none ...string) []field {
	return []field{
		{name: name, typ: synclet.Integer, minor: true, none: none,
			desc: meaning + ", in the smallest unit of the account currency, such as cents for USD."},
		{name: name + "_amount", typ: synclet.Number, derived: true,
			desc: meaning + ", as a decimal number in the account currency."},
	}
}

// budgetFields are the budget fields of a campaign or an ad set; a budget
// set on the other level is null.
func budgetFields(level string) []field {
	return concat(
		minorAmount("daily_budget", "Daily budget of the "+level+"; null when it has none", unsetBudget...),
		minorAmount("lifetime_budget", "Lifetime budget of the "+level+"; null when it has none", unsetBudget...),
		minorAmount("budget_remaining", "Budget the "+level+" has left"),
		[]field{described(field{name: "bid_strategy", typ: synclet.String},
			"Bid strategy, such as LOWEST_COST_WITHOUT_CAP or COST_CAP.")},
	)
}

// hourlyBreakdown is the breakdown of ad_insights_hourly.
const hourlyBreakdown = "hourly_stats_aggregated_by_advertiser_time_zone"

// videoFields are the video metrics of the insights streams.
var videoFields = fields(synclet.Array, "video_play_actions",
	"video_avg_time_watched_actions", "video_continuous_2_sec_watched_actions",
	"video_p25_watched_actions", "video_p50_watched_actions", "video_p75_watched_actions", "video_p100_watched_actions")

// adInsightsFields are the fields of ad_insights and its breakdown streams.
var adInsightsFields = concat(
	fields(synclet.String, "account_id", "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name"),
	fields(synclet.String, "date_start"),
	fields(synclet.Number, "spend"),
	fields(synclet.Integer, "clicks", "unique_clicks", "impressions", "unique_inline_link_clicks", "inline_link_clicks"),
	fields(synclet.Array, "cost_per_thruplay", "actions", "unique_outbound_clicks"),
	videoFields,
)

func adInsights(name string, breakdowns ...string) streamDef {
	fs := adInsightsFields
	// Meta has no reach with hourly breakdowns: it sends 0, not the reach.
	if !slices.Contains(breakdowns, hourlyBreakdown) {
		fs = concat(fs, []field{described(field{name: "reach", typ: synclet.Integer},
			"People who saw the ad at least once.")})
	}
	return streamDef{
		name:       name,
		kind:       kindInsights,
		fields:     concat(fs, fields(synclet.String, breakdowns...)),
		pk:         append([]string{"account_id", "ad_id", "date_start"}, breakdowns...),
		level:      "ad",
		breakdowns: breakdowns,
	}
}

// windowDescriptions describe the fields of ad_insights_window that differ
// from those of ad_insights: people are counted once for the whole window.
var windowDescriptions = map[string]string{
	"date_start":                "First day of the window, YYYY-MM-DD.",
	"reach":                     "People who saw the ad at least once in the whole window, not a sum of days.",
	"unique_clicks":             "People who clicked the ad in the whole window, not a sum of days.",
	"unique_inline_link_clicks": "People who clicked a link of the ad in the whole window, not a sum of days.",
	"unique_outbound_clicks":    "People who clicked a link of the ad that leads off Meta in the whole window, not a sum of days.",
}

// adInsightsWindow is ad_insights with one row per ad for the whole window.
func adInsightsWindow() streamDef {
	d := adInsights(streamAdInsightsWindow)
	d.window = true
	d.fields = slices.Clone(d.fields)
	for i, f := range d.fields {
		if desc, ok := windowDescriptions[f.name]; ok {
			d.fields[i].desc = desc
		}
	}
	d.fields = append(d.fields, described(field{name: "date_stop", typ: synclet.String}, "Last day of the window, YYYY-MM-DD."))
	return d
}

// creditAmountPrefixes are the CurrencyAmount fields of an extended credit;
// each becomes four flat fields.
var creditAmountPrefixes = []string{"balance", "credit_available", "online_max_balance", "max_balance", "allocated_amount"}

// creditAmountMeanings say what each CurrencyAmount of an extended credit is.
var creditAmountMeanings = map[string]string{
	"balance":            "Amount spent on the credit line by the business and its child ad accounts",
	"credit_available":   "Credit still available to the business",
	"online_max_balance": "Raw credit limit of the whole business",
	"max_balance":        "Credit limit available to this business",
	"allocated_amount":   "Credit granted from this line to other businesses",
}

// creditFieldDescriptions describe the flat fields of an extended credit
// that are not amounts.
var creditFieldDescriptions = map[string]string{
	"id":                      "ID of the extended credit line.",
	"credit_type":             "Kind of extended credit, such as ADS_BUSINESS or ADS_SEQUENTIAL.",
	"legal_entity_name":       "Legal entity that owns the credit line.",
	"liable_biz_name":         "Business liable for payment when the line is the payment method.",
	"owner_business_id":       "ID of the business responsible for paying the credit line.",
	"owner_business_name":     "Name of the business responsible for paying the credit line.",
	"send_bill_to_biz_name":   "Business billed when the line is the payment method.",
	"date_created":            "Time of the read that emitted the record, RFC 3339.",
	"is_automated_experience": "Whether the credit line uses the fully automated experience.",
	"is_access_revoked":       "Whether the owner revoked access to a credit line shared earlier.",
}

func creditFields() []field {
	var fs []field
	for _, p := range creditAmountPrefixes {
		m := creditAmountMeanings[p]
		fs = append(fs,
			field{name: p + "_amount", typ: synclet.Number, desc: m + ", as a decimal number."},
			field{name: p + "_currency", typ: synclet.String, desc: m + ": ISO 4217 currency code."},
			field{name: p + "_amount_in_hundredths", typ: synclet.String, desc: m + ", in hundredths of the currency unit."},
			field{name: p + "_offsetted_amount", typ: synclet.String, desc: m + ", in the currency's smallest unit."},
		)
	}
	plain := concat(
		fields(synclet.String, "credit_type", "legal_entity_name", "liable_biz_name", "owner_business_id",
			"owner_business_name", "send_bill_to_biz_name", "id", "date_created"),
		fields(boolean, "is_automated_experience", "is_access_revoked"),
	)
	for _, f := range plain {
		f.desc = creditFieldDescriptions[f.name]
		fs = append(fs, f)
	}
	return fs
}

func edge(name, edge string, fs ...[]field) streamDef {
	return streamDef{name: name, kind: kindEdge, edge: edge, fields: concat(fs...), pk: []string{"id"}}
}

// effectiveStatuses are the statuses campaigns, adsets and ads are read
// with: every one but DELETED, which these edges cannot return. Without the
// filter Meta leaves out ARCHIVED.
var effectiveStatuses = []string{
	"ACTIVE", "PAUSED", "PENDING_REVIEW", "DISAPPROVED", "PREAPPROVED", "PENDING_BILLING_INFO",
	"CAMPAIGN_PAUSED", "ARCHIVED", "ADSET_PAUSED", "IN_PROCESS", "WITH_ISSUES",
}

// filtersStatus says whether a stream's edge is read with effectiveStatuses.
func (d streamDef) filtersStatus() bool {
	return d.kind == kindEdge && d.edge != "adcreatives"
}

// streamDefs lists every stream in discover order.
var streamDefs = []streamDef{
	adInsights(streamAdInsights),
	adInsights(streamAdInsightsAge, "age"),
	adInsights(streamAdInsightsAgeGender, "age", "gender"),
	adInsights(streamAdInsightsCountry, "country"),
	adInsights(streamAdInsightsPlatform, "publisher_platform", "platform_position"),
	adInsights(streamAdInsightsHourly, hourlyBreakdown),
	adInsightsWindow(),
	{
		name: streamAccountSpendDaily,
		kind: kindInsights,
		fields: concat(
			fields(synclet.String, "account_id", "account_currency"),
			fields(synclet.String, "date_start"),
			fields(synclet.Number, "spend"),
			fields(synclet.Integer, "impressions", "clicks", "inline_link_clicks"),
			[]field{
				described(field{name: "reach", typ: synclet.Integer},
					"People who saw any ad of the account at least once on the day."),
				described(field{name: "frequency", typ: synclet.Number},
					"Average number of times each person saw an ad of the account on the day."),
				described(field{name: "cpc", typ: synclet.Number}, "Average cost of a click (all), in the account currency."),
				described(field{name: "cpm", typ: synclet.Number}, "Average cost of 1,000 impressions, in the account currency."),
				described(field{name: "ctr", typ: synclet.Number}, "Clicks (all) as a percentage of impressions."),
			},
			fields(synclet.Array, "outbound_clicks", "actions", "action_values"),
			videoFields,
		),
		pk:    []string{"account_id", "date_start"},
		level: "account",
	},
	{name: streamBusinessCredits, kind: kindBusinessCredits, fields: creditFields(), pk: []string{"id"}},
	{
		name: streamAdAccounts,
		kind: kindAdAccounts,
		fields: concat(
			fields(synclet.String, "id", "account_id", "name", "currency", "timezone_name"),
			fields(synclet.Integer, "account_status"),
			timeFields("created_time"),
			minorAmount("spend_cap", "Spending limit of the account; null when it has none", "0"),
			minorAmount("amount_spent", "Amount spent with respect to spend_cap, or in total without one"),
			minorAmount("balance", "Bill amount due"),
			[]field{
				described(field{name: "disable_reason", typ: synclet.Integer},
					"Why the account is disabled: 0 none, 1 ads integrity policy, 3 risk payment, and so on, as Meta lists them."),
				businessRef("business_id", "id", "ID of the business that owns the account."),
				businessRef("business_name", "name", "Name of the business that owns the account."),
				described(field{name: "timezone_offset_hours_utc", typ: synclet.Number}, "Offset of the account time zone from UTC, in hours."),
			},
		),
		pk: []string{"id"},
	},
	edge(streamCampaigns, "campaigns",
		fields(synclet.String, "id", "account_id", "name", "status", "effective_status", "objective"),
		timeFields("created_time", "updated_time"),
		budgetFields("campaign"),
		minorAmount("spend_cap", "Spend cap of the campaign; null when it has none", unsetBudget...),
		timeFields("start_time", "stop_time")),
	edge(streamAdSets, "adsets",
		fields(synclet.String, "id", "account_id", "campaign_id", "name", "status", "effective_status"),
		timeFields("created_time", "updated_time"),
		budgetFields("ad set"),
		timeFields("start_time", "end_time")),
	edge(streamAds, "ads",
		fields(synclet.String, "id", "account_id", "campaign_id", "adset_id", "name", "status", "effective_status"),
		timeFields("created_time", "updated_time"),
		[]field{
			described(ref("creative_id", "creative{id}", "creative", "id"), "ID of the ad creative."),
			described(field{name: "ad_review_feedback", typ: synclet.Object},
				"Review feedback of a rejected ad: global and placement_specific reasons, as Meta sends it."),
			described(field{name: "issues_info", typ: synclet.Array},
				"Issues that keep the ad from delivering, as Meta sends them."),
		}),
	edge(streamAdCreatives, "adcreatives",
		fields(synclet.String, "id", "account_id", "name", "title", "body", "object_type", "thumbnail_url")),
	{name: streamActivities, kind: kindActivities, fields: activityFields, pk: []string{"account_id", "event_key"}},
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
// account, so nothing is requested.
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
