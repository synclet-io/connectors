package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// activityOverlap is how far before the latest saved event_time an
// incremental read of activities starts again, so that events in the same
// second as the saved one are read too; the primary key drops the repeats.
const activityOverlap = time.Hour

// activityFields are the fields of activities: the AdActivity fields of the
// Graph API reference, the account they were read from and event_key.
var activityFields = []field{
	{name: "account_id", typ: synclet.String, derived: true,
		desc: "ID of the ad account the event was read from, without act_."},
	{name: "event_key", typ: synclet.String, derived: true,
		desc: "SHA-256 (hex) of the event's account_id, event_time, event_type, object_id, object_type, actor_id, application_id and extra_data; identifies the event, since Meta sends no event id."},
	{name: "event_time", typ: synclet.String, format: synclet.DateTime,
		desc: "Time of the event, RFC 3339 in UTC."},
	{name: "event_type", typ: synclet.String,
		desc: "Type of the event as Meta lists it in the AdActivity reference, such as ad_account_update_status, which marks a change of the ad account status."},
	{name: "object_id", typ: synclet.String, desc: "ID of the object the event is about."},
	{name: "object_name", typ: synclet.String, desc: "Name of the object the event is about."},
	{name: "object_type", typ: synclet.String, desc: "Type of the object the event is about, such as ACCOUNT; may be empty."},
	{name: "actor_id", typ: synclet.String, desc: "ID of the user who made the change."},
	{name: "actor_name", typ: synclet.String, desc: "Name of the user who made the change."},
	{name: "application_id", typ: synclet.String, desc: "ID of the app the change was made with."},
	{name: "application_name", typ: synclet.String, desc: "Name of the app the change was made with."},
	{name: "extra_data", typ: synclet.String, desc: "Details of the event: a JSON string, as Meta sends it."},
	{name: "date_time_in_timezone", typ: synclet.String,
		desc: "Time of the event in the account time zone, written in the language of the token's user."},
	{name: "translated_event_type", typ: synclet.String,
		desc: "The event type in words, in the language of the token's user; event_type is the same in every language."},
}

// eventKeyFields are the AdActivity fields event_key is computed from,
// besides account_id: the localized fields and the names are left out, since
// they change with the token's language or a rename while the event does not.
var eventKeyFields = []string{"event_time", "event_type", "object_id", "object_type", "actor_id", "application_id", "extra_data"}

// eventKey returns the SHA-256 (hex) of the canonical JSON of acct and the
// eventKeyFields of obj as Meta sent them: keys in alphabetical order, no
// spaces, HTML characters not escaped, a missing field as null.
func eventKey(acct string, obj map[string]any) (string, error) {
	key := map[string]any{"account_id": acct}
	for _, k := range eventKeyFields {
		key[k] = obj[k]
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	// The encoder writes map keys in alphabetical order and no spaces.
	if err := enc.Encode(key); err != nil {
		return "", err
	}
	sum := sha256.Sum256(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
	return hex.EncodeToString(sum[:]), nil
}

// activitiesState is the STREAM state of activities.
type activitiesState struct {
	Accounts map[string]activityAccountState `json:"accounts"`
}

// activityAccountState is the saved progress of one ad account: the latest
// event_time read, RFC 3339 in UTC.
type activityAccountState struct {
	EventTime string `json:"event_time,omitempty"`
}

func loadActivitiesState(desc synclet.StreamDescriptor, state *synclet.InputState) (activitiesState, error) {
	st := activitiesState{Accounts: map[string]activityAccountState{}}
	raw := state.Stream(desc)
	if raw == nil {
		return st, nil
	}
	var saved activitiesState
	if err := json.Unmarshal(raw, &saved); err != nil {
		return st, synclet.ConfigError(fmt.Errorf("state of %s: %w", desc.Name, err))
	}
	for id, a := range saved.Accounts {
		st.Accounts[stripAct(id)] = a
	}
	return st, nil
}

// savedTime returns the saved event_time of an account, or the zero time
// without one.
func (a activityAccountState) savedTime() (time.Time, error) {
	if a.EventTime == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, a.EventTime)
	if err != nil {
		return time.Time{}, fmt.Errorf("saved event_time %q is not an RFC 3339 time", a.EventTime)
	}
	return t, nil
}

// activitiesRange returns the times to read for one account: from its latest
// saved event_time minus activityOverlap, never before start_date, or from
// start_date 00:00 UTC when latest is zero; up to now, or the end of end_date
// when that is earlier.
func activitiesRange(cfg Config, latest, now time.Time) (since, until time.Time, err error) {
	since, err = cfg.start()
	if err != nil {
		return since, until, err
	}
	if t := latest.Add(-activityOverlap); !latest.IsZero() && t.After(since) {
		since = t
	}
	until = now
	end, err := cfg.end()
	if err != nil {
		return since, until, err
	}
	if !end.IsZero() {
		if next := end.AddDate(0, 0, 1); next.Before(until) {
			until = next
		}
	}
	return since, until, nil
}

// readActivities reads the activity log of accounts, one at a time, with
// since and until in Unix seconds. Events outside the range and repeats of an
// event_key within an account's read are dropped. st is the state of an
// incremental read, saved after each account; it is nil for a full refresh.
func (s Source) readActivities(ctx context.Context, c *apiClient, cfg Config, accounts []string, d streamDef, desc synclet.StreamDescriptor, st *activitiesState, em *synclet.Emitter) error {
	now := s.clock().UTC().Truncate(time.Second)
	for _, acct := range accounts {
		var saved activityAccountState
		if st != nil {
			saved = st.Accounts[acct]
		}
		latest, err := saved.savedTime()
		if err != nil {
			return synclet.ConfigError(fmt.Errorf("%s: account act_%s: %w", d.name, acct, err))
		}
		since, until, err := activitiesRange(cfg, latest, now)
		if err != nil {
			return synclet.ConfigError(fmt.Errorf("%s: account act_%s: %w", d.name, acct, err))
		}
		if since.Before(until) {
			span := since.Format(time.RFC3339) + ".." + until.Format(time.RFC3339)
			started := s.clock()
			events := 0
			c.begin(d.name + ": account act_" + acct)
			seen := map[string]bool{}
			q := fieldsQuery(d.requestFields())
			q.Set("since", strconv.FormatInt(since.Unix(), 10))
			q.Set("until", strconv.FormatInt(until.Unix(), 10))
			err := c.list(ctx, "act_"+acct+"/activities", q, func(obj map[string]any) error {
				raw, _ := obj["event_time"].(string)
				t, err := time.Parse(graphTimeLayout, raw)
				if err != nil {
					return fmt.Errorf("event_time %q is not a Graph API time", raw)
				}
				if t.Before(since) || t.After(until) {
					return nil
				}
				key, err := eventKey(acct, obj)
				if err != nil {
					return err
				}
				if seen[key] {
					return nil
				}
				seen[key] = true
				rec := record(d.fields, obj, "")
				rec["account_id"] = acct
				rec["event_key"] = key
				if t.After(latest) {
					latest = t
				}
				events++
				return emitted(em.Record(desc, rec))
			})
			if err != nil {
				return fmt.Errorf("%s: account act_%s %s: %w", d.name, acct, span, err)
			}
			took := s.clock().Sub(started).Round(time.Second)
			if err := em.Log(synclet.LogLevelInfo, fmt.Sprintf("%s: account act_%s %s: %d events in %s; %s", d.name, acct, span, events, took, &c.usage)); err != nil {
				return emitted(err)
			}
		}
		if st != nil {
			if !latest.IsZero() {
				st.Accounts[acct] = activityAccountState{EventTime: latest.UTC().Format(time.RFC3339)}
			}
			if err := em.StreamState(desc, *st); err != nil {
				return emitted(err)
			}
		}
	}
	return nil
}
