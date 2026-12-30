package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// Read emits every configured stream in catalog order, reading credentials,
// and the accounts and businesses of each, one after another. A credential
// whose read fails is skipped for the rest of the read; the read goes on with
// the other credentials and then fails with an error naming each skipped one.
func (s Source) Read(ctx context.Context, cfg Config, catalog *synclet.ConfiguredCatalog, state *synclet.InputState, em *synclet.Emitter) error {
	if err := cfg.validate(); err != nil {
		return synclet.ConfigError(err)
	}
	creds := cfg.Credentials
	clients := make([]*apiClient, len(creds))
	for i, cr := range creds {
		clients[i] = s.apiClient(cfg, cr.AccessToken)
		// A failed log write fails the next record too, which ends the read.
		clients[i].log = func(msg string) { _ = em.Log(synclet.LogLevelWarn, msg) }
	}
	failed := make([]error, len(creds))
	for _, cs := range catalog.Streams {
		desc := cs.Stream.Descriptor()
		d, ok := streamByName(desc.Name)
		if !ok {
			return synclet.ConfigError(fmt.Errorf("unknown stream %q", desc.Name))
		}
		// The state of an incremental stream is shared by every credential.
		var st incrementalState
		if d.incremental() && cs.SyncMode == synclet.SyncModeIncremental {
			var err error
			if st, err = loadIncrementalState(d, desc, state); err != nil {
				return err
			}
		}
		for i, cr := range creds {
			if failed[i] != nil {
				continue
			}
			err := s.readStream(ctx, clients[i], cfg, cr, d, desc, st, em)
			if err == nil {
				continue
			}
			// With one credential there is nothing else to read.
			var ee *emitError
			if ctx.Err() != nil || errors.As(err, &ee) || len(creds) == 1 {
				return err
			}
			failed[i] = fmt.Errorf("%s: %w", cr.label(i), err)
			if err := em.Log(synclet.LogLevelError, failed[i].Error()+"; its other streams are skipped"); err != nil {
				return err
			}
		}
	}
	return newCredentialsError(failed)
}

// incrementalState is the state of an incremental stream: the field of the
// stream's kind is set. Both are nil for a full refresh.
type incrementalState struct {
	insights   *insightsState
	activities *activitiesState
}

func loadIncrementalState(d streamDef, desc synclet.StreamDescriptor, state *synclet.InputState) (incrementalState, error) {
	var st incrementalState
	switch d.kind {
	case kindInsights:
		loaded, err := loadInsightsState(desc, state)
		if err != nil {
			return st, err
		}
		st.insights = &loaded
	case kindActivities:
		loaded, err := loadActivitiesState(desc, state)
		if err != nil {
			return st, err
		}
		st.activities = &loaded
	}
	return st, nil
}

// readStream reads one stream of one credential.
func (s Source) readStream(ctx context.Context, c *apiClient, cfg Config, cr Credential, d streamDef, desc synclet.StreamDescriptor, st incrementalState, em *synclet.Emitter) error {
	switch d.kind {
	case kindInsights:
		return s.readInsights(ctx, c, cfg, cr.accounts(), d, desc, st.insights, em)
	case kindActivities:
		return s.readActivities(ctx, c, cfg, cr.accounts(), d, desc, st.activities, em)
	case kindAdAccounts:
		return readAdAccounts(ctx, c, cr.accounts(), d, desc, em)
	case kindEdge:
		return s.readEdge(ctx, c, cr.accounts(), d, desc, em)
	case kindBusinessCredits:
		return s.readBusinessCredits(ctx, c, cr.BusinessIDs, d, desc, em)
	}
	return nil
}

// emitError is a message the emitter failed to write. It ends the read: no
// other credential could be emitted either.
type emitError struct{ err error }

func (e *emitError) Error() string { return e.err.Error() }
func (e *emitError) Unwrap() error { return e.err }

// emitted marks a failed write of the emitter as an emitError.
func emitted(err error) error {
	if err == nil {
		return nil
	}
	return &emitError{err: err}
}

// credentialsError is the error of a read some of whose credentials failed.
// It unwraps to each failure, so it is a config error when one of them is: a
// retry cannot fix a credential and would read every other one again.
type credentialsError struct {
	errs  []error
	total int
}

func (e *credentialsError) Error() string {
	msgs := make([]string, len(e.errs))
	for i, err := range e.errs {
		msgs[i] = err.Error()
	}
	return fmt.Sprintf("%d of %d credentials failed, the others were read: %s", len(e.errs), e.total, strings.Join(msgs, "; "))
}

func (e *credentialsError) Unwrap() []error { return e.errs }

// newCredentialsError returns the error of the credentials whose entries of
// failed are set, or nil when none is.
func newCredentialsError(failed []error) error {
	var errs []error
	for _, err := range failed {
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return &credentialsError{errs: errs, total: len(failed)}
}

func fieldsQuery(names []string) url.Values {
	return url.Values{"fields": {strings.Join(names, ",")}}
}

// readAdAccounts reads the object of each account. An account whose business
// Meta refuses to a token without business_management is read again without
// the business fields, with a warning in the log.
func readAdAccounts(ctx context.Context, c *apiClient, accounts []string, d streamDef, desc synclet.StreamDescriptor, em *synclet.Emitter) error {
	for _, acct := range accounts {
		c.begin(d.name + ": account act_" + acct)
		var obj map[string]any
		err := c.get(ctx, "act_"+acct, fieldsQuery(d.requestFields()), &obj)
		if missingPermission(err, businessManagement) {
			msg := fmt.Sprintf("%s: account act_%s is read without business_id and business_name: %v", d.name, acct, err)
			if err := em.Log(synclet.LogLevelWarn, msg); err != nil {
				return emitted(err)
			}
			err = c.get(ctx, "act_"+acct, fieldsQuery(d.withoutPermission(businessManagement).requestFields()), &obj)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", d.name, err)
		}
		currency, _ := obj["currency"].(string)
		if err := em.Record(desc, record(d.fields, obj, currency)); err != nil {
			return emitted(err)
		}
	}
	return nil
}

// readEdge reads the objects of an edge, such as ad sets, of each account.
func (s Source) readEdge(ctx context.Context, c *apiClient, accounts []string, d streamDef, desc synclet.StreamDescriptor, em *synclet.Emitter) error {
	q := fieldsQuery(d.requestFields())
	if d.filtersStatus() {
		statuses, err := json.Marshal(effectiveStatuses)
		if err != nil {
			return err
		}
		q.Set("effective_status", string(statuses))
	}
	for _, acct := range accounts {
		started := s.clock()
		rows := 0
		c.begin(d.name + ": account act_" + acct)
		var currency string
		if d.hasMinorAmounts() {
			var obj struct {
				Currency string `json:"currency"`
			}
			if err := c.get(ctx, "act_"+acct, fieldsQuery([]string{"currency"}), &obj); err != nil {
				return fmt.Errorf("%s: account act_%s currency: %w", d.name, acct, err)
			}
			currency = obj.Currency
		}
		err := c.list(ctx, "act_"+acct+"/"+d.edge, q, func(obj map[string]any) error {
			rows++
			return emitted(em.Record(desc, record(d.fields, obj, currency)))
		})
		if err != nil {
			return fmt.Errorf("%s: %w", d.name, err)
		}
		took := s.clock().Sub(started).Round(time.Second)
		if err := em.Log(synclet.LogLevelInfo, fmt.Sprintf("%s: account act_%s: %d rows in %s; %s", d.name, acct, rows, took, &c.usage)); err != nil {
			return emitted(err)
		}
	}
	return nil
}

// creditRequestFields are the ExtendedCredit fields business_extended_credits
// asks for; amounts and owner_business are objects that become flat fields.
var creditRequestFields = append([]string{
	"id", "credit_type", "legal_entity_name", "liable_biz_name", "owner_business", "owner_business_name",
	"send_bill_to_biz_name", "is_automated_experience", "is_access_revoked",
}, creditAmountPrefixes...)

func (s Source) readBusinessCredits(ctx context.Context, c *apiClient, businesses []string, d streamDef, desc synclet.StreamDescriptor, em *synclet.Emitter) error {
	now := time.Now
	if s.now != nil {
		now = s.now
	}
	readAt := now().UTC().Format(time.RFC3339)
	for _, biz := range businesses {
		c.begin(d.name + ": business " + biz)
		err := c.list(ctx, biz+"/extendedcredits", fieldsQuery(creditRequestFields), func(obj map[string]any) error {
			flat := flattenCredit(obj)
			flat["date_created"] = readAt
			return emitted(em.Record(desc, record(d.fields, flat, "")))
		})
		if err != nil {
			return fmt.Errorf("%s: business %s: %w", d.name, biz, err)
		}
	}
	return nil
}

// flattenCredit turns the CurrencyAmount objects and owner_business of an
// ExtendedCredit into flat fields; amounts may use a comma decimal separator.
func flattenCredit(obj map[string]any) map[string]any {
	flat := map[string]any{}
	for k, v := range obj {
		flat[k] = v
	}
	if owner, ok := obj["owner_business"].(map[string]any); ok {
		flat["owner_business_id"] = owner["id"]
		if _, set := flat["owner_business_name"]; !set {
			flat["owner_business_name"] = owner["name"]
		}
	}
	for _, p := range creditAmountPrefixes {
		amount, ok := obj[p].(map[string]any)
		if !ok {
			continue
		}
		if a, ok := numberText(amount["amount"]); ok {
			if n, ok := parseAmount(a); ok {
				flat[p+"_amount"] = n
			}
		}
		flat[p+"_currency"] = amount["currency"]
		flat[p+"_amount_in_hundredths"] = amount["amount_in_hundredths"]
		flat[p+"_offsetted_amount"] = amount["offsetted_amount"]
	}
	return flat
}
