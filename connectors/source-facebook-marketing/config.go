package main

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	dateLayout          = "2006-01-02"
	defaultLookbackDays = 28
)

// Header is an extra HTTP header sent with every Graph API request.
type Header struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Credential is an access token with the ad accounts and businesses it reads.
type Credential struct {
	Name        string   `json:"name"`
	AccessToken string   `json:"access_token"`
	AccountIDs  []string `json:"account_ids"`
	BusinessIDs []string `json:"business_ids"`
}

// label names the credential in errors: by its name, else by its index in
// credentials.
func (c Credential) label(i int) string {
	if c.Name != "" {
		return fmt.Sprintf("credentials %q", c.Name)
	}
	return fmt.Sprintf("credentials[%d]", i)
}

// accounts returns the credential's ad account ids without the act_ prefix.
func (c Credential) accounts() []string {
	ids := make([]string, len(c.AccountIDs))
	for i, id := range c.AccountIDs {
		ids[i] = stripAct(id)
	}
	return ids
}

// Config is the connector configuration. AccessToken, AccountIDs and
// BusinessIDs are one credential; Credentials lists several, each with its
// own token. A configuration sets one form or the other.
type Config struct {
	AccessToken     string       `json:"access_token,omitempty"`
	AccountIDs      []string     `json:"account_ids,omitempty"`
	BusinessIDs     []string     `json:"business_ids,omitempty"`
	Credentials     []Credential `json:"credentials,omitempty"`
	StartDate       string       `json:"start_date"`
	EndDate         string       `json:"end_date"`
	LookbackDays    *int         `json:"lookback_days"`
	GraphAPIBaseURL string       `json:"graph_api_base_url"`
	GraphAPIHeaders []Header     `json:"graph_api_headers"`
}

// credentials returns the credentials to read: Credentials, or the one made
// of AccessToken, AccountIDs and BusinessIDs.
func (c Config) credentials() []Credential {
	if len(c.Credentials) > 0 {
		return c.Credentials
	}
	return []Credential{{AccessToken: c.AccessToken, AccountIDs: c.AccountIDs, BusinessIDs: c.BusinessIDs}}
}

func (c Config) validate() error {
	var errs []error
	if len(c.Credentials) > 0 && (c.AccessToken != "" || len(c.AccountIDs) > 0 || len(c.BusinessIDs) > 0) {
		errs = append(errs, errors.New("set credentials or access_token with account_ids and business_ids, not both"))
	}
	names := map[string]bool{}
	accountOwner := map[string]string{}
	businessOwner := map[string]string{}
	for i, cr := range c.credentials() {
		// Errors of the top-level credential name no credential.
		prefix, label := "", ""
		if len(c.Credentials) > 0 {
			label = cr.label(i)
			prefix = label + ": "
		}
		if cr.Name != "" {
			if names[cr.Name] {
				errs = append(errs, fmt.Errorf("%sname %q is used by another credential", prefix, cr.Name))
			}
			names[cr.Name] = true
		}
		if cr.AccessToken == "" {
			errs = append(errs, fmt.Errorf("%saccess_token is required", prefix))
		}
		if len(cr.AccountIDs) == 0 {
			errs = append(errs, fmt.Errorf("%saccount_ids needs at least one ad account id", prefix))
		}
		for _, id := range cr.AccountIDs {
			acct := stripAct(id)
			if !isDigits(acct) {
				errs = append(errs, fmt.Errorf("%saccount id %q is not a number, with or without the act_ prefix", prefix, id))
				continue
			}
			if owner, ok := accountOwner[acct]; ok {
				errs = append(errs, listedTwice(prefix, "ad account act_"+acct, owner, label))
			}
			accountOwner[acct] = label
		}
		for _, id := range cr.BusinessIDs {
			if !isDigits(id) {
				errs = append(errs, fmt.Errorf("%sbusiness id %q is not a number", prefix, id))
				continue
			}
			if owner, ok := businessOwner[id]; ok {
				errs = append(errs, listedTwice(prefix, "business "+id, owner, label))
			}
			businessOwner[id] = label
		}
	}
	start, err := c.start()
	if err != nil {
		errs = append(errs, err)
	}
	end, err := c.end()
	switch {
	case err != nil:
		errs = append(errs, err)
	case !end.IsZero() && !start.IsZero() && end.Before(start):
		errs = append(errs, fmt.Errorf("end_date %s is before start_date %s", c.EndDate, c.StartDate))
	}
	if c.LookbackDays != nil && *c.LookbackDays < 0 {
		errs = append(errs, fmt.Errorf("lookback_days %d is negative", *c.LookbackDays))
	}
	if c.GraphAPIBaseURL != "" {
		u, err := url.Parse(c.GraphAPIBaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("graph_api_base_url %q is not an http(s) URL", c.GraphAPIBaseURL))
		}
	}
	for i, h := range c.GraphAPIHeaders {
		if strings.TrimSpace(h.Name) == "" {
			errs = append(errs, fmt.Errorf("graph_api_headers[%d] has no name", i))
		}
	}
	return errors.Join(errs...)
}

// listedTwice is the error of an id that credential label lists after
// credential owner listed it.
func listedTwice(prefix, what, owner, label string) error {
	if owner == label {
		return fmt.Errorf("%s%s is listed twice", prefix, what)
	}
	return fmt.Errorf("%s is listed in both %s and %s", what, owner, label)
}

func (c Config) lookback() int {
	if c.LookbackDays == nil {
		return defaultLookbackDays
	}
	return *c.LookbackDays
}

// start returns start_date as a UTC day.
func (c Config) start() (time.Time, error) {
	if c.StartDate == "" {
		return time.Time{}, errors.New("start_date is required")
	}
	return parseDate("start_date", c.StartDate)
}

// end returns end_date as a UTC day, or the zero time when it is not set.
func (c Config) end() (time.Time, error) {
	if c.EndDate == "" {
		return time.Time{}, nil
	}
	return parseDate("end_date", c.EndDate)
}

func parseDate(key, v string) (time.Time, error) {
	d, err := time.Parse(dateLayout, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s %q is not a YYYY-MM-DD date", key, v)
	}
	return d, nil
}

func stripAct(id string) string { return strings.TrimPrefix(strings.TrimSpace(id), "act_") }

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
