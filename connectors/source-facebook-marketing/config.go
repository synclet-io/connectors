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
	defaultWindowDays   = 8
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

// Config is the connector configuration.
type Config struct {
	Credentials     []Credential `json:"credentials"`
	StartDate       string       `json:"start_date"`
	EndDate         string       `json:"end_date"`
	LookbackDays    *int         `json:"lookback_days"`
	WindowDays      *int         `json:"window_days"`
	GraphAPIBaseURL string       `json:"graph_api_base_url"`
	GraphAPIHeaders []Header     `json:"graph_api_headers"`
}

func (c Config) validate() error {
	var errs []error
	if len(c.Credentials) == 0 {
		errs = append(errs, errors.New("credentials needs at least one credential"))
	}
	names := map[string]bool{}
	accountOwner := map[string]string{}
	businessOwner := map[string]string{}
	for i, cr := range c.Credentials {
		label := cr.label(i)
		prefix := label + ": "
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
	if c.WindowDays != nil && *c.WindowDays < 1 {
		errs = append(errs, fmt.Errorf("window_days %d is less than 1", *c.WindowDays))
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

// window returns the days of the ad_insights_window window, today included.
func (c Config) window() int {
	if c.WindowDays == nil {
		return defaultWindowDays
	}
	return *c.WindowDays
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
