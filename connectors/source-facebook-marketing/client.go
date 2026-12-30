package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

const (
	// apiVersion is the Graph API version of every request. Meta releases a
	// version every few months and retires each about two years later.
	apiVersion        = "v26.0"
	defaultBaseURL    = "https://graph.facebook.com"
	defaultRetryDelay = 5 * time.Second
	maxRetryDelay     = 5 * time.Minute
	maxThrottleWait   = time.Hour
	// retries is how many times a request is repeated after throttling, a 5xx
	// response, a transient Graph error or a transport error.
	retries = 5
	// pageLimit is the page size of every list request.
	pageLimit = 500
)

// throttleCodes are the Graph API error codes of rate limiting. Meta sends
// them with HTTP 400, and sometimes 200, rather than 429.
var throttleCodes = map[int]bool{4: true, 17: true, 32: true, 613: true}

func isThrottleCode(code int) bool {
	return throttleCodes[code] || (code >= 80000 && code <= 80014)
}

// transientCodes are Graph API error codes of temporary failures: 1 and 2,
// which Meta documents as temporary, and 2637, which the rows of a report job
// can answer for a while after the job reports completion.
var transientCodes = map[int]bool{1: true, 2: true, 2637: true}

// apiClient sends authenticated requests to the Graph API. The access token
// travels only in the Authorization header, never in a URL or a form.
type apiClient struct {
	http       *http.Client
	root       string
	token      string
	headers    []Header
	retryDelay time.Duration
	wait       func(ctx context.Context, d time.Duration) error
	// log, when set, receives warnings of the client, such as a smaller page.
	log func(msg string)
	// scope names what is being read in the throttling warnings, and usage
	// describes the requests made for it; begin starts both.
	scope string
	usage usage
}

// begin starts counting the requests of scope, such as a stream of an account.
func (c *apiClient) begin(scope string) {
	c.scope = scope
	c.usage = usage{}
}

// apiClient returns a client that sends token to the Graph API of cfg.
func (s Source) apiClient(cfg Config, token string) *apiClient {
	root := cfg.GraphAPIBaseURL
	if root == "" {
		root = s.baseURL
	}
	if root == "" {
		root = defaultBaseURL
	}
	c := &apiClient{
		http:       s.client,
		root:       strings.TrimRight(root, "/") + "/" + apiVersion + "/",
		token:      token,
		headers:    cfg.GraphAPIHeaders,
		retryDelay: s.retryDelay,
		wait:       s.wait,
	}
	if c.http == nil {
		c.http = &http.Client{Timeout: 5 * time.Minute}
	}
	if c.retryDelay == 0 {
		c.retryDelay = defaultRetryDelay
	}
	if c.wait == nil {
		c.wait = sleep
	}
	return c
}

// graphError is the error object of a Graph API error body.
type graphError struct {
	Code    int    `json:"code"`
	Subcode int    `json:"error_subcode"`
	Type    string `json:"type"`
	Message string `json:"message"`
}

// apiError is a failed Graph API request.
type apiError struct {
	method string
	path   string
	status int
	graph  graphError
}

func (e *apiError) Error() string {
	msg := fmt.Sprintf("%s %s: HTTP %d", e.method, e.path, e.status)
	if e.graph.Code != 0 {
		msg += fmt.Sprintf(" code %d", e.graph.Code)
		if e.graph.Subcode != 0 {
			msg += fmt.Sprintf("/%d", e.graph.Subcode)
		}
	}
	if e.graph.Message != "" {
		msg += ": " + e.graph.Message
	}
	return msg
}

// retryable marks a failure that may pass when the request is repeated after
// wait, or after the client's doubling delay when wait is zero.
type retryable struct {
	err  error
	wait time.Duration
}

func (e retryable) Error() string { return e.err.Error() }
func (e retryable) Unwrap() error { return e.err }

func (c *apiClient) get(ctx context.Context, path string, query url.Values, out any) error {
	return c.request(ctx, http.MethodGet, path, query, out)
}

func (c *apiClient) post(ctx context.Context, path string, form url.Values, out any) error {
	return c.request(ctx, http.MethodPost, path, form, out)
}

// request decodes the JSON response of path into out. Throttling waits as
// long as the usage headers say, or the doubling delay when they say nothing;
// 5xx responses, transient Graph errors and transport errors wait the
// doubling delay. Any other error is returned at once. Every throttled attempt
// is logged, and the error of the last one says how far the limits were used.
func (c *apiClient) request(ctx context.Context, method, path string, params url.Values, out any) error {
	delay := c.retryDelay
	for attempt := 0; ; attempt++ {
		err := c.do(ctx, method, path, params, out)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var r retryable
		if err == nil || !errors.As(err, &r) {
			return err
		}
		if attempt == retries {
			if throttled(err) {
				return fmt.Errorf("%w (%s)", err, &c.usage)
			}
			return err
		}
		wait := r.wait
		if wait == 0 {
			wait = delay
			delay = min(delay*2, maxRetryDelay)
		}
		if throttled(err) && c.log != nil {
			msg := fmt.Sprintf("%v; throttled, waiting %s before retry %d of %d (%s)", err, wait, attempt+1, retries, &c.usage)
			if c.scope != "" {
				msg = c.scope + ": " + msg
			}
			c.log(msg)
		}
		if err := c.wait(ctx, wait); err != nil {
			return err
		}
	}
}

func (c *apiClient) do(ctx context.Context, method, path string, params url.Values, out any) (rerr error) {
	u := c.root + path
	var body io.Reader
	if method == http.MethodGet {
		if len(params) > 0 {
			u += "?" + params.Encode()
		}
	} else {
		body = strings.NewReader(params.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	for _, h := range c.headers {
		req.Header.Set(h.Name, h.Value)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	c.usage.requests++
	resp, err := c.http.Do(req)
	if err != nil {
		return retryable{err: fmt.Errorf("%s %s: %w", method, path, err)}
	}
	defer func() {
		if err := resp.Body.Close(); err != nil && rerr == nil {
			rerr = err
		}
	}()
	headers := parseUsage(resp.Header)
	c.usage.add(headers)
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return retryable{err: fmt.Errorf("%s %s: read body: %w", method, path, err)}
	}
	var e struct {
		Error *graphError `json:"error"`
	}
	_ = json.Unmarshal(raw, &e)
	if resp.StatusCode == http.StatusOK && e.Error == nil {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return fmt.Errorf("%s %s: decode response: %w", method, path, err)
		}
		return nil
	}
	ae := &apiError{method: method, path: path, status: resp.StatusCode}
	if e.Error != nil {
		ae.graph = *e.Error
	}
	switch {
	case ae.graph.Code == 190:
		return synclet.ConfigError(fmt.Errorf("invalid or expired access token (%w)", ae))
	case tooMuchData(ae):
		// Repeating the same request fails the same way; list asks for a
		// smaller page instead.
		return ae
	case isThrottleCode(ae.graph.Code):
		return retryable{err: ae, wait: headers.throttleWait()}
	case transientCodes[ae.graph.Code], resp.StatusCode >= 500:
		return retryable{err: ae}
	}
	return ae
}

// throttled says whether err is Meta's refusal for a reached rate limit.
func throttled(err error) bool {
	var ae *apiError
	return errors.As(err, &ae) && isThrottleCode(ae.graph.Code)
}

// tooMuchData says whether err is Meta's "Please reduce the amount of data
// you're asking for, then retry your request", code 1 like an unknown error.
func tooMuchData(err error) bool {
	var ae *apiError
	return errors.As(err, &ae) && ae.graph.Code == 1 &&
		strings.Contains(strings.ToLower(ae.graph.Message), "reduce the amount of data")
}

// missingPermission says whether err is Meta's refusal of a requested field
// for lack of permission, code 100 "Requires <permission> permission to access
// the field."
func missingPermission(err error, permission string) bool {
	var ae *apiError
	return errors.As(err, &ae) && ae.graph.Code == 100 &&
		strings.Contains(ae.graph.Message, "Requires "+permission+" permission")
}

// listPage is one page of a Graph API list response.
type listPage struct {
	Data   []map[string]any `json:"data"`
	Paging struct {
		Cursors struct {
			After string `json:"after"`
		} `json:"cursors"`
		Next string `json:"next"`
	} `json:"paging"`
}

// list calls fn with every object of a list endpoint, following
// paging.cursors.after while the response has a next page. When Meta asks for
// less data, the page is asked for again with half as many objects, and the
// smaller size is kept for the pages after it.
func (c *apiClient) list(ctx context.Context, path string, query url.Values, fn func(map[string]any) error) error {
	q := url.Values{}
	for k, v := range query {
		q[k] = v
	}
	limit := pageLimit
	for {
		q.Set("limit", fmt.Sprint(limit))
		var p listPage
		err := c.get(ctx, path, q, &p)
		if tooMuchData(err) && limit > 1 {
			smaller := limit / 2
			if c.log != nil {
				c.log(fmt.Sprintf("GET %s: Meta asks for less data, page size %d is now %d", path, limit, smaller))
			}
			limit = smaller
			continue
		}
		if err != nil {
			return err
		}
		for _, obj := range p.Data {
			if err := fn(obj); err != nil {
				return err
			}
		}
		if p.Paging.Next == "" || p.Paging.Cursors.After == "" {
			return nil
		}
		q.Set("after", p.Paging.Cursors.After)
	}
}
