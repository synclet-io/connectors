package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	synclet "github.com/synclet-io/synclet-go-sdk"
)

// graphTimeLayout is how the Graph API writes times, such as
// 2026-10-01T08:30:00+0000.
const graphTimeLayout = "2006-01-02T15:04:05-0700"

// record returns the schema fields of obj converted to their schema types.
// The Graph API sends numbers as strings; they become JSON numbers. A field
// that is missing, null, not set (one of its none values) or not convertible
// is left out. currency is the account currency of the amounts in the
// smallest currency unit, whose <name>_amount it computes; empty leaves
// them out.
func record(fs []field, obj map[string]any, currency string) map[string]any {
	rec := make(map[string]any, len(fs))
	for _, f := range fs {
		if f.derived {
			continue
		}
		v := lookup(obj, f)
		if s, ok := numberText(v); ok && slices.Contains(f.none, s) {
			continue
		}
		v, ok := convert(f, v)
		if !ok {
			continue
		}
		rec[f.name] = v
		if f.minor && currency != "" {
			if a, ok := minorToAmount(v.(json.Number), currency); ok {
				rec[f.name+"_amount"] = a
			}
		}
	}
	return rec
}

// lookup returns the value of f in obj, following f.path into linked objects.
func lookup(obj map[string]any, f field) any {
	path := f.path
	if len(path) == 0 {
		path = []string{f.name}
	}
	var v any = obj
	for _, k := range path {
		m, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = m[k]
	}
	return v
}

// wholeUnitCurrencies are the currencies Meta counts in whole units (offset
// 1); every other currency is counted in hundredths (offset 100). See
// https://developers.facebook.com/docs/marketing-api/currencies.
var wholeUnitCurrencies = []string{"CLP", "COP", "CRC", "HUF", "ISK", "IDR", "JPY", "KRW", "PYG", "TWD", "VND"}

// minorToAmount turns an amount in the smallest unit of currency into a
// decimal amount, such as 12345 USD cents into 123.45.
func minorToAmount(minor json.Number, currency string) (json.Number, bool) {
	n, err := strconv.ParseInt(minor.String(), 10, 64)
	if err != nil {
		return "", false
	}
	if slices.Contains(wholeUnitCurrencies, strings.ToUpper(currency)) {
		return json.Number(strconv.FormatInt(n, 10)), true
	}
	sign := ""
	if n < 0 {
		sign, n = "-", -n
	}
	return json.Number(fmt.Sprintf("%s%d.%02d", sign, n/100, n%100)), true
}

func convert(f field, v any) (any, bool) {
	if v == nil {
		return nil, false
	}
	switch f.typ {
	case synclet.String:
		var s string
		switch t := v.(type) {
		case string:
			s = t
		case json.Number:
			s = t.String()
		case bool:
			s = strconv.FormatBool(t)
		default:
			return nil, false
		}
		if f.format == synclet.DateTime {
			if ts, err := time.Parse(graphTimeLayout, s); err == nil {
				s = ts.UTC().Format(time.RFC3339)
			}
		}
		return s, true
	case synclet.Number, synclet.Integer:
		s, ok := numberText(v)
		if !ok {
			return nil, false
		}
		if f.typ == synclet.Integer {
			if _, err := strconv.ParseInt(s, 10, 64); err != nil {
				return nil, false
			}
		} else if _, err := strconv.ParseFloat(s, 64); err != nil {
			return nil, false
		}
		return json.Number(s), true
	case synclet.Array:
		a, ok := v.([]any)
		return a, ok
	case synclet.Object:
		m, ok := v.(map[string]any)
		return m, ok
	case boolean:
		b, ok := v.(bool)
		return b, ok
	}
	return nil, false
}

func numberText(v any) (string, bool) {
	switch t := v.(type) {
	case json.Number:
		return t.String(), true
	case string:
		return strings.TrimSpace(t), true
	}
	return "", false
}

// parseAmount reads a formatted money amount such as "1,234.50", "1234,50",
// "1.234,50" or "1 234,50" as a decimal number. With both separators the
// last one is the decimal point; a lone comma followed by exactly three
// digits, or a separator that repeats, groups thousands, and every group
// after the first must then have three digits.
func parseAmount(s string) (json.Number, bool) {
	s = strings.NewReplacer(" ", "", "\u00a0", "").Replace(strings.TrimSpace(s))
	comma, dot := strings.LastIndex(s, ","), strings.LastIndex(s, ".")
	var group, decimal string
	switch {
	case comma >= 0 && dot >= 0 && comma > dot:
		group, decimal = ".", ","
	case comma >= 0 && dot >= 0:
		group, decimal = ",", "."
	case comma >= 0 && (strings.Count(s, ",") > 1 || len(s)-comma-1 == 3):
		group = ","
	case comma >= 0:
		decimal = ","
	case strings.Count(s, ".") > 1:
		group = "."
	}
	whole, frac, hasFrac := s, "", false
	if decimal != "" {
		whole, frac, hasFrac = strings.Cut(s, decimal)
	}
	if group != "" && strings.Contains(whole, group) {
		parts := strings.Split(whole, group)
		for i, p := range parts {
			if p == "" || len(p) > 3 || (i > 0 && len(p) != 3) {
				return "", false
			}
		}
		whole = strings.Join(parts, "")
	}
	s = whole
	if hasFrac {
		s += "." + frac
	}
	if _, err := strconv.ParseFloat(s, 64); err != nil || s == "" {
		return "", false
	}
	return json.Number(s), true
}
