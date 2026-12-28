package main

import "testing"

func TestParseWindow(t *testing.T) {
	for _, tc := range []struct {
		since, until string
		ok           bool
	}{
		{"2027-01-14T09:00:00Z", "2027-01-14T11:30:00Z", true},
		{"2027-01-14T09:00:00Z", "", true},
		{"", "2027-01-14T11:30:00Z", false},
		{"2027-01-14", "", false},
		{"2027-01-14T09:00:00Z", "yesterday", false},
		{"2027-01-14T09:00:00Z", "2027-01-14T08:00:00Z", false},
	} {
		_, _, err := parseWindow(tc.since, tc.until)
		if (err == nil) != tc.ok {
			t.Errorf("parseWindow(%q, %q) error = %v, want ok = %v", tc.since, tc.until, err, tc.ok)
		}
	}
}
