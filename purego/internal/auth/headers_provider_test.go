package auth

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
)

func TestStaticHeadersProviderTrimsValues(t *testing.T) {
	p := NewStaticHeadersProvider(map[string]string{"authorization": "  Bearer tok  "})
	got, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders: %v", err)
	}
	if got["authorization"] != "Bearer tok" {
		t.Fatalf("want trimmed %q, got %q", "Bearer tok", got["authorization"])
	}
}

func TestStaticHeadersProviderReturnsIndependentCopy(t *testing.T) {
	p := NewStaticHeadersProvider(map[string]string{"authorization": "Bearer tok"})

	got, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders: %v", err)
	}
	// Mutating the returned map must not corrupt the provider's own copy.
	got["authorization"] = "mutated"

	got2, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders: %v", err)
	}
	if got2["authorization"] != "Bearer tok" {
		t.Fatalf("caller mutation leaked into provider: got %q", got2["authorization"])
	}
}

func TestStaticHeadersProviderEmptyIsError(t *testing.T) {
	for name, headers := range map[string]map[string]string{
		"nil":   nil,
		"empty": {},
	} {
		t.Run(name, func(t *testing.T) {
			p := NewStaticHeadersProvider(headers)
			if _, err := p.GetHeaders(context.Background(), "c.s.t"); err == nil {
				t.Fatal("want error for empty static headers, got nil")
			}
		})
	}
}

func TestStaticHeadersProviderInvalidateIsNoOp(t *testing.T) {
	p := NewStaticHeadersProvider(map[string]string{"authorization": "Bearer tok"})
	p.Invalidate(context.Background(), "c.s.t") // must not panic

	got, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders after Invalidate: %v", err)
	}
	if got["authorization"] != "Bearer tok" {
		t.Fatalf("Invalidate should not alter static headers, got %q", got["authorization"])
	}
}

const testPAT = "dapi-secret-token"

func TestPersonalAccessTokenHeadersProviderRejectsInvalidToken(t *testing.T) {
	tests := []struct {
		name  string
		token string
	}{
		{name: "empty", token: ""},
		{name: "spaces", token: "   "},
		{name: "whitespace", token: " \t\r\n "},
		{name: "newline inside", token: "dapi-secret\ntoken"},
		{name: "NUL inside", token: "dapi-secret\x00token"},
		{name: "DEL inside", token: "dapi-secret\x7ftoken"},
		{name: "non-ASCII", token: "dapi-secrét-token"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewPersonalAccessTokenHeadersProvider(tc.token)
			if err == nil {
				t.Fatal("want error, got nil")
			}
			if p != nil {
				t.Fatalf("want nil provider on error, got %v", p)
			}
			if tok := strings.TrimSpace(tc.token); tok != "" && strings.Contains(err.Error(), tok) {
				t.Fatalf("error %q echoes the token", err)
			}
			if strings.Contains(err.Error(), "dapi-secret") {
				t.Fatalf("error %q echoes part of the token", err)
			}
		})
	}
}

func TestPersonalAccessTokenHeadersProviderGetHeaders(t *testing.T) {
	tests := []struct {
		name  string
		token string
		table string
		want  map[string]string
	}{
		{
			name:  "plain",
			token: testPAT,
			table: "c.s.t",
			want: map[string]string{
				"authorization":                   "Bearer " + testPAT,
				"x-databricks-zerobus-table-name": "c.s.t",
			},
		},
		{
			name:  "trims token and table",
			token: "  " + testPAT + "\n",
			table: "  c.s.t  ",
			want: map[string]string{
				"authorization":                   "Bearer " + testPAT,
				"x-databricks-zerobus-table-name": "c.s.t",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewPersonalAccessTokenHeadersProvider(tc.token)
			if err != nil {
				t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
			}
			got, err := p.GetHeaders(context.Background(), tc.table)
			if err != nil {
				t.Fatalf("GetHeaders: %v", err)
			}
			if !maps.Equal(got, tc.want) {
				t.Fatalf("GetHeaders = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPersonalAccessTokenHeadersProviderReturnsIndependentMaps(t *testing.T) {
	p, err := NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	got, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders: %v", err)
	}
	got["authorization"] = "mutated"

	got2, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders: %v", err)
	}
	if got2["authorization"] != "Bearer "+testPAT {
		t.Fatalf("caller mutation leaked into provider: got %q", got2["authorization"])
	}
}

func TestPersonalAccessTokenHeadersProviderCannotRefresh(t *testing.T) {
	p, err := NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	if p.CanRefresh() {
		t.Fatal("CanRefresh = true, want false for a personal access token")
	}

	// Invalidate is a no-op: the same token is served afterwards, and a
	// cancelled ctx must not matter because the call does no I/O.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.Invalidate(ctx, "c.s.t")
	got, err := p.GetHeaders(context.Background(), "c.s.t")
	if err != nil {
		t.Fatalf("GetHeaders after Invalidate: %v", err)
	}
	if got["authorization"] != "Bearer "+testPAT {
		t.Fatalf("Invalidate altered the token header: got %q", got["authorization"])
	}
}

func TestPersonalAccessTokenHeadersProviderRedactsToken(t *testing.T) {
	p, err := NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	// A struct holding the provider through an interface, as stream params do.
	type holder struct{ Provider HeadersProvider }
	values := map[string]any{
		"pointer": p,
		"value":   *p,
		"holder":  holder{Provider: p},
	}
	for name, v := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
			t.Run(name+"/"+verb, func(t *testing.T) {
				out := fmt.Sprintf(verb, v)
				if strings.Contains(out, testPAT) {
					t.Fatalf("fmt.Sprintf(%q) = %q, leaks the token", verb, out)
				}
			})
		}
	}
	if out := p.String(); strings.Contains(out, testPAT) || !strings.Contains(out, "redacted") {
		t.Fatalf("String() = %q, want a redacted description", out)
	}
}
