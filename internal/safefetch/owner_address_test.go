package safefetch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"github.com/braedonsaunders/ether/internal/egress"
)

// With a source proxy on, an address the owner entered stays direct when it is
// in their own network and otherwise goes to the proxy. A link from a source
// never reaches that network.
func TestOwnerAddressWithSourceProxy(t *testing.T) {
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	previous := egress.Current()
	t.Cleanup(func() { egress.Set(previous) })

	answer := func(route string, w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "http://prowlarr:9696/", http.StatusFound)
			return
		}
		fmt.Fprint(w, route)
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer("proxy "+r.URL.Host, w, r)
	}))
	defer proxy.Close()
	home := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer("direct", w, r)
	}))
	defer home.Close()
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	egress.Set(egress.Policy{Enabled: true, Indexers: true, Proxy: proxyURL})

	names := map[string][]string{
		"prowlarr":              {"172.18.0.5"},
		"prowlarr.home.example": {"192.168.1.20"},
		"nas.lan":               {"192.168.1.21"},
		"overlay.example":       {"100.90.1.2"},
		"indexer.example":       {"93.184.216.34"},
		"mixed.example":         {"192.168.1.20", "93.184.216.34"},
		"shortname":             {"93.184.216.34"},
		"metadata.example":      {"169.254.169.254"},
		"empty.example":         {},
		"zero.example":          {"0.0.0.0"},
		"zero6.example":         {"::"},
		"sink.example":          {"127.0.0.1"},
		"own.lan":               {"127.0.0.1"},
	}
	guard := &Guard{
		LookupIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			if host == "slow.example" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			listed, ok := names[host]
			if !ok {
				return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
			}
			var ips []netip.Addr
			for _, ip := range listed {
				ips = append(ips, netip.MustParseAddr(ip))
			}
			return ips, nil
		},
		Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if ap, err := netip.ParseAddrPort(addr); err != nil || IsPublicIP(ap.Addr()) {
				t.Errorf("dialed %s past the proxy", addr)
			}
			return (&net.Dialer{}).DialContext(ctx, network, home.Listener.Addr().String())
		},
	}
	client := guard.Client(egress.Client(egress.CapIndexers, 0))
	defer client.CloseIdleConnections()

	for _, row := range []struct{ entered, link, want string }{
		{"http://prowlarr:9696", "", "direct"},
		{"http://prowlarr.home.example", "", "direct"},
		{"http://nas.lan:9696", "", "direct"},
		{"http://overlay.example", "", "direct"},
		{"http://100.90.1.2:9696", "", "direct"},
		{"http://indexer.example", "", "proxy indexer.example"},
		{"http://mixed.example", "", "proxy mixed.example"},
		{"http://93.184.216.34", "", "proxy 93.184.216.34"},
		{"http://unknown.example", "", "proxy unknown.example"},
		{"http://empty.example", "", "proxy empty.example"},
		{"http://slow.example", "", "proxy slow.example"},
		{"http://zero.example", "", "proxy zero.example"},
		{"http://zero6.example", "", "proxy zero6.example"},
		{"http://sink.example", "", "proxy sink.example"},
		{"http://own.lan", "", "direct"},
		{"http://shortname:9696", "", "proxy 93.184.216.34:9696"},
		{"http://missing:9696", "", "no such host"},
		{"http://metadata.example", "", "blocked"},
		{"http://indexer.example", "http://prowlarr:9696/", "blocked"},
		{"http://prowlarr:9696", "http://prowlarr:8080/", "blocked"},
		{"http://prowlarr:9696", "https://prowlarr:9696/", "blocked"},
		{"http://indexer.example", "http://100.90.1.2/", "blocked"},
		{"http://indexer.example", "http://prowlarr.home.example/", "proxy prowlarr.home.example"},
		{"http://indexer.example", "http://indexer.example/moved", "blocked"},
	} {
		link := row.link
		if link == "" {
			link = row.entered + "/"
		}
		req, err := http.NewRequestWithContext(WithTrustedOriginFor(t.Context(), row.entered, link), http.MethodGet, link, nil)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		if resp, err := client.Do(req); err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			got = string(body)
		} else if errors.Is(err, ErrBlocked) {
			got = "blocked"
		} else if got = err.Error(); strings.Contains(got, row.want) {
			got = row.want
		}
		if got != row.want {
			t.Errorf("entered %s, asked for %s: %s, want %s", row.entered, link, got, row.want)
		}
	}

	// A link out of a media file is not an address the owner entered.
	req, err := http.NewRequestWithContext(WithMediaURLPolicy(WithTrustedOrigin(t.Context(), "http://prowlarr:9696")), http.MethodGet, "http://prowlarr:9696/", nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := client.Do(req); !errors.Is(err, ErrBlocked) {
		if err == nil {
			resp.Body.Close()
		}
		t.Errorf("media link: %v, want blocked", err)
	}
}
