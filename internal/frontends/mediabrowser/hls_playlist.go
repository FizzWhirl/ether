package mediabrowser

import (
	"bytes"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"

	"github.com/braedonsaunders/ether/internal/frontend/kit/clientnet"
	"github.com/go-chi/chi/v5/middleware"
)

var playlistURIAttribute = regexp.MustCompile(`([:,]URI=")([^"]*)"`)

// Keep the existing layout for clients already using scoped broker URLs.
func (i *instance) serveSessionMedia(w http.ResponseWriter, r *http.Request) {
	parts := strings.SplitN(r.URL.Path, "/", 6)
	if len(parts) != 6 {
		i.serveHLSPlaylist(w, r, nil)
		return
	}
	if path := i.introMediaPath(r, "", parts[3], parts[4], parts[5]); path != "" {
		r = r.Clone(r.Context())
		r.URL.Path, r.URL.RawPath = path, ""
		parts = strings.SplitN(path, "/", 6)
	}
	prefix := requestRedirectPrefix(r, i.host.Origin)
	base := url.URL{Path: clientnet.RedirectPath(prefix, "", r.URL.Path)}
	scope := clientnet.RedirectPath(prefix, "", strings.Join(parts[:5], "/")+"/")
	i.serveHLSPlaylist(w, r, func(body string) string {
		return rewritePlaylistURIs(body, func(raw string) string {
			if target := localPlaylistTarget(raw, &base, scope); target != nil {
				return target.String()
			}
			return raw
		})
	})
}

func (i *instance) serveHLSPlaylist(w http.ResponseWriter, r *http.Request, rewrite func(string) string) {
	// Both the scoped URLs and the app's aliases reach this point. Only
	// successful media GETs count towards deferring the next queue probes.
	if i.anon != nil && r.Method == http.MethodGet {
		parts := strings.SplitN(r.URL.Path, "/", 6)
		if len(parts) == 6 && playbackResource(parts[5]) {
			read := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			w = read
			defer func() {
				if read.Status() >= 200 && read.Status() < 300 && read.BytesWritten() > 0 {
					i.anon.noteRead(i.peerAddr(r), parts[3])
				}
			}()
		}
	}
	if i.protocol == "emby" {
		i.embyMediaHeaders(w, r)
	}
	if rewrite == nil || !strings.HasSuffix(r.URL.Path, ".m3u8") {
		i.host.Sessions.ServeMedia(w, r)
		return
	}
	playlist := &sessionPlaylistResponse{ResponseWriter: w, status: http.StatusOK}
	i.host.Sessions.ServeMedia(playlist, r)
	if playlist.status == http.StatusOK {
		if r.Method == http.MethodHead && strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "mpegurl") {
			// The original length doesn't describe the rewritten GET body.
			w.Header().Del("Content-Length")
		} else if bytes.HasPrefix(playlist.body.Bytes(), []byte("#EXTM3U")) {
			body := rewrite(playlist.body.String())
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(playlist.status)
			_, _ = w.Write([]byte(body))
			return
		}
	}
	w.WriteHeader(playlist.status)
	_, _ = playlist.body.WriteTo(w)
}

func playbackResource(resource string) bool {
	if strings.HasPrefix(resource, "text-") || strings.HasPrefix(resource, "trickplay/") {
		return false
	}
	switch path.Base(resource) {
	case "master.m3u8", "index.m3u8":
		return true
	}
	return strings.HasSuffix(resource, ".ts") || strings.HasSuffix(resource, ".m4s")
}

func localPlaylistTarget(raw string, base *url.URL, scope string) *url.URL {
	ref, err := url.Parse(raw)
	if err != nil || ref.IsAbs() || ref.Host != "" || strings.HasPrefix(raw, "/") || ref.Path == "" {
		return nil
	}
	target := base.ResolveReference(ref)
	if !strings.HasPrefix(target.Path, scope) {
		return nil
	}
	return target
}

func rewritePlaylistURIs(body string, resolve func(string) string) string {
	lines := strings.Split(body, "\n")
	for n, line := range lines {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "#EXT-X-"):
			lines[n] = playlistURIAttribute.ReplaceAllStringFunc(line, func(attr string) string {
				start := len(`:URI="`)
				return attr[:start] + resolve(attr[start:len(attr)-1]) + `"`
			})
		case trimmed != "" && !strings.HasPrefix(trimmed, "#"):
			lines[n] = strings.Replace(line, trimmed, resolve(trimmed), 1)
		}
	}
	return strings.Join(lines, "\n")
}

type sessionPlaylistResponse struct {
	http.ResponseWriter
	body        bytes.Buffer
	status      int
	wroteHeader bool
}

func (w *sessionPlaylistResponse) WriteHeader(status int) {
	if status < 200 && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if !w.wroteHeader {
		w.status = status
		w.wroteHeader = true
	}
}

func (w *sessionPlaylistResponse) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.body.Write(p)
}

func (w *sessionPlaylistResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
