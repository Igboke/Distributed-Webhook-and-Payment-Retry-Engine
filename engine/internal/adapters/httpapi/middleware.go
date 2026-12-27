package httpapi

import (
	"net"
	"net/http"
	"runtime/debug"
	"time"
)

const (
	securityHeaderNoSniff     = "nosniff"
	securityHeaderFrameDeny   = "DENY"
	securityHeaderReferrer    = "no-referrer"
	securityHeaderCachePolicy = "no-store"
)

// statusRecorder captures the response status and size for logging and lets handlers
// keep using the standard http.ResponseWriter interface.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
		r.ResponseWriter.WriteHeader(code)
	}
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += int64(n)
	return n, err
}

// Unwrap exposes the underlying writer to http.ResponseController (Go 1.20+).
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (h *Handler) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		elapsed := time.Since(start)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		if h.metrics != nil {
			route := r.Pattern
			if route == "" || route == "/" {
				route = "unmatched" // catch-all 404/405 bucket keeps cardinality bounded
			}
			h.metrics.ObserveHTTPRequest(r.Method, route, status, elapsed)
		}
		h.logger.Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", status,
			"bytes", rec.bytes,
			"duration_ms", float64(elapsed.Microseconds())/1000.0,
			"remote_ip", clientIP(r),
			"user_agent", r.UserAgent(),
		)
	})
}

// recoverPanics converts any panic in a handler into a logged 500 with the JSON error
// body, so one bad request can never crash the API process.
func (h *Handler) recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				h.logger.Error("panic recovered in HTTP handler",
					"method", r.Method,
					"path", r.URL.Path,
					"panic", rec,
					"stack", string(debug.Stack()),
				)
				writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// securityHeaders sets conservative headers appropriate for a JSON-only API.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hdr := w.Header()
		hdr.Set("X-Content-Type-Options", securityHeaderNoSniff)
		hdr.Set("X-Frame-Options", securityHeaderFrameDeny)
		hdr.Set("Referrer-Policy", securityHeaderReferrer)
		hdr.Set("Cache-Control", securityHeaderCachePolicy)
		next.ServeHTTP(w, r)
	})
}

// clientIP extracts the peer IP without trusting arbitrary headers (nginx is the only
// component that can reach the API port in Compose).
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
