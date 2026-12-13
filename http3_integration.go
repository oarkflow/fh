package fh

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/fh/internal/http3"
)

// HTTP3Options configures HTTP/3 when enabled via Config.EnableHTTP3 or
// WithEnableHTTP3(true). Zero fields select safe defaults.
type HTTP3Options struct {
	MaxPacketSize               int
	IdleTimeout                 time.Duration
	MaxConnections              int
	MaxQueuedDatagrams          int
	MaxGlobalQueuedDatagrams    int
	MaxServerBufferedBytes      int64
	MaxHandshakesPerIPPerSecond int
	RequireRetry                bool
	EnableActiveMigration       bool
	EnableConnectProtocol       bool
	MaxConcurrentRequests       int
	MaxBufferedConnection       int
	MaxTrackedStreams           int
	ShutdownTimeout             time.Duration
}

// HTTP3Stats holds a point-in-time snapshot of HTTP/3 server metrics.
type HTTP3Stats struct {
	ActiveConnections uint64 `json:"active_connections"`
	TotalConnections  uint64 `json:"total_connections"`
	HandshakesOK      uint64 `json:"handshakes_ok"`
	RetriesSent       uint64 `json:"retries_sent"`
	StatelessResets   uint64 `json:"stateless_resets"`
	RateLimited       uint64 `json:"rate_limited"`
	QueuedDatagrams   int64  `json:"queued_datagrams"`
	QueuedBytes       int64  `json:"queued_bytes"`
}

// HTTP3Stats returns a point-in-time snapshot of the running HTTP/3 server's
// metrics, or a zero struct when HTTP/3 is not active.
func (a *App) HTTP3Stats() HTTP3Stats {
	if a == nil {
		return HTTP3Stats{}
	}
	srv := a.http3Srv.Load()
	if srv == nil {
		return HTTP3Stats{}
	}
	st := srv.Stats()
	return HTTP3Stats{
		ActiveConnections: st.ActiveConnections,
		TotalConnections:  st.TotalConnections,
		HandshakesOK:      st.HandshakesOK,
		RetriesSent:       st.RetriesSent,
		StatelessResets:   st.StatelessResets,
		RateLimited:       st.RateLimited,
		QueuedDatagrams:   st.QueuedDatagrams,
		QueuedBytes:       st.QueuedBytes,
	}
}

// HTTP3StatsHandler returns a route handler that responds with HTTP3Stats JSON.
func (a *App) HTTP3StatsHandler() HandlerFunc {
	return func(c Ctx) error {
		return c.JSON(a.HTTP3Stats())
	}
}

// HTTP3SendEarlyHints sends a 103 Early Hints informational response when
// handling an HTTP/3 request. On non-HTTP/3 transports it is a safe no-op.
func HTTP3SendEarlyHints(c Ctx, headers map[string]string) error {
	dc, ok := c.(*DefaultCtx)
	if !ok || dc.h3 == nil || dc.h3.w == nil {
		return nil
	}
	for k, v := range headers {
		dc.h3.w.Header().Add(k, v)
	}
	dc.h3.w.WriteHeader(http.StatusEarlyHints)
	if fl, ok := dc.h3.w.(http.Flusher); ok {
		fl.Flush()
	}
	return nil
}

// HTTP3Stream streams an HTTP/3 response (such as Server-Sent Events) with
// explicit flushing, falling back cleanly on HTTP/1.1 and HTTP/2.
func HTTP3Stream(c Ctx, status int, contentType string, fn func(w io.Writer, flush func()) error) error {
	if fn == nil {
		return nil
	}
	if status <= 0 {
		status = http.StatusOK
	}
	dc, ok := c.(*DefaultCtx)
	if !ok || dc.h3 == nil || dc.h3.w == nil {
		if contentType != "" {
			c.Set("Content-Type", contentType)
		}
		c.Status(status)
		var buf bytes.Buffer
		if err := fn(&buf, func() {}); err != nil {
			return err
		}
		return c.Send(buf.Bytes())
	}
	if dc.responded {
		return nil
	}
	if err := dc.runBeforeResponse(); err != nil {
		return err
	}
	dc.responded = true
	if contentType != "" {
		dc.h3.w.Header().Set("Content-Type", contentType)
	}
	for i := 0; i < dc.chCount; i++ {
		dc.h3.w.Header().Add(b2s(dc.customHeaders[i].Key), b2s(dc.customHeaders[i].Value))
	}
	for _, hdr := range dc.extraHeaders {
		dc.h3.w.Header().Add(b2s(hdr.Key), b2s(hdr.Value))
	}
	dc.h3.w.WriteHeader(status)
	flush := func() {
		if fl, ok := dc.h3.w.(http.Flusher); ok {
			fl.Flush()
		}
	}
	flush()
	return fn(dc.h3.w, flush)
}

// HTTP3Tunnel handles an RFC 9220 Extended CONNECT duplex tunnel on an HTTP/3
// route, passing the negotiated protocol token, incoming request stream body,
// response writer, and flusher to fn.
func HTTP3Tunnel(c Ctx, fn func(protocol string, body io.Reader, w io.Writer, flush func()) error) error {
	if fn == nil {
		return nil
	}
	dc, ok := c.(*DefaultCtx)
	if !ok || dc.h3 == nil || dc.h3.w == nil {
		return c.Status(http.StatusNotImplemented).SendString("extended CONNECT requires HTTP/3")
	}
	proto := dc.Get(":protocol")
	if proto == "" {
		return c.Status(http.StatusBadRequest).SendString("missing :protocol for extended CONNECT")
	}
	if err := dc.runBeforeResponse(); err != nil {
		return err
	}
	dc.responded = true
	dc.h3.w.WriteHeader(http.StatusOK)
	flush := func() {
		if fl, ok := dc.h3.w.(http.Flusher); ok {
			fl.Flush()
		}
	}
	flush()
	var body io.Reader
	if dc.requestBodyReader != nil {
		body = dc.requestBodyReader
	} else {
		body = bytes.NewReader(dc.body)
	}
	return fn(proto, body, dc.h3.w, flush)
}

// HTTP3ExtendedConnectProtocol reports the protocol token on an Extended
// CONNECT request handled by an HTTP/3 server. The boolean is false for
// ordinary requests and classic CONNECT.
func HTTP3ExtendedConnectProtocol(request *http.Request) (string, bool) {
	return http3.ExtendedConnectProtocol(request)
}

type h3Response struct {
	w      http.ResponseWriter
	method string
}

func (r *h3Response) writeResponse(c *DefaultCtx, body []byte) error {
	if c.responded {
		return nil
	}
	if err := c.runBeforeResponse(); err != nil {
		return err
	}
	c.responded = true

	if len(c.contentType) > 0 {
		r.w.Header().Set("Content-Type", b2s(c.contentType))
	}
	for i := 0; i < c.chCount; i++ {
		r.w.Header().Add(b2s(c.customHeaders[i].Key), b2s(c.customHeaders[i].Value))
	}
	for _, hdr := range c.extraHeaders {
		r.w.Header().Add(b2s(hdr.Key), b2s(hdr.Value))
	}
	for _, cookie := range c.responseCookies {
		r.w.Header().Add("Set-Cookie", cookie.String())
	}
	if len(c.responseTrailers) > 0 {
		names := make([]string, 0, len(c.responseTrailers))
		for _, tr := range c.responseTrailers {
			names = append(names, b2s(tr.Key))
		}
		r.w.Header().Set("Trailer", strings.Join(names, ", "))
	}

	status := c.status
	if status == 0 {
		status = http.StatusOK
	}
	r.w.WriteHeader(status)
	if len(body) > 0 && r.method != http.MethodHead {
		if _, err := r.w.Write(body); err != nil {
			return err
		}
	}
	for _, tr := range c.responseTrailers {
		r.w.Header().Add(http.TrailerPrefix+b2s(tr.Key), b2s(tr.Value))
	}
	return nil
}

// HTTP3Handler returns an http.Handler that dispatches HTTP/3 requests through
// the App's router and middleware.
func (a *App) HTTP3Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a == nil {
			http.Error(w, "fh: nil app", http.StatusInternalServerError)
			return
		}
		ctx := acquireCtx(nil, a)
		defer releaseCtx(ctx)
		ctx.h3 = &h3Response{w: w, method: r.Method}
		ctx.flags |= ctxFlagH3

		reqTarget := r.RequestURI
		if reqTarget == "" && r.URL != nil {
			reqTarget = r.URL.RequestURI()
		}
		if reqTarget == "" {
			reqTarget = "/"
		}
		ctx.Header.Method = s2b(r.Method)
		ctx.Header.URI = s2b(reqTarget)
		ctx.Header.RequestTarget = ctx.Header.URI
		ctx.Header.Path = ctx.Header.URI
		if queryAt := bytes.IndexByte(ctx.Header.URI, '?'); queryAt >= 0 {
			ctx.Header.Path = ctx.Header.URI[:queryAt]
			if queryAt+1 < len(ctx.Header.URI) {
				ctx.Header.QueryString = ctx.Header.URI[queryAt+1:]
			} else {
				ctx.Header.QueryString = ctx.Header.URI[:0]
			}
		}
		ctx.Header.Proto = s2b(r.Proto)
		if len(ctx.Header.Proto) == 0 {
			ctx.Header.Proto = []byte("HTTP/3.0")
		}
		ctx.Header.Host = s2b(r.Host)
		ctx.originalURI = append(ctx.originalURI[:0], ctx.Header.URI...)
		ctx.Header.KeepAlive = true
		ctx.cachedIP = r.RemoteAddr
		ctx.SetContext(r.Context())

		maxHdrs := a.cfg.MaxHeaderCount
		if maxHdrs <= 0 {
			maxHdrs = maxHeaders
		}
		if cap(ctx.Header.headers) < maxHdrs {
			ctx.Header.headers = make([]Header, maxHdrs)
		} else {
			ctx.Header.headers = ctx.Header.headers[:maxHdrs]
		}
		for name, values := range r.Header {
			lower := strings.ToLower(name)
			for _, value := range values {
				if ctx.Header.hcount >= maxHdrs {
					break
				}
				ctx.Header.headers[ctx.Header.hcount] = Header{Key: s2b(lower), Value: s2b(value)}
				ctx.Header.hcount++
				if lower == "content-type" {
					ctx.Header.ContentType = s2b(value)
				}
			}
		}
		if proto, ok := http3.ExtendedConnectProtocol(r); ok && proto != "" && ctx.Header.hcount < maxHdrs {
			ctx.Header.headers[ctx.Header.hcount] = Header{Key: s2b(":protocol"), Value: s2b(proto)}
			ctx.Header.hcount++
		}
		if r.ContentLength >= 0 {
			ctx.Header.HasContentLength = true
			ctx.Header.ContentLength = int(r.ContentLength)
		}

		if r.Body != nil {
			maxBody := a.cfg.MaxRequestBodySize
			if maxBody <= 0 {
				maxBody = 4 << 20
			}
			if r.Method == http.MethodConnect {
				ctx.requestBodyReader = r.Body
			} else if a.cfg.StreamRequestBody {
				ctx.requestBodyReader = io.LimitReader(r.Body, int64(maxBody)+1)
			} else {
				body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBody)+1))
				if err != nil {
					http.Error(w, "failed to read request body", http.StatusBadRequest)
					return
				}
				if len(body) > maxBody {
					http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
					return
				}
				ctx.body = body
			}
		}

		if a.cfg.HandlerTimeout > 0 {
			reqCtx, cancel := context.WithTimeout(r.Context(), a.cfg.HandlerTimeout)
			defer cancel()
			ctx.SetContext(reqCtx)
		}

		a.dispatch(ctx)

		// If the handler returned without calling Send/JSON/SendString, flush
		// any headers/status it configured.
		if !ctx.responded {
			_ = ctx.h3.writeResponse(ctx, ctx.responseBody)
		}
	})
}

func (a *App) startHTTP3(ctx context.Context, addr string, cfg *tls.Config) error {
	if a == nil || cfg == nil {
		return errors.New("fh: startHTTP3 requires app and TLS config")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	conn, err := net.ListenPacket("udp", addr)
	if err != nil {
		return err
	}

	opt := a.cfg.HTTP3
	if opt.IdleTimeout <= 0 {
		opt.IdleTimeout = a.cfg.HTTP3IdleTimeout
	}
	if opt.MaxConnections <= 0 && a.cfg.MaxConnections > 0 {
		opt.MaxConnections = a.cfg.MaxConnections
	}
	if opt.MaxConcurrentRequests <= 0 && a.cfg.MaxConcurrentStreams > 0 {
		opt.MaxConcurrentRequests = int(a.cfg.MaxConcurrentStreams)
	}
	if opt.ShutdownTimeout <= 0 {
		if a.cfg.ShutdownTimeout > 0 {
			opt.ShutdownTimeout = a.cfg.ShutdownTimeout
		} else {
			opt.ShutdownTimeout = 5 * time.Second
		}
	}

	tlsCopy := cfg.Clone()
	tlsCopy.MinVersion = tls.VersionTLS13
	tlsCopy.NextProtos = []string{"h3"}

	srv, err := http3.NewServer(conn, http3.ServerConfig{
		TLSConfig:                   tlsCopy,
		Handler:                     a.HTTP3Handler(),
		MaxPacketSize:               opt.MaxPacketSize,
		IdleTimeout:                 opt.IdleTimeout,
		MaxConnections:              opt.MaxConnections,
		MaxQueuedDatagrams:          opt.MaxQueuedDatagrams,
		MaxGlobalQueuedDatagrams:    opt.MaxGlobalQueuedDatagrams,
		MaxServerBufferedBytes:      opt.MaxServerBufferedBytes,
		MaxHandshakesPerIPPerSecond: opt.MaxHandshakesPerIPPerSecond,
		RequireRetry:                opt.RequireRetry,
		EnableActiveMigration:       opt.EnableActiveMigration,
		EnableConnectProtocol:       opt.EnableConnectProtocol,
		MaxConcurrentRequests:       opt.MaxConcurrentRequests,
		MaxBufferedConnection:       opt.MaxBufferedConnection,
		MaxTrackedStreams:           opt.MaxTrackedStreams,
	})
	if err != nil {
		_ = conn.Close()
		return err
	}

	a.http3Srv.Store(srv)

	go func() {
		defer a.http3Srv.Store(nil)
		serveCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan struct{})
		defer close(done)
		go func() {
			select {
			case <-a.drainingCh:
				shutdownCtx, sCancel := context.WithTimeout(context.Background(), opt.ShutdownTimeout)
				_ = srv.Shutdown(shutdownCtx)
				sCancel()
				cancel()
			case <-serveCtx.Done():
				shutdownCtx, sCancel := context.WithTimeout(context.Background(), opt.ShutdownTimeout)
				_ = srv.Shutdown(shutdownCtx)
				sCancel()
			case <-done:
			}
		}()
		a.logger.Info("listening", "addr", conn.LocalAddr(), "transport", "http3")
		if err := srv.Serve(serveCtx); err != nil && serveCtx.Err() == nil {
			a.logger.Error("http3 listener stopped", "addr", addr, "error", err)
		}
	}()
	return nil
}

// AltSvcMiddleware advertises an HTTP/3 endpoint via the Alt-Svc response header
// on HTTP/1.1 and HTTP/2 responses.
func AltSvcMiddleware(port string, maxAgeSeconds int) HandlerFunc {
	if maxAgeSeconds <= 0 {
		maxAgeSeconds = 86400
	}
	port = strings.TrimPrefix(port, ":")
	headerVal := `h3=":` + port + `"; ma=` + strconv.Itoa(maxAgeSeconds)
	return func(c Ctx) error {
		c.Set("Alt-Svc", headerVal)
		return c.Next()
	}
}
