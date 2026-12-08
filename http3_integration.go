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
	MaxConcurrentRequests       int
	MaxBufferedConnection       int
	MaxTrackedStreams           int
	ShutdownTimeout             time.Duration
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
		if r.ContentLength >= 0 {
			ctx.Header.HasContentLength = true
			ctx.Header.ContentLength = int(r.ContentLength)
		}

		if r.Body != nil {
			maxBody := a.cfg.MaxRequestBodySize
			if maxBody <= 0 {
				maxBody = 4 << 20
			}
			if a.cfg.StreamRequestBody {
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
		MaxConcurrentRequests:       opt.MaxConcurrentRequests,
		MaxBufferedConnection:       opt.MaxBufferedConnection,
		MaxTrackedStreams:           opt.MaxTrackedStreams,
	})
	if err != nil {
		_ = conn.Close()
		return err
	}

	go func() {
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
